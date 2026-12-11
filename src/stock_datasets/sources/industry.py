import io
import json
from datetime import date, datetime
from hashlib import sha256

from stock_datasets.runtime.files import atomic_json
from stock_datasets.snapshots.layout import CONFIG_DIR
from stock_datasets.sources.cache import collection_runtime


def supplement_reference_inputs(
    directory, cache, symbols, *, offline=False, retry=False
):
    """沿用现有证据和申万历史源，资料缺失交由质量检查说明。"""
    from stock_datasets.compute.repairs import repair_industry_history

    for name, default in (
        ("sw-industry-coverage.json", {"history": {}}),
        (
            "financial-evidence.json",
            json.loads((CONFIG_DIR / "financial-evidence.json").read_bytes()),
        ),
        ("template-evidence.json", {}),
        ("eastmoney-announced-annual-roe.json", {}),
        (
            "corporate-actions.json",
            json.loads((CONFIG_DIR / "corporate-actions.json").read_bytes()),
        ),
        ("verified-prelisting-dividends.json", []),
    ):
        target = directory / name
        if not target.is_file():
            source = cache / name
            atomic_json(
                target, json.loads(source.read_bytes()) if source.is_file() else default
            )
    history_file = directory / "sw-industry-coverage.json"
    if retry and (cache / history_file.name).is_file():
        current = json.loads(history_file.read_bytes())
        incoming = json.loads((cache / history_file.name).read_bytes())
        for code in symbols:
            merged = {row[0]: row for row in current["history"].get(code, [])}
            merged.update({row[0]: row for row in incoming["history"].get(code, [])})
            if merged:
                current["history"][code] = [merged[day] for day in sorted(merged)]
        atomic_json(history_file, current)
    source = cache / "sw-industry-source"
    if all(
        (source / name).is_file()
        for name in ("SwClassCode_2021.xls", "StockClassifyUse_stock.xls")
    ):
        repair_industry_history(directory, source, set(symbols))
    elif not offline:
        history = json.loads(history_file.read_bytes())["history"]
        missing = [code for code in symbols if not history.get(code)]
        if not missing:
            return
        import pandas as pd

        source = directory / "sw-industry-source"
        source.mkdir(exist_ok=True)
        receipts = []
        with collection_runtime(1) as runtime:
            for name, required in (
                ("SwClassCode_2021.xls", {"行业代码", "一级行业名称"}),
                (
                    "StockClassifyUse_stock.xls",
                    {"股票代码", "行业代码", "计入日期", "更新日期"},
                ),
            ):
                url = "https://www.swsresearch.com/swindex/pdf/SwClass2021/" + name
                response = runtime.get(url, source="sw", timeout=(5, 15))
                frame = pd.read_excel(io.BytesIO(response.content), dtype=str)
                if frame.empty or not required <= set(frame.columns):
                    raise ValueError(
                        f"The SW industry workbook has an invalid schema: {name}."
                    )
                (source / name).write_bytes(response.content)
                receipts.append(
                    {
                        "url": url,
                        "file": f"sw-industry-source/{name}",
                        "sha256": sha256(response.content).hexdigest(),
                        "fetched_at": datetime.now().astimezone().isoformat(),
                    }
                )
        repair_industry_history(directory, source, set(symbols))
        atomic_json(directory / "industry-sources.json", receipts)


def supplement_industry(snapshot, symbols):
    """按申万历史调整记录补齐新标的，沿用已核验的行业代码映射。"""
    import hashlib
    from io import BytesIO
    from urllib.request import urlopen

    import pandas as pd

    path = snapshot / "sw-industry-coverage.json"
    document = json.loads(path.read_bytes())
    history = document["history"]
    missing = set(symbols).difference(history)
    if not missing:
        return
    url = (
        "https://www.swsresearch.com/swindex/pdf/SwClass2021/StockClassifyUse_stock.xls"
    )
    try:
        with urlopen(url, timeout=15) as response:
            raw = response.read()
    except OSError as error:
        print(f"申万历史行业未补齐：{error}", flush=True)
        return
    digest = hashlib.sha256(raw).hexdigest()
    frame = pd.read_excel(BytesIO(raw), dtype=str).fillna("")
    names = {
        code: name for rows in history.values() for _, _, code, name in rows if name
    }
    for record in frame.to_dict(orient="records"):
        symbol = record["股票代码"].zfill(6)
        if symbol in missing:
            start = date.fromisoformat(record["计入日期"][:10]).isoformat()
            updated = date.fromisoformat(record["更新日期"][:10]).isoformat()
            code = record["行业代码"]
            history.setdefault(symbol, []).append(
                [start, updated, code, names.get(code)]
            )
    document["supplement"] = {"url": url, "sha256": digest}
    (snapshot / "StockClassifyUse_stock.xls").write_bytes(raw)
    path.write_text(json.dumps(document, ensure_ascii=False), encoding="utf8")

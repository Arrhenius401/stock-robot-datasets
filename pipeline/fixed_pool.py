"""固定股票名单的证券校验、上市区间与构建输入快照。"""

import csv
import json
import re
import shutil
from datetime import date, timedelta

from .dataset_layout import MEMBERSHIP


def prepare_pool(cache, work, filename, settings):
    listing_file = cache / "baostock-listing.json"
    listing = json.loads(listing_file.read_bytes())
    securities = {r["code"]: r for r in listing if r["type"] == "1"}
    selected = {}
    rejected = {}
    for line in filename.read_text(encoding="utf-8-sig").splitlines():
        code = line.strip()
        if not code:
            continue
        if not re.fullmatch(r"[0-9]{6}", code):
            rejected[code] = "需要六位股票代码"
            continue
        market = "sh" if code.startswith("6") else "sz"
        symbol = f"{market}.{code}"
        if code.startswith(("4", "8", "92")):
            rejected[code] = "北交所行情及历史财务覆盖尚未验证"
        elif not code.startswith(("6", "00", "30")) or symbol not in securities:
            rejected[code] = "证券资料未确认沪深 A 股身份"
        elif not securities[symbol]["ipoDate"]:
            rejected[code] = "上市日期缺失"
        else:
            selected[code] = securities[symbol]
    if not selected:
        raise ValueError(f"名单没有可解析的 A 股：{rejected}")
    settings["symbols"] = sorted(selected)
    settings["rejected"] = rejected
    with (work / settings["membership"]).open("w", encoding="utf8", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(("code", "start_date", "end_date"))
        for code, security in sorted(selected.items()):
            writer.writerow((code, security["ipoDate"], security["outDate"]))
    for name in ("baostock-listing.json", "sw-industry-coverage.json", "template-evidence.json",
                 "trading-calendar.json", "label-calendar.json", "label-cutoff.json",
                 "eastmoney-announced-annual-roe.json", "financial-evidence.json"):
        source = cache / name
        if source.is_file():
            shutil.copy2(source, work / name)
    for folder in ("daily", "eastmoney-financial-snapshots", "dividends-by-issuer"):
        (work / folder).mkdir()
        names = [s["code"] for s in selected.values()] + [settings["benchmark"]] if folder == "daily" else selected
        for name in names:
            source = cache / folder / f"{name}.json"
            if source.exists():
                shutil.copy2(source, work / folder / source.name)
                marker = source.parent / ".coverage" / source.name
                if marker.exists():
                    metadata_dir = work / folder / ".coverage"
                    metadata_dir.mkdir(exist_ok=True)
                    shutil.copy2(marker, metadata_dir / source.name)
    proofs = cache / "verified-prelisting-dividends.json"
    if proofs.exists():
        records = [p for p in json.loads(proofs.read_bytes()) if p["code"] in selected
                   and (work / "dividends-by-issuer" / (p["code"] + ".json")).exists()]
        (work / proofs.name).write_text(json.dumps(records, ensure_ascii=False), encoding="utf8")
    return [selected[k]["code"] for k in sorted(selected)]


def fixed_settings(settings, start, end):
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first > last:
        raise ValueError("开始日期晚于结束日期")
    settings.pop("reference_hs300", None)
    settings.pop("index_membership", None)
    settings.update(fixed_pool=True, start=start, end=end,
                    membership=MEMBERSHIP, horizons=[20, 40, 60, 120, 250],
                    quote_start=(first - timedelta(days=370)).isoformat(),
                    quote_end=(last + timedelta(days=400)).isoformat(),
                    financial_start=(first - timedelta(days=1100)).isoformat())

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
    url = "https://www.swsresearch.com/swindex/pdf/SwClass2021/StockClassifyUse_stock.xls"
    try:
        with urlopen(url, timeout=15) as response:
            raw = response.read()
    except OSError as error:
        print(f"申万历史行业未补齐：{error}", flush=True)
        return
    digest = hashlib.sha256(raw).hexdigest()
    frame = pd.read_excel(BytesIO(raw), dtype=str).fillna("")
    names = {code: name for rows in history.values() for _, _, code, name in rows if name}
    for record in frame.to_dict(orient="records"):
        symbol = record["股票代码"].zfill(6)
        if symbol in missing:
            start = date.fromisoformat(record["计入日期"][:10]).isoformat()
            updated = date.fromisoformat(record["更新日期"][:10]).isoformat()
            code = record["行业代码"]
            history.setdefault(symbol, []).append([start, updated, code, names.get(code)])
    document["supplement"] = {"url": url, "sha256": digest}
    (snapshot / "StockClassifyUse_stock.xls").write_bytes(raw)
    path.write_text(json.dumps(document, ensure_ascii=False), encoding="utf8")

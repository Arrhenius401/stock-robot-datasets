"""按证券和日期将已核验的补值证据应用到构建快照。"""

import hashlib
import json
import shutil
from collections import defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile

from stock_datasets.compute.dividends import remove_prelisting


def replace_json(path, value):
    # 固定股票池可能使用硬链接。替换文件，避免连带改写采集快照。
    with NamedTemporaryFile(
        dir=path.parent, delete=False, mode="w", encoding="utf-8"
    ) as stream:
        pending = Path(stream.name)
        try:
            json.dump(value, stream, ensure_ascii=False)
        except (TypeError, ValueError):
            stream.close()
            pending.unlink()
            raise
    try:
        pending.replace(path)
    finally:
        pending.unlink(missing_ok=True)


def repair_snapshot(root, evidence, codes):
    proofs = root / "verified-prelisting-dividends.json"
    stored = json.loads(proofs.read_bytes()) if proofs.is_file() else []
    known = {
        (item["code"], item["period"], item["announced"], item["description"])
        for item in stored
    }
    added = []
    for rule in evidence["prelisting_dividends"]:
        code = rule["code"]
        if code not in codes:
            continue
        source = root / "dividends-by-issuer" / f"{code}.json"
        if not source.is_file():
            continue
        records = json.loads(source.read_bytes())
        key = code, rule["period"], rule["announced"], rule["description"]
        if key not in known:
            remove_prelisting(records, rule)
            known.add(key)
            added.append(rule)
    if added:
        replace_json(proofs, stored + added)

    grouped = defaultdict(dict)
    for rule in evidence["price_to_book"]:
        code = rule["code"]
        if code not in codes:
            continue
        equity = Decimal(rule["equity"])
        shares = rule["shares"]
        if (
            not equity.is_finite()
            or equity <= 0
            or type(shares) is not int
            or shares <= 0
            or not rule["source"]
            or not rule["share_source"]
        ):
            raise ValueError(f"无效的市净率证据 {code}")
        disclosed = date.fromisoformat(rule["disclosure"])
        for day in rule["days"]:
            if date.fromisoformat(day) <= disclosed or day in grouped[code]:
                raise ValueError(f"市净率补值日期早于披露可用日或重复 {code} {day}")
            grouped[code][day] = Decimal(shares) / equity
    corrected = {}
    for code, factors in grouped.items():
        market = "sh" if code.startswith("6") else "sz"
        path = root / "daily" / f"{market}.{code}.json"
        if not path.is_file():
            continue
        quotes = json.loads(path.read_bytes())
        date_pos, close_pos, pb_pos, trading_pos = [
            quotes["fields"].index(field)
            for field in ("date", "close", "pbMRQ", "tradestatus")
        ]
        changes = []
        for row in quotes["rows"]:
            day = row[date_pos]
            if (
                day not in factors
                or row[trading_pos] != "1"
                or Decimal(row[pb_pos] or "0") != 0
            ):
                continue
            close = Decimal(row[close_pos] or "0")
            if close.is_finite() and close > 0:
                value = str((close * factors[day]).quantize(Decimal("0.000001")))
                changes.append(
                    {"day": day, "original": row[pb_pos], "reconstructed": value}
                )
                row[pb_pos] = value
        if changes:
            replace_json(path, quotes)
            corrected[code] = changes
    return {
        "prelisting_dividends_added": added,
        "price_to_book_reconstructed": corrected,
    }


def repair_industry_history(root, source, codes):
    """补入申万的历史生效日期，2021 版字典用于对应版本的记录。"""
    import pandas as pd

    names_file = "SwClassCode_2021.xls"
    dates_file = "StockClassifyUse_stock.xls"
    classifications = pd.read_excel(source / dates_file, dtype=str).fillna("")
    names = (
        pd.read_excel(source / names_file, dtype=str)
        .fillna("")
        .set_index("行业代码")["一级行业名称"]
    )
    path = root / "sw-industry-coverage.json"
    document = json.loads(path.read_bytes())
    history = document["history"]
    existing = {(code, row[0]): row for code in codes for row in history.get(code, ())}
    first_known = {
        code: min(row[0] for row in history[code])
        for code in codes
        if history.get(code)
    }
    additions = defaultdict(int)
    for record in classifications.to_dict("records"):
        code = record["股票代码"]
        if code not in codes:
            continue
        start = date.fromisoformat(record["计入日期"][:10]).isoformat()
        updated = date.fromisoformat(record["更新日期"][:10]).isoformat()
        industry_code = record["行业代码"]
        name = (names.get(industry_code) or None) if start >= "2021-07-30" else None
        previous = existing.get((code, start))
        if previous is None and (code not in first_known or start < first_known[code]):
            entry = [start, updated, industry_code, name]
            history.setdefault(code, []).append(entry)
            existing[code, start] = entry
            additions[code] += 1
        elif previous and previous[2] == industry_code and previous[3] is None and name:
            previous[3] = name
            additions[code] += 1
    evidence = {}
    frozen = root / "sw-industry-source"
    frozen.mkdir(exist_ok=True)
    for filename in (dates_file, names_file):
        source_path, destination = source / filename, frozen / filename
        if source_path.resolve() != destination.resolve():
            shutil.copy2(source_path, destination)
        evidence[filename] = hashlib.sha256(destination.read_bytes()).hexdigest()
    document["repair_source_sha256"] = evidence
    replace_json(path, document)
    return dict(sorted(additions.items()))


def repair_industry_names(root, periods, codes):
    """用对应版本的行业代码表补行业名，保留原有已确认的名称。"""
    path = root / "sw-industry-coverage.json"
    document = json.loads(path.read_bytes())
    repaired = defaultdict(int)
    for period in periods:
        start, end = period["start"], period["end"]
        if date.fromisoformat(start) >= date.fromisoformat(end) or not period["source"]:
            raise ValueError("行业代码表的适用区间或来源无效")
        names = period["names"]
        include_carry_in = period.get("include_carry_in", False)
        period_codes = (
            codes.intersection(period["symbols"]) if "symbols" in period else codes
        )
        for code in period_codes:
            rows = sorted(document["history"].get(code, ()))
            if not rows:
                continue
            additions = []
            for index, row in enumerate(rows):
                effective, updated, industry, name = row
                next_day = rows[index + 1][0] if index + 1 < len(rows) else "9999-12-31"
                if (
                    name is not None
                    or effective >= end
                    or next_day <= start
                    or industry not in names
                ):
                    continue
                if effective < start:
                    if not include_carry_in:
                        continue
                    additions.append([start, updated, industry, names[industry]])
                else:
                    row[3] = names[industry]
                repaired[code] += 1
                if next_day > end:
                    additions.append([end, updated, industry, None])
            if additions:
                document["history"][code] = sorted([*rows, *additions])
    if repaired:
        replace_json(path, document)
    return dict(sorted(repaired.items()))

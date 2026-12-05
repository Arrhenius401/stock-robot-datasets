"""从冻结的东财分红记录计算观察日股息率。"""

import json
import math
import re
from datetime import date


def remove_prelisting(records, proof):
    matches = [row for row in records
               if str(row.get("报告期", ""))[:10] == proof["period"]
               and str(row.get("最新公告日期", ""))[:10] == proof["announced"]
               and row.get("现金分红-现金分红比例") == proof["cash_per_ten_shares"]
               and row.get("现金分红-现金分红比例描述") == proof["description"]
               and not row.get("除权除息日")]
    if len(matches) != 1 or proof["announced"] >= proof["listed"]:
        raise ValueError(f"上市前分红证据冲突 {proof['code']}")
    records.remove(matches[0])


def dividend_events(path, proofs):
    if not path.is_file():
        return None
    records = json.loads(path.read_bytes())
    for proof in proofs:
        remove_prelisting(records, proof)
    events = []
    for row in records:
        if str(row.get("方案进度") or "").strip() != "实施分配":
            continue
        raw = row.get("现金分红-现金分红比例")
        try:
            cash = None if isinstance(raw, bool) else float(raw)
        except (ValueError, TypeError):
            cash = None
        if cash is not None and not math.isfinite(cash):
            cash = None
        if cash is None and re.fullmatch(r"10(?:[送转]\d+(?:\.\d+)?股?)+",
                                         str(row.get("现金分红-现金分红比例描述") or "").strip()):
            cash = 0.0
        try:
            day = date.fromisoformat(str(row.get("除权除息日"))[:10])
        except ValueError:
            day = None
        try:
            period = date.fromisoformat(str(row.get("报告期"))[:10])
        except ValueError:
            period = None
        events.append((day, cash, period))
    return events


def trailing_yield(events, as_of, close):
    if close is None or close <= 0:
        return None, "missing_close"
    if events is None:
        return None, "missing_source"
    try:
        start = as_of.replace(year=as_of.year - 1)
    except ValueError:
        start = as_of.replace(year=as_of.year - 1, day=28)
    total = 0.0
    for day, cash, period in events:
        if day is None:
            if period is not None and period > as_of:
                continue
            if cash != 0:
                return None, "missing_ex_date"
        elif start < day <= as_of:
            if cash is None:
                return None, "missing_cash"
            total += cash / 10
    return total / close * 100, "available"

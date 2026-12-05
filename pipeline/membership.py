"""校验指数的历史成分、来源与交易日覆盖。"""

import csv
import json
import re
from collections import defaultdict
from datetime import date
from hashlib import sha256
from itertools import groupby


def stock_code(code):
    if not isinstance(code, str) or not re.fullmatch(r"(?:6[0-9]|00|30)[0-9]{4}", code):
        raise ValueError(f"无效的沪深 A 股代码 {code!r}")
    return code


def iso_day(value):
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError(f"日期需为 YYYY-MM-DD，收到 {value!r}")
    return value


def calendar_days(raw, start, end):
    days = [iso_day(row[0]) for row in json.loads(raw)["rows"]]
    if not days or days != sorted(set(days)) or not days[0] <= start <= end <= days[-1]:
        raise ValueError(f"基准日历未连续声明覆盖 {start} 至 {end}，或交易日重复、乱序")
    return [day for day in days if start <= day <= end]


def read_membership(raw):
    reader = csv.DictReader(raw.decode("utf-8-sig").splitlines())
    if not {"code", "start_date", "end_date"} <= set(reader.fieldnames or ()):
        raise ValueError("成分表缺少 code、start_date 或 end_date")
    rows = []
    last_by_code = {}
    for row in reader:
        code, start, end = stock_code(row["code"]), iso_day(row["start_date"]), row["end_date"]
        if end != "" and iso_day(end) <= start:
            raise ValueError(f"{code} 的调出日须晚于调入日 {start}")
        rows.append((code, start, end))
    for code, start, end in sorted(rows):
        if code in last_by_code and (not last_by_code[code] or last_by_code[code] > start):
            raise ValueError(f"{code} 在 {start} 的成员区间重复或重叠")
        last_by_code[code] = end
    if not rows:
        raise ValueError("成分表为空")
    return rows


def validate_days(rows, evidence, days):
    lower, upper = map(iso_day, evidence["coverage"])
    if lower > upper:
        raise ValueError("成分证据的起止日期颠倒")
    size = evidence.get("expected_size")
    if type(size) is not int or size < 1:
        raise ValueError("expected_size 须为正整数")
    exceptions = evidence.get("exceptions", {})
    for day, item in exceptions.items():
        if not lower <= iso_day(day) <= upper or type(item["size"]) is not int or item["size"] < 1 or not item.get("source"):
            raise ValueError(f"{day} 的成分数量例外缺少有效数量或来源")
    checks = {}
    for check in evidence.get("checks", []):
        day = iso_day(check["day"])
        listed = {stock_code(code) for code in check["members"]}
        if (day in checks or not lower <= day <= upper or not check.get("source")
                or len(listed) != len(check["members"])):
            raise ValueError(f"{day} 的独立名单重复、越界或缺少来源")
        checks[day] = listed
    events = defaultdict(lambda: (set(), set()))
    for code, first, stop in rows:
        events[first][0].add(code)
        if stop:
            events[stop][1].add(code)
    timeline = iter(sorted(events.items()))
    event = next(timeline, None)
    active = set()
    requested = set(days)
    result = {}
    for day in sorted(requested | checks.keys()):
        if not lower <= day <= upper:
            raise ValueError(f"{day} 超出成分证据覆盖区间 {lower} 至 {upper}")
        while event is not None and event[0] <= day:
            added, removed = event[1]
            active.difference_update(removed)
            active.update(added)
            event = next(timeline, None)
        expected_size = exceptions.get(day, {}).get("size", size)
        if len(active) != expected_size:
            raise ValueError(f"{day} 成分数为 {len(active)}，预期 {expected_size}")
        if day in checks and active != checks[day]:
            raise ValueError(f"{day} 与独立名单不一致，缺少 {sorted(checks[day] - active)}，多出 {sorted(active - checks[day])}")
        if day in requested:
            result[day] = active.copy()
    return result


def audit_membership(db, raw, evidence, days):
    if sha256(raw).hexdigest() != evidence.get("membership_sha256"):
        raise ValueError("成分表摘要与来源清单不一致")
    requested = set(days)
    if not any(check["day"] in requested for check in evidence.get("checks", [])):
        raise ValueError("观察区间缺少独立名单核对")
    expected = validate_days(read_membership(raw), evidence, requested)
    rows = db.execute("SELECT day,code FROM daily_samples WHERE can_open_position ORDER BY day,code")
    for day, members in groupby(rows, key=lambda row: row[0]):
        verified = expected.pop(day, None)
        if verified is None:
            raise ValueError(f"{day} 的建库记录超出成分验收日历")
        if {code for _, code in members} != verified:
            raise ValueError(f"{day} 的建库成分与来源清单不一致")
    if expected:
        raise ValueError(f"{min(expected)} 缺少建库成分记录")
    return {"index": evidence.get("index"), "trading_days": len(requested),
            "snapshot_checks": len(evidence["checks"]), "membership_sha256": evidence["membership_sha256"]}


def audit_frozen_membership(db, root, settings):
    evidence = json.loads((root / "index-membership-manifest.json").read_bytes())
    if evidence["index"] != settings["index_membership"]:
        raise ValueError("指数代码与成分来源清单不一致")
    benchmark = (root / "daily" / (settings["benchmark"] + ".json")).read_bytes()
    days = calendar_days(benchmark, settings["start"], settings["end"])
    if not days:
        raise ValueError("基准行情没有可核对的交易日")
    if days != evidence["trading_days"]:
        raise ValueError("建库基准日历与导出时核验的交易日不一致")
    lower, upper = evidence["coverage"]
    if not lower <= settings["start"] <= settings["end"] <= upper:
        raise ValueError("观察区间超出成分证据覆盖范围")
    return audit_membership(db, (root / "csi300_membership_intervals.csv").read_bytes(), evidence, days)

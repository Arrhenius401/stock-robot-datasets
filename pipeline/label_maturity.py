"""根据已完成行情和冻结日历判断收益标签何时可计算。"""

import json
from datetime import date, timedelta

TRADING_CALENDAR = "trading-calendar.json"


def calendar_document(rows, start, end, source):
    """核对供应商逐自然日返回的开市标记。"""
    if len(rows) != (end - start).days + 1:
        raise ValueError(f"交易日历响应不完整：{start} 至 {end}")
    days = []
    for offset, (day, flag) in enumerate(rows):
        if day != (start + timedelta(days=offset)).isoformat() or flag not in ("0", "1"):
            raise ValueError(f"交易日历日期或开市标记无效：{day}")
        if flag == "1":
            days.append(day)
    return {"source": source, "start": start.isoformat(), "end": end.isoformat(), "trading_days": days}


def independent_calendar(path, start, end):
    """读取冻结日历并验证请求两端和交易日序列。"""
    document = json.loads(path.read_bytes())
    first, last = (date.fromisoformat(document[key]) for key in ("start", "end"))
    days = document["trading_days"]
    if not first <= start <= end <= last:
        raise ValueError(f"独立交易日历覆盖 {first} 至 {last}，需要覆盖 {start} 至 {end}")
    if (
        not document["source"] or not days or days != sorted(set(days))
        or any(date.fromisoformat(day).isoformat() != day or not first <= date.fromisoformat(day) <= last
               for day in days)
    ):
        raise ValueError(f"独立交易日历无效：{path}")
    return days, last


def extend_calendar(path, sessions, covered_through):
    if not path.is_file():
        return sessions, covered_through
    evidence = json.loads(path.read_bytes())
    first, end = (date.fromisoformat(evidence[key]) for key in ("verified_from", "verified_through"))
    day = covered_through + timedelta(days=1)
    if not first <= day <= end:
        return sessions, covered_through
    closures = set(evidence["weekday_closures"])
    while day <= end:
        if day.weekday() < 5 and day.isoformat() not in closures:
            sessions.append(day.isoformat())
        day += timedelta(days=1)
    return sorted(set(sessions)), end


def label_calendar(root, calendar, quote_end, *, quote_start=None, allow_legacy=True):
    cutoff_path = root / "label-cutoff.json"
    cutoff = date.fromisoformat(quote_end)
    if cutoff_path.is_file():
        cutoff = min(cutoff, date.fromisoformat(json.loads(cutoff_path.read_bytes())["through"]))
    observed = sorted({day for day in calendar if day <= cutoff.isoformat()})
    if not observed:
        raise ValueError("行情截止日前没有已完成交易日")

    independent = root / TRADING_CALENDAR
    if independent.is_file():
        first = date.fromisoformat(quote_start or observed[0])
        sessions, verified_through = independent_calendar(independent, first, cutoff)
        completed = [day for day in sessions if first.isoformat() <= day <= cutoff.isoformat()]
        if not completed:
            raise ValueError("独立交易日历在行情截止日前没有开市记录")
        sessions, verified_through = extend_calendar(root / "label-calendar.json", sessions, verified_through)
        return completed, sessions, cutoff, verified_through
    if not allow_legacy:
        raise ValueError(f"缺少 {TRADING_CALENDAR}，请先采集独立交易日历")

    sessions = sorted(set(calendar))
    sessions, verified_through = extend_calendar(root / "label-calendar.json", sessions, date.fromisoformat(observed[-1]))
    return observed, sessions, cutoff, verified_through


def write_label_maturity(db, observed, sessions, cutoff, verified_through, horizons, *, full_tracking=False):
    db.execute("""CREATE TABLE label_maturity (
        day TEXT, horizon INTEGER, status TEXT NOT NULL, expected_end_day TEXT,
        sessions_after_latest_quote INTEGER, candidate_rows INTEGER NOT NULL,
        PRIMARY KEY (day, horizon)) WITHOUT ROWID""")
    positions = {day: index for index, day in enumerate(sessions)}
    last = positions[observed[-1]]
    rows = []
    for day, count in db.execute(
        f"SELECT day, count(*) FROM daily_samples WHERE {'1' if full_tracking else 'can_open_position'} GROUP BY day"
    ):
        index = positions[day]
        for horizon in horizons:
            endpoint = index + horizon
            if endpoint <= last:
                continue
            expected = sessions[endpoint] if endpoint < len(sessions) else None
            if expected and expected <= cutoff.isoformat():
                status = "matured_quote_missing"
            elif expected or verified_through >= cutoff:
                status = "pending_maturity"
            else:
                status = "label_calendar_unavailable"
            rows.append((day, horizon, status, expected, endpoint - last, count))
    db.executemany("INSERT INTO label_maturity VALUES (?, ?, ?, ?, ?, ?)", rows)


def missing_window_status(day, horizon):
    return f"""coalesce((SELECT status FROM label_maturity
                        WHERE day={day} AND horizon={horizon}), 'window_end_unavailable')"""

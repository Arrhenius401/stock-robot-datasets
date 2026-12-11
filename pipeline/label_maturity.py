"""根据已完成行情和冻结日历判断收益标签何时可计算。"""

import json
from datetime import date, timedelta


def label_calendar(root, calendar, quote_end):
    cutoff_path = root / "label-cutoff.json"
    cutoff = date.fromisoformat(quote_end)
    if cutoff_path.is_file():
        cutoff = min(cutoff, date.fromisoformat(json.loads(cutoff_path.read_bytes())["through"]))
    observed = sorted({day for day in calendar if day <= cutoff.isoformat()})
    if not observed:
        raise ValueError("行情截止日前没有已完成交易日")

    sessions = sorted(set(calendar))
    last_observed = date.fromisoformat(observed[-1])
    verified_path = root / "label-calendar.json"
    verified_through = last_observed
    if verified_path.is_file():
        evidence = json.loads(verified_path.read_bytes())
        first = date.fromisoformat(evidence["verified_from"])
        end = date.fromisoformat(evidence["verified_through"])
        closures = {date.fromisoformat(day) for day in evidence["weekday_closures"]}
        if first <= last_observed + timedelta(days=1) <= end:
            day = max(first, last_observed + timedelta(days=1))
            while day <= end:
                if day.weekday() < 5 and day not in closures:
                    sessions.append(day.isoformat())
                day += timedelta(days=1)
            verified_through = end
    return observed, sorted(set(sessions)), cutoff, verified_through


def write_label_maturity(db, observed, sessions, cutoff, verified_through, horizons):
    db.execute("""CREATE TABLE label_maturity (
        day TEXT, horizon INTEGER, status TEXT NOT NULL, expected_end_day TEXT,
        sessions_after_latest_quote INTEGER, candidate_rows INTEGER NOT NULL,
        PRIMARY KEY (day, horizon)) WITHOUT ROWID""")
    positions = {day: index for index, day in enumerate(sessions)}
    last = positions[observed[-1]]
    rows = []
    for day, count in db.execute(
        "SELECT day, count(*) FROM daily_samples WHERE can_open_position GROUP BY day"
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

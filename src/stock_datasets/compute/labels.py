"""根据已完成行情和冻结日历判断收益标签何时可计算。"""


def write_label_maturity(
    db, observed, sessions, cutoff, verified_through, horizons, *, full_tracking=False
):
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

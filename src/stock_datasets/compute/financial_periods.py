"""按观察日推进已披露的最新财报期和最近年度。"""


def disclosed_periods(reports, ordered_rows):
    """输入行的首列为升序观察日，披露日次日起可使用该报告。"""
    events = iter(sorted((record[0], period) for period, record in reports.items()))
    event = next(events, None)
    current = annual = None
    for row in ordered_rows:
        while event and event[0] < row[0]:
            period = event[1]
            current = max(current or "", period)
            if period.endswith("12-31"):
                annual = max(annual or "", period)
            event = next(events, None)
        yield row, current, annual

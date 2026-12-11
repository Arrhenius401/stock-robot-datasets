"""记录接口候选库中无法形成财务分或固定窗口价格的原因。"""


def run(context, parameters=()):
    HORIZONS = tuple(context.settings["horizons"])
    ROOT = context.work
    SETTINGS = context.settings
    import json
    import sqlite3
    from bisect import bisect_left, bisect_right
    from collections import Counter
    from contextlib import closing
    from datetime import date, timedelta
    from functools import lru_cache
    from itertools import groupby

    from stock_datasets.compute.financial_evidence import FinancialEvidence
    from stock_datasets.snapshots.layout import DATABASE as DATABASE_NAME
    from stock_datasets.universe.tracking import observation_scope

    DATABASE = ROOT / DATABASE_NAME

    @lru_cache(maxsize=32)
    def bars(market_code):
        path = ROOT / "daily" / f"{market_code}.json"
        if not path.exists():
            return {}
        data = json.loads(path.read_bytes())
        return {row[0]: dict(zip(data["fields"], row)) for row in data["rows"]}

    def price_issue(market_code, day, field, listing):
        if day is None:
            return ("calendar_unavailable", "交易日历快照未覆盖窗口终点")
        bar = bars(market_code).get(day)
        if bar and bar.get("tradestatus") == "0":
            return ("suspended", "BaoStock 日线 tradestatus=0")
        if bar and bar[field] and float(bar[field]) > 0:
            return None
        delisted_on = listing.get(market_code, {}).get("outDate")
        if not bar and delisted_on and day >= delisted_on:
            return ("delisted", f"BaoStock 证券基本资料 outDate={delisted_on}")
        return ("price_unavailable", "BaoStock 日线")

    def collect_price_issues(db):
        listing = {
            row["code"]: row
            for row in json.loads((ROOT / "baostock-listing.json").read_bytes())
        }
        for row in db.execute(f"""
            SELECT * FROM daily_model_eligibility
            WHERE {observation_scope(SETTINGS)} AND (signal_close IS NULL OR next_open IS NULL OR missing_labels)
            ORDER BY code, day
        """):
            code, day = row["code"], row["day"]
            market_code = f"{'sh' if code.startswith('6') else 'sz'}.{code}"
            endpoints = []
            if row["signal_close"] is None:
                endpoints.append(("signal_close", day, "close"))
            if row["next_open"] is None:
                endpoints.append(("next_open", row["next_open_date"], "open"))
            if row["missing_labels"]:
                endpoints.extend(
                    (f"exit_close_{horizon}", row[f"end_{horizon}"], "close")
                    for horizon in HORIZONS
                    if row[f"return_{horizon}"] is None
                )
            for field, requested_day, price_field in endpoints:
                issue = price_issue(market_code, requested_day, price_field, listing)
                if issue is not None:
                    status, evidence = issue
                    yield code, day, field, market_code, status, requested_day, evidence

    def collect_financial_issues(db):
        facts = FinancialEvidence(ROOT, SETTINGS)
        history = json.loads((ROOT / "sw-industry-coverage.json").read_bytes())[
            "history"
        ]
        rows = db.execute("""
            SELECT c.code, c.day, c.annual_period, c.annual_date FROM daily_financial_catalog c
            LEFT JOIN verified_daily_financial f USING(code, day)
            WHERE c.latest_report_period IS NOT NULL AND c.annual_period IS NOT NULL AND f.code IS NULL
            ORDER BY c.code, c.day
        """)
        for code, days in groupby(rows, key=lambda row: row[0]):
            instrument = f"{'sh' if code.startswith('6') else 'sz'}.{code}"
            versions = sorted(history.get(code, []))
            starts = [row[0] for row in versions]
            path = ROOT / "eastmoney-financial-snapshots" / f"{code}.json"
            reports = (
                {
                    (str(r["REPORT_DATE"])[:10], str(r["NOTICE_DATE"])[:10]): r
                    for r in json.loads(path.read_bytes())
                }
                if path.is_file()
                else {}
            )
            for _, day, period, notice in days:
                report = reports.get((period, notice))
                if report is not None:
                    _, _, record = facts.annual_roe(
                        code, period, notice, report, "东方财富财报"
                    )
                    if record:
                        yield (
                            code,
                            day,
                            "annual_roe",
                            instrument,
                            "not_applicable",
                            notice,
                            f"东财 ROEJQ 为空，{period[:4]} 年年报文字版列为不适用。{record['source']}",
                        )
                idx = bisect_right(starts, day) - 1
                if idx >= 0:
                    historic_code, name = versions[idx][2:]
                    industry, _ = facts.industry(code, historic_code, name)
                    label = facts.names.get(historic_code)
                    if label and not industry:
                        yield (
                            code,
                            day,
                            "financial_template",
                            instrument,
                            "unresolved_mapping",
                            None,
                            f"申万历史行业 {historic_code} {label}，现行评分模板映射未确认",
                        )

    @lru_cache(maxsize=8)
    def valid_history_days(market_code, field):
        return sorted(
            day
            for day, row in bars(market_code).items()
            if row.get("tradestatus") == "1"
            and row.get("open")
            and row.get("close")
            and row.get(field)
            and float(row[field]) > 0
        )

    def collect_valuation_issues(db):
        if not (
            SETTINGS.get("negative_valuation_proofs")
            or SETTINGS.get("financial_version_policy") == "interface_disclosed"
        ):
            return
        for row in db.execute(f"""
            SELECT code, day, pe_ttm, pb_mrq, financial, technical, dividend_yield
            FROM daily_model_eligibility
            WHERE {observation_scope(SETTINGS)} AND valuation IS NULL
            ORDER BY code, day
        """):
            code, day = row["code"], row["day"]
            instrument = f"{'sh' if code.startswith('6') else 'sz'}.{code}"
            start = (date.fromisoformat(day) - timedelta(days=365)).isoformat()
            for field, raw_key, name in (
                ("pe_ttm", "peTTM", "PE"),
                ("pb_mrq", "pbMRQ", "PB"),
            ):
                value = row[field]
                if value is None or value == 0:
                    yield (
                        code,
                        day,
                        field,
                        instrument,
                        "snapshot_unavailable",
                        day,
                        f"{name} 快照为空或为零",
                    )
                elif value < 0:
                    yield (
                        code,
                        day,
                        field,
                        instrument,
                        "negative_snapshot_signal_unavailable",
                        day,
                        f"{name} 快照为负，信号依据未齐，核验原披露及其他必需维度",
                    )
                else:
                    dates = valid_history_days(instrument, raw_key)
                    n = bisect_right(dates, day) - bisect_left(dates, start)
                    if n < 120:
                        yield (
                            code,
                            day,
                            field,
                            instrument,
                            "history_shortfall",
                            day,
                            f"近 365 天有效正值 {n} 个，最低需要 120 个",
                        )

    def main():
        if not DATABASE.is_file():
            raise FileNotFoundError(DATABASE)
        with closing(sqlite3.connect(DATABASE)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN IMMEDIATE")
            db.execute("""
                CREATE TABLE IF NOT EXISTS daily_data_exclusions (
                    code TEXT NOT NULL, day TEXT NOT NULL, field TEXT NOT NULL,
                    instrument TEXT NOT NULL, status TEXT NOT NULL,
                    requested_day TEXT, evidence TEXT NOT NULL,
                    PRIMARY KEY (code, day, field, instrument)
                ) WITHOUT ROWID
            """)
            db.execute("DELETE FROM daily_data_exclusions")
            for collect in (
                collect_price_issues,
                collect_financial_issues,
                collect_valuation_issues,
            ):
                db.executemany(
                    "INSERT INTO daily_data_exclusions VALUES(?,?,?,?,?,?,?)",
                    collect(db),
                )
            counts = db.execute("""
                SELECT DISTINCT m.model_status, e.status, e.code, e.day
                FROM daily_data_exclusions e JOIN daily_model_eligibility m USING(code, day)
            """)
            classified = Counter()
            for model_status, status, _, _ in counts:
                classified[model_status, status] += 1
            print(dict(classified), flush=True)

    main()

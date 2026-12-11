"""从原始快照建立时点财务事实和按期限筛选的价格样本。"""


def run(context, parameters=()):
    HORIZONS = tuple(context.settings["horizons"])
    ROOT = context.work
    SETTINGS = context.settings
    import csv
    import json
    import sqlite3
    from bisect import bisect_right
    from contextlib import closing
    from datetime import date

    from stock_datasets.compute.corporate_actions import build_corporate_actions
    from stock_datasets.compute.dividends import dividend_events, trailing_yield
    from stock_datasets.compute.financial_periods import disclosed_periods
    from stock_datasets.compute.price_views import create_price_views
    from stock_datasets.snapshots.layout import (
        DATABASE,
        index_identity,
        membership_file,
    )
    from stock_datasets.universe.membership import audit_frozen_membership

    def load_json(path, default):
        return json.loads(path.read_bytes()) if path.exists() else default

    def date_field(row, field):
        try:
            return date.fromisoformat(str(row.get(field))[:10]).isoformat()
        except ValueError:
            return None

    def build_facts(db):
        industries = load_json(ROOT / "sw-industry-coverage.json", {}).get(
            "history", {}
        )
        proofs = load_json(ROOT / "verified-prelisting-dividends.json", [])
        codes = db.execute("SELECT DISTINCT code FROM daily_samples ORDER BY code")
        for (code,) in codes:
            source = ROOT / "eastmoney-financial-snapshots" / f"{code}.json"
            reports = {}
            raw_reports = {}
            for raw in load_json(source, []):
                period, notice = (
                    date_field(raw, "REPORT_DATE"),
                    date_field(raw, "NOTICE_DATE"),
                )
                if not period:
                    continue
                record = (notice, date_field(raw, "UPDATE_DATE"), raw)
                if period and notice and period < notice:
                    reports[period] = record
                raw_reports[period] = reports.get(period, record)
            db.executemany(
                "INSERT INTO financial_reports VALUES(?,?,?,?,?,?)",
                (
                    (
                        code,
                        period,
                        notice,
                        updated,
                        json.dumps(raw, ensure_ascii=False),
                        "available"
                        if period in reports
                        else "missing_notice"
                        if not notice
                        else "invalid_notice",
                    )
                    for period, (notice, updated, raw) in raw_reports.items()
                ),
            )
            industry = sorted(industries.get(code, []))
            starts = [row[0] for row in industry]
            market = "sh" if code.startswith("6") else "sz"
            quotes = load_json(
                ROOT / "daily" / f"{market}.{code}.json", {"rows": [], "fields": []}
            )
            quote_by_day = {
                r[0]: dict(zip(quotes["fields"], r)) for r in quotes["rows"]
            }
            events = dividend_events(
                ROOT / "dividends-by-issuer" / f"{code}.json",
                [proof for proof in proofs if proof["code"] == code],
            )
            facts = []
            days = db.execute(
                "SELECT day,signal_close FROM daily_samples WHERE code=? ORDER BY day",
                (code,),
            )
            for (day, close), current, annual in disclosed_periods(reports, days):
                index = bisect_right(starts, day) - 1
                sw_code, sw_name = industry[index][2:] if index >= 0 else (None, None)
                dy, dy_status = trailing_yield(events, date.fromisoformat(day), close)
                bar = quote_by_day.get(day, {})
                facts.append(
                    (
                        code,
                        day,
                        current,
                        annual,
                        sw_code,
                        sw_name,
                        "available"
                        if current
                        else "no_disclosed_report"
                        if source.is_file()
                        else "missing_source",
                        dy,
                        dy_status,
                        *(
                            bar.get(key) or None
                            for key in (
                                "open",
                                "high",
                                "low",
                                "close",
                                "volume",
                                "tradestatus",
                            )
                        ),
                    )
                )
                if SETTINGS.get("include_amount"):
                    facts[-1] += (bar.get("amount") or None,)
            marks = ",".join(
                "?" for _ in range(15 + bool(SETTINGS.get("include_amount")))
            )
            db.executemany(f"INSERT INTO observation_facts VALUES({marks})", facts)

    def audit_base(db):
        if index_identity(SETTINGS):
            audit_frozen_membership(db, ROOT, SETTINGS)
        db.execute("CREATE TEMP TABLE membership(code TEXT, start TEXT, stop TEXT)")
        with membership_file(ROOT, SETTINGS).open(encoding="utf-8-sig") as source:
            db.executemany(
                "INSERT INTO membership VALUES(?,?,?)",
                (
                    (row["code"], row["start_date"], row["end_date"])
                    for row in csv.DictReader(source)
                ),
            )
        db.execute("CREATE INDEX membership_dates ON membership(code,start)")
        mismatch = db.execute("""SELECT s.code,s.day FROM daily_samples s
            WHERE s.can_open_position <> EXISTS (SELECT 1 FROM membership m WHERE m.code=s.code
                AND m.start<=s.day AND (m.stop='' OR s.day<m.stop)) LIMIT 1""").fetchone()
        if mismatch:
            raise ValueError(f"历史成分与观察记录不符 {mismatch}")
        mismatch = db.execute("""SELECT s.code,s.day FROM daily_samples s
            LEFT JOIN observation_facts f USING(code,day)
            LEFT JOIN financial_reports r ON r.code=f.code AND r.period=f.latest_period
            LEFT JOIN financial_reports a ON a.code=f.code AND a.period=f.annual_period
            WHERE f.code IS NULL OR (f.latest_period IS NOT NULL AND (r.notice IS NULL OR r.notice>=f.day))
               OR (f.annual_period IS NOT NULL AND (a.notice IS NULL OR a.notice>=f.day
                   OR substr(f.annual_period,6)<>'12-31')) LIMIT 1""").fetchone()
        if mismatch:
            raise ValueError(f"观察日关联的财报不完整或尚未披露 {mismatch}")
        coverage = []
        for (
            horizon,
            status,
            count,
            invalid,
        ) in db.execute("""SELECT horizon,status,count(*),
            sum(status='eligible' AND (stock_return IS NULL OR end_day IS NULL OR end_day<=day
                OR signal_close IS NULL))
            FROM price_candidates GROUP BY horizon,status"""):
            if invalid:
                raise ValueError(
                    f"{horizon} 日可用价格标签有 {invalid} 条时点或行情异常"
                )
            coverage.append({"horizon": horizon, "status": status, "rows": count})
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("基础数据库完整性检查失败")
        return coverage

    def main():
        with closing(sqlite3.connect(ROOT / DATABASE)) as db, db:
            db.executescript(f"""
                DROP VIEW IF EXISTS corporate_action_observations;
                DROP TABLE IF EXISTS corporate_actions;
                DROP TABLE IF EXISTS financial_reports;
                DROP TABLE IF EXISTS observation_facts;
                CREATE TABLE financial_reports(code TEXT,period TEXT,notice TEXT,updated TEXT,
                    payload TEXT NOT NULL,disclosure_status TEXT NOT NULL, PRIMARY KEY(code,period)) WITHOUT ROWID;
                CREATE TABLE observation_facts(code TEXT,day TEXT,latest_period TEXT,annual_period TEXT,
                    sw_code TEXT,sw_name TEXT,financial_status TEXT,dividend_yield REAL,dividend_status TEXT,
                    open REAL,high REAL,low REAL,close REAL,volume REAL,tradestatus TEXT
                    {", amount REAL" if SETTINGS.get("include_amount") else ""},PRIMARY KEY(code,day)) WITHOUT ROWID;
            """)
            build_facts(db)
            build_corporate_actions(db, ROOT / "corporate-actions.json")
            create_price_views(
                db, HORIZONS, full_tracking=SETTINGS.get("tracking_scope") == "full"
            )
            coverage = audit_base(db)
        (ROOT / "base-audit.json").write_text(
            json.dumps(coverage, indent=2), encoding="utf8"
        )

    main()

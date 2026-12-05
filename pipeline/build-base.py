"""从原始快照建立时点财务事实和按期限筛选的价格样本。"""

import csv
import json
import sqlite3
from bisect import bisect_right
from contextlib import closing
from datetime import date

from corporate_actions import build_corporate_actions
from dividend_facts import dividend_events, trailing_yield
from financial_periods import disclosed_periods
from membership import audit_frozen_membership
from settings import HOLDOUT_START, HORIZONS, ROOT, SETTINGS


def load_json(path, default):
    return json.loads(path.read_bytes()) if path.exists() else default


def date_field(row, field):
    try:
        return date.fromisoformat(str(row.get(field))[:10]).isoformat()
    except ValueError:
        return None


def build_facts(db):
    industries = load_json(ROOT / "sw-industry-coverage.json", {}).get("history", {})
    proofs = load_json(ROOT / "verified-prelisting-dividends.json", [])
    codes = db.execute("SELECT DISTINCT code FROM daily_samples ORDER BY code")
    for (code,) in codes:
        source = ROOT / "eastmoney-financial-snapshots" / f"{code}.json"
        reports = {}
        raw_reports = {}
        for raw in load_json(source, []):
            period, notice = date_field(raw, "REPORT_DATE"), date_field(raw, "NOTICE_DATE")
            if not period:
                continue
            record = (notice, date_field(raw, "UPDATE_DATE"), raw)
            if period and notice and period < notice:
                reports[period] = record
            raw_reports[period] = reports.get(period, record)
        db.executemany("INSERT INTO financial_reports VALUES(?,?,?,?,?,?)", (
            (code, period, notice, updated, json.dumps(raw, ensure_ascii=False),
             "available" if period in reports else "missing_notice" if not notice else "invalid_notice")
            for period, (notice, updated, raw) in raw_reports.items()
        ))
        industry = sorted(industries.get(code, []))
        starts = [row[0] for row in industry]
        market = "sh" if code.startswith("6") else "sz"
        quotes = load_json(ROOT / "daily" / f"{market}.{code}.json", {"rows": [], "fields": []})
        quote_by_day = {r[0]: dict(zip(quotes["fields"], r)) for r in quotes["rows"]}
        events = dividend_events(ROOT / "dividends-by-issuer" / f"{code}.json",
                                 [proof for proof in proofs if proof["code"] == code])
        facts = []
        days = db.execute("SELECT day,signal_close FROM daily_samples WHERE code=? ORDER BY day", (code,))
        for (day, close), current, annual in disclosed_periods(reports, days):
            index = bisect_right(starts, day) - 1
            sw_code, sw_name = industry[index][2:] if index >= 0 else (None, None)
            dy, dy_status = trailing_yield(events, date.fromisoformat(day), close)
            bar = quote_by_day.get(day, {})
            facts.append((code, day, current, annual, sw_code, sw_name,
                          "available" if current else "no_disclosed_report" if source.is_file() else "missing_source",
                          dy, dy_status, *(bar.get(key) or None for key in ("open","high","low","close","volume","tradestatus"))))
        db.executemany("INSERT INTO observation_facts VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", facts)


def audit_base(db):
    if SETTINGS.get("index_membership"):
        audit_frozen_membership(db, ROOT, SETTINGS)
    db.execute("CREATE TEMP TABLE membership(code TEXT, start TEXT, stop TEXT)")
    with (ROOT / "csi300_membership_intervals.csv").open(encoding="utf-8-sig") as source:
        db.executemany("INSERT INTO membership VALUES(?,?,?)",
                       ((row["code"], row["start_date"], row["end_date"]) for row in csv.DictReader(source)))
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
    for horizon, status, count, invalid in db.execute("""SELECT horizon,status,count(*),
        sum(status='eligible' AND (stock_return IS NULL OR end_day IS NULL OR end_day<=day
            OR signal_close IS NULL OR (split='development' AND end_day>=?)))
        FROM price_candidates GROUP BY horizon,status""", (HOLDOUT_START,)):
        if invalid:
            raise ValueError(f"{horizon} 日可用价格标签有 {invalid} 条时点或行情异常")
        coverage.append(dict(horizon=horizon,status=status,rows=count))
    if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
        raise ValueError("基础数据库完整性检查失败")
    return coverage


def main():
    with closing(sqlite3.connect(ROOT / "hs300-daily-interface-candidates.sqlite")) as db, db:
        db.executescript("""
            CREATE TABLE financial_reports(code TEXT,period TEXT,notice TEXT,updated TEXT,
                payload TEXT NOT NULL,disclosure_status TEXT NOT NULL, PRIMARY KEY(code,period)) WITHOUT ROWID;
            CREATE TABLE observation_facts(code TEXT,day TEXT,latest_period TEXT,annual_period TEXT,
                sw_code TEXT,sw_name TEXT,financial_status TEXT,dividend_yield REAL,dividend_status TEXT,
                open REAL,high REAL,low REAL,close REAL,volume REAL,tradestatus TEXT,PRIMARY KEY(code,day)) WITHOUT ROWID;
        """)
        build_facts(db)
        build_corporate_actions(db, ROOT / "corporate-actions.json")
        queries = []
        for h in HORIZONS:
            queries.append(f"""SELECT code,day,split,{h} AS horizon,end_{h} AS end_day,
                return_{h} AS stock_return,signal_close,pe_ttm,pb_mrq,
                CASE WHEN signal_close IS NULL THEN 'signal_close_unavailable'
                     WHEN next_open IS NULL THEN 'next_open_unavailable'
                     WHEN return_{h} IS NULL THEN 'window_close_unavailable'
                     WHEN split='development' AND end_{h}>='{HOLDOUT_START}' THEN 'overlaps_holdout'
                     ELSE 'eligible' END AS status FROM daily_samples WHERE can_open_position""")
        db.execute("CREATE VIEW price_candidates AS " + " UNION ALL ".join(queries))
        db.execute("CREATE VIEW price_samples AS SELECT * FROM price_candidates WHERE status='eligible'")
        coverage = audit_base(db)
    (ROOT / "base-audit.json").write_text(json.dumps(coverage, indent=2), encoding="utf8")


if __name__ == "__main__":
    main()

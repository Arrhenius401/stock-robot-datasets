"""记录接口候选库中无法形成财务分或固定窗口价格的原因。"""

import json
import sqlite3
from bisect import bisect_left, bisect_right
from collections import Counter
from contextlib import closing
from datetime import date, timedelta
from functools import lru_cache
from pathlib import Path

from settings import HORIZONS, ROOT, SETTINGS
DATABASE = ROOT / "hs300-daily-interface-candidates.sqlite"
ANNUAL_REPORT = "https://money.finance.sina.com.cn/corp/view/vCB_AllBulletinDetail.php?id=4398407&stockid=600074"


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
    for row in db.execute("""
        SELECT * FROM daily_model_eligibility
        WHERE model_status IN ('missing_label', 'signal_close_unavailable')
        ORDER BY code, day
    """):
        code, day = row["code"], row["day"]
        market_code = f"{'sh' if code.startswith('6') else 'sz'}.{code}"
        endpoints = []
        if row["signal_close"] is None:
            endpoints.append(("signal_close", day, "close"))
        if row["missing_labels"]:
            if row["next_open"] is None:
                endpoints.append(("next_open", row["next_open_date"], "open"))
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
    report_path = ROOT / "eastmoney-financial-snapshots" / "600074.json"
    reports = json.loads(report_path.read_bytes()) if report_path.is_file() else []
    report = next(
        (row for row in reports if str(row["REPORT_DATE"])[:10] == "2017-12-31"), None
    )
    if report is not None and report["ROEJQ"] is None:
        notice = report["NOTICE_DATE"][:10]
        for code, day in db.execute("""
            SELECT c.code, c.day FROM daily_financial_catalog c
            LEFT JOIN verified_daily_financial f USING(code, day)
            WHERE c.code='600074' AND c.annual_period='2017-12-31'
              AND c.annual_date=? AND f.code IS NULL
        """, (notice,)):
            yield (
                code, day, "annual_roe", f"sh.{code}", "not_applicable", notice,
                f"东财 ROEJQ 为空，2017 年年报文字版列为不适用。{ANNUAL_REPORT}",
            )

    history = json.loads((ROOT / "sw-industry-coverage.json").read_bytes())["history"]
    versions = sorted(history.get("000629", []))
    start_days = [row[0] for row in versions]
    for code, day in db.execute("""
        SELECT c.code, c.day FROM daily_financial_catalog c
        LEFT JOIN verified_daily_financial f USING(code, day)
        WHERE c.code='000629' AND c.latest_report_period IS NOT NULL
          AND c.annual_period IS NOT NULL AND f.code IS NULL
    """):
        idx = bisect_right(start_days, day) - 1
        if idx >= 0 and versions[idx][2:] == ["210301", None]:
            yield (
                code, day, "financial_template", f"sz.{code}", "unresolved_mapping",
                None, "申万历史行业 210301 其他采掘，现行评分模板映射未确认",
            )



@lru_cache(maxsize=8)
def valid_history_days(market_code, field):
    return sorted(
        day for day, row in bars(market_code).items()
        if row.get("tradestatus") == "1" and row.get("open") and row.get("close")
        and row.get(field) and float(row[field]) > 0
    )


def collect_valuation_issues(db):
    if not (SETTINGS.get("negative_valuation_proofs")
            or SETTINGS.get("financial_version_policy") == "interface_disclosed"):
        return
    for row in db.execute("""
        SELECT code, day, pe_ttm, pb_mrq, financial, technical, dividend_yield
        FROM daily_model_eligibility
        WHERE model_status='missing_score'
        ORDER BY code, day
    """):
        code, day = row["code"], row["day"]
        instrument = f"{'sh' if code.startswith('6') else 'sz'}.{code}"
        start = (date.fromisoformat(day) - timedelta(days=365)).isoformat()
        for field, raw_key, name in (("pe_ttm", "peTTM", "PE"), ("pb_mrq", "pbMRQ", "PB")):
            value = row[field]
            if value is None or value == 0:
                yield code, day, field, instrument, "snapshot_unavailable", day, f"{name} 快照为空或为零"
            elif value < 0:
                yield (
                    code, day, field, instrument, "negative_snapshot_signal_unavailable", day,
                    f"{name} 快照为负，信号依据未齐，核验原披露及其他必需维度",
                )
            else:
                dates = valid_history_days(instrument, raw_key)
                n = bisect_right(dates, day) - bisect_left(dates, start)
                if n < 120:
                    yield (
                        code, day, field, instrument, "history_shortfall", day,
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
        for collect in (collect_price_issues, collect_financial_issues, collect_valuation_issues):
            db.executemany("INSERT INTO daily_data_exclusions VALUES(?,?,?,?,?,?,?)", collect(db))
        counts = db.execute("""
            SELECT DISTINCT m.model_status, e.status, e.code, e.day
            FROM daily_data_exclusions e JOIN daily_model_eligibility m USING(code, day)
        """)
        classified = Counter()
        for model_status, status, _, _ in counts:
            classified[model_status, status] += 1
        print(dict(classified), flush=True)


if __name__ == "__main__":
    main()

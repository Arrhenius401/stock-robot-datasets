"""以东财结构化数据构建逐日财务快照，保留披露日和字段更新时间。"""
import hashlib
import json
import sqlite3
from bisect import bisect_right
from collections import Counter
from datetime import date
from pathlib import Path

from analysis.config_loader import ConfigLoader
from analysis.financial import FinancialAnalyzer
from analysis.stock_model import load_stock_scoring_config, stock_model_identity
from data.a_financial_sources import _model, _number
from data.schemas import AnalysisContext, DimensionSufficiency, SufficiencyLevel
from report.signal import SignalConfig

from settings import ROOT as root
target = root / "hs300-daily-interface-candidates.sqlite"
source = "东方财富财报"
loader = ConfigLoader()
analyzer = FinancialAnalyzer()
from settings import SETTINGS, THRESHOLDS

thresholds = THRESHOLDS
# 申万 2021 版修订说明第 17 页。旧代码用于当前计分模板匹配。
# https://wxweb.swsresearch.com/swsreport/2021_08/328340.pdf#page=17
legacy_industry_for_template = {
    "210101": "石油石化",
    "210201": "煤炭",
    "210202": "煤炭",
    "210401": "石油石化",
}



def iso(raw):
    try:
        return date.fromisoformat(str(raw)[:10]).isoformat()
    except ValueError:
        return ""


def financial_row(code, period, row):
    return _model(
        code, date.fromisoformat(period), source,
        revenue=_number(row.get("TOTALOPERATEREVE")), net_profit=_number(row.get("PARENTNETPROFIT")),
        deducted=_number(row.get("KCFJCXSYJLR")), assets=_number(row.get("TOTAL_ASSETS_PK")),
        equity=_number(row.get("TOTAL_EQUITY_PK")), ocf=_number(row.get("NETCASH_OPERATE_PK")),
        ocfps=_number(row.get("MGJYXJJE")), eps=_number(row.get("EPSJB")),
        roe=_number(row.get("ROEJQ")), gross=_number(row.get("XSMLL")),
    ).model_copy(update={"financial_source": source}).model_dump(mode="json")


def build():
    history = json.loads((root / "sw-industry-coverage.json").read_bytes())["history"]
    mapping_file = SETTINGS.get("historical_scoring_template")
    mapping = json.loads((root / mapping_file).read_bytes()) if mapping_file else {}

    roe_exceptions = SETTINGS.get("annual_roe_not_applicable", {})
    supplements_file = root / "eastmoney-announced-annual-roe.json"
    roe_supplements = json.loads(supplements_file.read_bytes()) if supplements_file.exists() else {}
    stats = Counter()
    with sqlite3.connect(target) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS interface_financial_snapshots (
              id TEXT PRIMARY KEY, payload TEXT NOT NULL
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS interface_financial_days (
              code TEXT,day TEXT,snapshot_id TEXT NOT NULL, PRIMARY KEY(code,day)
            ) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS interface_days_by_snapshot ON interface_financial_days(snapshot_id);
            CREATE TABLE IF NOT EXISTS verified_daily_financial (
              code TEXT, day TEXT, score REAL NOT NULL, period TEXT NOT NULL,
              disclosure_day TEXT NOT NULL, source TEXT NOT NULL, model_fingerprint TEXT NOT NULL,
              PRIMARY KEY(code,day), CHECK(disclosure_day < day)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS daily_financial_catalog (
              code TEXT, day TEXT, latest_report_period TEXT, latest_report_date TEXT,
              annual_period TEXT, annual_date TEXT, PRIMARY KEY(code,day)
            ) WITHOUT ROWID;
            BEGIN IMMEDIATE;
            DELETE FROM interface_financial_days;
            DELETE FROM interface_financial_snapshots;
            DELETE FROM verified_daily_financial;
            DELETE FROM daily_financial_catalog;
        """)
        for (code,) in db.execute("SELECT DISTINCT code FROM daily_samples WHERE can_open_position"):
            file = root / "eastmoney-financial-snapshots" / f"{code}.json"
            days = db.execute("SELECT day FROM daily_samples WHERE code=? AND can_open_position ORDER BY day", (code,)).fetchall()
            if not file.exists():
                stats["missing_issuer"] += len(days)
                continue
            reports = {}
            for row in json.loads(file.read_bytes()):
                period, notice, update = (iso(row.get(k)) for k in ("REPORT_DATE", "NOTICE_DATE", "UPDATE_DATE"))
                if period and notice and period < notice:
                    reports[period] = (notice, update, row)
            periods = sorted(reports, reverse=True)
            annual_periods = [p for p in periods if p.endswith("12-31")]
            versions = sorted(history.get(code, []))
            version_dates = [r[0] for r in versions]
            catalog_rows = []
            scores = []
            linked = []
            snapshots = {}
            for (day,) in days:
                period = next((p for p in periods if reports[p][0] < day), None)
                annual = next((p for p in annual_periods if reports[p][0] < day), None)
                catalog_rows.append((code, day, period, reports[period][0] if period else None,
                                     annual, reports[annual][0] if annual else None))
                index = bisect_right(version_dates, day) - 1
                industry_code, industry = versions[index][2:] if index >= 0 else (None, None)
                if industry is None:
                    industry = legacy_industry_for_template.get(industry_code) if industry_code is not None else None
                    if code == mapping.get("code") and industry_code == mapping.get("historic_industry_code"):
                        industry = mapping["scoring_template"]
                if not period or not annual or not industry:
                    stats["missing_period_or_industry"] += 1
                    continue
                prior = f"{int(period[:4])-1}{period[4:]}"
                relevant = [period, prior] if prior in reports else [period]
                required = set(relevant) | {annual}
                # 按接口披露日回放，更新时间保留在快照供审计。
                if any(reports[p][0] >= day for p in required):
                    stats["report_not_disclosed"] += 1
                    continue
                if any(reports[p][2].get("CURRENCY") != "CNY" for p in required):
                    stats["unsupported_currency"] += 1
                    continue
                key = (period, annual, tuple(relevant), industry)
                if key not in snapshots:
                    dates = {p: dict(notice=reports[p][0], update=reports[p][1]) for p in sorted(required)}
                    available = max(reports[p][0] for p in required)
                    roe = _number(reports[annual][2].get("ROEJQ"))
                    roe_source = source
                    supplement = roe_supplements.get(code, {}).get(annual)
                    if roe is None and supplement and supplement["notice"] == reports[annual][0]:
                        roe = supplement["roe_percent"]
                        roe_source = supplement["source"]
                    evidence = dict(symbol=code, industry=industry, source=source, available_from=available,
                                    latest_period=period, dates=dates,
                                    financial_data=[financial_row(code, p, reports[p][2]) for p in relevant],
                                    annual_roe=dict(value=roe / 100 if roe is not None else None,
                                                    period_start=f"{annual[:4]}-01-01", period_end=annual,
                                                    source=roe_source, basis="接口披露的完整年度加权 ROE"))
                    exception = roe_exceptions.get(code, {}).get(annual)
                    if roe is None and exception and exception["notice"] == reports[annual][0]:
                        evidence["annual_roe"].update(status="not_applicable", source=exception["source"],
                                                      basis="年报明确披露年度加权 ROE 不适用")
                    if index >= 0 and versions[index][3] is None:
                        evidence["historical_industry_code"] = industry_code
                        if code == mapping.get("code") and industry_code == mapping.get("historic_industry_code"):
                            evidence["industry_template_mapping"] = mapping
                    ctx = AnalysisContext(symbol=code, name=code, sw_industry=industry,
                                          financial_data=evidence["financial_data"],
                                          financial_scoring_facts={"annual_roe": evidence["annual_roe"]})
                    ctx.sufficiency.financial = DimensionSufficiency(level=SufficiencyLevel.PARTIAL)
                    result = analyzer.analyze(ctx, load_stock_scoring_config(ctx, loader))
                    basis = result.metrics["scoring_basis"]
                    if result.score is None or not 0 < basis["available_max"] == basis["eligible_max"]:
                        snapshots[key] = None
                    else:
                        identity = stock_model_identity(ctx, thresholds)
                        if identity is None:
                            raise ValueError(f"无法确定评分模型 {code} {day}")
                        fingerprint = identity["fingerprint"]
                        serialized = json.dumps(evidence, ensure_ascii=False, allow_nan=False)
                        snapshot_id = hashlib.sha256(serialized.encode("utf8")).hexdigest()
                        db.execute("INSERT INTO interface_financial_snapshots VALUES(?,?)", (snapshot_id, serialized))
                        snapshots[key] = (snapshot_id, available, result.score, fingerprint)
                snapshot = snapshots[key]
                if snapshot is None:
                    stats["missing_scoring_fields"] += 1
                    continue
                snapshot_id, available, score, fingerprint = snapshot
                scores.append((code, day, score, period, available, source, fingerprint))
                linked.append((code, day, snapshot_id))
                stats["complete_financial"] += 1
            db.executemany("INSERT INTO daily_financial_catalog VALUES(?,?,?,?,?,?)", catalog_rows)
            db.executemany("INSERT INTO verified_daily_financial VALUES(?,?,?,?,?,?,?)", scores)
            db.executemany("INSERT INTO interface_financial_days VALUES(?,?,?)", linked)
        assert sum(stats.values()) == db.execute("SELECT count(*) FROM daily_samples WHERE can_open_position").fetchone()[0]
    (root / "interface-financial-coverage.json").write_text(json.dumps(stats,indent=2), encoding="utf8")
    print(stats, flush=True)


if __name__ == "__main__":
    build()

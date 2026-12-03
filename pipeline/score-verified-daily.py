import bisect,csv,hashlib,json,sqlite3,sys
import os
from collections import defaultdict,Counter
from datetime import date,datetime,timedelta
from pathlib import Path
from functools import lru_cache
from verified_financial_registry import read_verified_financial
from zoneinfo import ZoneInfo
from analysis.config_loader import ConfigLoader
from analysis.stock_model import load_stock_scoring_config,stock_model_identity
from analysis.financial import FinancialAnalyzer
from analysis.technical import TechnicalAnalyzer
from analysis.valuation import ValuationAnalyzer
from analysis.valuation_rules import a_share_scoring_yield
from data.dividend_yield import A_TTM_BASIS, a_share_dividend_yield_from_records
from data.enrichers.valuation_enricher import ValuationEnricher
from data.schemas import AnalysisContext,PriceData,ValuationData,FinancialData,DimensionSufficiency
from report.scoring import assess_report_signal
from report.signal import SignalConfig

from settings import ROOT as root
def read(path):
 return json.loads(path.read_text(encoding="utf8"))
def bars(code):
 j=read(root/"daily"/(code+".json"))
 return {r[0]:dict(zip(j["fields"],r)) for r in j["rows"]}
@lru_cache(maxsize=8)
def scored_price_history(code, market_code):
    quote = bars(market_code)
    dates = []
    price_data = []
    for day, row in sorted(quote.items()):
        if not traded(row):
            continue
        dates.append(day)
        price_data.append(PriceData(symbol=code, trade_date=day, open=row["open"], high=row["high"],
                                   low=row["low"], close=row["close"], volume=int(float(row["volume"]))))
    return quote, dates, price_data

def number(v):
 return float(v) if v not in ("",None) else None
def traded(b):
 return b and b.get("tradestatus","1")=="1" and number(b["open"]) and number(b["close"])
def write(path,data):
 path.write_text(json.dumps(data,ensure_ascii=False,allow_nan=False),encoding="utf8")

dividend_records = {
    file.stem: read(file) for file in (root / "dividends-by-issuer").glob("*.json")
}

# 上市前已实施的现金分配不属于上市后的 A 股除息事件。保留东财原始记录。
prelisting_evidence = root / "verified-prelisting-dividends.json"
for proof in read(prelisting_evidence) if prelisting_evidence.exists() else []:
    code = proof["code"]
    records = dividend_records[code]
    matches = [
        row for row in records
        if str(row.get("报告期", ""))[:10] == proof["period"]
        and str(row.get("最新公告日期", ""))[:10] == proof["announced"]
        and row.get("现金分红-现金分红比例") == proof["cash_per_ten_shares"]
        and row.get("现金分红-现金分红比例描述") == proof["description"]
        and not row.get("除权除息日")
    ]
    if len(matches) != 1 or proof["announced"] >= proof["listed"]:
        raise ValueError(f"上市前分红记录与证据不一致 {code}")
    records.remove(matches[0])

from settings import MODEL_SRC, THRESHOLDS

settings=SignalConfig(thresholds=THRESHOLDS)
loader=ConfigLoader()
modules=(FinancialAnalyzer(),TechnicalAnalyzer(),ValuationAnalyzer())
models={}
# 缓存也区分当前评分实现，避免公式变化后复用旧分。
source_root = MODEL_SRC
implementation = hashlib.sha256(Path(__file__).read_bytes() + sys.version.encode())
for folder in ("analysis", "data", "report", "utils"):
    for path in sorted((source_root / folder).rglob("*")):
        if path.is_file() and path.suffix in (".py", ".yaml"):
            implementation.update(path.relative_to(source_root).as_posix().encode())
            implementation.update(hashlib.sha256(path.read_bytes()).digest())
implementation_sha = implementation.hexdigest()

@lru_cache(maxsize=553)
def price_source_sha(market_code):
    return hashlib.sha256((root / "daily" / (market_code + ".json")).read_bytes()).hexdigest()

zone=ZoneInfo("Asia/Shanghai")
interface_mode = os.environ.get("STOCK_ROBOT_INTERFACE_DATASET") == "1"
selected_codes = set(filter(None, os.environ.get("STOCK_ROBOT_RESCORE_CODES", "").split(",")))
database = "hs300-daily-interface-candidates.sqlite" if interface_mode else "hs300-daily-candidates.sqlite"
score_db = os.environ.get("DATASET_SCORE_DB")
with sqlite3.connect(score_db or root/database) as db:
 codes = {
    code: f"{'sh' if code.startswith('6') else 'sz'}.{code}"
    for (code,) in db.execute("SELECT DISTINCT code FROM daily_samples WHERE can_open_position")
 }
 db.execute("""CREATE TABLE IF NOT EXISTS verified_daily_scores (
 code TEXT, day TEXT, financial REAL, technical REAL, valuation REAL, final REAL, signal TEXT,
 fingerprint TEXT NOT NULL, reason TEXT, PRIMARY KEY(code,day)) WITHOUT ROWID""")
 db.execute("""CREATE TABLE IF NOT EXISTS verified_daily_dividend_yields (
 code TEXT, day TEXT, dividend_yield REAL, PRIMARY KEY(code,day)) WITHOUT ROWID""")
 db.execute("""CREATE TABLE IF NOT EXISTS verified_daily_score_inputs (
 code TEXT, day TEXT, input_sha TEXT NOT NULL, PRIMARY KEY(code,day)) WITHOUT ROWID""")
 db.execute("BEGIN IMMEDIATE")
 for table in ("verified_daily_scores", "verified_daily_dividend_yields", "verified_daily_score_inputs"):
    db.execute(f"""DELETE FROM {table} AS output WHERE NOT EXISTS (
        SELECT 1 FROM verified_daily_financial f WHERE f.code = output.code AND f.day = output.day
    )""")
 cached = calculated = 0
 if interface_mode:
    evidence = [(key, json.loads(payload)) for key, payload in db.execute(
        "SELECT id,payload FROM interface_financial_snapshots ORDER BY json_extract(payload,'$.symbol'), id")]
    match = "EXISTS (SELECT 1 FROM interface_financial_days m WHERE m.code=f.code AND m.day=f.day AND m.snapshot_id=?)"
 else:
    evidence = [(item["available_from"], item) for item in read_verified_financial(root)]
    match = "f.disclosure_day=?"
 for key,item in evidence:
    code,industry = item["symbol"],item["industry"]
    if selected_codes and code not in selected_codes:
        continue
    days = db.execute(f"""SELECT f.day, f.model_fingerprint, i.input_sha, s.code IS NOT NULL AND y.code IS NOT NULL
        FROM verified_daily_financial f
        LEFT JOIN verified_daily_score_inputs i USING (code,day)
        LEFT JOIN verified_daily_scores s USING (code,day)
        LEFT JOIN verified_daily_dividend_yields y USING (code,day)
        WHERE f.code=? AND {match} ORDER BY f.day""", (code,key)).fetchall()
    if not days:
        continue
    model_context = AnalysisContext(symbol=code, name=code, sw_industry=industry)
    load_stock_scoring_config(model_context, loader)
    model = stock_model_identity(model_context, settings.thresholds)
    group_input = json.dumps([implementation_sha, model["fingerprint"], item, price_source_sha(codes[code]),
                              dividend_records.get(code)], sort_keys=True, ensure_ascii=False)
    input_sha = hashlib.sha256(group_input.encode("utf8")).hexdigest()
    for day, expected, old_sha, has_outputs in days:
        assert model["fingerprint"] == expected
        models[expected] = model
        if old_sha == input_sha and has_outputs:
            cached += 1
            continue
        prices, trade_days, price_rows = scored_price_history(code, codes[code])
        cutoff=date.fromisoformat(day)
        begin=cutoff-timedelta(days=365)
        left=bisect.bisect_left(trade_days,begin.isoformat())
        right=bisect.bisect_right(trade_days,day)
        history=price_rows[left:right]
        selected={d:prices[d] for d in trade_days[left:right]}
        current=selected.get(day,{})
        close = number(current.get("close"))
        records = dividend_records.get(code)
        dy = (
            a_share_dividend_yield_from_records(records, as_of=cutoff, close=close).value
            if records is not None and close is not None and close > 0 else None
        )
        val=ValuationData(symbol=code,date=cutoff,pe_ttm=number(current.get("peTTM")),pb=number(current.get("pbMRQ")),
           pe_as_of=cutoff,pb_as_of=cutoff,history_source="BaoStock 日频估值",
           pe_history={k:b["peTTM"] for k,b in selected.items() if number(b.get("peTTM"))},
           pb_history={k:b["pbMRQ"] for k,b in selected.items() if number(b.get("pbMRQ"))},
           dividend_yield=dy,dividend_yield_as_of=cutoff if dy is not None else None,
           dividend_yield_basis=A_TTM_BASIS,dividend_yield_source="东财分红送配／BaoStock 不复权日线")
        ctx=AnalysisContext(symbol=code,name=code,sw_industry=industry,collected_at=datetime.combine(cutoff,datetime.min.time(),tzinfo=zone),
                            price_data=history,valuation_data=val,financial_data=item["financial_data"],
                            financial_scoring_facts={"annual_roe":item["annual_roe"]})
        ctx.sufficiency.financial=DimensionSufficiency(level="partial")
        ctx.sufficiency.price=DimensionSufficiency(level="sufficient" if len(history)>=60 and current else "partial",sample_count=len(history))
        ValuationEnricher._enrich_measured(ctx,"a-shares")
        db.execute("INSERT OR REPLACE INTO verified_daily_dividend_yields VALUES(?,?,?)",
                   (code,day,a_share_scoring_yield(ctx)))
        config=load_stock_scoring_config(ctx,loader)
        results=[m.analyze(ctx,config) for m in modules]
        summary,quality,signal=assess_report_signal(ctx,results,settings)
        model=quality["quant_model"]
        assert model["fingerprint"]==expected
        assert item["available_from"]<day and all(str(r.fiscal_quarter)<day for r in ctx.financial_data)
        models[expected]=model
        db.execute("INSERT OR REPLACE INTO verified_daily_scores VALUES(?,?,?,?,?,?,?,?,?)",
          (code,day,*(r.score for r in results),summary.final_score,signal["level"] if signal else None,expected,quality.get("signal_unavailable_reason")))
        db.execute("INSERT OR REPLACE INTO verified_daily_score_inputs VALUES(?,?,?)", (code, day, input_sha))
        calculated += 1
 print(f"实际复算 {calculated}，复用 {cached}", flush=True)
 assert db.execute("SELECT COUNT(*) FROM verified_daily_scores").fetchone()==db.execute("SELECT COUNT(*) FROM verified_daily_financial").fetchone()
 print(db.execute("SELECT count(*),sum(financial IS NOT NULL AND technical IS NOT NULL AND valuation IS NOT NULL),sum(signal IS NOT NULL) FROM verified_daily_scores").fetchone())
 assert db.execute("PRAGMA quick_check").fetchone()==("ok",)
model_file = (
    Path(score_db).with_suffix(".json") if score_db
    else root / ("interface-daily-models.json" if interface_mode else "verified-daily-models.json")
)
if selected_codes and model_file.exists():
    models = {**read(model_file), **models}
write(model_file, models)

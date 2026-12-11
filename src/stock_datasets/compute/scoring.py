"""基于显式冻结输入创建独立评分会话。"""


def create_scorer(context):
    root = context.work
    MODEL_SRC = context.model_src
    SETTINGS = context.settings
    scoring_thresholds = context.thresholds
    import bisect
    import hashlib
    import json
    import sqlite3
    import sys
    from datetime import date, datetime, timedelta
    from functools import lru_cache
    from importlib import metadata
    from inspect import signature
    from pathlib import Path
    from zoneinfo import ZoneInfo

    from analysis.config_loader import ConfigLoader
    from analysis.financial import FinancialAnalyzer
    from analysis.stock_model import load_stock_scoring_config, stock_model_identity
    from analysis.technical import TechnicalAnalyzer
    from analysis.valuation import ValuationAnalyzer
    from analysis.valuation_rules import a_share_scoring_yield
    from data.dividend_yield import A_TTM_BASIS, a_share_dividend_yield_from_records
    from data.enrichers.valuation_enricher import ValuationEnricher
    from data.schemas import (
        AnalysisContext,
        DimensionSufficiency,
        PriceData,
        SufficiencyLevel,
        ValuationData,
    )
    from report.scoring import assess_report_signal
    from report.signal import SignalConfig

    from stock_datasets.compute.financial_registry import read_verified_financial
    from stock_datasets.compute.score_tables import create_score_tables

    report_options = (
        {"include_model_identity": False}
        if "include_model_identity" in signature(assess_report_signal).parameters
        else {}
    )

    from stock_datasets.snapshots.layout import DATABASE, artifact

    def read(path):
        return json.loads(path.read_text(encoding="utf8"))

    def bars(code):
        path = root / "daily" / (code + ".json")
        if not path.is_file():
            return {}
        j = read(path)
        return {r[0]: dict(zip(j["fields"], r)) for r in j["rows"]}

    class ValuationSeries:
        """每股每个指标只解析一次，保留负值，按交易日区间提取非零历史。"""

        def __init__(self, dates, quote, field):
            self.entries = []
            self.offsets = [0]
            self.positives = [0]
            for day in dates:
                value = number(quote[day].get(field))
                if value:
                    self.entries.append((date.fromisoformat(day), value))
                self.offsets.append(len(self.entries))
                self.positives.append(
                    self.positives[-1] + int(value is not None and value > 0)
                )

        def history(self, left, right):
            return dict(self.entries[self.offsets[left] : self.offsets[right]])

        def positive_count(self, left, right):
            return self.positives[right] - self.positives[left]

    @lru_cache(maxsize=8)
    def scored_price_history(code, market_code):
        quote = bars(market_code)
        dates = []
        price_data = []
        for day, row in sorted(quote.items()):
            if not traded(row):
                continue
            dates.append(day)
            price_data.append(
                PriceData(
                    symbol=code,
                    trade_date=day,
                    open=row["open"],
                    high=row["high"],
                    low=row["low"],
                    close=row["close"],
                    volume=int(float(row["volume"])),
                )
            )
        row_hashes = b"".join(
            hashlib.sha256(
                json.dumps(quote[day], sort_keys=True).encode("utf8")
            ).digest()
            for day in dates
        )
        return (
            quote,
            dates,
            price_data,
            row_hashes,
            ValuationSeries(dates, quote, "peTTM"),
            ValuationSeries(dates, quote, "pbMRQ"),
        )

    def number(v):
        return float(v) if v not in ("", None) else None

    def traded(b):
        return (
            b
            and b.get("tradestatus", "1") == "1"
            and number(b["open"])
            and number(b["close"])
        )

    def write(path, data):
        path.write_text(
            json.dumps(data, ensure_ascii=False, allow_nan=False), encoding="utf8"
        )

    dividend_records = {
        file.stem: read(file) for file in (root / "dividends-by-issuer").glob("*.json")
    }

    prelisting_evidence = root / "verified-prelisting-dividends.json"

    for proof in read(prelisting_evidence) if prelisting_evidence.exists() else []:
        code = proof["code"]
        # 证据文件可供不同股票池共用，只校验当前快照收录的分红源文件。
        records = dividend_records.get(code)
        if records is None:
            continue
        matches = [
            row
            for row in records
            if str(row.get("报告期", ""))[:10] == proof["period"]
            and str(row.get("最新公告日期", ""))[:10] == proof["announced"]
            and row.get("现金分红-现金分红比例") == proof["cash_per_ten_shares"]
            and row.get("现金分红-现金分红比例描述") == proof["description"]
            and not row.get("除权除息日")
        ]
        if len(matches) != 1 or proof["announced"] >= proof["listed"]:
            raise ValueError(f"上市前分红记录与证据不一致 {code}")
        records.remove(matches[0])

    use_interface_values = (
        SETTINGS.get("financial_version_policy") == "interface_disclosed"
    )

    use_short_history = bool(SETTINGS.get("listing_history_scoring"))

    listing_dates = (
        {
            row["code"]: row.get("ipoDate") or None
            for row in read(root / "baostock-listing.json")
        }
        if use_short_history
        else {}
    )

    proof_file = SETTINGS.get("negative_valuation_proofs")

    negative_proofs = read(root / proof_file) if proof_file else {}

    settings = SignalConfig(thresholds=scoring_thresholds())

    loader = ConfigLoader()

    modules = (FinancialAnalyzer(), TechnicalAnalyzer(), ValuationAnalyzer())

    source_root = MODEL_SRC

    implementation = hashlib.sha256(Path(__file__).read_bytes() + sys.version.encode())

    for folder in ("analysis", "data", "report", "utils"):
        for path in sorted((source_root / folder).rglob("*")):
            if path.is_file() and path.suffix in (".py", ".yaml"):
                implementation.update(path.relative_to(source_root).as_posix().encode())
                implementation.update(hashlib.sha256(path.read_bytes()).digest())

    for package in ("numpy", "pandas", "pydantic", "PyYAML"):
        implementation.update(f"{package}={metadata.version(package)}".encode())

    implementation_sha = implementation.hexdigest()

    @lru_cache(maxsize=8)
    def price_observed_days(code, market_code):
        return sorted(scored_price_history(code, market_code)[0])

    @lru_cache(maxsize=553)
    def financial_source_sha(code):
        path = root / "eastmoney-financial-snapshots" / f"{code}.json"
        return hashlib.sha256(path.read_bytes()).digest() if path.is_file() else b""

    @lru_cache(maxsize=8)
    def financial_records(code):
        f = root / "eastmoney-financial-snapshots" / f"{code}.json"
        return {r["REPORT_DATE"][:10]: r for r in read(f) if r.get("REPORT_DATE")}

    def negative_facts(code, date_key, period, valuation):
        if not (use_interface_values or proof_file) or not any(
            v is not None and v < 0 for v in (valuation.pe_ttm, valuation.pb)
        ):
            return {}
        reports = financial_records(code)
        results = {}
        field_proofs = negative_proofs.get(code, {})
        for metric, field, current in (
            ("pe_ttm", "PARENTNETPROFIT", valuation.pe_ttm),
            ("pb", "TOTAL_EQUITY_PK", valuation.pb),
        ):
            if current is None or current >= 0:
                continue
            periods = [period]
            if metric == "pe_ttm" and not period.endswith("12-31"):
                preceding = str(int(period[:4]) - 1)
                periods.extend((f"{preceding}-12-31", preceding + period[4:]))
            facts = []
            for key in periods:
                raw = reports.get(key, {})
                notice = str(raw.get("NOTICE_DATE") or "")[:10]
                update = str(raw.get("UPDATE_DATE") or "")[:10]
                point = field_proofs.get(key, {})
                if raw.get("CURRENCY") != "CNY" or not key < notice < date_key:
                    break
                if use_interface_values and raw.get(field) is not None:
                    facts.append((float(raw[field]), notice, f"结构化记录 {key}"))
                elif (
                    field in point
                    and point.get("disclosed") == notice
                    and point.get("announcement")
                ):
                    facts.append((float(point[field]), notice, point["announcement"]))
                elif notice <= update < date_key and raw.get(field) is not None:
                    facts.append((float(raw[field]), update, f"结构化记录 {key}"))
                else:
                    break
            if len(facts) != len(periods):
                continue
            values = [fact[0] for fact in facts]
            amount = (
                values[0] if len(values) == 1 else values[0] + values[1] - values[2]
            )
            if amount < 0:
                results[metric] = {
                    "value": amount,
                    "as_of": date_key,
                    "available_on": max(fact[1] for fact in facts),
                    "source": "东财 " + " / ".join(fact[2] for fact in facts),
                }
        return results

    zone = ZoneInfo("Asia/Shanghai")

    interface_mode = context.interface_mode

    selected_codes = set(context.rescore_codes)

    database = artifact(root, DATABASE)

    def score_database(score_db=None):
        models = {}
        with sqlite3.connect(score_db or database, uri=True) as db:
            codes = {
                code: f"{'sh' if code.startswith('6') else 'sz'}.{code}"
                for (code,) in db.execute(
                    "SELECT DISTINCT code FROM verified_daily_financial"
                )
            }
            create_score_tables(db)
            reuse_db = context.reuse_database
            if reuse_db:
                db.execute(
                    "ATTACH DATABASE ? AS previous",
                    (Path(reuse_db).resolve().as_uri() + "?mode=ro",),
                )
                for table in (
                    "verified_daily_scores",
                    "verified_daily_dividend_yields",
                    "verified_daily_score_inputs",
                ):
                    db.execute(f"""INSERT OR IGNORE INTO main.{table}
                    SELECT p.* FROM verified_daily_financial f JOIN previous.{table} p USING(code, day)""")
                db.commit()
                db.execute("DETACH DATABASE previous")
            db.execute("BEGIN IMMEDIATE")
            for table in (
                "verified_daily_scores",
                "verified_daily_dividend_yields",
                "verified_daily_score_inputs",
            ):
                db.execute(f"""DELETE FROM {table} AS output WHERE NOT EXISTS (
                SELECT 1 FROM verified_daily_financial f WHERE f.code = output.code AND f.day = output.day
            )""")
            cached = calculated = 0
            if interface_mode:
                evidence = [
                    (key, json.loads(payload))
                    for key, payload in db.execute(
                        "SELECT id,payload FROM interface_financial_snapshots ORDER BY json_extract(payload,'$.symbol'), id"
                    )
                ]
                financial_from = "interface_financial_days m JOIN verified_daily_financial f USING(code,day)"
                match = "m.code=? AND m.snapshot_id=?"
            else:
                evidence = [
                    (item["available_from"], item)
                    for item in read_verified_financial(root)
                ]
                financial_from = "verified_daily_financial f"
                match = "f.code=? AND f.disclosure_day=?"
            for key, item in evidence:
                code, industry = item["symbol"], item["industry"]
                if selected_codes and code not in selected_codes:
                    continue
                days = db.execute(
                    f"""SELECT f.day, f.model_fingerprint, i.input_sha, s.code IS NOT NULL AND y.code IS NOT NULL
                FROM {financial_from}
                LEFT JOIN verified_daily_score_inputs i USING (code,day)
                LEFT JOIN verified_daily_scores s USING (code,day)
                LEFT JOIN verified_daily_dividend_yields y USING (code,day)
                WHERE {match} ORDER BY f.day""",
                    (code, key),
                ).fetchall()
                if not days:
                    continue
                model_context = AnalysisContext(
                    symbol=code, name=code, sw_industry=industry
                )
                config = load_stock_scoring_config(model_context, loader)
                model = stock_model_identity(model_context, settings.thresholds)
                if model is None:
                    raise ValueError(f"无法确定评分模型 {code}")
                group_input = json.dumps(
                    [
                        implementation_sha,
                        model["fingerprint"],
                        item,
                        dividend_records.get(code),
                        negative_proofs.get(code),
                        use_interface_values,
                        listing_dates.get(codes[code]),
                    ],
                    sort_keys=True,
                    ensure_ascii=False,
                )
                group_hash = hashlib.sha256(group_input.encode("utf8")).digest()
                prices, trade_days, price_rows, row_hashes, pe, pb = (
                    scored_price_history(code, codes[code])
                )
                financial_result = None
                for day, expected, old_sha, has_outputs in days:
                    assert model["fingerprint"] == expected
                    models[expected] = model
                    cutoff = date.fromisoformat(day)
                    begin = cutoff - timedelta(days=365)
                    left = bisect.bisect_left(trade_days, begin.isoformat())
                    right = bisect.bisect_right(trade_days, day)
                    current = (
                        prices[day]
                        if right > left and trade_days[right - 1] == day
                        else {}
                    )
                    fingerprint = hashlib.sha256(group_hash)
                    fingerprint.update(row_hashes[left * 32 : right * 32])
                    # 原始日期覆盖用于判断估值缺口，包含非交易日状态的接口记录。
                    if use_short_history:
                        observed_days = price_observed_days(code, codes[code])
                        start = max(
                            listing_dates.get(codes[code]) or begin.isoformat(),
                            begin.isoformat(),
                        )
                        first = bisect.bisect_left(observed_days, start)
                        last = bisect.bisect_right(observed_days, day)
                        fingerprint.update("|".join(observed_days[first:last]).encode())
                    if (number(current.get("peTTM")) or 0) < 0 or (
                        number(current.get("pbMRQ")) or 0
                    ) < 0:
                        fingerprint.update(financial_source_sha(code))
                    input_sha = fingerprint.hexdigest()
                    if old_sha == input_sha and has_outputs:
                        cached += 1
                        continue
                    history = price_rows[left:right]
                    close = number(current.get("close"))
                    records = dividend_records.get(code)
                    dy = (
                        a_share_dividend_yield_from_records(
                            records, as_of=cutoff, close=close
                        ).value
                        if records is not None and close is not None and close > 0
                        else None
                    )
                    listed = listing_dates.get(codes[code])
                    observed = []
                    if (
                        listed
                        and current
                        and number(current.get("peTTM"))
                        and number(current.get("pbMRQ"))
                        and min(
                            pe.positive_count(left, right),
                            pb.positive_count(left, right),
                        )
                        < 120
                    ):
                        observed = observed_days[first:last]
                    val = ValuationData(
                        listing_date=listed,
                        observed_valuation_dates=observed,
                        symbol=code,
                        date=cutoff,
                        pe_ttm=number(current.get("peTTM")),
                        pb=number(current.get("pbMRQ")),
                        pe_as_of=cutoff,
                        pb_as_of=cutoff,
                        history_source="BaoStock 日频估值",
                        pe_history=pe.history(left, right),
                        pb_history=pb.history(left, right),
                        dividend_yield=dy,
                        dividend_yield_as_of=cutoff if dy is not None else None,
                        dividend_yield_basis=A_TTM_BASIS,
                        dividend_yield_source="东财分红送配／BaoStock 不复权日线",
                    )
                    ctx = AnalysisContext(
                        symbol=code,
                        name=code,
                        sw_industry=industry,
                        collected_at=datetime.combine(
                            cutoff, datetime.min.time(), tzinfo=zone
                        ),
                        price_data=history,
                        valuation_data=val,
                        financial_data=item["financial_data"],
                        financial_scoring_facts={"annual_roe": item["annual_roe"]},
                    )
                    if facts := negative_facts(
                        code, day, item.get("latest_period"), val
                    ):
                        ctx.financial_scoring_facts["negative_valuation"] = facts
                    ctx.sufficiency.financial = DimensionSufficiency(
                        level=SufficiencyLevel.PARTIAL
                    )
                    ctx.sufficiency.price = DimensionSufficiency(
                        level=SufficiencyLevel.SUFFICIENT
                        if len(history) >= 60 and current
                        else SufficiencyLevel.PARTIAL,
                        sample_count=len(history),
                    )
                    ValuationEnricher._enrich_measured(ctx, "a-shares")
                    db.execute(
                        "INSERT OR REPLACE INTO verified_daily_dividend_yields VALUES(?,?,?)",
                        (code, day, a_share_scoring_yield(ctx)),
                    )
                    ctx.stock_scoring_config = model_context.stock_scoring_config
                    if financial_result is None or not interface_mode:
                        financial_ctx = ctx.model_copy(update={"valuation_data": None})
                        financial_result = modules[0].analyze(financial_ctx, config)
                    results = [
                        financial_result,
                        *(module.analyze(ctx, config) for module in modules[1:]),
                    ]
                    summary, quality, signal = assess_report_signal(
                        ctx, results, settings, **report_options
                    )
                    if not report_options:
                        model = quality["quant_model"]
                    assert model["fingerprint"] == expected
                    assert ctx.financial_data is not None
                    assert item["available_from"] < day and all(
                        str(r.fiscal_quarter) < day for r in ctx.financial_data
                    )
                    models[expected] = model
                    db.execute(
                        "INSERT OR REPLACE INTO verified_daily_scores VALUES(?,?,?,?,?,?,?,?,?)",
                        (
                            code,
                            day,
                            *(r.score for r in results),
                            summary.final_score,
                            signal["level"] if signal else None,
                            expected,
                            quality.get("signal_unavailable_reason"),
                        ),
                    )
                    db.execute(
                        "INSERT OR REPLACE INTO verified_daily_score_inputs VALUES(?,?,?)",
                        (code, day, input_sha),
                    )
                    calculated += 1
            print(f"实际复算 {calculated}，复用 {cached}", flush=True)
            assert (
                db.execute("SELECT COUNT(*) FROM verified_daily_scores").fetchone()
                == db.execute(
                    "SELECT COUNT(*) FROM verified_daily_financial"
                ).fetchone()
            )
            print(
                db.execute(
                    "SELECT count(*),sum(financial IS NOT NULL AND technical IS NOT NULL AND valuation IS NOT NULL),sum(signal IS NOT NULL) FROM verified_daily_scores"
                ).fetchone()
            )
            assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
        model_file = (
            Path(score_db).with_suffix(".json")
            if score_db
            else root
            / (
                "interface-daily-models.json"
                if interface_mode
                else "verified-daily-models.json"
            )
        )
        if selected_codes and model_file.exists():
            models = {**read(model_file), **models}
        write(model_file, models)
        return calculated, cached

    return score_database

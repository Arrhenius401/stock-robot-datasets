"""从显式上下文执行数据阶段。"""


def run(context, parameters=()):
    BENCHMARK = context.settings["benchmark"]
    HOLDOUT_START = context.settings.get("holdout_start")
    HORIZONS = tuple(context.settings["horizons"])
    ROOT = context.work
    SETTINGS = context.settings
    import csv
    import json
    import sqlite3
    from collections import Counter, defaultdict
    from contextlib import closing

    from stock_datasets.compute.labels import write_label_maturity
    from stock_datasets.snapshots.layout import (
        CANDIDATES_MANIFEST,
        DATABASE,
        evidence_file,
        index_identity,
        membership_file,
    )
    from stock_datasets.universe.calendar import label_calendar

    def bars(code):
        path = ROOT / "daily" / f"{code}.json"
        if not path.exists():
            return {}
        data = json.loads(path.read_text(encoding="utf8"))
        return {row[0]: dict(zip(data["fields"], row)) for row in data["rows"]}

    def price(bar, key):
        if bar and bar.get("tradestatus", "1") == "1" and bar.get(key):
            value = float(bar[key])
            if value > 0:
                return value
        return None

    def main():
        benchmark = bars(BENCHMARK)
        calendar, sessions, cutoff, verified_through = label_calendar(
            ROOT,
            benchmark,
            SETTINGS["quote_end"],
            quote_start=SETTINGS["quote_start"],
            allow_legacy=context.legacy_calendar,
        )
        indices = [
            i
            for i, day in enumerate(calendar)
            if SETTINGS["start"] <= day <= SETTINGS["end"]
        ]
        if not indices:
            raise ValueError("观察区间没有已知交易日")
        fixed = SETTINGS.get("fixed_pool", False)
        full_tracking = SETTINGS.get("tracking_scope") == "full"
        listing_path = ROOT / "baostock-listing.json"
        listing = (
            {row["code"]: row for row in json.loads(listing_path.read_bytes())}
            if listing_path.is_file()
            else {}
        )
        if (
            HOLDOUT_START
            and not (fixed or SETTINGS.get("per_window_training"))
            and indices[-1] + max(HORIZONS) >= len(calendar)
        ):
            raise ValueError("历史指数配置缺少完整的标签日历")
        intervals = defaultdict(list)
        with membership_file(ROOT, SETTINGS).open(encoding="utf-8-sig") as source:
            for row in csv.DictReader(source):
                if row["start_date"] <= calendar[indices[-1]] and (
                    not row["end_date"] or row["end_date"] > calendar[indices[0]]
                ):
                    intervals[row["code"]].append((row["start_date"], row["end_date"]))
        if full_tracking:
            for code in SETTINGS.get("symbols", ()):
                intervals.setdefault(code, [])
        target = ROOT / DATABASE
        scratch = target.with_suffix(".part")
        counters = defaultdict(Counter)
        with closing(sqlite3.connect(scratch)) as db, db:
            db.executescript(f"""
            DROP TABLE IF EXISTS daily_samples;
            CREATE TABLE daily_samples(
              code TEXT, day TEXT, can_open_position INTEGER, {"split TEXT," if HOLDOUT_START else ""}
              signal_close REAL, next_open_date TEXT, next_open REAL,
              pe_ttm REAL, pb_mrq REAL,
              {", ".join(f"end_{h} TEXT, return_{h} REAL" for h in HORIZONS)},
              PRIMARY KEY (code,day)
            ) WITHOUT ROWID;
            """)
            for code, windows in sorted(intervals.items()):
                market = "sh" if code.startswith("6") else "sz"
                history = bars(f"{market}.{code}")
                first_entry = min(
                    (start for start, _ in windows), default=SETTINGS["start"]
                )
                security = listing.get(f"{market}.{code}", {})
                samples = []
                for i in indices:
                    day = calendar[i]
                    if not full_tracking and day < first_entry:
                        continue
                    if full_tracking and (
                        day < (security.get("ipoDate") or SETTINGS["start"])
                        or (security.get("outDate") and day >= security["outDate"])
                    ):
                        continue
                    member = any(
                        start <= day and (not end or day < end)
                        for start, end in windows
                    )
                    # 调出后留出持仓评估行，具体是否仍持仓由回放判断。
                    if (
                        not full_tracking
                        and not member
                        and (fixed or day not in history)
                    ):
                        continue
                    today = history.get(day)
                    start = calendar[i + 1] if i + 1 < len(calendar) else None
                    stock_open = price(history.get(start), "open")
                    labels = []
                    for horizon in HORIZONS:
                        end = (
                            calendar[i + horizon]
                            if i + horizon < len(calendar)
                            else None
                        )
                        stock_close = price(history.get(end), "close")
                        stock_return = (
                            stock_close / stock_open - 1
                            if stock_open is not None and stock_close is not None
                            else None
                        )
                        labels.extend((end, stock_return))
                    pe = float(today["peTTM"]) if today and today.get("peTTM") else None
                    pb = float(today["pbMRQ"]) if today and today.get("pbMRQ") else None
                    close = price(today, "close")
                    group = (
                        ("holdout" if day >= HOLDOUT_START else "development",)
                        if HOLDOUT_START
                        else ()
                    )
                    samples.append(
                        (
                            code,
                            day,
                            int(member),
                            *group,
                            close,
                            start,
                            stock_open,
                            pe,
                            pb,
                            *labels,
                        )
                    )
                    if member:
                        summary = counters[day[:4]]
                        summary["candidate_rows"] += 1
                        summary["signal_close"] += close is not None
                        summary["label_middle"] += labels[3] is not None
                        if HOLDOUT_START:
                            summary["label_middle_development_eligible"] += (
                                day < HOLDOUT_START
                                and labels[3] is not None
                                and labels[2] < HOLDOUT_START
                            )
                marks = ", ".join(
                    "?" for _ in range(8 + bool(HOLDOUT_START) + 2 * len(HORIZONS))
                )
                db.executemany(f"INSERT INTO daily_samples VALUES({marks})", samples)
            write_label_maturity(
                db,
                calendar,
                sessions,
                cutoff,
                verified_through,
                HORIZONS,
                full_tracking=full_tracking,
            )
            composition = dict(
                db.execute(
                    "SELECT day,SUM(can_open_position) FROM daily_samples GROUP BY day"
                )
            )
            if not fixed:
                assert len(composition) == len(indices)
            anomalies = {}
            if not fixed and index_identity(SETTINGS):
                evidence = json.loads(evidence_file(ROOT, SETTINGS).read_bytes())
                exceptions = evidence.get("exceptions", {})
                anomalies = {
                    day: count
                    for day, count in composition.items()
                    if count
                    != exceptions.get(day, {}).get("size", evidence["expected_size"])
                }
            for horizon in HORIZONS:
                invalid = db.execute(f"""SELECT count(*) FROM daily_samples WHERE
                    end_{horizon} IS NOT NULL AND NOT (day < next_open_date AND next_open_date <= end_{horizon})""").fetchone()[
                    0
                ]
                assert invalid == 0
            assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
            total, members = db.execute(
                "SELECT COUNT(*),SUM(can_open_position) FROM daily_samples"
            ).fetchone()
        scratch.replace(target)
        manifest = {
            "trading_days": len(indices),
            "unique_codes": len(intervals),
            "rows": total,
            "member_rows": members,
            "quote_cutoff": cutoff.isoformat(),
            "last_observed_quote": max(
                day for day in benchmark if day <= cutoff.isoformat()
            ),
            "missing_benchmark_sessions": [
                day for day in calendar if day not in benchmark
            ],
            "member_count_anomalies": anomalies,
            "missing_daily_files": sorted(
                code
                for code in intervals
                if not (
                    ROOT
                    / "daily"
                    / f"{'sh' if code.startswith('6') else 'sz'}.{code}.json"
                ).exists()
            ),
            "counts": counters,
            "label_basis": "个股不复权价格收益率（下一交易日开盘至第 N 个交易日收盘）",
            "completion": "仅逐日行情和标签候选；待核实成分与财报并按统一模型重算信号",
        }
        (ROOT / CANDIDATES_MANIFEST).write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf8"
        )
        print(
            json.dumps(
                {k: v for k, v in manifest.items() if k != "member_count_anomalies"},
                ensure_ascii=False,
            ),
            len(anomalies),
        )

    main()

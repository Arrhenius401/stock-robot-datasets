"""生成逐日评分、标签与时点可用性审计。"""


def run(context, parameters=()):
    HOLDOUT_START = context.settings.get("holdout_start")
    HORIZONS = tuple(context.settings["horizons"])
    ROOT = context.work
    SETTINGS = context.settings
    import json
    import sqlite3

    from stock_datasets.compute.labels import missing_window_status
    from stock_datasets.snapshots.layout import DATABASE, RELEASE_AUDIT
    from stock_datasets.universe.membership import audit_frozen_membership
    from stock_datasets.universe.tracking import observation_scope

    missing_labels = " OR ".join(f"s.return_{h} IS NULL" for h in HORIZONS)

    latest_endpoint = f"end_{HORIZONS[-1]}"

    split_column = "split," if HOLDOUT_START else ""

    holdout_check = (
        f"WHEN split='development' AND {latest_endpoint} >= '{HOLDOUT_START}' THEN 'overlaps_holdout'"
        if HOLDOUT_START
        else ""
    )

    use_interface_values = (
        SETTINGS.get("financial_version_policy") == "interface_disclosed"
    )

    show_timing = use_interface_values or bool(
        SETTINGS.get("negative_valuation_proofs")
    )

    scope = observation_scope(SETTINGS)

    model_scope = observation_scope(SETTINGS, "m")

    outside_pool = (
        ""
        if SETTINGS.get("tracking_scope") == "full"
        else "WHEN NOT can_open_position THEN 'outside_pool'"
    )

    DB = ROOT / DATABASE

    with sqlite3.connect(DB) as db:
        db.row_factory = sqlite3.Row
        db.executescript(f"""
        DROP VIEW IF EXISTS daily_release_audit;
        CREATE VIEW daily_release_audit AS
        SELECT s.*, v.financial,v.technical,v.valuation,v.final,v.signal,v.fingerprint,
               c.latest_report_period,c.latest_report_date,
               (v.financial IS NULL OR v.technical IS NULL OR v.valuation IS NULL OR v.fingerprint IS NULL) AS missing_scores,
               ({missing_labels}) AS missing_labels
        FROM daily_samples s LEFT JOIN verified_daily_scores v USING(code,day)
        LEFT JOIN daily_financial_catalog c USING(code,day);
        DROP VIEW IF EXISTS daily_fixed_window_eligibility;
        CREATE VIEW daily_fixed_window_eligibility AS
        SELECT code,day,{split_column}can_open_position,
               CASE WHEN next_open IS NULL THEN 'next_open_unavailable'
                    WHEN missing_labels THEN 'window_close_unavailable'
                    ELSE 'complete' END AS label_status
        FROM daily_release_audit;
        DROP VIEW IF EXISTS daily_model_eligibility;
        CREATE VIEW daily_model_eligibility AS
        SELECT a.*, y.dividend_yield,
               CASE
                  {outside_pool}
                  WHEN missing_labels THEN 'missing_label'
                  WHEN signal_close IS NULL THEN 'signal_close_unavailable'
                  {holdout_check}
                  WHEN missing_scores OR final IS NULL OR signal IS NULL THEN 'missing_score'
                  WHEN y.dividend_yield IS NULL THEN 'missing_dividend_yield'
                  ELSE 'eligible'
               END AS model_status
        FROM daily_release_audit a LEFT JOIN verified_daily_dividend_yields y USING(code,day);
        """)
        # 每份快照只解析一次日期，逐日检查复用结构化摘要。
        db.executescript("""
            DROP TABLE IF EXISTS financial_snapshot_timing;
            CREATE TABLE financial_snapshot_timing (
                snapshot_id TEXT PRIMARY KEY,
                latest_notice TEXT,
                latest_update TEXT,
                has_unknown_update INTEGER NOT NULL
            ) WITHOUT ROWID;
            INSERT INTO financial_snapshot_timing
            SELECT s.id, max(json_extract(q.value, '$.notice')),
                   max(json_extract(q.value, '$.update')),
                   count(CASE WHEN q.key IS NOT NULL AND
                       coalesce(json_extract(q.value, '$.update'), '') = '' THEN 1 END) > 0
            FROM interface_financial_snapshots s
            LEFT JOIN json_each(s.payload, '$.dates') q
            GROUP BY s.id;
        """)
        if show_timing:
            db.executescript(f"""
                DROP VIEW IF EXISTS daily_point_in_time_eligibility;
                CREATE VIEW daily_point_in_time_eligibility AS
                SELECT m.code, m.day, {"m.split," if HOLDOUT_START else ""}
                       CASE
                         WHEN m.model_status <> 'eligible' THEN m.model_status
                         WHEN f.snapshot_id IS NULL THEN 'financial_version_unavailable'
                         WHEN t.has_unknown_update OR t.latest_update >= m.day THEN 'financial_version_unavailable'
                         ELSE 'eligible'
                       END AS point_in_time_status,
                       m.model_status AS candidate_status
                FROM daily_model_eligibility m
                LEFT JOIN interface_financial_days f USING(code,day)
                LEFT JOIN financial_snapshot_timing t ON t.snapshot_id=f.snapshot_id
                WHERE {model_scope};
            """)
        if (
            not HOLDOUT_START
            or SETTINGS.get("fixed_pool")
            or SETTINGS.get("per_window_training")
        ):
            # 训练采用供应商披露后的财报数值；更新时间仅供历史版本审计。
            queries = []
            for h in HORIZONS:
                window_holdout_check = (
                    f"WHEN m.split='development' AND m.end_{h} >= '{HOLDOUT_START}' THEN 'overlaps_holdout'"
                    if HOLDOUT_START
                    else ""
                )
                has_maturity = db.execute(
                    "SELECT 1 FROM sqlite_schema WHERE name='label_maturity'"
                ).fetchone()
                missing_end = (
                    f"WHEN m.end_{h} IS NULL THEN {missing_window_status('m.day', h)}"
                    if has_maturity
                    else f"WHEN m.end_{h} IS NULL THEN 'window_end_unavailable'"
                    if not HOLDOUT_START
                    else ""
                )
                queries.append(f"""
                    SELECT m.code, m.day, {"m.split," if HOLDOUT_START else ""} {h} AS horizon, m.end_{h} AS end_day,
                           m.return_{h} AS stock_return, m.signal_close, m.pe_ttm, m.pb_mrq,
                           m.dividend_yield, m.financial, m.technical, m.valuation, m.final, m.signal,
                           CASE WHEN m.signal_close IS NULL THEN 'signal_close_unavailable'
                                WHEN m.next_open IS NULL THEN 'next_open_unavailable'
                                {missing_end}
                                WHEN m.return_{h} IS NULL THEN 'window_close_unavailable'
                                {window_holdout_check}
                                WHEN m.missing_scores OR m.final IS NULL OR m.signal IS NULL THEN 'missing_score'
                                WHEN m.dividend_yield IS NULL THEN 'missing_dividend_yield'
                                ELSE 'eligible' END AS status
                    FROM daily_model_eligibility m WHERE {model_scope}
                """)
            db.execute("DROP VIEW IF EXISTS training_samples")
            db.execute("DROP VIEW IF EXISTS training_candidates")
            db.execute(
                "CREATE VIEW training_candidates AS " + " UNION ALL ".join(queries)
            )
            db.execute(
                "CREATE VIEW training_samples AS SELECT * FROM training_candidates WHERE status='eligible'"
            )
        # 仅本次审计使用。逐年覆盖、分类计数和一致性断言共享一次资格关联。
        db.execute(f"""CREATE TEMP TABLE audit_members AS
            SELECT day,code,{split_column}model_status,missing_scores,missing_labels,
                   final,signal,signal_close,next_open,dividend_yield,{latest_endpoint}
            FROM daily_model_eligibility WHERE {scope}""")
        crosses_holdout = (
            f"sum(split='development' AND {latest_endpoint} >= '{HOLDOUT_START}') AS crosses_holdout,"
            if HOLDOUT_START
            else ""
        )
        coverage = [
            dict(row)
            for row in db.execute(f"""
            SELECT substr(day,1,4) AS year, count(*) AS rows,
                   sum(missing_scores OR final IS NULL OR signal IS NULL) AS missing_scores,
                   sum(missing_labels) AS missing_labels,
                   sum(signal_close IS NULL) AS missing_signal_close,
                   sum(NOT missing_scores AND final IS NOT NULL AND signal IS NOT NULL AND NOT missing_labels) AS both_complete,
                   {crosses_holdout}
                   sum(model_status='eligible') AS model_eligible
            FROM audit_members GROUP BY 1 ORDER BY 1
        """)
        ]
        label_status = dict(
            db.execute("""
            SELECT CASE WHEN next_open IS NULL THEN 'next_open_unavailable'
                        WHEN missing_labels THEN 'window_close_unavailable'
                        ELSE 'complete' END, count(*) FROM audit_members GROUP BY 1
        """).fetchall()
        )
        model_status = [
            dict(row)
            for row in db.execute(f"""
            SELECT {split_column}model_status,count(*) AS rows
            FROM audit_members GROUP BY {split_column}model_status
        """)
        ]
        assert sum(r["rows"] for r in coverage) == sum(label_status.values())
        if HOLDOUT_START:
            assert (
                db.execute(
                    f"""
                SELECT count(*) FROM audit_members
                WHERE model_status='eligible' AND split='development'
                  AND {latest_endpoint} >= ?
            """,
                    (HOLDOUT_START,),
                ).fetchone()[0]
                == 0
            )
        assert (
            db.execute("""
            SELECT count(*) FROM verified_daily_financial
            WHERE source <> '东方财富财报' OR disclosure_day >= day
        """).fetchone()[0]
            == 0
        )
        assert (
            db.execute("""
            SELECT count(*) FROM interface_financial_days d
            JOIN financial_snapshot_timing t USING(snapshot_id)
            WHERE t.latest_notice >= d.day
        """).fetchone()[0]
            == 0
        )
        assert (
            db.execute("""
            SELECT count(*) FROM audit_members
            WHERE model_status='eligible'
              AND (signal_close IS NULL OR next_open IS NULL OR missing_labels OR missing_scores OR dividend_yield IS NULL)
        """).fetchone()[0]
            == 0
        )
        assert db.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        dividend_summary = dict(
            db.execute("""
            SELECT count(*) AS scored_rows, sum(y.dividend_yield IS NULL) AS missing,
                   sum(y.dividend_yield=0) AS confirmed_zero
            FROM verified_daily_scores s LEFT JOIN verified_daily_dividend_yields y USING(code,day)
        """).fetchone()
        )
        groups = {(r.get("split"), r["model_status"]): r["rows"] for r in model_status}
        missing_financial = sum(
            n for (_, status), n in groups.items() if status == "missing_score"
        )
        missing_dividend = sum(
            n for (_, status), n in groups.items() if status == "missing_dividend_yield"
        )
        blockers = (
            []
            if use_interface_values
            else ["后续更新的结构化财务字段尚缺历史版本核验"]
            if SETTINGS.get("negative_valuation_proofs")
            else ["财报披露日尚未与报告实际采用的财务来源对齐"]
        )
        if missing_financial and not use_interface_values:
            blockers.append("接口财务字段及逐日评分覆盖")
        if missing_dividend and not use_interface_values:
            blockers.append("已评分样本缺少可核验股息率")
        if HOLDOUT_START:
            if not SETTINGS.get("fixed_pool") and not all(
                groups.get((split, "eligible")) for split in ("development", "holdout")
            ):
                blockers.append("开发集或留出集为空")
        elif not db.execute("SELECT 1 FROM training_samples LIMIT 1").fetchone():
            blockers.append("没有特征和收益标签齐全的样本")
        pool_ok = bool(SETTINGS.get("fixed_pool"))
        pool_validation = {}
        if not pool_ok:
            try:
                pool_validation = audit_frozen_membership(db, ROOT, SETTINGS)
                pool_ok = True
            except (ValueError, OSError, KeyError, TypeError) as error:
                pool_validation = {"error": str(error)}
        if not pool_ok and not SETTINGS.get("fixed_pool"):
            blockers.append("历史成分公告和逐日名单复核")
        report: dict[str, object] = {
            "release_ready": not blockers,
            "dividend_coverage": dividend_summary,
            "coverage": coverage,
            "fixed_window_eligibility": label_status,
            "model_eligibility": model_status,
            "pool_validation": pool_validation,
            "release_blockers": blockers,
        }
        if HOLDOUT_START:
            report["holdout_start"] = HOLDOUT_START
        report["financial_source"] = "东方财富财报"
        report["financial_date_policy"] = (
            "按接口披露日使用接口当前返回值，保留接口更新时间"
        )
        later_updates = db.execute(f"""
            SELECT {"model.split," if HOLDOUT_START else ""} count(*) FROM audit_members model
            JOIN interface_financial_days d USING(code,day)
            JOIN financial_snapshot_timing t USING(snapshot_id)
            WHERE model.model_status='eligible' AND t.latest_update >= d.day
            {"GROUP BY model.split" if HOLDOUT_START else ""}
        """)
        report["eligible_with_later_updates"] = (
            dict(later_updates) if HOLDOUT_START else later_updates.fetchone()[0]
        )
        report["financial_availability"] = json.loads(
            (ROOT / "interface-financial-coverage.json").read_bytes()
        )
        if show_timing:
            report["point_in_time_eligibility"] = [
                dict(r)
                for r in db.execute(f"""
                SELECT {split_column}point_in_time_status AS status, count(*) AS rows
                FROM daily_point_in_time_eligibility GROUP BY {split_column}status ORDER BY {split_column}status
            """)
            ]
        out = ROOT / RELEASE_AUDIT
        temp = out.with_suffix(".part")
        temp.write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf8"
        )
        temp.replace(out)
        print(
            f"记录 {sum(x['rows'] for x in coverage)}，分数完整 {sum(x['rows'] - x['missing_scores'] for x in coverage)}，固定窗口可用 {sum(x['model_eligible'] for x in coverage)}"
        )
        print(model_status)
        print(dividend_summary)

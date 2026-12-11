"""定义各期限可用的价格样本。"""

if __package__:
    from stock_datasets.compute.labels import missing_window_status
else:
    from stock_datasets.compute.labels import missing_window_status


def create_price_views(db, horizons, *, full_tracking=False):
    db.execute("DROP VIEW IF EXISTS price_samples")
    db.execute("DROP VIEW IF EXISTS price_candidates")
    has_maturity = db.execute(
        "SELECT 1 FROM sqlite_schema WHERE name='label_maturity'"
    ).fetchone()
    queries = [
        f"""SELECT code,day,{h} AS horizon,end_{h} AS end_day,
        return_{h} AS stock_return,signal_close,pe_ttm,pb_mrq,
        CASE WHEN signal_close IS NULL THEN 'signal_close_unavailable'
             WHEN next_open IS NULL THEN 'next_open_unavailable'
             WHEN end_{h} IS NULL THEN {missing_window_status("daily_samples.day", h) if has_maturity else "'window_end_unavailable'"}
             WHEN return_{h} IS NULL THEN 'window_close_unavailable'
             ELSE 'eligible' END AS status
        FROM daily_samples WHERE {"1" if full_tracking else "can_open_position"}"""
        for h in horizons
    ]
    db.execute("CREATE VIEW price_candidates AS " + " UNION ALL ".join(queries))
    db.execute(
        "CREATE VIEW price_samples AS SELECT * FROM price_candidates WHERE status='eligible'"
    )

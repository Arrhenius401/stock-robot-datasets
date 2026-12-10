"""定义各期限可用的价格样本。"""


def create_price_views(db, horizons):
    db.execute("DROP VIEW IF EXISTS price_samples")
    db.execute("DROP VIEW IF EXISTS price_candidates")
    queries = [f"""SELECT code,day,{h} AS horizon,end_{h} AS end_day,
        return_{h} AS stock_return,signal_close,pe_ttm,pb_mrq,
        CASE WHEN signal_close IS NULL THEN 'signal_close_unavailable'
             WHEN next_open IS NULL THEN 'next_open_unavailable'
             WHEN end_{h} IS NULL THEN 'window_end_unavailable'
             WHEN return_{h} IS NULL THEN 'window_close_unavailable'
             ELSE 'eligible' END AS status
        FROM daily_samples WHERE can_open_position""" for h in horizons]
    db.execute("CREATE VIEW price_candidates AS " + " UNION ALL ".join(queries))
    db.execute("CREATE VIEW price_samples AS SELECT * FROM price_candidates WHERE status='eligible'")

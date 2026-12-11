"""逐日观察与标签的可解释覆盖检查。"""

from contextlib import closing
from itertools import islice

from stock_datasets.snapshots.comparison import read_db


def iter_range_gaps(
    database,
    previous_start=None,
    previous_end=None,
    previous=None,
    *,
    full_tracking=False,
):
    """按字段找出新增且没有证据说明的缺口。"""
    with closing(read_db(database)) as db:
        columns = {
            row[1] for row in db.execute("PRAGMA table_info(daily_model_eligibility)")
        }
        horizons = sorted(
            int(name[4:])
            for name in columns
            if name.startswith("end_") and name[4:].isdigit()
        )
        old_horizons = set()
        if previous:
            db.execute(
                "ATTACH DATABASE ? AS previous", (previous.as_uri() + "?mode=ro",)
            )
            old_columns = {
                row[1]
                for row in db.execute(
                    "PRAGMA previous.table_info(daily_model_eligibility)"
                )
            }
            old_horizons = {h for h in horizons if f"return_{h}" in old_columns}

        baseline = (
            "LEFT JOIN previous.daily_model_eligibility AS p ON p.code=s.code AND p.day=s.day"
            if previous
            else ""
        )
        new_day = (
            "(s.day < :start OR s.day > :end OR p.can_open_position IS NOT 1)"
            if previous
            else "1"
        )
        quality = {
            "signal_close": "x.field = 'signal_close' AND x.requested_day = s.day AND x.status IN ('suspended','delisted')",
            "next_open": "x.field = 'next_open' AND x.requested_day = s.next_open_date AND x.status IN ('suspended','delisted')",
            "financial": "x.field = 'annual_roe' AND x.status = 'not_applicable'",
            "technical": "0",
            "valuation": "x.field IN ('pe_ttm','pb_mrq') AND x.status = 'history_shortfall'",
            "final": "0",
            "signal": "0",
            "dividend_yield": "0",
        }
        fields = []
        row_scope = "1" if full_tracking else "s.can_open_position"
        for field, explained in quality.items():
            sql = f"""
                SELECT s.code, s.day, NULL AS horizon, '{field}' AS field, 'unexplained_missing' AS reason
                FROM daily_model_eligibility AS s {baseline}
                WHERE {row_scope} AND s.{field} IS NULL AND {new_day}
                  AND NOT EXISTS (
                      SELECT 1 FROM daily_data_exclusions AS x WHERE x.code=s.code AND x.day=s.day AND ({explained})
                  )
            """
            fields.append(sql)
        # 已有观察日的非空值退化由 coverage_regressions 检查。新期限与刚到期标签单独检查。
        for horizon in horizons:
            old_maturity = (
                f"LEFT JOIN previous.label_maturity AS p_m ON p_m.day=s.day AND p_m.horizon={horizon}"
                if horizon in old_horizons
                else ""
            )
            scope = (
                f"({new_day} OR p_m.status='pending_maturity')"
                if horizon in old_horizons
                else "1"
            )
            lost_date = (
                f"(p_m.expected_end_day IS NOT NULL AND "
                f"coalesce(s.end_{horizon}, m.expected_end_day) IS NOT p_m.expected_end_day)"
                if horizon in old_horizons
                else "0"
            )
            fields.append(f"""
                SELECT s.code, s.day, {horizon} AS horizon, 'stock_return' AS field,
                       CASE WHEN {lost_date} THEN 'label_date_changed'
                            ELSE coalesce(m.status,'unexplained_missing') END AS reason
                FROM daily_model_eligibility AS s {baseline} {old_maturity}
                LEFT JOIN label_maturity AS m ON m.day=s.day AND m.horizon={horizon}
                WHERE {row_scope} AND (
                    {lost_date} OR (
                        {scope} AND s.return_{horizon} IS NULL AND m.status IS NOT 'pending_maturity'
                        AND NOT EXISTS (
                            SELECT 1 FROM daily_data_exclusions AS x
                            WHERE x.code=s.code AND x.day=s.day AND x.status IN ('suspended','delisted')
                              AND (
                                (x.field='next_open' AND x.requested_day=s.next_open_date)
                                OR (x.field='exit_close_{horizon}' AND x.requested_day=s.end_{horizon})
                              )
                        )
                    )
                )
            """)
        gaps = db.execute(
            " UNION ALL ".join(fields),
            {
                "start": previous_start,
                "end": previous_end,
            },
        )
        for row in gaps:
            yield dict(zip(("code", "day", "horizon", "field", "reason"), row))


def new_range_gaps(database, previous_start=None, previous_end=None, previous=None):
    return list(
        islice(iter_range_gaps(database, previous_start, previous_end, previous), 20)
    )

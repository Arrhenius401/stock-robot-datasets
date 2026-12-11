"""冻结证券换股事实及旧股无行情日期，供回放读取。"""

import json
from datetime import date

FIELDS = (
    "old_code",
    "new_code",
    "suspended_from",
    "record_day",
    "delisted_day",
    "issued_day",
    "tradable_from",
    "numerator",
    "denominator",
    "sources",
)


def build_corporate_actions(db, source):
    db.execute("""CREATE TABLE corporate_actions(
        old_code TEXT PRIMARY KEY, new_code TEXT NOT NULL, suspended_from TEXT NOT NULL,
        record_day TEXT NOT NULL, delisted_day TEXT NOT NULL, issued_day TEXT NOT NULL,
        tradable_from TEXT NOT NULL, numerator INTEGER NOT NULL, denominator INTEGER NOT NULL,
        sources TEXT NOT NULL
    ) WITHOUT ROWID""")
    if source.is_file():
        for event in json.loads(source.read_text(encoding="utf-8-sig")):
            old, new, *dates, numerator, denominator, urls = (
                event[key] for key in FIELDS
            )
            parsed = [date.fromisoformat(day) for day in dates]
            if (
                old == new
                or parsed != sorted(set(parsed))
                or type(numerator) is not int
                or type(denominator) is not int
                or min(numerator, denominator) <= 0
                or not urls
            ):
                raise ValueError(f"无效的换股事件 {old}")
            db.execute(
                """INSERT INTO corporate_actions
                SELECT ?,?,?,?,?,?,?,?,?,? WHERE EXISTS(
                    SELECT 1 FROM daily_samples WHERE code=? AND day>=? AND day<?)""",
                (
                    old,
                    new,
                    *dates,
                    numerator,
                    denominator,
                    json.dumps(urls),
                    old,
                    dates[0],
                    dates[-1],
                ),
            )
    db.execute("""CREATE VIEW corporate_action_observations AS
        SELECT s.code,s.day,s.can_open_position AS index_member,
               CASE WHEN s.day < a.delisted_day THEN 'suspended_for_share_exchange'
                    ELSE 'awaiting_successor_trading' END AS status,
               CASE WHEN f.close IS NULL THEN 0 ELSE 1 END AS has_close,
               a.new_code AS successor_code
        FROM corporate_actions a JOIN daily_samples s
            ON s.code=a.old_code AND s.day>=a.suspended_from AND s.day<a.tradable_from
        LEFT JOIN observation_facts f USING(code,day)
    """)

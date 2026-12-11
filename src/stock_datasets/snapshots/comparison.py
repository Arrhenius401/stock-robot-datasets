"""全量复现比较及当前数据集的逐行覆盖检查。"""

import sqlite3
from contextlib import closing
from itertools import zip_longest


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def read_db(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def objects(db):
    return {
        name: kind
        for name, kind in db.execute("""
        SELECT name, type FROM sqlite_schema
        WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%'
    """)
    }


def columns(db, name, schema="main"):
    return [
        row[1]
        for row in db.execute("SELECT * FROM pragma_table_info(?, ?)", (name, schema))
    ]


def compare(baseline, output):
    """比较所有用户表和视图。各行按主键或全部列排序后逐条核对。"""
    results = {}
    with closing(read_db(baseline)) as expected, closing(read_db(output)) as actual:
        before, after = objects(expected), objects(actual)
        for name in sorted(before.keys() | after.keys()):
            if before.get(name) != after.get(name):
                results[name] = {
                    "rows": 0,
                    "differences": 1,
                    "examples": [
                        {
                            "baseline_type": before.get(name),
                            "rebuilt_type": after.get(name),
                        },
                    ],
                }
                continue
            left_columns, right_columns = columns(expected, name), columns(actual, name)
            if left_columns != right_columns:
                results[name] = {
                    "rows": 0,
                    "differences": 1,
                    "examples": [
                        {
                            "baseline_columns": left_columns,
                            "rebuilt_columns": right_columns,
                        },
                    ],
                }
                continue
            keys = [
                row[1]
                for row in expected.execute(
                    "SELECT * FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk",
                    (name,),
                )
            ]
            order = ", ".join(quote(col) for col in keys or left_columns)
            query = f"SELECT * FROM {quote(name)} ORDER BY {order}"
            count = differences = 0
            examples = []
            for old, new in zip_longest(expected.execute(query), actual.execute(query)):
                count += 1
                if old != new:
                    differences += 1
                    if len(examples) < 3:
                        examples.append({"baseline": old, "rebuilt": new})
            results[name] = {
                "rows": count,
                "differences": differences,
                "examples": examples,
            }
    return results


# 内容摘要作主键的版本表可在重采后自然换键。观察日通过稳定的键检查。
OBSERVATION_KEYS = {
    "daily_samples": ("code", "day"),
    "observation_facts": ("code", "day"),
    "financial_reports": ("code", "period"),
    "corporate_actions": ("old_code",),
    "corporate_action_observations": ("code", "day"),
    "daily_financial_catalog": ("code", "day"),
    "verified_daily_financial": ("code", "day"),
    "verified_daily_scores": ("code", "day"),
    "verified_daily_dividend_yields": ("code", "day"),
    "interface_financial_days": ("code", "day"),
    "price_samples": ("code", "day", "horizon"),
    "training_samples": ("code", "day", "horizon"),
}


def _view_gaps(db, name, keys, fields):
    columns_sql = ", ".join(quote(col) for col in (*keys, *fields))
    order = ", ".join(quote(col) for col in keys)
    before, after = (
        db.execute(f"SELECT {columns_sql} FROM {schema}.{quote(name)} ORDER BY {order}")
        for schema in ("previous", "main")
    )
    size = len(keys)
    current = next(after, None)
    examples = []
    for old in before:
        key = old[:size]
        while current is not None and current[:size] < key:
            current = next(after, None)
        missing = current is None or current[:size] != key
        lost = (
            []
            if current is None or missing
            else [
                col
                for col, left, right in zip(fields, old[size:], current[size:])
                if left is not None and right is None
            ]
        )
        if missing or lost:
            example = dict(zip(keys, key))
            example.update(
                reason="missing_row" if missing else "field_or_membership_unavailable",
                fields=lost,
            )
            examples.append(example)
            if len(examples) == 20:
                break
    return examples


def coverage_regressions(baseline, candidate):
    """列出上一版存在的键、列或非空值在候选库中的缺失。"""
    failures = {}
    with closing(read_db(candidate)) as db:
        db.execute(
            "ATTACH DATABASE ? AS previous", (baseline.resolve().as_uri() + "?mode=ro",)
        )
        for name, keys in OBSERVATION_KEYS.items():
            old = columns(db, name, "previous")
            if not old:
                continue
            new = columns(db, name)
            # 旧库将分组写进数据，现按实验日期在读取时分组。
            old = [col for col in old if col != "split"]
            if missing := sorted(set(old) - set(new)):
                failures[name] = {"missing_columns": missing}
                continue
            lost = [col for col in old if col not in keys]
            if name in {"price_samples", "training_samples"}:
                # 多期限视图的两侧按同一主键顺序读取，避免反复展开整张视图。
                if examples := _view_gaps(db, name, keys, lost):
                    failures[name] = {"examples": examples}
                continue
            key = ", ".join(f"p.{quote(col)}" for col in keys)
            joined = ", ".join(quote(col) for col in keys)
            first = quote(keys[0])
            lost_flags = [
                f"(p.{quote(col)} IS NOT NULL AND c.{quote(col)} IS NULL)"
                for col in lost
            ]
            status = f"c.{first} IS NULL"
            if name == "daily_samples":
                status += (
                    " OR (p.can_open_position = 1 AND c.can_open_position IS NOT 1)"
                )
                for position, column in enumerate(lost):
                    if column == "next_open_date" or column.startswith("end_"):
                        lost_flags[position] = (
                            f"(p.{quote(column)} IS NOT NULL AND c.{quote(column)} IS NOT p.{quote(column)})"
                        )
            where = " OR ".join([status, *lost_flags])
            select = ", ".join([key, f"(c.{first} IS NULL)", *lost_flags])
            query = f"""
                SELECT {select} FROM previous.{quote(name)} AS p
                LEFT JOIN main.{quote(name)} AS c USING ({joined})
                WHERE {where} LIMIT 20
            """
            examples = []
            for row in db.execute(query):
                values = dict(zip(keys, row[: len(keys)]))
                missing_row, *flags = row[len(keys) :]
                values["reason"] = (
                    "missing_row" if missing_row else "field_or_membership_unavailable"
                )
                values["fields"] = (
                    [col for col, flag in zip(lost, flags) if flag]
                    if not missing_row
                    else []
                )
                examples.append(values)
            if examples:
                failures[name] = {"examples": examples}
    return failures

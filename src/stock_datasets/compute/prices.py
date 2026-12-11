"""构建行情类型的逐日事实，保留缺值、停牌和成员身份。"""

import csv
import json
import math
import sqlite3
from collections import defaultdict
from contextlib import closing

from stock_datasets.snapshots.layout import DATABASE, MEMBERSHIP


def number(value):
    if value in (None, ""):
        return None
    try:
        result = float(value)
    except (ValueError, TypeError):
        return None
    return result if math.isfinite(result) else None


def build_prices(directory, settings):
    calendar = json.loads((directory / "trading-calendar.json").read_bytes())[
        "trading_days"
    ]
    days = [day for day in calendar if settings["start"] <= day <= settings["end"]]
    if not days:
        raise ValueError(
            "The observation period contains no verified trading sessions."
        )
    listing = {
        row["code"]: row
        for row in json.loads((directory / "baostock-listing.json").read_bytes())
        if row["type"] == "1"
    }
    membership = defaultdict(list)
    with (directory / MEMBERSHIP).open(encoding="utf-8-sig") as stream:
        for row in csv.DictReader(stream):
            membership[row["code"]].append((row["start_date"], row["end_date"]))
    target = directory / DATABASE
    scratch = target.with_suffix(".part")
    scratch.unlink(missing_ok=True)
    with closing(sqlite3.connect(scratch)) as db, db:
        db.executescript("""
            CREATE TABLE securities (
                code TEXT PRIMARY KEY, name TEXT, listed_on TEXT, delisted_on TEXT
            ) WITHOUT ROWID;
            CREATE TABLE price_observations (
                code TEXT, day TEXT, open REAL, high REAL, low REAL, close REAL,
                volume REAL, amount REAL, tradestatus TEXT, pool_member INTEGER NOT NULL,
                status TEXT NOT NULL, PRIMARY KEY(code,day)
            ) WITHOUT ROWID;
        """)
        for code in settings["symbols"]:
            market = "sh" if code.startswith("6") else "sz"
            security = listing[f"{market}.{code}"]
            db.execute(
                "INSERT INTO securities VALUES (?,?,?,?)",
                (
                    code,
                    security.get("code_name"),
                    security["ipoDate"],
                    security["outDate"] or None,
                ),
            )
            path = directory / "daily" / f"{market}.{code}.json"
            payload = (
                json.loads(path.read_bytes())
                if path.is_file()
                else {"fields": [], "rows": []}
            )
            history = {
                row[0]: dict(zip(payload["fields"], row)) for row in payload["rows"]
            }
            for day in days:
                if day < security["ipoDate"] or (
                    security["outDate"] and day >= security["outDate"]
                ):
                    continue
                row = history.get(day, {})
                prices = [
                    number(row.get(field))
                    for field in ("open", "high", "low", "close", "volume", "amount")
                ]
                traded = row.get("tradestatus")
                status = (
                    "suspended"
                    if traded == "0"
                    else "available"
                    if row
                    else "price_unavailable"
                )
                member = any(
                    first <= day and (not last or day < last)
                    for first, last in membership[code]
                )
                db.execute(
                    "INSERT INTO price_observations VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (code, day, *prices, traded, int(member), status),
                )
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("Price database integrity validation failed.")
    scratch.replace(target)
    return target

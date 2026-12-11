"""生成完整缺口明细，正常市场状态与资料缺失分别计数。"""

import csv
import json
import sqlite3
from collections import Counter
from contextlib import closing

from stock_datasets.quality.coverage import iter_range_gaps
from stock_datasets.runtime.files import atomic_json
from stock_datasets.snapshots.comparison import read_db
from stock_datasets.snapshots.files import fingerprint
from stock_datasets.snapshots.layout import DATABASE, RELEASE_AUDIT

GAP_FIELDS = ("code", "day", "field", "horizon", "reason", "source")


def price_gaps(database, kind):
    table = "price_observations" if kind == "prices" else "observation_facts"
    with closing(read_db(database)) as db:
        for field in ("open", "high", "low", "close", "volume", "amount"):
            invalid = f"{field} IS NULL OR {field} < 0"
            if field in {"open", "high", "low", "close"}:
                invalid = f"{field} IS NULL OR {field} <= 0"
            for code, day in db.execute(f"""SELECT code,day FROM {table}
                WHERE coalesce(tradestatus,'') <> '0' AND ({invalid}) ORDER BY code,day"""):
                yield {
                    "code": code,
                    "day": day,
                    "field": field,
                    "horizon": None,
                    "reason": "price_unavailable",
                    "source": "BaoStock daily history",
                }
        for code, day in db.execute(
            f"SELECT code,day FROM {table} WHERE tradestatus IS NULL ORDER BY code,day"
        ):
            yield {
                "code": code,
                "day": day,
                "field": "tradestatus",
                "horizon": None,
                "reason": "trading_status_unavailable",
                "source": "BaoStock daily history",
            }


def collect_gaps(directory, settings, selection, collection_errors):
    database = directory / DATABASE
    yield from price_gaps(database, settings["dataset_type"])
    if settings["dataset_type"] == "comprehensive":
        for gap in iter_range_gaps(database, full_tracking=True):
            yield {**gap, "source": "dataset calculation and disclosure evidence"}
    for code, reason in selection.get("rejected", {}).items():
        yield {
            "code": code,
            "day": None,
            "field": "security_identity",
            "horizon": None,
            "reason": reason,
            "source": "stock pool and BaoStock security metadata",
        }
    for name, error in collection_errors.items():
        yield {
            "code": None,
            "day": None,
            "field": name,
            "horizon": None,
            "reason": error,
            "source": "collection stage log",
        }
    if selection.get("coverage_gaps"):
        for first, last in selection["coverage_gaps"]:
            yield {
                "code": None,
                "day": first,
                "field": "constituents",
                "horizon": None,
                "reason": f"Constituents are not verified through {last}.",
                "source": "index membership evidence",
            }
    for reason in selection.get("source_gaps", []):
        yield {
            "code": None,
            "day": None,
            "field": "constituent_source",
            "horizon": None,
            "reason": reason,
            "source": "index membership evidence",
        }


def assess(directory, settings, selection, collection_errors):
    database = directory / DATABASE
    with closing(sqlite3.connect(database)) as db, db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS data_gaps (
                code TEXT, day TEXT, field TEXT NOT NULL, horizon INTEGER, reason TEXT NOT NULL, source TEXT
            );
            DELETE FROM data_gaps;
        """)
        db.executemany(
            "INSERT INTO data_gaps VALUES (?,?,?,?,?,?)",
            (
                tuple(gap.get(key) for key in GAP_FIELDS)
                for gap in collect_gaps(
                    directory, settings, selection, collection_errors
                )
            ),
        )
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("Dataset integrity validation failed.")
    counts = Counter()
    examples = []
    path = directory / "data-gaps.csv"
    with (
        closing(read_db(database)) as db,
        path.open("w", encoding="utf-8-sig", newline="") as stream,
    ):
        writer = csv.writer(stream)
        writer.writerow(GAP_FIELDS)
        for row in db.execute(
            "SELECT code,day,field,horizon,reason,source FROM data_gaps ORDER BY code,day,field,horizon"
        ):
            writer.writerow(row)
            counts[row[2]] += 1
            if len(examples) < 20:
                examples.append(dict(zip(GAP_FIELDS, row)))
        stream.flush()
        table = (
            "price_observations"
            if settings["dataset_type"] == "prices"
            else "daily_samples"
        )
        rows, first, last = db.execute(
            f"SELECT count(*),min(day),max(day) FROM {table}"
        ).fetchone()
        observed_codes = {
            row[0] for row in db.execute(f"SELECT DISTINCT code FROM {table}")
        }
        report = {
            "release_ready": not counts,
            "release_blockers": ["data_gaps"] if counts else [],
            "type": settings["dataset_type"],
            "tracking_scope": "full",
            "observation_rows": rows,
            "observation_start": first,
            "observation_end": last,
            "selected_symbols": len(settings["symbols"]),
            "without_observations": sorted(set(settings["symbols"]) - observed_codes),
            "gap_count": sum(counts.values()),
            "gaps_by_field": dict(counts),
            "examples": examples,
            "gap_file": path.name,
            "gap_sha256": fingerprint(path),
            "selection": selection,
        }
        if settings["dataset_type"] == "comprehensive":
            report["training_rows_by_horizon"] = dict(
                db.execute(
                    "SELECT horizon,count(*) FROM training_samples GROUP BY horizon"
                )
            )
            report["label_status"] = [
                {"day": day, "horizon": horizon, "status": status, "rows": count}
                for day, horizon, status, count in db.execute(
                    "SELECT day,horizon,status,candidate_rows FROM label_maturity"
                )
            ]
    old_audit = directory / RELEASE_AUDIT
    if old_audit.is_file():
        previous = json.loads(old_audit.read_bytes())
        if "model_eligibility" in previous:
            report["model_audit"] = previous
        elif "model_audit" in previous:
            report["model_audit"] = previous["model_audit"]
    atomic_json(old_audit, report)
    return report

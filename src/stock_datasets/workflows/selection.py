"""复用数据仓来源，准备证券、日历及两种指数成员选择。"""

import csv
import json
from datetime import date, datetime, timedelta
from hashlib import sha256

from stock_datasets.runtime.files import atomic_json
from stock_datasets.snapshots.evidence import archive_selection_sources
from stock_datasets.snapshots.layout import (
    MEMBERSHIP,
)
from stock_datasets.sources.indices.current import current_members
from stock_datasets.sources.indices.selection import historical_members


def prepare_selection(
    request, directory, cache, days, catalog, *, offline=False, frozen_current=False
):
    from stock_datasets.universe.indices import resolve

    start, end = request["start"], request["end"]
    rejected = {}
    if request["input"] == "file":
        intervals = request["pool"]["intervals"]
        rejected.update(request["pool"]["rejected"])
        evidence = {
            "mode": "file",
            "sources": [{"provider": "user_file"}],
            "dated": request["pool"]["dated"],
        }
    else:
        pack = resolve(request["index"], catalog)
        if request["mode"] == "current":
            snapshot = current_members(
                pack, directory, offline=offline or frozen_current
            )
            stop = (date.fromisoformat(end) + timedelta(days=1)).isoformat()
            intervals = [(code, start, stop) for code in snapshot["members"]]
            evidence = {
                **snapshot,
                "mode": "current",
                "membership_semantics": "fixed_selection",
            }
        else:
            history, evidence = historical_members(
                pack, cache, start, end, days, offline=offline
            )
            selected = {
                code
                for code, first, last in history
                if first <= end and (not last or last > start)
            }
            intervals = [row for row in history if row[0] in selected]
            evidence = {**evidence, "mode": "historical"}
            lower, upper = evidence["coverage"]
            gaps = []
            if start < lower:
                gaps.append(
                    [start, (date.fromisoformat(lower) - timedelta(days=1)).isoformat()]
                )
            if end > upper:
                gaps.append(
                    [(date.fromisoformat(upper) + timedelta(days=1)).isoformat(), end]
                )
            evidence["coverage_gaps"] = gaps
    if request["input"] == "index":
        evidence["name"] = pack["name"]
        evidence = archive_selection_sources(evidence, cache, directory)
    securities = {
        row["code"]: row
        for row in json.loads((directory / "baostock-listing.json").read_bytes())
        if row["type"] == "1" and row["code"].startswith(("sh.", "sz."))
    }
    selected = set()
    for code in {row[0] for row in intervals}:
        symbol = f"{'sh' if code.startswith('6') else 'sz'}.{code}"
        if symbol not in securities or not securities[symbol].get("ipoDate"):
            rejected[code] = (
                "Shanghai/Shenzhen A-share identity or listing date could not be verified."
            )
        else:
            selected.add(code)
    if not selected:
        raise ValueError("No verified Shanghai or Shenzhen A shares were selected.")
    path = directory / MEMBERSHIP
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("code", "start_date", "end_date"))
        writer.writerows(sorted(row for row in intervals if row[0] in selected))
    evidence.update(
        symbols=sorted(selected),
        rejected=rejected,
        membership_sha256=sha256(path.read_bytes()).hexdigest(),
        fetched_at=evidence.get("fetched_at", datetime.now().astimezone().isoformat()),
    )
    atomic_json(directory / "selection.json", evidence)
    return evidence

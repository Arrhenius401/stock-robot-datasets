import json
import sys

from stock_datasets.runtime.clock import now
from stock_datasets.runtime.files import atomic_json
from stock_datasets.snapshots.files import fingerprint
from stock_datasets.snapshots.layout import (
    DATABASE,
    RELEASE_AUDIT,
)


def write_manifest(state, work, settings, report, accepted):
    acceptance = None
    if accepted and report["gap_count"]:
        existing = work / "accepted-gaps.json"
        acceptance = json.loads(existing.read_bytes()) if existing.is_file() else {}
        if (
            acceptance.get("gap_sha256") != report["gap_sha256"]
            or acceptance.get("version") != state["version"]
        ):
            acceptance = {
                "accepted_at": now(),
                "version": state["version"],
                "gap_sha256": report["gap_sha256"],
                "gap_count": report["gap_count"],
            }
        atomic_json(work / "accepted-gaps.json", acceptance)
    manifest = {
        "kind": settings["dataset_type"],
        "managed_request": True,
        "request": state["request"],
        "dataset_id": state["dataset_id"],
        "version": state["version"],
        "settings": settings,
        "status": "ready_with_gaps"
        if accepted and report["gap_count"]
        else "ready"
        if accepted
        else "incomplete",
        "database_sha256": fingerprint(work / DATABASE),
        "source_manifest_sha256": fingerprint(work / "sources.json"),
        "release_audit_sha256": fingerprint(work / RELEASE_AUDIT),
        "gap_sha256": report["gap_sha256"],
        "gap_count": report["gap_count"],
        "created_at": state["created_at"],
        "python": sys.version,
        "observation_rows": report["observation_rows"],
        "observation_start": report["observation_start"],
        "observation_end": report["observation_end"],
        "training_rows_by_horizon": report.get("training_rows_by_horizon", {}),
        "accepted_gaps": acceptance,
        "label_basis": "Unadjusted price return: next-session open to the Nth-session close; cash dividends, share distributions and costs excluded.",
    }
    manifest["computation"] = state["computation"]
    atomic_json(work / "manifest.json", manifest)
    return manifest

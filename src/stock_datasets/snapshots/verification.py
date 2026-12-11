"""核对冻结输入、快照摘要及交付状态。"""

import json
from contextlib import closing

from stock_datasets.snapshots.comparison import read_db
from stock_datasets.snapshots.files import fingerprint, verify_inputs
from stock_datasets.snapshots.layout import RELEASE_AUDIT, artifact


def verify_snapshot(database, *, require_release=True):
    database = database.resolve(strict=True)
    directory = database.parent
    manifest_file = directory / "manifest.json"
    manifest = json.loads(manifest_file.read_bytes())
    audit_file = artifact(directory, RELEASE_AUDIT)
    audit = json.loads(audit_file.read_bytes())
    accepted_release = (
        manifest.get("managed_request")
        and manifest.get("status") == "ready_with_gaps"
        and audit.get("gap_count", 0) > 0
        and audit.get("release_blockers") == ["data_gaps"]
    )
    if (
        require_release
        and not accepted_release
        and (audit.get("release_ready") is not True or audit.get("release_blockers"))
    ):
        raise ValueError(f"发布审计未通过：{audit.get('release_blockers')}")
    actual_sha = fingerprint(database)
    if actual_sha != manifest["database_sha256"] or fingerprint(
        audit_file
    ) != manifest.get("release_audit_sha256"):
        raise ValueError("候选库或发布审计与构建清单摘要不一致")
    sources = directory / "sources.json"
    if fingerprint(sources) != manifest["source_manifest_sha256"]:
        raise ValueError("候选库来源清单摘要不一致")
    if manifest.get("managed_request"):
        gap_file = directory / "data-gaps.csv"
        gap_sha = fingerprint(gap_file)
        if gap_sha != manifest["gap_sha256"] or gap_sha != audit["gap_sha256"]:
            raise ValueError("Dataset gaps do not match their recorded digest.")
        if manifest["kind"] != manifest["settings"]["dataset_type"]:
            raise ValueError("Dataset type does not match the frozen configuration.")
        if require_release and manifest["status"] not in {"ready", "ready_with_gaps"}:
            raise ValueError("The managed dataset has not been finalized.")
        if manifest["status"] == "ready_with_gaps":
            acceptance = json.loads((directory / "accepted-gaps.json").read_bytes())
            if (
                acceptance != manifest.get("accepted_gaps")
                or (
                    audit.get("accepted_gaps") is not None
                    and acceptance != audit["accepted_gaps"]
                )
                or acceptance["gap_sha256"] != gap_sha
                or acceptance["version"] != manifest["version"]
                or acceptance["gap_count"] != audit["gap_count"]
            ):
                raise ValueError("Gap acceptance does not match this dataset version.")
        elif require_release and audit["gap_count"]:
            raise ValueError("The dataset has unaccepted gaps.")
    inputs = json.loads(sources.read_bytes())
    verify_inputs(directory, inputs["inputs"])
    verify_inputs(directory / "model-source", inputs["model_files"])
    if builder_files := inputs.get("builder_files"):
        verify_inputs(directory / "builder-source", builder_files)
    with closing(read_db(database)) as db:
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("候选库 SQLite 完整性检查失败")
        required = {
            "daily_samples",
            "label_maturity",
            "training_candidates",
            "training_samples",
        }
        if manifest.get("managed_request"):
            if manifest["kind"] == "prices":
                required = {"price_observations", "securities"}
            required.add("data_gaps")
            if (
                db.execute("SELECT count(*) FROM data_gaps").fetchone()[0]
                != audit["gap_count"]
            ):
                raise ValueError("The database gap count does not match the audit.")
        installed = {name for (name,) in db.execute("SELECT name FROM sqlite_schema")}
        if not required <= installed:
            raise ValueError("候选库缺少训练记录或标签到期结构")
    return manifest, audit, actual_sha

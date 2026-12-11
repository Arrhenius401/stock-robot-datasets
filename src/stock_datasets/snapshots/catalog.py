"""校验候选数据并原子切换当前数据集。"""

import json
import os
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

from stock_datasets.quality.coverage import new_range_gaps
from stock_datasets.runtime.files import atomic_json
from stock_datasets.runtime.locks import collection_lock
from stock_datasets.snapshots.comparison import coverage_regressions
from stock_datasets.snapshots.files import fingerprint
from stock_datasets.snapshots.layout import RELEASE_AUDIT, index_identity, registry
from stock_datasets.snapshots.verification import verify_snapshot

AUDIT_NAME = RELEASE_AUDIT

def publish_managed(
    catalog, index, database, manifest, actual_sha, *, restore_sha=None
):
    if index != manifest["dataset_id"]:
        raise ValueError("The publication target does not match the dataset request.")
    if restore_sha and actual_sha != restore_sha.lower():
        raise ValueError("The restored database does not match its archived digest.")
    catalog = catalog.resolve()
    catalog.parent.mkdir(parents=True, exist_ok=True)
    with collection_lock(catalog.parent, f"publish-{catalog.name}"):
        document: dict[str, Any] = (
            json.loads(catalog.read_bytes()) if catalog.is_file() else {"datasets": []}
        )
        matches = [entry for entry in document["datasets"] if entry["index"] == index]
        if len(matches) > 1:
            raise ValueError("The catalog has duplicate entries for this dataset.")
        previous = matches[0] if matches else None
        if previous and previous.get("request") != manifest["request"]:
            raise ValueError(
                "The registered dataset has a different normalized request."
            )
        if previous and restore_sha:
            raise ValueError("This dataset is already registered.")
        entry = {
            "index": index,
            "name": index,
            "request": manifest["request"],
            "type": manifest["kind"],
            "status": manifest["status"],
            "version": manifest["version"],
            "start": manifest["settings"]["start"],
            "end": manifest["settings"]["end"],
            "horizons": manifest["settings"]["horizons"],
            "gap_count": manifest["gap_count"],
            "database": Path(os.path.relpath(database, catalog.parent)).as_posix(),
            "manifest": Path(
                os.path.relpath(database.parent / "manifest.json", catalog.parent)
            ).as_posix(),
            "database_sha256": actual_sha,
            "eligible": manifest.get("training_rows_by_horizon", {}),
        }
        versions = list(previous.get("versions", [])) if previous else []
        if previous and previous["version"] != entry["version"]:
            versions.append(
                {key: value for key, value in previous.items() if key != "versions"}
            )
        entry["versions"] = list(
            {
                item["version"]: item
                for item in versions
                if item["version"] != entry["version"]
            }.values()
        )
        document["datasets"] = [
            item for item in document["datasets"] if item["index"] != index
        ] + [entry]
        document["updated"] = datetime.now().astimezone().date().isoformat()
        atomic_json(catalog, document)
    return entry

def publish(catalog, index, database, *, restore_sha=None):
    database = database.resolve(strict=True)
    manifest_file = database.parent / "manifest.json"
    manifest, audit, actual_sha = verify_snapshot(database)
    if manifest.get("managed_request"):
        return publish_managed(
            catalog, index, database, manifest, actual_sha, restore_sha=restore_sha
        )
    catalog = catalog.resolve(strict=restore_sha is None)
    settings = manifest["settings"]
    if restore_sha and actual_sha != restore_sha.lower():
        raise ValueError("待恢复快照与归档登记的 SHA-256 不一致")

    with collection_lock(catalog.parent, f"publish-{catalog.name}"):
        document: dict[str, Any] = (
            json.loads(catalog.read_bytes()) if catalog.is_file() else {"datasets": []}
        )
        matches = [item for item in document["datasets"] if item["index"] == index]
        if len(matches) > 1:
            raise ValueError(f"快照目录中的数据集标识重复：{index}")
        if matches:
            if restore_sha:
                raise ValueError(f"快照目录已有数据集 {index}，更新数据请使用 publish")
            entry = matches[0]
            previous = (catalog.parent / entry["database"]).resolve(strict=True)
            previous_manifest = json.loads(
                (catalog.parent / entry["manifest"]).read_bytes()
            )
            previous_settings = previous_manifest["settings"]
            previous_sha = entry.get(
                "database_sha256", previous_manifest["database_sha256"]
            )
            if fingerprint(previous) != previous_sha.lower():
                raise ValueError("当前快照与登记摘要不一致，请先核对迁移记录")
            if (
                index_identity(settings) != index_identity(previous_settings)
                or settings["benchmark"] != previous_settings["benchmark"]
                or settings["start"] > entry["start"]
                or settings["end"] < entry["end"]
                or settings["quote_end"] < previous_settings["quote_end"]
                or not set(entry["horizons"]) <= set(settings["horizons"])
            ):
                raise ValueError("候选库的股票池、观察日期或预测期限与当前数据集不兼容")
            expands_range = (
                settings["start"] < entry["start"] or settings["end"] > entry["end"]
            )
            if expands_range and not settings.get("index_membership"):
                raise ValueError("延长观察期需要覆盖新增日期的历史成分核验清单")
            regressions = coverage_regressions(previous, database)
            gaps = new_range_gaps(database, entry["start"], entry["end"], previous)
        else:
            definition = registry()["datasets"].get(index)
            if not definition or definition["index"] != index_identity(settings):
                raise ValueError(f"请先登记数据集的配置和对应指数：{index}")
            if (
                not restore_sha
                and audit.get("pool_validation", {}).get("index") != definition["index"]
            ):
                raise ValueError("首次发布需要经过验收的指数成分清单")
            entry = {"index": index, "name": definition["name"]}
            document["datasets"].append(entry)
            regressions = {}
            gaps = [] if restore_sha else new_range_gaps(database)
        if regressions or gaps:
            report = {"coverage_regressions": regressions, "new_range_gaps": gaps}
            raise ValueError(
                f"候选库有数据退化或未解释缺口：{json.dumps(report, ensure_ascii=False)}"
            )

        entry.update(
            {
                "database": Path(os.path.relpath(database, catalog.parent)).as_posix(),
                "manifest": Path(
                    os.path.relpath(manifest_file, catalog.parent)
                ).as_posix(),
                "database_sha256": actual_sha,
                "version": database.parent.name,
                "start": settings["start"],
                "end": settings["end"],
                "horizons": settings["horizons"],
                "eligible": manifest.get(
                    "training_rows_by_horizon", manifest.get("eligible")
                ),
            }
        )
        document["updated"] = datetime.now().astimezone().date().isoformat()
        with NamedTemporaryFile(
            dir=catalog.parent, mode="w", encoding="utf-8", delete=False
        ) as staged:
            temporary = Path(staged.name)
            json.dump(document, staged, ensure_ascii=False, indent=2)
            staged.write("\n")
        try:
            temporary.replace(catalog)
        finally:
            temporary.unlink(missing_ok=True)
    return entry

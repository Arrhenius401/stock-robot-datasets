"""校验候选数据并原子切换当前数据集。"""

import hashlib
import json
import os
from contextlib import closing
from datetime import datetime
from itertools import islice
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

from .collection_cache import atomic_json, collection_lock
from .dataset_layout import RELEASE_AUDIT, artifact, index_identity, registry
from .snapshot_comparison import coverage_regressions, read_db

AUDIT_NAME = RELEASE_AUDIT


def fingerprint(path):
    with path.open("rb") as content:
        return hashlib.file_digest(content, "sha256").hexdigest()


def verify_inputs(directory, files):
    for relative, expected in files.items():
        path = (directory / relative).resolve(strict=True)
        if not path.is_relative_to(directory) or fingerprint(path) != expected:
            raise ValueError(f"构建输入摘要不符：{relative}")


def iter_range_gaps(database, previous_start=None, previous_end=None, previous=None, *, full_tracking=False):
    """按字段找出新增且没有证据说明的缺口。"""
    with closing(read_db(database)) as db:
        columns = {row[1] for row in db.execute("PRAGMA table_info(daily_model_eligibility)")}
        horizons = sorted(int(name[4:]) for name in columns if name.startswith("end_") and name[4:].isdigit())
        old_horizons = set()
        if previous:
            db.execute("ATTACH DATABASE ? AS previous", (previous.as_uri() + "?mode=ro",))
            old_columns = {row[1] for row in db.execute("PRAGMA previous.table_info(daily_model_eligibility)")}
            old_horizons = {h for h in horizons if f"return_{h}" in old_columns}

        baseline = (
            "LEFT JOIN previous.daily_model_eligibility AS p ON p.code=s.code AND p.day=s.day"
            if previous else ""
        )
        new_day = (
            "(s.day < :start OR s.day > :end OR p.can_open_position IS NOT 1)"
            if previous else "1"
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
                if horizon in old_horizons else ""
            )
            scope = (
                f"({new_day} OR p_m.status='pending_maturity')"
                if horizon in old_horizons else "1"
            )
            lost_date = (
                f"(p_m.expected_end_day IS NOT NULL AND "
                f"coalesce(s.end_{horizon}, m.expected_end_day) IS NOT p_m.expected_end_day)"
                if horizon in old_horizons else "0"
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
        gaps = db.execute(" UNION ALL ".join(fields), {
            "start": previous_start, "end": previous_end,
        })
        for row in gaps:
            yield dict(zip(("code", "day", "horizon", "field", "reason"), row))


def new_range_gaps(database, previous_start=None, previous_end=None, previous=None):
    return list(islice(iter_range_gaps(database, previous_start, previous_end, previous), 20))


def verify_snapshot(database, *, require_release=True):
    database = database.resolve(strict=True)
    directory = database.parent
    manifest_file = directory / "manifest.json"
    manifest = json.loads(manifest_file.read_bytes())
    audit_file = artifact(directory, RELEASE_AUDIT)
    audit = json.loads(audit_file.read_bytes())
    accepted_release = (manifest.get("managed_request") and manifest.get("status") == "ready_with_gaps"
                        and audit.get("gap_count", 0) > 0 and audit.get("release_blockers") == ["data_gaps"])
    if require_release and not accepted_release and (audit.get("release_ready") is not True or audit.get("release_blockers")):
        raise ValueError(f"发布审计未通过：{audit.get('release_blockers')}")
    actual_sha = fingerprint(database)
    if actual_sha != manifest["database_sha256"] or fingerprint(audit_file) != manifest.get("release_audit_sha256"):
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
            if (acceptance != manifest.get("accepted_gaps")
                    or (audit.get("accepted_gaps") is not None and acceptance != audit["accepted_gaps"])
                    or acceptance["gap_sha256"] != gap_sha or acceptance["version"] != manifest["version"]
                    or acceptance["gap_count"] != audit["gap_count"]):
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
        required = {"daily_samples", "label_maturity", "training_candidates", "training_samples"}
        if manifest.get("managed_request"):
            if manifest["kind"] == "prices":
                required = {"price_observations", "securities"}
            required.add("data_gaps")
            if db.execute("SELECT count(*) FROM data_gaps").fetchone()[0] != audit["gap_count"]:
                raise ValueError("The database gap count does not match the audit.")
        installed = {name for (name,) in db.execute("SELECT name FROM sqlite_schema")}
        if not required <= installed:
            raise ValueError("候选库缺少训练记录或标签到期结构")
    return manifest, audit, actual_sha


def publish_managed(catalog, index, database, manifest, actual_sha, *, restore_sha=None):
    if index != manifest["dataset_id"]:
        raise ValueError("The publication target does not match the dataset request.")
    if restore_sha and actual_sha != restore_sha.lower():
        raise ValueError("The restored database does not match its archived digest.")
    catalog = catalog.resolve()
    catalog.parent.mkdir(parents=True, exist_ok=True)
    with collection_lock(catalog.parent, f"publish-{catalog.name}"):
        document: dict[str, Any] = json.loads(catalog.read_bytes()) if catalog.is_file() else {"datasets": []}
        matches = [entry for entry in document["datasets"] if entry["index"] == index]
        if len(matches) > 1:
            raise ValueError("The catalog has duplicate entries for this dataset.")
        previous = matches[0] if matches else None
        if previous and previous.get("request") != manifest["request"]:
            raise ValueError("The registered dataset has a different normalized request.")
        if previous and restore_sha:
            raise ValueError("This dataset is already registered.")
        entry = {"index": index, "name": index, "request": manifest["request"], "type": manifest["kind"],
                 "status": manifest["status"], "version": manifest["version"],
                 "start": manifest["settings"]["start"], "end": manifest["settings"]["end"],
                 "horizons": manifest["settings"]["horizons"], "gap_count": manifest["gap_count"],
                 "database": Path(os.path.relpath(database, catalog.parent)).as_posix(),
                 "manifest": Path(os.path.relpath(database.parent / "manifest.json", catalog.parent)).as_posix(),
                 "database_sha256": actual_sha, "eligible": manifest.get("training_rows_by_horizon", {})}
        versions = list(previous.get("versions", [])) if previous else []
        if previous and previous["version"] != entry["version"]:
            versions.append({key: value for key, value in previous.items() if key != "versions"})
        entry["versions"] = list({item["version"]: item for item in versions
                                  if item["version"] != entry["version"]}.values())
        document["datasets"] = [item for item in document["datasets"] if item["index"] != index] + [entry]
        document["updated"] = datetime.now().astimezone().date().isoformat()
        atomic_json(catalog, document)
    return entry


def publish(catalog, index, database, *, restore_sha=None):
    database = database.resolve(strict=True)
    manifest_file = database.parent / "manifest.json"
    manifest, audit, actual_sha = verify_snapshot(database)
    if manifest.get("managed_request"):
        return publish_managed(catalog, index, database, manifest, actual_sha, restore_sha=restore_sha)
    catalog = catalog.resolve(strict=restore_sha is None)
    settings = manifest["settings"]
    if restore_sha and actual_sha != restore_sha.lower():
        raise ValueError("待恢复快照与归档登记的 SHA-256 不一致")

    with collection_lock(catalog.parent, f"publish-{catalog.name}"):
        document: dict[str, Any] = json.loads(catalog.read_bytes()) if catalog.is_file() else {"datasets": []}
        matches = [item for item in document["datasets"] if item["index"] == index]
        if len(matches) > 1:
            raise ValueError(f"快照目录中的数据集标识重复：{index}")
        if matches:
            if restore_sha:
                raise ValueError(f"快照目录已有数据集 {index}，更新数据请使用 publish")
            entry = matches[0]
            previous = (catalog.parent / entry["database"]).resolve(strict=True)
            previous_manifest = json.loads((catalog.parent / entry["manifest"]).read_bytes())
            previous_settings = previous_manifest["settings"]
            previous_sha = entry.get("database_sha256", previous_manifest["database_sha256"])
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
            expands_range = settings["start"] < entry["start"] or settings["end"] > entry["end"]
            if expands_range and not settings.get("index_membership"):
                raise ValueError("延长观察期需要覆盖新增日期的历史成分核验清单")
            regressions = coverage_regressions(previous, database)
            gaps = new_range_gaps(database, entry["start"], entry["end"], previous)
        else:
            definition = registry()["datasets"].get(index)
            if not definition or definition["index"] != index_identity(settings):
                raise ValueError(f"请先登记数据集的配置和对应指数：{index}")
            if not restore_sha and audit.get("pool_validation", {}).get("index") != definition["index"]:
                raise ValueError("首次发布需要经过验收的指数成分清单")
            entry = {"index": index, "name": definition["name"]}
            document["datasets"].append(entry)
            regressions = {}
            gaps = [] if restore_sha else new_range_gaps(database)
        if regressions or gaps:
            report = {"coverage_regressions": regressions, "new_range_gaps": gaps}
            raise ValueError(f"候选库有数据退化或未解释缺口：{json.dumps(report, ensure_ascii=False)}")

        entry.update({
            "database": Path(os.path.relpath(database, catalog.parent)).as_posix(),
            "manifest": Path(os.path.relpath(manifest_file, catalog.parent)).as_posix(),
            "database_sha256": actual_sha,
            "version": database.parent.name,
            "start": settings["start"],
            "end": settings["end"],
            "horizons": settings["horizons"],
            "eligible": manifest.get("training_rows_by_horizon", manifest.get("eligible")),
        })
        document["updated"] = datetime.now().astimezone().date().isoformat()
        with NamedTemporaryFile(dir=catalog.parent, mode="w", encoding="utf-8", delete=False) as staged:
            temporary = Path(staged.name)
            json.dump(document, staged, ensure_ascii=False, indent=2)
            staged.write("\n")
        try:
            temporary.replace(catalog)
        finally:
            temporary.unlink(missing_ok=True)
    return entry

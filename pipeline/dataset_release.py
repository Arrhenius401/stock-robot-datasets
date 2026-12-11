"""校验候选数据并原子切换当前数据集。"""

import hashlib
import json
import os
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

from .collection_cache import collection_lock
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


def new_range_gaps(database, previous_start=None, previous_end=None, previous=None):
    """固定范围内保留既有缺口，新增观察日须能解释每个排除项。"""
    with closing(read_db(database)) as db:
        if previous:
            db.execute("ATTACH DATABASE ? AS previous", (previous.as_uri() + "?mode=ro",))
            previous_maturity = "previous.label_maturity"
        else:
            previous_maturity = "(SELECT day, horizon, status, expected_end_day FROM label_maturity WHERE 0)"
        gaps = db.execute(f"""
            SELECT c.code, c.day, c.horizon, c.status
            FROM training_candidates AS c
            LEFT JOIN {previous_maturity} AS p USING (day, horizon)
            LEFT JOIN main.label_maturity AS m USING (day, horizon)
            WHERE ((
                ? IS NULL OR c.day < ? OR c.day > ?
                OR (p.status = 'pending_maturity' AND c.end_day IS NOT NULL AND c.stock_return IS NULL)
                OR (p.status = 'pending_maturity' AND m.status IN ('label_calendar_unavailable', 'matured_quote_missing'))
            )
              AND c.status NOT IN ('eligible', 'pending_maturity')
              AND NOT EXISTS (
                  SELECT 1 FROM daily_data_exclusions AS x
                  WHERE x.code = c.code AND x.day = c.day
                    AND (
                      (x.status IN ('suspended', 'delisted') AND (
                          (c.status = 'signal_close_unavailable' AND x.field = 'signal_close')
                          OR (c.status = 'next_open_unavailable' AND x.field = 'next_open')
                          OR (c.status = 'window_close_unavailable' AND x.field = 'exit_close_' || c.horizon)
                      ))
                      OR (c.status = 'missing_score' AND x.status IN ('not_applicable', 'history_shortfall'))
                    )
              ))
              OR (p.expected_end_day IS NOT NULL AND c.end_day IS NULL AND m.expected_end_day IS NULL)
            LIMIT 20
        """, (previous_start, previous_start, previous_end)).fetchall()
    return [dict(zip(("code", "day", "horizon", "reason"), row)) for row in gaps]


def publish(catalog, index, database):
    catalog = catalog.resolve(strict=True)
    database = database.resolve(strict=True)
    directory = database.parent
    manifest_file = directory / "manifest.json"
    manifest = json.loads(manifest_file.read_bytes())
    settings = manifest["settings"]
    audit_file = artifact(directory, RELEASE_AUDIT)
    audit = json.loads(audit_file.read_bytes())
    if audit.get("release_ready") is not True or audit.get("release_blockers"):
        raise ValueError(f"发布审计未通过：{audit.get('release_blockers')}")
    actual_sha = fingerprint(database)
    if actual_sha != manifest["database_sha256"] or fingerprint(audit_file) != manifest.get("release_audit_sha256"):
        raise ValueError("候选库或发布审计与构建清单摘要不一致")
    sources = directory / "sources.json"
    if fingerprint(sources) != manifest["source_manifest_sha256"]:
        raise ValueError("候选库来源清单摘要不一致")
    inputs = json.loads(sources.read_bytes())
    verify_inputs(directory, inputs["inputs"])
    verify_inputs(directory / "model-source", inputs["model_files"])
    with closing(read_db(database)) as db:
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("候选库 SQLite 完整性检查失败")
        required = {"daily_samples", "label_maturity", "training_candidates", "training_samples"}
        installed = {name for (name,) in db.execute("SELECT name FROM sqlite_schema")}
        if not required <= installed:
            raise ValueError("候选库缺少训练记录或标签到期结构")

    with collection_lock(catalog.parent, f"publish-{catalog.name}"):
        document = json.loads(catalog.read_bytes())
        matches = [item for item in document["datasets"] if item["index"] == index]
        if len(matches) > 1:
            raise ValueError(f"快照目录中的数据集标识重复：{index}")
        if matches:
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
            if not definition or definition["index"] != settings.get("index_membership"):
                raise ValueError(f"请先登记数据集的配置和对应指数：{index}")
            if audit.get("pool_validation", {}).get("index") != definition["index"]:
                raise ValueError("首次发布需要经过验收的指数成分清单")
            entry = {"index": index, "name": definition["name"]}
            document["datasets"].append(entry)
            regressions = {}
            gaps = new_range_gaps(database)
        if regressions or gaps:
            report = {"coverage_regressions": regressions, "new_range_gaps": gaps}
            raise ValueError(f"候选库有数据退化或未解释缺口：{json.dumps(report, ensure_ascii=False)}")

        entry.update({
            "database": Path(os.path.relpath(database, catalog.parent)).as_posix(),
            "manifest": Path(os.path.relpath(manifest_file, catalog.parent)).as_posix(),
            "database_sha256": actual_sha,
            "version": directory.name,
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

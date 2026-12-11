import json
import os
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import uuid4

from stock_datasets.runtime.files import atomic_json
from stock_datasets.snapshots.comparison import read_db
from stock_datasets.snapshots.files import file_receipt, folder_manifest, verify_inputs
from stock_datasets.snapshots.freeze import builder_identity, freeze_builder
from stock_datasets.snapshots.layout import (
    DATABASE,
)
from stock_datasets.universe.pools import digest
from stock_datasets.workflows.inputs import stage_input

COMPUTE_STAGES = (
    "freeze",
    "observations",
    "facts",
    "financial_features",
    "scores",
    "model_audit",
    "exclusions",
    "quality",
)

def input_files(directory):
    return [
        path
        for path in directory.rglob("*")
        if path.is_file()
        and ".collection-locks" not in path.relative_to(directory).parts
        and "index-history" not in path.relative_to(directory).parts
    ]

def freeze_inputs(tasks, state, inputs, settings, model):
    version = tasks.directory(state)
    work = version / "build"
    work.mkdir(exist_ok=True)
    current_input = digest(file_receipt(inputs, input_files(inputs)))
    receipt = state["stages"].get("freeze")
    if receipt and receipt["input_sha256"] == current_input:
        sources = json.loads((work / "sources.json").read_bytes())
        verify_inputs(work, sources["inputs"])
        verify_inputs(work / "model-source", sources["model_files"])
        verify_inputs(work / "builder-source", sources["builder_files"])
        return work
    retire_candidate(tasks, state, work)
    previous_db = work / DATABASE
    if previous_db.is_file():
        with closing(read_db(previous_db)) as source:
            if source.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='verified_daily_score_inputs'"
            ).fetchone():
                with closing(
                    sqlite3.connect(version / "scores-reuse.sqlite")
                ) as backup:
                    source.backup(backup)
    for key in COMPUTE_STAGES:
        state["stages"].pop(key, None)
    tasks.save(state)
    if settings["dataset_type"] == "prices":
        for source in input_files(inputs):
            destination = work / source.relative_to(inputs)
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination)
    else:
        stage_input(inputs, work, settings)
    atomic_json(work / "build-config.json", settings)
    for folder in ("sw-industry-source", "selection-sources"):
        if (inputs / folder).is_dir():
            shutil.copytree(inputs / folder, work / folder, dirs_exist_ok=True)
    model_files = {}
    if settings["dataset_type"] == "comprehensive":
        frozen = work / "model-source"
        if work.is_relative_to(model):
            raise ValueError(
                "Choose a build output directory outside the scoring source tree."
            )
        if not frozen.is_dir():
            temporary_model = version / f".model-source-{uuid4().hex}"
            shutil.copytree(
                model,
                temporary_model,
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
            )
            os.replace(temporary_model, frozen)
        model_files = folder_manifest(frozen)
    builder = work / "builder-source"
    if not builder.is_dir():
        temporary_builder = version / f".builder-source-{uuid4().hex}"
        temporary_builder.mkdir()
        freeze_builder(temporary_builder, {})
        os.replace(temporary_builder / "builder-source", builder)
        temporary_builder.rmdir()
    actual_builder = builder_identity(builder)
    if actual_builder != state["computation"]["builder_sha256"]:
        state["resume_blocked"] = True
        tasks.save(state)
        raise RuntimeError(
            "The build source changed while preparing inputs. Run the command again to select a matching version."
        )
    if settings["dataset_type"] == "comprehensive":
        actual_model = digest(
            {
                name: value
                for name, value in model_files.items()
                if Path(name).suffix in {".py", ".yaml", ".json"}
            }
        )
        if actual_model != state["computation"]["model_sha256"]:
            state["resume_blocked"] = True
            tasks.save(state)
            raise RuntimeError(
                "The scoring source changed while preparing inputs. Run the command again to select a matching version."
            )
    # 仅冻结构建输入，任务、日志、数据库和派生产物由各自阶段管理。
    input_names = [path.relative_to(inputs) for path in input_files(inputs)]
    copied = [work / path for path in input_names if (work / path).is_file()]
    copied.append(work / "build-config.json")
    atomic_json(
        work / "sources.json",
        {
            "inputs": file_receipt(work, copied),
            "model_files": model_files,
            "builder_files": folder_manifest(builder),
        },
    )
    tasks.completed(state, "freeze", {"input_sha256": current_input})
    return work

def retire_candidate(tasks, state, work):
    manifest = work / "manifest.json"
    if manifest.is_file():
        state["stages"].pop("quality", None)
        tasks.save(state)
        os.replace(
            manifest, tasks.directory(state) / "previous-candidate-manifest.json"
        )

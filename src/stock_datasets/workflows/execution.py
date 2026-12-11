import os
import shutil

from stock_datasets.compute.prices import build_prices
from stock_datasets.config import LOCAL
from stock_datasets.runtime.processes import run_script
from stock_datasets.snapshots.layout import (
    CANDIDATES_MANIFEST,
    DATABASE,
    RELEASE_AUDIT,
)


def compute(tasks, state, args, work, settings):
    if settings["dataset_type"] == "prices":
        if "observations" not in state["stages"]:
            print("Building price observations | started", flush=True)
            build_prices(work, settings)
            tasks.completed(state, "observations", {})
        return
    version = tasks.directory(state)
    frozen = work / "model-source"
    pipeline = work / "builder-source" / "src"
    env = dict(
        os.environ,
        DATASET_WORK=str(work),
        DATASET_CONFIG=str(work / "build-config.json"),
        DATASET_MODEL_SRC=str(frozen),
        DATASET_BUILDER_SRC=str(pipeline),
        PYTHONPATH=os.pathsep.join(
            (str(frozen), str(pipeline), str(pipeline.parent), str(LOCAL / "vendor"))
        ),
        PYTHONDONTWRITEBYTECODE="1",
        PYTHONIOENCODING="utf-8",
        STOCK_ROBOT_INTERFACE_DATASET="1",
        DATASET_LEGACY_CALENDAR="0",
    )
    for name in ("STOCK_ROBOT_RESCORE_CODES", "DATASET_REUSE_DB"):
        env.pop(name, None)
    if args.cpu_workers:
        env["DATASET_CPU_WORKERS"] = args.cpu_workers
    if args.score_workers:
        env["DATASET_SCORE_WORKERS"] = args.score_workers
    reuse = version / "scores-reuse.sqlite"
    if not reuse.is_file() and state.get("parent_version"):
        reuse = tasks.root / state["parent_version"] / "build" / DATABASE
    if reuse.is_file():
        env["DATASET_REUSE_DB"] = str(reuse)
    stages = (
        ("observations", "compute.observations", (), CANDIDATES_MANIFEST),
        ("facts", "compute.facts", (), "base-audit.json"),
        (
            "financial_features",
            "compute.financial",
            (),
            "interface-financial-coverage.json",
        ),
        ("scores", "compute.scores", (), "score-statistics.json"),
        ("model_audit", "quality.audit", (), "model-release-audit.json"),
        ("exclusions", "quality.exclusions", (), None),
    )
    for name, script, parameters, output in stages:
        if name in state["stages"]:
            print(f"{name.replace('_', ' ').title()} | reused", flush=True)
            continue
        code = run_script(
            pipeline,
            script,
            env,
            version / "logs" / f"{name}.log",
            name.replace("_", " ").title(),
            offline=True,
            parameters=parameters,
        )
        if code:
            raise RuntimeError(
                f"The {name} stage failed. See {version / 'logs' / (name + '.log')}."
            )
        if name == "model_audit":
            shutil.copy2(work / RELEASE_AUDIT, work / "model-release-audit.json")
        tasks.completed(state, name, {"output": output})

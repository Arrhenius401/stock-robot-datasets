"""使用冻结输入、模型和源码重算并逐表核验。"""

import json
import os
import shutil
import sqlite3
import sys
import traceback
from importlib import metadata
from uuid import uuid4

from stock_datasets.quality.gaps import assess
from stock_datasets.runtime.files import atomic_json
from stock_datasets.snapshots.comparison import compare
from stock_datasets.snapshots.files import copy_verified_inputs
from stock_datasets.snapshots.layout import DATABASE
from stock_datasets.snapshots.manifests import write_manifest
from stock_datasets.snapshots.verification import verify_snapshot
from stock_datasets.universe.pools import BuildRequest
from stock_datasets.workflows.execution import compute
from stock_datasets.workflows.tasks import READY_STATES, BuildTasks


def reproduce(args):
    original = args.frozen_input.resolve(strict=True)
    original_manifest, _, original_sha = verify_snapshot(
        original / DATABASE, require_release=False
    )
    identity = f"{original_manifest['dataset_id']}-reproduce-{original_sha[:10]}"
    request = BuildRequest(original_manifest["request"], identity)
    tasks = BuildTasks(args.output.resolve(), request)
    with tasks.lock():
        computation = {
            "reproduction_of": original_sha,
            "python": sys.version,
            "dependencies": {
                name: metadata.version(name)
                for name in ("numpy", "pandas", "pydantic", "PyYAML")
            }
            if original_manifest["kind"] == "comprehensive"
            else {},
        }
        state = tasks.select(False, computation)
        version = tasks.directory(state)
        work = version / "build"
        (version / "logs").mkdir(exist_ok=True)
        try:
            if state["status"] in READY_STATES:
                verify_snapshot(work / DATABASE)
                print(f"Reusing verified reproduction: {work}", flush=True)
                return 0
            sources = json.loads((original / "sources.json").read_bytes())
            if "freeze" not in state["stages"]:
                work.mkdir(exist_ok=True)
                copy_verified_inputs(original, work, sources["inputs"])
                for folder in ("builder-source", "model-source"):
                    source = original / folder
                    if source.is_dir() and not (work / folder).is_dir():
                        temporary = version / f".{folder}-{uuid4().hex}"
                        shutil.copytree(
                            source,
                            temporary,
                            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
                        )
                        os.replace(temporary, work / folder)
                atomic_json(work / "sources.json", sources)
                tasks.completed(state, "freeze", {})
            settings = original_manifest["settings"]
            compute(tasks, state, args, work, settings)
            selection = json.loads((work / "selection.json").read_bytes())
            provenance = json.loads((work / "collection-provenance.json").read_bytes())
            report = assess(work, settings, selection, provenance["errors"])
            comparison = compare(original / DATABASE, work / DATABASE)
            atomic_json(
                work / "reproduction.json",
                {"source_database_sha256": original_sha, "comparison": comparison},
            )
            if any(result["differences"] for result in comparison.values()):
                state["status"] = "failed"
                tasks.save(state)
                print(
                    f"Reproduction differs from the frozen dataset. Details: {work / 'reproduction.json'}",
                    flush=True,
                )
                return 1
            accepted = (
                not report["gap_count"]
                or original_manifest["status"] == "ready_with_gaps"
            )
            manifest = write_manifest(state, work, settings, report, accepted)
            if manifest.get("accepted_gaps"):
                inherited = {
                    **manifest["accepted_gaps"],
                    "accepted_from_version": original_manifest["version"],
                    "acceptance_mode": "verified_reproduction",
                }
                atomic_json(work / "accepted-gaps.json", inherited)
                manifest["accepted_gaps"] = inherited
            manifest["reproduction_of"] = {
                "version": original_manifest["version"],
                "database_sha256": original_sha,
            }
            atomic_json(work / "manifest.json", manifest)
            state["status"] = manifest["status"]
            tasks.save(state)
            print(
                f"Reproduction verified against all database tables and views: {work}",
                flush=True,
            )
            return 0
        except KeyboardInterrupt:
            state["status"] = "interrupted"
            tasks.save(state)
            print("Reproduction interrupted. Progress saved.", flush=True)
            return 130
        except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error) as error:
            state["status"] = "failed"
            with (version / "logs" / "failure.log").open("a", encoding="utf8") as log:
                traceback.print_exc(file=log)
            tasks.save(state)
            print(
                f"Reproduction failed: {error}\nProgress saved. Details: {version / 'logs' / 'failure.log'}",
                flush=True,
            )
            return 1

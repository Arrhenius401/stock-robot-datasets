import json
import sqlite3
import traceback
from contextlib import redirect_stderr

from requests import RequestException

from stock_datasets.config import LOCAL
from stock_datasets.config import PROJECT_ROOT as ROOT
from stock_datasets.quality.gaps import assess
from stock_datasets.runtime.progress import show_result
from stock_datasets.snapshots.catalog import publish
from stock_datasets.snapshots.freeze import builder_identity
from stock_datasets.snapshots.layout import (
    DATABASE,
    RELEASE_AUDIT,
)
from stock_datasets.snapshots.manifests import write_manifest
from stock_datasets.snapshots.model import model_identity
from stock_datasets.snapshots.verification import verify_snapshot
from stock_datasets.universe.pools import BuildRequest
from stock_datasets.workflows.collect import prepare_inputs
from stock_datasets.workflows.execution import compute
from stock_datasets.workflows.freeze import freeze_inputs
from stock_datasets.workflows.recovery import plan_retries
from stock_datasets.workflows.tasks import READY_STATES, BuildTasks


def build(args, *, confirm):
    catalog = ROOT.parent / "stock_robot" / "data" / "index_mapping.csv"
    request = BuildRequest.from_arguments(args, catalog)
    if args.cpu_workers not in (None, "auto") and not (
        args.cpu_workers.isascii()
        and args.cpu_workers.isdecimal()
        and int(args.cpu_workers) >= 1
    ):
        raise ValueError("--cpu-workers must be auto or a positive integer.")
    tasks = BuildTasks(args.output.resolve(), request)
    computation = model_identity(args.model_src.resolve(), args.type)
    computation["builder_sha256"] = builder_identity(ROOT)
    with tasks.lock():
        state = tasks.select(args.refresh, computation)
        version = tasks.directory(state)
        if state["status"] in READY_STATES:
            work = version / "build"
            manifest, _, _ = verify_snapshot(work / DATABASE)
            publish(
                args.catalog or LOCAL / "datasets" / "catalog.json",
                request.dataset_id,
                work / DATABASE,
            )
            print("Reusing the completed dataset.", flush=True)
            show_result(work, manifest)
            return 0
        state["status"] = "running"
        tasks.save(state)
        (version / "logs").mkdir(exist_ok=True)
        print(f"Dataset: {request.dataset_id}\nTask directory: {version}", flush=True)
        try:
            previous_manifest = None
            previous_database = version / "build" / DATABASE
            if (previous_database.parent / "manifest.json").is_file():
                try:
                    previous_manifest, _, _ = verify_snapshot(
                        previous_database, require_release=False
                    )
                except (OSError, ValueError, KeyError, sqlite3.Error):
                    state["resume_blocked"] = True
                    tasks.save(state)
                    raise
                if previous_manifest["status"] in READY_STATES:
                    publish(
                        args.catalog or LOCAL / "datasets" / "catalog.json",
                        request.dataset_id,
                        previous_database,
                    )
                    state["status"] = previous_manifest["status"]
                    tasks.save(state)
                    show_result(previous_database.parent, previous_manifest)
                    return 0
                if previous_manifest["gap_count"]:
                    plan_retries(tasks, state, previous_database.parent)
            with (
                (version / "logs" / "preparation.log").open(
                    "a", encoding="utf8"
                ) as log,
                redirect_stderr(log),
            ):
                inputs, settings, selection = prepare_inputs(
                    tasks, state, args, catalog
                )
            work = freeze_inputs(
                tasks, state, inputs, settings, args.model_src.resolve()
            )
            compute(tasks, state, args, work, settings)
            candidate = work / "manifest.json"
            if candidate.is_file():
                report = json.loads((work / RELEASE_AUDIT).read_bytes())
            else:
                report = assess(work, settings, selection, state["collection_errors"])
                write_manifest(state, work, settings, report, False)
                tasks.completed(state, "quality", {})
                state.pop("retry", None)
                tasks.save(state)
            acceptance_file = work / "accepted-gaps.json"
            previous_acceptance = (
                json.loads(acceptance_file.read_bytes())
                if acceptance_file.is_file()
                else None
            )
            already_accepted = (
                previous_acceptance
                and previous_acceptance.get("version") == state["version"]
                and previous_acceptance.get("gap_sha256") == report["gap_sha256"]
                and previous_acceptance.get("gap_count") == report["gap_count"]
            )
            accepted = bool(already_accepted) or confirm(report, work)
            manifest = write_manifest(state, work, settings, report, accepted)
            if accepted:
                publish(
                    args.catalog or LOCAL / "datasets" / "catalog.json",
                    request.dataset_id,
                    work / DATABASE,
                )
                state["status"] = manifest["status"]
                print(
                    "Dataset finalized with accepted gaps."
                    if report["gap_count"]
                    else "Dataset finalized.",
                    flush=True,
                )
            else:
                state["status"] = "incomplete"
                print("Dataset remains incomplete. Progress saved.", flush=True)
            tasks.save(state)
            show_result(work, manifest)
            return 0 if accepted else 2
        except KeyboardInterrupt:
            state["status"] = "interrupted"
            tasks.save(state)
            print(
                "Build interrupted. Progress saved. Run the same command to resume.",
                flush=True,
            )
            return 130
        except (
            OSError,
            ValueError,
            RuntimeError,
            KeyError,
            sqlite3.Error,
            RequestException,
        ) as error:
            state["status"] = "failed"
            with (version / "logs" / "failure.log").open("a", encoding="utf8") as log:
                traceback.print_exc(file=log)
            tasks.save(state)
            print(
                f"Build failed: {error}\nProgress saved. Details: {version / 'logs' / 'failure.log'}",
                flush=True,
            )
            return 1

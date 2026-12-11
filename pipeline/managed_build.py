"""将普通 CLI 请求接入已有采集、评分、质量与发布流程。"""

import importlib.util
import json
import os
import shutil
import sqlite3
import sys
import traceback
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import date, timedelta
from importlib import metadata
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4

from requests import RequestException

from .build_process import run_script
from .build_quality import ask_acceptance, assess
from .build_recovery import plan_retries, prepare_source_retry
from .build_request import BuildRequest, digest
from .build_tasks import READY_STATES, BuildTasks, now
from .collection_cache import atomic_json, market_day
from .dataset_layout import (
    CANDIDATES_MANIFEST,
    DATABASE,
    MEMBERSHIP,
    RELEASE_AUDIT,
    registry,
)
from .dataset_release import fingerprint, publish, verify_inputs, verify_snapshot
from .pool_sources import (
    collect_calendar,
    collect_reference,
    prepare_selection,
    supplement_reference_inputs,
)
from .price_dataset import build_prices
from .snapshot_comparison import compare, read_db

COMPUTE_STAGES = ("freeze", "observations", "facts", "financial_features", "scores", "model_audit", "exclusions", "quality")
SOURCE_STAGES = ("reference", "calendar", "selection", "prices", "financial", "dividends", "industry")


def file_receipt(directory, paths):
    return {path.relative_to(directory).as_posix(): fingerprint(path) for path in paths if path.is_file()}


def input_files(directory):
    return [path for path in directory.rglob("*") if path.is_file()
            and ".collection-locks" not in path.relative_to(directory).parts
            and "index-history" not in path.relative_to(directory).parts]


def model_identity(model, kind):
    if kind == "prices":
        return {"type": "prices"}
    if not (model / "analysis/stock_model.py").is_file():
        raise ValueError(f"The scoring source is missing. Set --model-src to the Stock Robot src directory: {model}")
    files = [path for path in model.rglob("*") if path.is_file() and path.suffix in {".py", ".yaml", ".json"}
             and "__pycache__" not in path.parts]
    return {"type": kind, "model_sha256": digest(file_receipt(model, files)), "python": sys.version,
            "dependencies": {name: metadata.version(name) for name in ("numpy", "pandas", "pydantic", "PyYAML")}}


def cache_for(args, api, request):
    if args.cache:
        return args.cache.resolve()
    if request["input"] == "index":
        for key, definition in registry()["datasets"].items():
            if definition["index"] == request["index"]:
                cached = api.LOCAL / "datasets" / key / "inputs"
                if cached.is_dir():
                    return cached
    return api.LOCAL / "cache"


def copy_seed(cache, directory, symbols=(), *, kind="comprehensive", refresh=False):
    names = ["baostock-listing.json", "trading-calendar.json", "current-constituents.json",
             "sw-industry-coverage.json", "financial-evidence.json", "template-evidence.json",
             "eastmoney-announced-annual-roe.json", "corporate-actions.json",
             "verified-prelisting-dividends.json", "data-gap-evidence.json"]
    if kind == "prices":
        names = names[:3]
    for name in names:
        source, target = cache / name, directory / name
        if source.is_file() and not target.exists():
            shutil.copy2(source, target)
    for folder in ("daily", "eastmoney-financial-snapshots", "dividends-by-issuer"):
        if kind == "prices" and folder != "daily":
            continue
        (directory / folder).mkdir(exist_ok=True)
        codes = (["sh.000300"] if kind == "comprehensive" else []) + [
            f"{'sh' if code.startswith('6') else 'sz'}.{code}" for code in symbols]
        for symbol in codes:
            name = symbol if folder == "daily" else symbol.split(".")[-1]
            for relative in (Path(folder) / f"{name}.json", Path(folder) / ".coverage" / f"{name}.json"):
                if refresh and ".coverage" in relative.parts:
                    continue
                source, target = cache / relative, directory / relative
                if source.is_file() and not target.exists():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source, target)


def collection_environment(api, directory, config, symbols, refresh):
    runtime = importlib.util.find_spec("data.collection_runtime")
    if runtime is None or runtime.origin is None:
        raise ValueError("Install a compatible Stock Robot environment before collecting data.")
    runtime_source = Path(runtime.origin).resolve().parents[1]
    env = dict(os.environ, DATASET_WORK=str(directory), DATASET_CONFIG=str(config),
               DATASET_CODES=",".join(f"{'sh' if code.startswith('6') else 'sz'}.{code}" for code in symbols),
               DATASET_MODEL_SRC=str(runtime_source), DATASET_REFRESH="1" if refresh else "0",
               PYTHONPATH=os.pathsep.join((str(runtime_source), str(api.ROOT / "pipeline"), str(api.ROOT))),
               PYTHONDONTWRITEBYTECODE="1", PYTHONIOENCODING="utf-8")
    return env


def settings_for(api, request, calendar, symbols):
    settings = json.loads((api.ROOT / "config/hs300.json").read_bytes())
    for key in ("index_membership", "reference_hs300", "holdout_start"):
        settings.pop(key, None)
    start, end = request["start"], request["end"]
    kind = request["type"]
    sessions = calendar["trading_days"]
    observation_days = [day for day in sessions if start <= day <= end]
    if not observation_days:
        raise ValueError("The observation period contains no verified trading sessions.")
    position = sessions.index(observation_days[-1])
    last = sessions[min(position + 250, len(sessions) - 1)] if kind == "comprehensive" else end
    settings.update(start=start, end=end, quote_start=calendar["start"], quote_end=last,
                    financial_start=f"{date.fromisoformat(start).year - 3:04d}-01-01",
                    dataset_type=kind, tracking_scope="full", managed_request=True, fixed_pool=True,
                    membership=MEMBERSHIP, symbols=symbols, include_amount=True,
                    horizons=[20, 40, 60, 120, 250] if kind == "comprehensive" else [])
    settings["data_as_of"] = last
    return settings


def source_stage(tasks, state, name, directory, operation, outputs, *, offline=False, quiet=True):
    receipt = state["stages"].get(name)
    if receipt and (not receipt.get("offline") or offline):
        verify_inputs(directory, receipt["files"])
        print(f"{name.replace('_', ' ').title()} | reused", flush=True)
        return
    print(f"{name.replace('_', ' ').title()} | started", flush=True)
    if quiet:
        log_path = tasks.directory(state) / "logs" / f"{name}.log"
        with log_path.open("a", encoding="utf8") as log, redirect_stdout(log), redirect_stderr(log):
            result = operation()
    else:
        result = operation()
    tasks.completed(state, name, {"files": file_receipt(directory, outputs()), "offline": offline,
                                  "result": result})
    state["collection_errors"].pop(name, None)
    tasks.save(state)


def prepare_inputs(tasks, state, args, api, catalog):
    version = tasks.directory(state)
    directory = version / "inputs"
    directory.mkdir(exist_ok=True)
    if tasks.request.source_bytes is not None and not (directory / "pool-source.json").is_file():
        with NamedTemporaryFile("wb", dir=directory, delete=False) as temporary:
            temporary.write(tasks.request.source_bytes)
            temporary_path = Path(temporary.name)
        os.replace(temporary_path, directory / "pool-source.txt")
        atomic_json(directory / "pool-source.json", {
            "original_name": args.symbols.name, "file": "pool-source.txt",
            "sha256": fingerprint(directory / "pool-source.txt"),
        })
    cache = cache_for(args, api, state["request"])
    if state.get("parent_version"):
        parent = tasks.root / state["parent_version"]
        cache = parent / "inputs"
        if not state["stages"]:
            shutil.copytree(cache, directory, dirs_exist_ok=True)
            previous = json.loads((parent / "task-state.json").read_bytes())
            state["stages"] = {name: value for name, value in previous["stages"].items() if name in SOURCE_STAGES}
            state["collection_errors"] = previous["collection_errors"].copy()
            tasks.save(state)
    copy_seed(cache, directory, kind=state["request"]["type"], refresh=state["refresh"])
    source_stage(tasks, state, "reference", directory,
                 lambda: collect_reference(directory, cache, offline=args.offline),
                 lambda: [directory / "baostock-listing.json"], offline=args.offline)
    first = date.fromisoformat(state["request"]["start"])
    end = date.fromisoformat(state["request"]["end"])
    comprehensive = state["request"]["type"] == "comprehensive"
    lower = first - timedelta(days=365) if comprehensive else first
    upper = min(market_day(), end + timedelta(days=740)) if comprehensive else end
    if args.offline and (cache / "trading-calendar.json").is_file():
        upper = min(upper, date.fromisoformat(json.loads((cache / "trading-calendar.json").read_bytes())["end"]))
    source_stage(tasks, state, "calendar", directory,
                 lambda: collect_calendar(directory, cache, lower, upper, offline=args.offline),
                 lambda: [directory / "trading-calendar.json"], offline=args.offline)
    calendar = json.loads((directory / "trading-calendar.json").read_bytes())
    days = [day for day in calendar["trading_days"] if first.isoformat() <= day <= end.isoformat()]
    source_stage(tasks, state, "selection", directory,
                 lambda: prepare_selection(state["request"], directory, cache, days, catalog, offline=args.offline,
                                           frozen_current=state.get("selection_initialized", False)),
                 lambda: [directory / MEMBERSHIP, directory / "selection.json", directory / "current-constituents.json",
                          *(directory / "selection-sources").rglob("*")],
                 offline=args.offline)
    state["selection_initialized"] = True
    tasks.save(state)
    selection = json.loads((directory / "selection.json").read_bytes())
    symbols = selection["symbols"]
    added = set(symbols) - set(state.get("selected_symbols", []))
    if added:
        dependent_sources = ("prices", "financial", "dividends", "industry") if comprehensive else ("prices",)
        for name in dependent_sources:
            state["stages"].pop(name, None)
            plan = state.get("retry", {}).get("plans", {}).get(name)
            if plan:
                for code in added:
                    plan["stocks"].setdefault(code, [])
        # 名单完成凭据与下游失效一并保存，中断后仍会补采新增证券。
        state["selected_symbols"] = symbols
        tasks.save(state)
    settings = settings_for(api, state["request"], calendar, symbols)
    config = version / "collection-config.json"
    atomic_json(config, settings)
    copy_seed(cache, directory, symbols, kind=state["request"]["type"], refresh=state["refresh"])
    # 新刷新版本首次播种时跳过旧覆盖凭据，其后依靠新凭据续采。
    env = collection_environment(api, directory, config, symbols, False)
    stages: list[tuple[str, str, tuple[str, ...], str]] = [("prices", "fetch-daily.py", ("0", "1"), "daily")]
    if comprehensive:
        stages.extend((("financial", "fetch-interface-financial.py", (), "eastmoney-financial-snapshots"),
                       ("dividends", "fetch-issuer-dividend-history.py", (), "dividends-by-issuer")))
    for name, script, parameters, folder in stages:
        retry_symbols = prepare_source_retry(tasks, state, directory, cache, name, offline=args.offline)
        stage_env = dict(env)
        if retry_symbols is not None:
            stage_env["DATASET_CODES"] = ",".join(f"{'sh' if code.startswith('6') else 'sz'}.{code}" for code in retry_symbols)
        def collect(script=script, name=name, parameters=parameters, stage_env=stage_env):
            if args.offline:
                return {"offline": True}
            code = run_script(api.ROOT / "pipeline", script, stage_env, version / "logs" / f"{name}.log",
                              name.title(), parameters=parameters)
            if code:
                raise RuntimeError(f"The {name} collector returned exit code {code}. See logs/{name}.log.")
            return {"exit_code": code}

        try:
            source_stage(tasks, state, name, directory, collect,
                         lambda folder=folder: (directory / folder).rglob("*.json"), offline=args.offline, quiet=False)
        except (RuntimeError, OSError, ValueError) as error:
            state["collection_errors"][name] = str(error)
            tasks.save(state)
            print(f"{name.title()} | some data is unavailable | details saved", flush=True)
    if comprehensive:
        try:
            prepare_source_retry(tasks, state, directory, cache, "industry", offline=args.offline)
            source_stage(tasks, state, "industry", directory,
                         lambda: supplement_reference_inputs(directory, cache, symbols, offline=args.offline,
                                                             retry="industry" in state.get("retry", {}).get("plans", {})),
                         lambda: [directory / "sw-industry-coverage.json", directory / "financial-evidence.json",
                                  directory / "template-evidence.json"], offline=args.offline)
        except (OSError, ValueError, KeyError, RequestException) as error:
            state["collection_errors"]["industry"] = str(error)
            tasks.save(state)
    atomic_json(directory / "request.json", state["request"])
    atomic_json(directory / "collection-provenance.json", {
        "stages": {key: value for key, value in state["stages"].items() if key in SOURCE_STAGES},
        "errors": state["collection_errors"],
    })
    return directory, settings, selection


def freeze_inputs(api, tasks, state, inputs, settings, model):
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
            if source.execute("SELECT 1 FROM sqlite_schema WHERE name='verified_daily_score_inputs'").fetchone():
                with closing(sqlite3.connect(version / "scores-reuse.sqlite")) as backup:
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
        api.stage_input(inputs, work, settings)
    atomic_json(work / "build-config.json", settings)
    for folder in ("sw-industry-source", "selection-sources"):
        if (inputs / folder).is_dir():
            shutil.copytree(inputs / folder, work / folder, dirs_exist_ok=True)
    model_files = {}
    if settings["dataset_type"] == "comprehensive":
        frozen = work / "model-source"
        if work.is_relative_to(model):
            raise ValueError("Choose a build output directory outside the scoring source tree.")
        if not frozen.is_dir():
            temporary_model = version / f".model-source-{uuid4().hex}"
            shutil.copytree(model, temporary_model, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            os.replace(temporary_model, frozen)
        model_files = api.folder_manifest(frozen)
    builder = work / "builder-source"
    if not builder.is_dir():
        temporary_builder = version / f".builder-source-{uuid4().hex}"
        temporary_builder.mkdir()
        api.freeze_builder(temporary_builder, {})
        os.replace(temporary_builder / "builder-source", builder)
        temporary_builder.rmdir()
    builder_paths = [builder / "dataset.py", *sorted((builder / "pipeline").glob("*.py")),
                     builder / "config/hs300.json", builder / "config/datasets.json"]
    actual_builder = digest(file_receipt(builder, builder_paths))
    if actual_builder != state["computation"]["builder_sha256"]:
        state["resume_blocked"] = True
        tasks.save(state)
        raise RuntimeError("The build source changed while preparing inputs. Run the command again to select a matching version.")
    if settings["dataset_type"] == "comprehensive":
        actual_model = digest({name: value for name, value in model_files.items()
                               if Path(name).suffix in {".py", ".yaml", ".json"}})
        if actual_model != state["computation"]["model_sha256"]:
            state["resume_blocked"] = True
            tasks.save(state)
            raise RuntimeError("The scoring source changed while preparing inputs. Run the command again to select a matching version.")
    # 仅冻结构建输入，任务、日志、数据库和派生产物由各自阶段管理。
    input_names = [path.relative_to(inputs) for path in input_files(inputs)]
    copied = [work / path for path in input_names if (work / path).is_file()]
    copied.append(work / "build-config.json")
    atomic_json(work / "sources.json", {"inputs": file_receipt(work, copied), "model_files": model_files,
                                        "builder_files": api.folder_manifest(builder)})
    tasks.completed(state, "freeze", {"input_sha256": current_input})
    return work


def retire_candidate(tasks, state, work):
    manifest = work / "manifest.json"
    if manifest.is_file():
        state["stages"].pop("quality", None)
        tasks.save(state)
        os.replace(manifest, tasks.directory(state) / "previous-candidate-manifest.json")


def compute(api, tasks, state, args, work, settings):
    if settings["dataset_type"] == "prices":
        if "observations" not in state["stages"]:
            print("Building price observations | started", flush=True)
            build_prices(work, settings)
            tasks.completed(state, "observations", {})
        return
    version = tasks.directory(state)
    frozen = work / "model-source"
    pipeline = work / "builder-source" / "pipeline"
    env = dict(os.environ, DATASET_WORK=str(work), DATASET_CONFIG=str(work / "build-config.json"),
               DATASET_MODEL_SRC=str(frozen), DATASET_PIPELINE=str(pipeline),
               PYTHONPATH=os.pathsep.join((str(frozen), str(pipeline), str(pipeline.parent), str(api.LOCAL / "vendor"))),
               PYTHONDONTWRITEBYTECODE="1", PYTHONIOENCODING="utf-8", STOCK_ROBOT_INTERFACE_DATASET="1",
               DATASET_LEGACY_CALENDAR="0")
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
    stages = (("observations", "build-daily-candidates.py", (), CANDIDATES_MANIFEST),
              ("facts", "build-base.py", (), "base-audit.json"),
              ("financial_features", "build-interface-financial.py", (), "interface-financial-coverage.json"),
              ("scores", "build_worker.py", ("score",), "score-statistics.json"),
              ("model_audit", "audit-daily-release.py", (), "model-release-audit.json"),
              ("exclusions", "annotate-interface-gaps.py", (), None))
    for name, script, parameters, output in stages:
        if name in state["stages"]:
            print(f"{name.replace('_', ' ').title()} | reused", flush=True)
            continue
        code = run_script(pipeline, script, env, version / "logs" / f"{name}.log",
                          name.replace("_", " ").title(), offline=True, parameters=parameters)
        if code:
            raise RuntimeError(f"The {name} stage failed. See {version / 'logs' / (name + '.log')}.")
        if name == "model_audit":
            shutil.copy2(work / RELEASE_AUDIT, work / "model-release-audit.json")
        tasks.completed(state, name, {"output": output})


def write_manifest(api, tasks, state, work, settings, report, accepted):
    acceptance = None
    if accepted and report["gap_count"]:
        existing = work / "accepted-gaps.json"
        acceptance = json.loads(existing.read_bytes()) if existing.is_file() else {}
        if acceptance.get("gap_sha256") != report["gap_sha256"] or acceptance.get("version") != state["version"]:
            acceptance = {"accepted_at": now(), "version": state["version"], "gap_sha256": report["gap_sha256"],
                          "gap_count": report["gap_count"]}
        atomic_json(work / "accepted-gaps.json", acceptance)
    manifest = {"kind": settings["dataset_type"], "managed_request": True, "request": state["request"],
                "dataset_id": state["dataset_id"], "version": state["version"], "settings": settings,
                "status": "ready_with_gaps" if accepted and report["gap_count"] else "ready" if accepted else "incomplete",
                "database_sha256": fingerprint(work / DATABASE), "source_manifest_sha256": fingerprint(work / "sources.json"),
                "release_audit_sha256": fingerprint(work / RELEASE_AUDIT), "gap_sha256": report["gap_sha256"],
                "gap_count": report["gap_count"], "created_at": state["created_at"], "python": sys.version,
                "observation_rows": report["observation_rows"], "observation_start": report["observation_start"],
                "observation_end": report["observation_end"], "training_rows_by_horizon": report.get("training_rows_by_horizon", {}),
                "accepted_gaps": acceptance, "label_basis":
                "Unadjusted price return: next-session open to the Nth-session close; cash dividends, share distributions and costs excluded."}
    manifest["computation"] = state["computation"]
    atomic_json(work / "manifest.json", manifest)
    return manifest


def show_result(work, manifest):
    print(f"Dataset: {manifest['dataset_id']}", flush=True)
    print(f"Version: {manifest['version']} | Type: {manifest['kind']} | Status: {manifest['status']}", flush=True)
    print(f"Stocks: {len(manifest['settings']['symbols'])} | Observations: {manifest['observation_rows']} | Gaps: {manifest['gap_count']}", flush=True)
    print(f"Database: {work / DATABASE}\nDataset directory: {work}", flush=True)
    if manifest.get("training_rows_by_horizon"):
        print(f"Eligible samples by horizon: {manifest['training_rows_by_horizon']}", flush=True)


def build(args, api):
    catalog = api.ROOT.parent / "stock_robot" / "data" / "index_mapping.csv"
    request = BuildRequest.from_arguments(args, catalog)
    if args.cpu_workers not in (None, "auto") and not (args.cpu_workers.isascii() and args.cpu_workers.isdecimal() and int(args.cpu_workers) >= 1):
        raise ValueError("--cpu-workers must be auto or a positive integer.")
    tasks = BuildTasks(args.output.resolve(), request)
    computation = model_identity(args.model_src.resolve(), args.type)
    builder_paths = [api.ROOT / "dataset.py", *sorted((api.ROOT / "pipeline").glob("*.py")),
                     api.ROOT / "config/hs300.json", api.ROOT / "config/datasets.json"]
    computation["builder_sha256"] = digest(file_receipt(api.ROOT, builder_paths))
    with tasks.lock():
        state = tasks.select(args.refresh, computation)
        version = tasks.directory(state)
        if state["status"] in READY_STATES:
            work = version / "build"
            manifest, _, _ = verify_snapshot(work / DATABASE)
            publish(args.catalog or api.LOCAL / "datasets" / "catalog.json", request.dataset_id, work / DATABASE)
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
                    previous_manifest, _, _ = verify_snapshot(previous_database, require_release=False)
                except (OSError, ValueError, KeyError, sqlite3.Error):
                    state["resume_blocked"] = True
                    tasks.save(state)
                    raise
                if previous_manifest["status"] in READY_STATES:
                    publish(args.catalog or api.LOCAL / "datasets" / "catalog.json", request.dataset_id, previous_database)
                    state["status"] = previous_manifest["status"]
                    tasks.save(state)
                    show_result(previous_database.parent, previous_manifest)
                    return 0
                if previous_manifest["gap_count"]:
                    plan_retries(tasks, state, previous_database.parent)
            with (version / "logs" / "preparation.log").open("a", encoding="utf8") as log, redirect_stderr(log):
                inputs, settings, selection = prepare_inputs(tasks, state, args, api, catalog)
            work = freeze_inputs(api, tasks, state, inputs, settings, args.model_src.resolve())
            compute(api, tasks, state, args, work, settings)
            candidate = work / "manifest.json"
            if candidate.is_file():
                report = json.loads((work / RELEASE_AUDIT).read_bytes())
            else:
                report = assess(work, settings, selection, state["collection_errors"])
                write_manifest(api, tasks, state, work, settings, report, False)
                tasks.completed(state, "quality", {})
                state.pop("retry", None)
                tasks.save(state)
            acceptance_file = work / "accepted-gaps.json"
            previous_acceptance = json.loads(acceptance_file.read_bytes()) if acceptance_file.is_file() else None
            already_accepted = (previous_acceptance and previous_acceptance.get("version") == state["version"]
                                and previous_acceptance.get("gap_sha256") == report["gap_sha256"]
                                and previous_acceptance.get("gap_count") == report["gap_count"])
            accepted = bool(already_accepted) or ask_acceptance(report, work)
            manifest = write_manifest(api, tasks, state, work, settings, report, accepted)
            if accepted:
                publish(args.catalog or api.LOCAL / "datasets" / "catalog.json", request.dataset_id, work / DATABASE)
                state["status"] = manifest["status"]
                print("Dataset finalized with accepted gaps." if report["gap_count"] else "Dataset finalized.", flush=True)
            else:
                state["status"] = "incomplete"
                print("Dataset remains incomplete. Progress saved.", flush=True)
            tasks.save(state)
            show_result(work, manifest)
            return 0 if accepted else 2
        except KeyboardInterrupt:
            state["status"] = "interrupted"
            tasks.save(state)
            print("Build interrupted. Progress saved. Run the same command to resume.", flush=True)
            return 130
        except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error, RequestException) as error:
            state["status"] = "failed"
            with (version / "logs" / "failure.log").open("a", encoding="utf8") as log:
                traceback.print_exc(file=log)
            tasks.save(state)
            print(f"Build failed: {error}\nProgress saved. Details: {version / 'logs' / 'failure.log'}", flush=True)
            return 1


def reproduce(args, api):
    original = args.frozen_input.resolve(strict=True)
    original_manifest, _, original_sha = verify_snapshot(original / DATABASE, require_release=False)
    identity = f"{original_manifest['dataset_id']}-reproduce-{original_sha[:10]}"
    request = BuildRequest(original_manifest["request"], identity)
    tasks = BuildTasks(args.output.resolve(), request)
    with tasks.lock():
        computation = {"reproduction_of": original_sha, "python": sys.version,
                       "dependencies": {name: metadata.version(name) for name in ("numpy", "pandas", "pydantic", "PyYAML")}
                       if original_manifest["kind"] == "comprehensive" else {}}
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
                api.copy_verified_inputs(original, work, sources["inputs"])
                for folder in ("builder-source", "model-source"):
                    source = original / folder
                    if source.is_dir() and not (work / folder).is_dir():
                        temporary = version / f".{folder}-{uuid4().hex}"
                        shutil.copytree(source, temporary, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
                        os.replace(temporary, work / folder)
                atomic_json(work / "sources.json", sources)
                tasks.completed(state, "freeze", {})
            settings = original_manifest["settings"]
            compute(api, tasks, state, args, work, settings)
            selection = json.loads((work / "selection.json").read_bytes())
            provenance = json.loads((work / "collection-provenance.json").read_bytes())
            report = assess(work, settings, selection, provenance["errors"])
            comparison = compare(original / DATABASE, work / DATABASE)
            atomic_json(work / "reproduction.json", {"source_database_sha256": original_sha, "comparison": comparison})
            if any(result["differences"] for result in comparison.values()):
                state["status"] = "failed"
                tasks.save(state)
                print(f"Reproduction differs from the frozen dataset. Details: {work / 'reproduction.json'}", flush=True)
                return 1
            accepted = not report["gap_count"] or original_manifest["status"] == "ready_with_gaps"
            manifest = write_manifest(api, tasks, state, work, settings, report, accepted)
            if manifest.get("accepted_gaps"):
                inherited = {**manifest["accepted_gaps"], "accepted_from_version": original_manifest["version"],
                             "acceptance_mode": "verified_reproduction"}
                atomic_json(work / "accepted-gaps.json", inherited)
                manifest["accepted_gaps"] = inherited
            manifest["reproduction_of"] = {"version": original_manifest["version"], "database_sha256": original_sha}
            atomic_json(work / "manifest.json", manifest)
            state["status"] = manifest["status"]
            tasks.save(state)
            print(f"Reproduction verified against all database tables and views: {work}", flush=True)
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
            print(f"Reproduction failed: {error}\nProgress saved. Details: {version / 'logs' / 'failure.log'}", flush=True)
            return 1

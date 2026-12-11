import importlib.util
import json
import os
import shutil
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

from requests import RequestException

from stock_datasets.config import LOCAL
from stock_datasets.config import PROJECT_ROOT as ROOT
from stock_datasets.runtime.clock import market_day
from stock_datasets.runtime.files import atomic_json
from stock_datasets.runtime.processes import run_script
from stock_datasets.snapshots.files import file_receipt, fingerprint, verify_inputs
from stock_datasets.snapshots.layout import (
    MEMBERSHIP,
    registry,
)
from stock_datasets.sources.baostock import collect_calendar, collect_reference
from stock_datasets.sources.industry import supplement_reference_inputs
from stock_datasets.workflows.recovery import prepare_source_retry
from stock_datasets.workflows.selection import prepare_selection

SOURCE_STAGES = (
    "reference",
    "calendar",
    "selection",
    "prices",
    "financial",
    "dividends",
    "industry",
)

def cache_for(args, request):
    if args.cache:
        return args.cache.resolve()
    if request["input"] == "index":
        for key, definition in registry()["datasets"].items():
            if definition["index"] == request["index"]:
                cached = LOCAL / "datasets" / key / "inputs"
                if cached.is_dir():
                    return cached
    return LOCAL / "cache"

def copy_seed(cache, directory, symbols=(), *, kind="comprehensive", refresh=False):
    names = [
        "baostock-listing.json",
        "trading-calendar.json",
        "current-constituents.json",
        "sw-industry-coverage.json",
        "financial-evidence.json",
        "template-evidence.json",
        "eastmoney-announced-annual-roe.json",
        "corporate-actions.json",
        "verified-prelisting-dividends.json",
        "data-gap-evidence.json",
    ]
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
            f"{'sh' if code.startswith('6') else 'sz'}.{code}" for code in symbols
        ]
        for symbol in codes:
            name = symbol if folder == "daily" else symbol.split(".")[-1]
            for relative in (
                Path(folder) / f"{name}.json",
                Path(folder) / ".coverage" / f"{name}.json",
            ):
                if refresh and ".coverage" in relative.parts:
                    continue
                source, target = cache / relative, directory / relative
                if source.is_file() and not target.exists():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source, target)

def collection_environment(directory, config, symbols, refresh):
    runtime = importlib.util.find_spec("data.collection_runtime")
    if runtime is None or runtime.origin is None:
        raise ValueError(
            "Install a compatible Stock Robot environment before collecting data."
        )
    runtime_source = Path(runtime.origin).resolve().parents[1]
    env = dict(
        os.environ,
        DATASET_WORK=str(directory),
        DATASET_CONFIG=str(config),
        DATASET_CODES=",".join(
            f"{'sh' if code.startswith('6') else 'sz'}.{code}" for code in symbols
        ),
        DATASET_MODEL_SRC=str(runtime_source),
        DATASET_REFRESH="1" if refresh else "0",
        PYTHONPATH=os.pathsep.join((str(runtime_source), str(ROOT / "src"), str(ROOT))),
        PYTHONDONTWRITEBYTECODE="1",
        PYTHONIOENCODING="utf-8",
    )
    return env

def settings_for(request, calendar, symbols):
    settings = json.loads((ROOT / "config/hs300.json").read_bytes())
    for key in ("index_membership", "reference_hs300", "holdout_start"):
        settings.pop(key, None)
    start, end = request["start"], request["end"]
    kind = request["type"]
    sessions = calendar["trading_days"]
    observation_days = [day for day in sessions if start <= day <= end]
    if not observation_days:
        raise ValueError(
            "The observation period contains no verified trading sessions."
        )
    position = sessions.index(observation_days[-1])
    last = (
        sessions[min(position + 250, len(sessions) - 1)]
        if kind == "comprehensive"
        else end
    )
    settings.update(
        start=start,
        end=end,
        quote_start=calendar["start"],
        quote_end=last,
        financial_start=f"{date.fromisoformat(start).year - 3:04d}-01-01",
        dataset_type=kind,
        tracking_scope="full",
        managed_request=True,
        fixed_pool=True,
        membership=MEMBERSHIP,
        symbols=symbols,
        include_amount=True,
        horizons=[20, 40, 60, 120, 250] if kind == "comprehensive" else [],
    )
    settings["data_as_of"] = last
    return settings

def source_stage(
    tasks, state, name, directory, operation, outputs, *, offline=False, quiet=True
):
    receipt = state["stages"].get(name)
    if receipt and (not receipt.get("offline") or offline):
        verify_inputs(directory, receipt["files"])
        print(f"{name.replace('_', ' ').title()} | reused", flush=True)
        return
    print(f"{name.replace('_', ' ').title()} | started", flush=True)
    if quiet:
        log_path = tasks.directory(state) / "logs" / f"{name}.log"
        with (
            log_path.open("a", encoding="utf8") as log,
            redirect_stdout(log),
            redirect_stderr(log),
        ):
            result = operation()
    else:
        result = operation()
    tasks.completed(
        state,
        name,
        {
            "files": file_receipt(directory, outputs()),
            "offline": offline,
            "result": result,
        },
    )
    state["collection_errors"].pop(name, None)
    tasks.save(state)

def prepare_inputs(tasks, state, args, catalog):
    version = tasks.directory(state)
    directory = version / "inputs"
    directory.mkdir(exist_ok=True)
    if (
        tasks.request.source_bytes is not None
        and not (directory / "pool-source.json").is_file()
    ):
        with NamedTemporaryFile("wb", dir=directory, delete=False) as temporary:
            temporary.write(tasks.request.source_bytes)
            temporary_path = Path(temporary.name)
        os.replace(temporary_path, directory / "pool-source.txt")
        atomic_json(
            directory / "pool-source.json",
            {
                "original_name": args.symbols.name,
                "file": "pool-source.txt",
                "sha256": fingerprint(directory / "pool-source.txt"),
            },
        )
    cache = cache_for(args, state["request"])
    if state.get("parent_version"):
        parent = tasks.root / state["parent_version"]
        cache = parent / "inputs"
        if not state["stages"]:
            shutil.copytree(cache, directory, dirs_exist_ok=True)
            previous = json.loads((parent / "task-state.json").read_bytes())
            state["stages"] = {
                name: value
                for name, value in previous["stages"].items()
                if name in SOURCE_STAGES
            }
            state["collection_errors"] = previous["collection_errors"].copy()
            tasks.save(state)
    copy_seed(cache, directory, kind=state["request"]["type"], refresh=state["refresh"])
    source_stage(
        tasks,
        state,
        "reference",
        directory,
        lambda: collect_reference(directory, cache, offline=args.offline),
        lambda: [directory / "baostock-listing.json"],
        offline=args.offline,
    )
    first = date.fromisoformat(state["request"]["start"])
    end = date.fromisoformat(state["request"]["end"])
    comprehensive = state["request"]["type"] == "comprehensive"
    lower = first - timedelta(days=365) if comprehensive else first
    upper = min(market_day(), end + timedelta(days=740)) if comprehensive else end
    if args.offline and (cache / "trading-calendar.json").is_file():
        upper = min(
            upper,
            date.fromisoformat(
                json.loads((cache / "trading-calendar.json").read_bytes())["end"]
            ),
        )
    source_stage(
        tasks,
        state,
        "calendar",
        directory,
        lambda: collect_calendar(directory, cache, lower, upper, offline=args.offline),
        lambda: [directory / "trading-calendar.json"],
        offline=args.offline,
    )
    calendar = json.loads((directory / "trading-calendar.json").read_bytes())
    days = [
        day
        for day in calendar["trading_days"]
        if first.isoformat() <= day <= end.isoformat()
    ]
    source_stage(
        tasks,
        state,
        "selection",
        directory,
        lambda: prepare_selection(
            state["request"],
            directory,
            cache,
            days,
            catalog,
            offline=args.offline,
            frozen_current=state.get("selection_initialized", False),
        ),
        lambda: [
            directory / MEMBERSHIP,
            directory / "selection.json",
            directory / "current-constituents.json",
            *(directory / "selection-sources").rglob("*"),
        ],
        offline=args.offline,
    )
    state["selection_initialized"] = True
    tasks.save(state)
    selection = json.loads((directory / "selection.json").read_bytes())
    symbols = selection["symbols"]
    added = set(symbols) - set(state.get("selected_symbols", []))
    if added:
        dependent_sources = (
            ("prices", "financial", "dividends", "industry")
            if comprehensive
            else ("prices",)
        )
        for name in dependent_sources:
            state["stages"].pop(name, None)
            plan = state.get("retry", {}).get("plans", {}).get(name)
            if plan:
                for code in added:
                    plan["stocks"].setdefault(code, [])
        # 名单完成凭据与下游失效一并保存，中断后仍会补采新增证券。
        state["selected_symbols"] = symbols
        tasks.save(state)
    settings = settings_for(state["request"], calendar, symbols)
    config = version / "collection-config.json"
    atomic_json(config, settings)
    copy_seed(
        cache,
        directory,
        symbols,
        kind=state["request"]["type"],
        refresh=state["refresh"],
    )
    # 新刷新版本首次播种时跳过旧覆盖凭据，其后依靠新凭据续采。
    env = collection_environment(directory, config, symbols, False)
    stages: list[tuple[str, str, tuple[str, ...], str]] = [
        ("prices", "sources.prices", ("0", "1"), "daily")
    ]
    if comprehensive:
        stages.extend(
            (
                (
                    "financial",
                    "sources.eastmoney.financial",
                    (),
                    "eastmoney-financial-snapshots",
                ),
                ("dividends", "sources.eastmoney.dividends", (), "dividends-by-issuer"),
            )
        )
    for name, script, parameters, folder in stages:
        retry_symbols = prepare_source_retry(
            tasks, state, directory, cache, name, offline=args.offline
        )
        stage_env = dict(env)
        if retry_symbols is not None:
            stage_env["DATASET_CODES"] = ",".join(
                f"{'sh' if code.startswith('6') else 'sz'}.{code}"
                for code in retry_symbols
            )

        def collect(
            script=script, name=name, parameters=parameters, stage_env=stage_env
        ):
            if args.offline:
                return {"offline": True}
            code = run_script(
                ROOT / "src",
                script,
                stage_env,
                version / "logs" / f"{name}.log",
                name.title(),
                parameters=parameters,
            )
            if code:
                raise RuntimeError(
                    f"The {name} collector returned exit code {code}. See logs/{name}.log."
                )
            return {"exit_code": code}

        try:
            source_stage(
                tasks,
                state,
                name,
                directory,
                collect,
                lambda folder=folder: (directory / folder).rglob("*.json"),
                offline=args.offline,
                quiet=False,
            )
        except (RuntimeError, OSError, ValueError) as error:
            state["collection_errors"][name] = str(error)
            tasks.save(state)
            print(
                f"{name.title()} | some data is unavailable | details saved", flush=True
            )
    if comprehensive:
        try:
            prepare_source_retry(
                tasks, state, directory, cache, "industry", offline=args.offline
            )
            source_stage(
                tasks,
                state,
                "industry",
                directory,
                lambda: supplement_reference_inputs(
                    directory,
                    cache,
                    symbols,
                    offline=args.offline,
                    retry="industry" in state.get("retry", {}).get("plans", {}),
                ),
                lambda: [
                    directory / "sw-industry-coverage.json",
                    directory / "financial-evidence.json",
                    directory / "template-evidence.json",
                ],
                offline=args.offline,
            )
        except (OSError, ValueError, KeyError, RequestException) as error:
            state["collection_errors"]["industry"] = str(error)
            tasks.save(state)
    atomic_json(directory / "request.json", state["request"])
    atomic_json(
        directory / "collection-provenance.json",
        {
            "stages": {
                key: value
                for key, value in state["stages"].items()
                if key in SOURCE_STAGES
            },
            "errors": state["collection_errors"],
        },
    )
    return directory, settings, selection

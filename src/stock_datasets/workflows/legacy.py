import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from datetime import date
from importlib import metadata
from pathlib import Path
from time import perf_counter

from stock_datasets.compute.price_views import create_price_views
from stock_datasets.compute.repairs import (
    repair_industry_history,
    repair_industry_names,
    repair_snapshot,
)
from stock_datasets.config import LOCAL, UsageError
from stock_datasets.config import PROJECT_ROOT as ROOT
from stock_datasets.runtime.stages import run
from stock_datasets.snapshots.comparison import compare, read_db
from stock_datasets.snapshots.files import (
    copy_verified_inputs,
    fingerprint,
    folder_manifest,
    write_json,
)
from stock_datasets.snapshots.freeze import freeze_builder
from stock_datasets.snapshots.layout import (
    CANDIDATES_MANIFEST,
    DATABASE,
    MEMBERSHIP,
    RELEASE_AUDIT,
    index_identity,
    registry,
)
from stock_datasets.sources.industry import supplement_industry
from stock_datasets.universe.fixed_pool import (
    fixed_settings,
    prepare_pool,
)
from stock_datasets.universe.membership import read_membership
from stock_datasets.workflows.inputs import (
    required_codes,
    stage_financial_evidence,
    stage_input,
)

DB_NAME = DATABASE
STAGES = (
    "compute.observations",
    "compute.facts",
    "compute.financial",
    "quality.audit",
    "quality.exclusions",
)


def execute_legacy(args):
    definitions = registry()
    if args.catalog:
        raise UsageError("--catalog 仅适用于 publish、restore 或 docs")
    if args.frozen_input:
        if args.action != "reproduce":
            raise UsageError("冻结输入只用于复现")
        args.config = next(
            path
            for name in (
                "score-config.json",
                "build-config.json",
                "index-build-config.json",
                "snapshot/fixed-config.json",
            )
            if (path := (args.frozen_input / name)).is_file()
        )
    if args.cpu_workers not in (None, "auto") and (
        not (
            args.cpu_workers.isascii()
            and args.cpu_workers.isdecimal()
            and (int(args.cpu_workers) >= 1)
        )
    ):
        raise UsageError("--cpu-workers 需要 auto 或正整数")
    if (args.action == "score") != bool(args.base):
        raise UsageError("score 需要 --base 指定已建基础库目录")
    if args.score_config and args.action != "score":
        raise UsageError("--score-config 仅适用于 score")
    if (args.repair_evidence or args.sw_industry_source) and args.action not in (
        "base",
        "build",
        "reproduce",
    ):
        raise UsageError("补值证据选项适用于 base、build 和 reproduce")
    if args.base:
        if args.config or args.symbols:
            raise UsageError("score 使用基础库的快照配置")
        args.base = args.base.resolve()
        args.config = args.base / "base-config.json"
        base_manifest = json.loads((args.base / "manifest.json").read_bytes())
        if base_manifest.get("kind") != "base":
            raise UsageError("--base 需要基础库构建目录")
    if args.symbols and (
        not args.start
        or not args.end
        or args.action not in ("base", "build", "reproduce")
    ):
        raise UsageError("--symbols 需要 build 或 reproduce 和固定 --start、--end")
    if args.holdout_start and args.action != "reproduce":
        raise UsageError("请在训练时指定分界日，--holdout-start 仅用于复现旧构建")
    if not args.symbols and any(
        (
            args.start,
            args.end,
            args.holdout_start,
            args.offline and args.action != "collect-membership",
        )
    ):
        raise UsageError("自选区间选项需要 --symbols")
    if args.symbols and args.config:
        raise UsageError("自选股票池使用 v4 财务规则；离线复现可直接指定快照配置")
    if args.action == "compare":
        result = compare(args.baseline, args.output)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return int(any(item["differences"] for item in result.values()))
    definition = definitions["datasets"].get(args.dataset or definitions["default"])
    if not args.config and definition is None:
        raise UsageError("未知数据集，请登记构建配置或提供 --config")
    config = (args.config or ROOT / "config" / definition["config"]).resolve()
    settings = json.loads(config.read_bytes())
    pool_input = None
    if args.index_pool:
        if (
            not (args.config or args.dataset)
            or args.symbols
            or args.action not in ("collect", "base", "build", "reproduce")
        ):
            raise UsageError(
                "--index-pool 需要 --config 或 --dataset，支持 collect、base、build 和 reproduce"
            )
        if settings.get("fixed_pool"):
            raise UsageError(
                "--index-pool 需要按历史成员构建的配置，不能启用 fixed_pool"
            )
        manifest = (args.index_pool / "manifest.json").read_bytes()
        info = json.loads(manifest)
        raw = (args.index_pool / "membership.csv").read_bytes()
        if hashlib.sha256(raw).hexdigest() != info.get("membership_sha256"):
            raise UsageError("成分表摘要与来源清单不一致，请重新导出")
        if (settings["start"], settings["end"]) != (info["start"], info["end"]):
            raise UsageError("构建配置与导出的指数观察区间不一致")
        if (
            not info.get("expected_size")
            or not info.get("checks")
            or (not info.get("trading_days"))
        ):
            raise UsageError(
                "指数目录缺少每日成分数、独立名单或交易日，请用 --evidence 重新导出"
            )
        read_membership(raw)
        pool_input = (raw, manifest)
        if (
            args.dataset
            and index_identity(settings)
            and (info["index"] != index_identity(settings))
        ):
            raise UsageError("成分清单的指数与 --dataset 配置不同")
        settings["membership"] = MEMBERSHIP
        settings["index_membership"] = info["index"]
        settings.pop("reference_hs300", None)
    if args.symbols:
        fixed_settings(settings, args.start, args.end)
        if args.action == "reproduce" and args.holdout_start:
            settings["holdout_start"] = args.holdout_start
    if args.action not in ("reproduce", "score"):
        settings.pop("holdout_start", None)
    date_keys = ["start", "end", "quote_start", "quote_end", "financial_start"]
    if "holdout_start" in settings:
        date_keys.append("holdout_start")
    for key in date_keys:
        if date.fromisoformat(settings[key]).isoformat() != settings[key]:
            raise ValueError(f"日期需使用 YYYY-MM-DD 格式 {key}")
    horizons = settings["horizons"]
    if (
        len(horizons) not in (3, 5)
        or sorted(set(horizons)) != horizons
        or min(horizons) < 1
    ):
        raise ValueError("收益窗口须为三个或五个递增正整数")
    default_cache = (
        LOCAL / "datasets" / args.dataset / "inputs"
        if args.dataset
        else LOCAL / "cache"
    )
    cache = (args.cache or default_cache).resolve()
    model = args.model_src.resolve()
    if args.action not in ("base", "collect-membership") and (
        not (model / "analysis/stock_model.py").is_file()
    ):
        raise FileNotFoundError(model / "analysis/stock_model.py")
    env = dict(
        os.environ,
        DATASET_CONFIG=str(config),
        DATASET_MODEL_SRC=str(model),
        PYTHONPATH=os.pathsep.join(
            (str(model), str(ROOT / "src"), str(LOCAL / "vendor"))
        ),
        PYTHONDONTWRITEBYTECODE="1",
        STOCK_ROBOT_INTERFACE_DATASET="1",
    )
    env.pop("STOCK_ROBOT_RESCORE_CODES", None)
    env.pop("DATASET_BUILDER_SRC", None)
    env["DATASET_LEGACY_CALENDAR"] = "1" if args.action == "reproduce" else "0"
    if args.action == "collect-calendar":
        env.update(
            DATASET_WORK=str(cache), DATASET_REFRESH="1" if args.refresh else "0"
        )
        run("sources.prices", env, "--calendar-only")
        return 0
    if args.action == "collect-membership":
        if not args.date:
            raise UsageError("collect-membership 至少需要一个 --date")
        for day in args.date:
            if date.fromisoformat(day).isoformat() != day:
                raise UsageError("成分快照日期需使用 YYYY-MM-DD 格式")
        from stock_datasets.sources.indices.snapshots import collect_snapshots
        from stock_datasets.universe.indices import resolve

        try:
            identity = index_identity(settings)
            if not identity:
                raise ValueError("采集成分快照需要配置 index_membership")
            pack = resolve(identity, ROOT.parent / "stock_robot/data/index_mapping.csv")
            output = collect_snapshots(
                settings,
                cache,
                args.date,
                pack,
                refresh=args.refresh,
                offline=args.offline,
            )
        except (OSError, ValueError, RuntimeError) as error:
            raise UsageError(str(error))
        print(output)
        return 0
    if args.action == "collect":
        codes = required_codes(cache, settings, pool_input)
        if not codes:
            raise ValueError("指定区间无历史成分")
        env["DATASET_CODES"] = ",".join(codes)
        env["DATASET_WORK"] = str(cache)
        env["DATASET_REFRESH"] = "1" if args.refresh else "0"
        for script, parameters in (
            ("sources.prices", ("0", "1")),
            ("sources.eastmoney.financial", ()),
            ("sources.eastmoney.dividends", ()),
        ):
            run(script, env, *parameters)
        expected = [
            cache / "daily" / f"{code}.json" for code in [settings["benchmark"], *codes]
        ]
        expected += [
            cache / directory / f"{code[3:]}.json"
            for code in codes
            for directory in ("eastmoney-financial-snapshots", "dividends-by-issuer")
        ]
        missing = [
            path.relative_to(cache).as_posix()
            for path in expected
            if not path.is_file()
        ]
        if missing:
            print(
                f"缺少 {len(missing)} 个缓存文件：{', '.join(missing[:12])}",
                file=sys.stderr,
            )
            return 1
        return 0
    if args.reuse_scores_from is not None:
        previous = args.reuse_scores_from.resolve()
        if not previous.is_file():
            raise FileNotFoundError(previous)
        with closing(read_db(previous)) as cached:
            for table in (
                "verified_daily_scores",
                "verified_daily_dividend_yields",
                "verified_daily_score_inputs",
            ):
                cached.execute(f"SELECT * FROM {table} LIMIT 0")
        env["DATASET_REUSE_DB"] = str(previous)
    else:
        env.pop("DATASET_REUSE_DB", None)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="build-", dir=output))
    snapshot = work / "snapshot"
    print(work, flush=True)
    elapsed = {}
    staged = {}
    started = perf_counter()
    if args.base:
        raw_sources = (args.base / "sources.json").read_bytes()
        if (
            hashlib.sha256(raw_sources).hexdigest()
            != base_manifest["source_manifest_sha256"]
        ):
            raise ValueError("基础构建来源清单已改变")
        inputs = json.loads(raw_sources)["inputs"]
        staged = copy_verified_inputs(args.base, work, inputs)
        env["DATASET_CONFIG"] = str(work / "base-config.json")
        if settings != json.loads((work / "base-config.json").read_bytes()):
            raise ValueError("基础构建配置已改变")
        legacy_base = settings.pop("holdout_start", None) is not None
        if args.score_config:
            overrides = json.loads(args.score_config.read_bytes())
            if not isinstance(overrides, dict) or set(overrides) != {"thresholds"}:
                raise UsageError("--score-config 须包含 thresholds 对象")
            settings.update(overrides)
        if "thresholds" not in settings:
            settings["thresholds"] = definitions["scoring_thresholds"]
        thresholds = settings["thresholds"]
        if (
            not isinstance(thresholds, dict)
            or any(
                type(thresholds.get(name)) not in (int, float)
                for name in ("attack", "watch")
            )
            or (not 0 < thresholds["watch"] < thresholds["attack"] <= 10)
        ):
            raise UsageError("评分阈值须为数字，并满足 0 < watch < attack <= 10")
        write_json(work / "score-config.json", settings)
        env["DATASET_CONFIG"] = str(work / "score-config.json")
        shutil.copy2(args.base / "base.sqlite", work / DB_NAME)
        if fingerprint(work / DB_NAME) != base_manifest["database_sha256"]:
            raise ValueError("基础数据库已改变")
        if legacy_base:
            with closing(sqlite3.connect(work / DB_NAME)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                db.execute("DROP VIEW price_samples")
                db.execute("DROP VIEW price_candidates")
                db.execute("ALTER TABLE daily_samples DROP COLUMN split")
                create_price_views(db, horizons)
    elif args.frozen_input:
        frozen = args.frozen_input.resolve(strict=True)
        frozen_sources = json.loads((frozen / "sources.json").read_bytes())["inputs"]
        staged = copy_verified_inputs(frozen, work, frozen_sources)
        env["DATASET_CONFIG"] = str(work / config.relative_to(frozen))
    elif args.symbols:
        snapshot.mkdir()
        codes = prepare_pool(cache, snapshot, args.symbols, settings)
        events = cache / "corporate-actions.json"
        shutil.copy2(
            events if events.is_file() else ROOT / "config/corporate-actions.json",
            snapshot / "corporate-actions.json",
        )
        if settings["rejected"]:
            print("名单中未覆盖的代码", settings["rejected"], flush=True)
        stage_financial_evidence(snapshot)
        config = snapshot / "fixed-config.json"
        write_json(config, settings)
        env["DATASET_CONFIG"] = str(config)
        if not args.offline and args.action == "build":
            supplement_industry(snapshot, settings["symbols"])
            collection = dict(
                env,
                DATASET_WORK=str(snapshot),
                DATASET_CODES=",".join(codes),
                DATASET_REFRESH="1" if args.refresh else "0",
            )
            for script, parameters in (
                ("sources.prices", ("0", "1")),
                ("sources.eastmoney.financial", ()),
                ("sources.eastmoney.dividends", ()),
            ):
                try:
                    run(script, collection, *parameters)
                except subprocess.CalledProcessError as error:
                    print(
                        f"采集未完整：{script}，退出码 {error.returncode}", flush=True
                    )
        staged = stage_input(snapshot, work, settings)
    else:
        staged = stage_input(cache, work, settings, pool_input)
        if pool_input:
            frozen_config = work / "index-build-config.json"
            write_json(frozen_config, settings)
            env["DATASET_CONFIG"] = str(frozen_config)
    if not (args.base or args.frozen_input):
        evidence_path = args.repair_evidence or cache / "data-gap-evidence.json"
        industry_source = args.sw_industry_source or cache / "sw-industry-source"
        audit = {}
        evidence = {}
        codes = None
        if (
            args.repair_evidence
            or evidence_path.is_file()
            or industry_source.is_dir()
            or args.sw_industry_source
        ):
            codes = (
                set(settings["symbols"])
                if args.symbols
                else {
                    symbol.split(".")[1]
                    for symbol in required_codes(work, settings, pool_input)
                }
            )
        if args.repair_evidence or evidence_path.is_file():
            evidence = json.loads(evidence_path.read_bytes())
            write_json(work / "data-gap-evidence.json", evidence)
            if args.symbols:
                write_json(snapshot / "data-gap-evidence.json", evidence)
            audit.update(repair_snapshot(work, evidence, codes))
        if industry_source.is_dir() or args.sw_industry_source:
            audit["industry_history_repaired"] = repair_industry_history(
                work, industry_source, codes
            )
            if args.symbols:
                shutil.copytree(
                    work / "sw-industry-source", snapshot / "sw-industry-source"
                )
        if periods := evidence.get("industry_name_periods"):
            audit["industry_names_repaired"] = repair_industry_names(
                work, periods, codes
            )
        if audit:
            write_json(work / "data-gap-repair-audit.json", audit)
    elapsed["stage_input"] = round(perf_counter() - started, 3)
    if args.action == "base":
        write_json(work / "base-config.json", settings)
        env.update(
            DATASET_CONFIG=str(work / "base-config.json"), DATASET_WORK=str(work)
        )
        started = perf_counter()
        input_hashes = folder_manifest(work)
        builder_files = freeze_builder(work, env)
        write_json(
            work / "sources.json",
            {"inputs": input_hashes, "builder_files": builder_files},
        )
        elapsed["source_hashes"] = round(perf_counter() - started, 3)
        for stage in STAGES[:2]:
            started = perf_counter()
            run(stage, env, offline=True)
            elapsed[stage] = round(perf_counter() - started, 3)
        database = (work / DB_NAME).rename(work / "base.sqlite")
        with closing(read_db(database)) as db:
            coverage = dict(
                db.execute(
                    "SELECT horizon,count(*) FROM price_samples GROUP BY horizon"
                )
            )
        observed = json.loads((work / CANDIDATES_MANIFEST).read_bytes())[
            "last_observed_quote"
        ]
        manifest = {
            "kind": "base",
            "settings": settings,
            "stage_seconds": elapsed,
            "staging": staged,
            "last_observed_quote": observed,
            "builder_revision": json.loads(
                (work / "builder-source/builder-revision.json").read_bytes()
            ),
            "database_sha256": fingerprint(database),
            "training_rows_by_horizon": coverage,
            "source_manifest_sha256": fingerprint(work / "sources.json"),
        }
        write_json(work / "manifest.json", manifest)
        write_json(
            output / (work.name + ".json"),
            {"database": str(database), "manifest": str(work / "manifest.json")},
        )
        return 0
    if not (args.base or args.symbols or pool_input or args.frozen_input):
        effective_config = work / "build-config.json"
        write_json(effective_config, settings)
        env["DATASET_CONFIG"] = str(effective_config)
    started = perf_counter()
    input_hashes = inputs if args.base else folder_manifest(work)
    if args.base:
        input_hashes = {
            **input_hashes,
            "score-config.json": fingerprint(work / "score-config.json"),
        }
    frozen_model = work / "model-source"
    revision_file = model.parent / "stock-robot-revision.txt"
    model_revision = (
        revision_file.read_text().strip() if revision_file.is_file() else None
    )
    if work.is_relative_to(model):
        raise ValueError("构建输出不能位于模型源码目录内")
    shutil.copytree(
        model, frozen_model, ignore=shutil.ignore_patterns("__pycache__", "*.pyc")
    )
    source_hashes = folder_manifest(frozen_model)
    env["DATASET_MODEL_SRC"] = str(frozen_model)
    builder_files = freeze_builder(work, env)
    env["PYTHONPATH"] = os.pathsep.join(
        (str(frozen_model), env["DATASET_BUILDER_SRC"], str(LOCAL / "vendor"))
    )
    write_json(
        work / "sources.json",
        {
            "inputs": input_hashes,
            "model_files": source_hashes,
            "builder_files": builder_files,
        },
    )
    elapsed["source_hashes"] = round(perf_counter() - started, 3)
    env["DATASET_WORK"] = str(work)
    concurrency = {}
    for stage in STAGES[2:] if args.base else STAGES:
        started = perf_counter()
        run(stage, env, offline=True)
        elapsed[stage] = round(perf_counter() - started, 3)
        if stage == "compute.financial":
            started = perf_counter()
            for key, value in (
                ("DATASET_CPU_WORKERS", args.cpu_workers),
                ("DATASET_SCORE_WORKERS", args.score_workers),
            ):
                if value is None:
                    env.pop(key, None)
                else:
                    env[key] = value
            run("compute.scores", env, offline=True)
            concurrency = json.loads((work / "score-statistics.json").read_bytes())
            elapsed["score"] = round(perf_counter() - started, 3)
    database = work / DB_NAME
    with closing(read_db(database)) as db:
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("SQLite 完整性检查失败")
        if settings.get("holdout_start"):
            eligible = dict(
                db.execute(
                    "\n                SELECT split, count(*) FROM daily_model_eligibility\n                WHERE model_status='eligible' GROUP BY split\n            "
                )
            )
        else:
            eligible = dict(
                db.execute(
                    "SELECT horizon,count(*) FROM training_samples GROUP BY horizon"
                )
            )
    if args.base:
        observed = base_manifest.get("last_observed_quote")
    else:
        observed = json.loads((work / CANDIDATES_MANIFEST).read_bytes())[
            "last_observed_quote"
        ]
    manifest = {
        "settings": settings,
        "eligible": eligible,
        "database_sha256": fingerprint(database),
        "last_observed_quote": observed,
        "python": sys.version,
        "model_src": str(model),
        "model_revision": model_revision,
        "builder_revision": json.loads(
            (work / "builder-source/builder-revision.json").read_bytes()
        ),
        "dependencies": {
            name: metadata.version(name)
            for name in ("akshare", "numpy", "pandas", "pydantic", "PyYAML")
        },
        "source_manifest_sha256": fingerprint(work / "sources.json"),
        "release_audit_sha256": fingerprint(work / RELEASE_AUDIT),
    }
    if not settings.get("holdout_start"):
        manifest["training_rows_by_horizon"] = manifest.pop("eligible")
    if settings.get("fixed_pool"):
        with closing(read_db(database)) as db:
            manifest["coverage"] = [
                {"code": code, "horizon": h, "reason": status, "rows": n}
                for code, h, status, n in db.execute(
                    "SELECT code,horizon,status,count(*) FROM training_candidates GROUP BY 1,2,3"
                )
            ]
            manifest["training_rows_by_horizon"] = dict(
                db.execute(
                    "SELECT horizon,count(*) FROM training_samples GROUP BY horizon"
                )
            )
            seen = {r["code"] for r in manifest["coverage"]}
            manifest["without_observations"] = sorted(set(settings["symbols"]) - seen)
        manifest["label_basis"] = (
            "个股不复权价格收益率，下一交易日开盘至第 N 个交易日收盘"
        )
        industry = json.loads((work / "sw-industry-coverage.json").read_bytes())[
            "history"
        ]
        manifest["missing_industry_history"] = [
            code for code in settings["symbols"] if not industry.get(code)
        ]
    if args.base:
        manifest["base_sha256"] = base_manifest["database_sha256"]
    manifest["concurrency"] = concurrency
    manifest["staging"] = staged
    manifest["stage_seconds"] = elapsed
    if args.action == "reproduce":
        manifest["baseline_sha256"] = fingerprint(args.baseline)
        manifest["comparison"] = compare(args.baseline, database)
        write_json(work / "manifest.json", manifest)
        if any(item["differences"] for item in manifest["comparison"].values()):
            print("重建结果存在差异", flush=True)
            return 1
    write_json(work / "manifest.json", manifest)
    pointer = output / (work.name + ".json")
    write_json(
        pointer, {"database": str(database), "manifest": str(work / "manifest.json")}
    )
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    return 0

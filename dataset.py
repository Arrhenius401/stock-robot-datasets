"""训练数据集的采集、构建、核验与发布入口。"""

import argparse
import csv
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing
from datetime import date
from importlib import metadata, util
from multiprocessing import get_context
from pathlib import Path
from time import perf_counter

from pipeline.concurrency import (
    balanced_batches,
    initialize_worker,
    score_batch,
    score_budget,
)
from pipeline.data_gap_repair import (
    repair_industry_history,
    repair_industry_names,
    repair_snapshot,
)
from pipeline.dataset_docs import generate_docs
from pipeline.dataset_layout import (
    CANDIDATES_MANIFEST,
    DATABASE,
    INDEX_EVIDENCE,
    MEMBERSHIP,
    RELEASE_AUDIT,
    artifact,
    evidence_file,
    index_identity,
    membership_file,
    registry,
)
from pipeline.dataset_release import fingerprint, publish, verify_snapshot
from pipeline.fixed_pool import fixed_settings, prepare_pool, supplement_industry
from pipeline.membership import read_membership
from pipeline.price_samples import create_price_views
from pipeline.score_tables import create_score_tables
from pipeline.snapshot_comparison import compare, read_db

ROOT = Path(__file__).resolve().parent
LOCAL = ROOT / "local"
DB_NAME = DATABASE
STAGES = (
    "build-daily-candidates.py", "build-base.py", "build-interface-financial.py",
    "audit-daily-release.py", "annotate-interface-gaps.py",
)
def folder_manifest(root):
    manifest = {}
    links = {}
    for path in sorted(root.rglob("*")):
        if not path.is_file() or "__pycache__" in path.parts:
            continue
        info = path.stat()
        key = (info.st_dev, info.st_ino) if info.st_nlink > 1 and info.st_ino else None
        digest = links.get(key)
        if digest is None:
            digest = fingerprint(path)
            if key is not None:
                links[key] = digest
        manifest[path.relative_to(root).as_posix()] = digest
    return manifest


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf8")


def run(stage, env, *args, offline=False):
    print(stage, flush=True)
    pipeline = Path(env.get("DATASET_PIPELINE", str(ROOT / "pipeline")))
    script = str(pipeline / stage)
    command = [sys.executable, "-X", "utf8"]
    if offline:
        command += [str(pipeline / "offline.py")]
    subprocess.run(
        [*command, script, *args],
        env=env, check=True, cwd=ROOT,
    )


def freeze_builder(work, env):
    directory = work / "builder-source"
    directory.mkdir()
    for name in ("dataset.py", "index_pool.py"):
        shutil.copy2(ROOT / name, directory / name)
    for name in ("pipeline", "config"):
        shutil.copytree(ROOT / name, directory / name, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    receipt = ROOT / "builder-revision.json"
    if receipt.is_file():
        shutil.copy2(receipt, directory / receipt.name)
    else:
        revision = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=False,
        ) if shutil.which("git") else None
        write_json(directory / receipt.name, {
            "git_commit": revision.stdout.strip() if revision and revision.returncode == 0 else None,
        })
    env["DATASET_PIPELINE"] = str(directory / "pipeline")
    return folder_manifest(directory)


def replay_build(directory, output, cpu_workers):
    directory = directory.resolve(strict=True)
    database = artifact(directory, DATABASE)
    verify_snapshot(database, require_release=False)
    builder = directory / "builder-source" / "dataset.py"
    if not builder.is_file():
        raise ValueError("此快照未归档构建脚本，请使用历史版本的构建命令复现")
    command = [
        sys.executable, "-B", str(builder), "reproduce",
        "--frozen-input", str(directory), "--baseline", str(database), "--output", str(output.resolve()),
        "--model-src", str(directory / "model-source"),
    ]
    if cpu_workers:
        command.extend(("--cpu-workers", cpu_workers))
    return subprocess.run(command, cwd=ROOT, check=False).returncode


def prepare_score_shards(database, work, batches):
    """为每个评分进程准备独立的 SQLite 写入目标。"""
    shards = []
    with closing(read_db(database)) as source:
        schema = dict(source.execute("SELECT name, sql FROM sqlite_schema WHERE sql IS NOT NULL"))
    for index, batch in enumerate(batches):
        shard = work / f"score-worker-{index}.sqlite"
        with closing(sqlite3.connect(shard, uri=True)) as target, target:
            target.execute("ATTACH DATABASE ? AS seed", (database.as_uri() + "?mode=ro",))
            target.execute("CREATE TEMP TABLE symbols(code TEXT PRIMARY KEY)")
            target.executemany("INSERT INTO symbols VALUES(?)", ((code,) for code in batch))
            for name in ("verified_daily_financial", "interface_financial_days"):
                target.execute(schema[name])
                target.execute(f"INSERT INTO main.{name} SELECT * FROM seed.{name} WHERE code IN (SELECT code FROM symbols)")
            target.execute(schema["interface_days_by_snapshot"])
            name = "interface_financial_snapshots"
            target.execute(schema[name])
            target.execute("""
                INSERT INTO main.interface_financial_snapshots
                SELECT s.* FROM seed.interface_financial_snapshots s
                WHERE s.id IN (SELECT DISTINCT snapshot_id FROM main.interface_financial_days)
            """)
        shards.append(shard)
    return shards


def score(work, env, cpu_limit, score_limit):
    database = work / DB_NAME
    with closing(read_db(database)) as source:
        rows = dict(source.execute("SELECT code,count(*) FROM verified_daily_financial GROUP BY code"))
    stats = score_budget(cpu_limit, score_limit, rows)
    workers = stats["workers"]
    if workers == 0:
        with closing(sqlite3.connect(database)) as target, target:
            create_score_tables(target)
        write_json(work / "interface-daily-models.json", {})
        stats["batches"] = []
        return stats
    started = perf_counter()
    shards = []
    if workers > 1:
        batches = balanced_batches(rows, min(2 * workers, len(rows)))
        shards = prepare_score_shards(database, work, batches)
    stats["prepare_seconds"] = round(perf_counter() - started, 3)
    started = perf_counter()
    with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn"),
                             initializer=initialize_worker, initargs=(env,)) as pool:
        stats["batches"] = list(pool.map(score_batch, shards or [None]))
    stats["pool_seconds"] = round(perf_counter() - started, 3)
    if workers == 1:
        return stats
    started = perf_counter()
    tables = ("verified_daily_scores", "verified_daily_dividend_yields", "verified_daily_score_inputs")
    models = {}
    with closing(sqlite3.connect(database, uri=True)) as target:
        with closing(read_db(shards[0])) as first, target:
            for table in tables:
                target.execute(f"DROP TABLE IF EXISTS {table}")
                target.execute(first.execute("SELECT sql FROM sqlite_schema WHERE name=?", (table,)).fetchone()[0])
        for shard in shards:
            target.execute("ATTACH DATABASE ? AS worker", (shard.as_uri() + "?mode=ro",))
            with target:
                for table in tables:
                    target.execute(f"INSERT INTO main.{table} SELECT * FROM worker.{table}")
            target.execute("DETACH DATABASE worker")
            for fingerprint_value, model in json.loads(shard.with_suffix(".json").read_bytes()).items():
                if fingerprint_value in models and models[fingerprint_value] != model:
                    raise ValueError(f"评分进程返回的模型定义不一致 {fingerprint_value}")
                models[fingerprint_value] = model
        expected = target.execute("SELECT count(*) FROM verified_daily_financial").fetchone()[0]
        if any(target.execute(f"SELECT count(*) FROM {table}").fetchone()[0] != expected for table in tables):
            raise ValueError("分片评分缺少输出")
    write_json(work / "interface-daily-models.json", models)
    for shard in shards:
        shard.unlink()
        shard.with_suffix(".json").unlink()
    stats["merge_seconds"] = round(perf_counter() - started, 3)
    return stats


def required_codes(directory, settings, pool_input=None):
    if settings.get("tracking_scope") == "full":
        return [f"{'sh' if code.startswith('6') else 'sz'}.{code}" for code in settings["symbols"]]
    if pool_input:
        codes = {code for code, start, end in read_membership(pool_input[0])
                 if start <= settings["end"] and (not end or end > settings["start"])}
    else:
        with membership_file(directory, settings).open(encoding="utf-8-sig") as source:
            codes = {row["code"] for row in csv.DictReader(source)
                     if row["start_date"] <= settings["end"]
                     and (not row["end_date"] or row["end_date"] > settings["start"])}
    return [f"{'sh' if code.startswith('6') else 'sz'}.{code}" for code in sorted(codes)]


def stage_financial_evidence(folder):
    evidence = folder / "financial-evidence.json"
    if not evidence.exists():
        shutil.copy2(ROOT / "config" / evidence.name, evidence)


def stage_input(cache, work, settings, pool_input=None):
    if work.is_relative_to(cache):
        raise ValueError("构建输出目录不能位于输入缓存中")
    internal = cache.parent == work
    stats = {"copied_files": 0, "copied_bytes": 0, "linked_files": 0, "linked_bytes": 0}

    def stage_file(source, destination):
        size = Path(source).stat().st_size
        if internal:
            # 仅复用本次构建私有快照。外部缓存更新不能改变已生成的数据集。
            try:
                os.link(source, destination)
            except OSError:
                pass
            else:
                stats["linked_files"] += 1
                stats["linked_bytes"] += size
                return
        shutil.copy2(source, destination)
        stats["copied_files"] += 1
        stats["copied_bytes"] += size

    market_codes = required_codes(cache, settings, pool_input)
    security_codes = [code.split(".")[1] for code in market_codes]
    for directory, names in (
        ("daily", [settings["benchmark"], *market_codes]),
        ("eastmoney-financial-snapshots", security_codes),
        ("dividends-by-issuer", security_codes),
    ):
        for code in names:
            for parent in (Path(directory), Path(directory) / ".coverage"):
                relative = parent / f"{code}.json"
                if (cache / relative).is_file():
                    (work / parent).mkdir(parents=True, exist_ok=True)
                    stage_file(cache / relative, work / relative)
    file_names = {
        "baostock-listing.json", "sw-industry-coverage.json", "eastmoney-announced-annual-roe.json",
        "financial-evidence.json", "corporate-actions.json", "verified-prelisting-dividends.json",
        "data-gap-evidence.json", "data-gap-repair-audit.json",
        "trading-calendar.json", "label-calendar.json", "label-cutoff.json",
        settings.get("historical_scoring_template"),
        settings.get("negative_valuation_proofs"),
        "selection.json", "current-constituents.json", "collection-provenance.json", "request.json",
        "pool-source.txt", "pool-source.json",
        "industry-sources.json",
    }
    for name in sorted(file_names - {None}):
        if Path(name).name != name:
            raise ValueError(f"输入文件须位于缓存根目录：{name}")
        if (cache / name).is_file():
            stage_file(cache / name, work / name)
    stage_financial_evidence(work)
    if not (work / "corporate-actions.json").exists():
        shutil.copy2(ROOT / "config/corporate-actions.json", work / "corporate-actions.json")
    if pool_input:
        raw, manifest = pool_input
        (work / MEMBERSHIP).write_bytes(raw)
        (work / INDEX_EVIDENCE).write_bytes(manifest)
    else:
        stage_file(membership_file(cache, settings), work / MEMBERSHIP)
        if index_identity(settings) and not settings.get("fixed_pool"):
            stage_file(evidence_file(cache, settings), work / INDEX_EVIDENCE)
    settings["membership"] = MEMBERSHIP
    return stats


def copy_verified_inputs(base, work, inputs):
    """复制已冻结的基础输入并核对副本摘要。"""
    entries = []
    for name, expected in inputs.items():
        relative = Path(name)
        source = (base / relative).resolve(strict=True)
        if relative.anchor or ".." in relative.parts or not source.is_relative_to(base):
            raise ValueError(f"输入路径越界：{name}")
        entries.append((source, work / relative, expected))
    for parent in {dest.parent for _, dest, _ in entries}:
        parent.mkdir(parents=True, exist_ok=True)

    def copy_file(entry):
        source, dest, expected = entry
        shutil.copy2(source, dest)
        if fingerprint(dest) != expected:
            raise ValueError(f"输入快照已改变：{dest.relative_to(work)}")
        return dest.stat().st_size

    with ThreadPoolExecutor(max_workers=4) as pool:
        size = sum(pool.map(copy_file, entries))
    return {"copied_files": len(entries), "copied_bytes": size, "linked_files": 0, "linked_bytes": 0, "io_threads": 4}


def main():
    definitions = registry()
    parser = argparse.ArgumentParser(description="Collect, build, verify and export Shanghai/Shenzhen A-share datasets.")
    parser.add_argument("action", choices=["base", "score", "build", "export", "reproduce", "compare", "collect", "collect-calendar", "collect-membership", "publish", "restore", "docs"])
    parser.add_argument("--index", help="Shanghai/Shenzhen index code or exact name")
    parser.add_argument("--current", action="store_true", help="Use a frozen current constituent list")
    parser.add_argument("--type", choices=["comprehensive", "prices"], default="comprehensive", help="Dataset type (default: comprehensive)")
    parser.add_argument("--format", choices=["csv", "xlsx"], help="Export format")
    parser.add_argument("--table", action="append", help="Export an underlying table (repeatable; default: daily wide table)")
    parser.add_argument("--catalog", type=Path, help="Dataset catalog JSON")
    parser.add_argument("--dataset", help="Registered dataset identifier or legacy configuration")
    parser.add_argument("--candidate", type=Path, help="Candidate SQLite database for publish")
    parser.add_argument("--snapshot", type=Path, help="Frozen snapshot directory for restore or reproduce")
    parser.add_argument("--sha256", help="Archived database SHA-256 for restore")
    parser.add_argument("--frozen-input", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--base", type=Path, help="Base snapshot directory for score")
    parser.add_argument("--score-config", type=Path, help="Scoring threshold overrides as JSON")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--index-pool", type=Path, help="Legacy verified constituent directory matching the configuration dates")
    parser.add_argument("--symbols", type=Path, help="UTF-8 stock list or CSV with optional membership dates")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--holdout-start", help="Legacy split date, only for historical reproduce commands")
    parser.add_argument("--offline", action="store_true", help="Use available local inputs without network requests")
    parser.add_argument("--cache", type=Path, help="Existing source input directory")
    parser.add_argument("--repair-evidence", type=Path,
                        help="Verified dividend and book-value repair evidence")
    parser.add_argument("--sw-industry-source", type=Path,
                        help="Directory with SW industry history and dictionary workbooks")
    parser.add_argument("--model-src", type=Path, help="Scoring source directory (frozen local model or installed Stock Robot by default)")
    parser.add_argument("--baseline", type=Path, default=artifact(LOCAL / "baseline", DATABASE),
                        help="Baseline SQLite database for compare or reproduce")
    parser.add_argument("--reuse-scores-from", type=Path, help="Reuse matching scoring input fingerprints from a database")
    parser.add_argument("--score-workers", choices=["auto", *map(str, range(1, 9))])
    parser.add_argument("--cpu-workers", help="CPU process budget, auto or a positive integer")
    parser.add_argument("--date", action="append", default=[], help="Constituent snapshot date (repeatable)")
    parser.add_argument("--refresh", action="store_true", help="Refresh applicable source data into a new version")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    args.output = args.output or LOCAL / ("exports" if args.action == "export" else "builds")
    if args.model_src is None:
        args.model_src = LOCAL / "model/src"
        if not (args.model_src / "analysis/stock_model.py").is_file():
            try:
                installed_model = util.find_spec("analysis.stock_model")
            except ModuleNotFoundError:
                installed_model = None
            if installed_model is not None and installed_model.origin:
                args.model_src = Path(installed_model.origin).resolve().parents[1]
    if args.action == "reproduce" and args.frozen_input:
        frozen_manifest = json.loads((args.frozen_input / "manifest.json").read_bytes())
        if frozen_manifest.get("managed_request"):
            from pipeline.managed_build import reproduce

            return reproduce(args, sys.modules[__name__])
    if args.action == "export":
        if not args.dataset or not args.format:
            parser.error("export requires --dataset and --format.")
        from pipeline.dataset_export import export_dataset

        try:
            return export_dataset(args, sys.modules[__name__])
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            parser.error(str(error))
    if args.format or args.table:
        parser.error("--format and --table are used with export.")
    if args.action == "build" and (args.index or args.symbols):
        if args.config or args.dataset or args.index_pool or args.base or args.holdout_start:
            parser.error("Direct build requests use --index or --symbols and --start/--end. Use legacy configuration options separately.")
        from pipeline.managed_build import build

        try:
            return build(args, sys.modules[__name__])
        except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error) as error:
            parser.error(str(error))
    if args.index or args.current or args.type != "comprehensive":
        parser.error("--index, --current and --type are used with direct build requests.")
    if args.dataset and not re.fullmatch("[a-z0-9][a-z0-9-]*", args.dataset):
        parser.error("--dataset 需要小写数据集标识")
    if args.action == "restore":
        if not args.dataset or not args.snapshot or not args.sha256 or not re.fullmatch("[a-fA-F0-9]{64}", args.sha256):
            parser.error("restore 需要 --dataset、--snapshot 和原目录清单中的 --sha256")
        try:
            entry = publish(args.catalog or LOCAL / "datasets/catalog.json", args.dataset,
                            artifact(args.snapshot, DATABASE), restore_sha=args.sha256)
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            parser.error(str(error))
        print(json.dumps(entry, ensure_ascii=False, indent=2))
        return 0
    if args.action == "reproduce" and args.snapshot:
        try:
            return replay_build(args.snapshot, args.output, args.cpu_workers)
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            parser.error(str(error))
    if args.action == "publish":
        if not args.dataset or not args.candidate:
            parser.error("publish 需要 --dataset 和 --candidate")
        try:
            entry = publish(args.catalog or LOCAL / "datasets/catalog.json", args.dataset, args.candidate)
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            parser.error(str(error))
        print(json.dumps(entry, ensure_ascii=False, indent=2))
        return 0
    if args.action == "docs":
        try:
            count = generate_docs(args.catalog or LOCAL / "datasets/catalog.json", ROOT)
        except (OSError, ValueError) as error:
            parser.error(str(error))
        print(f"已核对并生成 {count} 份数据集文档")
        return 0
    if args.catalog:
        parser.error("--catalog 仅适用于 publish、restore 或 docs")
    if args.frozen_input:
        if args.action != "reproduce":
            parser.error("冻结输入只用于复现")
        args.config = next(path for name in ("score-config.json", "build-config.json", "index-build-config.json", "snapshot/fixed-config.json")
                           if (path := args.frozen_input / name).is_file())
    if args.cpu_workers not in (None, "auto") and not (args.cpu_workers.isascii() and args.cpu_workers.isdecimal() and int(args.cpu_workers) >= 1):
        parser.error("--cpu-workers 需要 auto 或正整数")
    if (args.action == "score") != bool(args.base):
        parser.error("score 需要 --base 指定已建基础库目录")
    if args.score_config and args.action != "score":
        parser.error("--score-config 仅适用于 score")
    if (args.repair_evidence or args.sw_industry_source) and args.action not in ("base", "build", "reproduce"):
        parser.error("补值证据选项适用于 base、build 和 reproduce")
    if args.base:
        if args.config or args.symbols:
            parser.error("score 使用基础库的快照配置")
        args.base = args.base.resolve()
        args.config = args.base / "base-config.json"
        base_manifest = json.loads((args.base / "manifest.json").read_bytes())
        if base_manifest.get("kind") != "base":
            parser.error("--base 需要基础库构建目录")
    if args.symbols and (not args.start or not args.end or args.action not in ("base", "build", "reproduce")):
        parser.error("--symbols 需要 build 或 reproduce 和固定 --start、--end")
    if args.holdout_start and args.action != "reproduce":
        parser.error("请在训练时指定分界日，--holdout-start 仅用于复现旧构建")
    if not args.symbols and any((args.start, args.end, args.holdout_start, args.offline and args.action != "collect-membership")):
        parser.error("自选区间选项需要 --symbols")
    if args.symbols and args.config:
        parser.error("自选股票池使用 v4 财务规则；离线复现可直接指定快照配置")
    if args.action == "compare":
        result = compare(args.baseline, args.output)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return int(any(item["differences"] for item in result.values()))
    definition = definitions["datasets"].get(args.dataset or definitions["default"])
    if not args.config and definition is None:
        parser.error("未知数据集，请登记构建配置或提供 --config")
    config = (args.config or ROOT / "config" / definition["config"]).resolve()
    settings = json.loads(config.read_bytes())
    pool_input = None
    if args.index_pool:
        if not (args.config or args.dataset) or args.symbols or args.action not in ("collect", "base", "build", "reproduce"):
            parser.error("--index-pool 需要 --config 或 --dataset，支持 collect、base、build 和 reproduce")
        if settings.get("fixed_pool"):
            parser.error("--index-pool 需要按历史成员构建的配置，不能启用 fixed_pool")
        manifest = (args.index_pool / "manifest.json").read_bytes()
        info = json.loads(manifest)
        raw = (args.index_pool / "membership.csv").read_bytes()
        if hashlib.sha256(raw).hexdigest() != info.get("membership_sha256"):
            parser.error("成分表摘要与来源清单不一致，请重新导出")
        if (settings["start"], settings["end"]) != (info["start"], info["end"]):
            parser.error("构建配置与导出的指数观察区间不一致")
        if not info.get("expected_size") or not info.get("checks") or not info.get("trading_days"):
            parser.error("指数目录缺少每日成分数、独立名单或交易日，请用 --evidence 重新导出")
        read_membership(raw)
        pool_input = raw, manifest
        if args.dataset and index_identity(settings) and info["index"] != index_identity(settings):
            parser.error("成分清单的指数与 --dataset 配置不同")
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
    if len(horizons) not in (3, 5) or sorted(set(horizons)) != horizons or min(horizons) < 1:
        raise ValueError("收益窗口须为三个或五个递增正整数")
    default_cache = LOCAL / "datasets" / args.dataset / "inputs" if args.dataset else LOCAL / "cache"
    cache = (args.cache or default_cache).resolve()
    model = args.model_src.resolve()
    if args.action not in ("base", "collect-membership") and not (model / "analysis/stock_model.py").is_file():
        raise FileNotFoundError(model / "analysis/stock_model.py")
    env = dict(os.environ, DATASET_CONFIG=str(config), DATASET_MODEL_SRC=str(model),
               PYTHONPATH=os.pathsep.join((str(model), str(ROOT / "pipeline"), str(LOCAL / "vendor"))),
               PYTHONDONTWRITEBYTECODE="1", STOCK_ROBOT_INTERFACE_DATASET="1")
    env.pop("STOCK_ROBOT_RESCORE_CODES", None)
    env.pop("DATASET_PIPELINE", None)
    env["DATASET_LEGACY_CALENDAR"] = "1" if args.action == "reproduce" else "0"
    if args.action == "collect-calendar":
        env.update(DATASET_WORK=str(cache), DATASET_REFRESH="1" if args.refresh else "0")
        run("fetch-daily.py", env, "--calendar-only")
        return 0
    if args.action == "collect-membership":
        if not args.date:
            parser.error("collect-membership 至少需要一个 --date")
        for day in args.date:
            if date.fromisoformat(day).isoformat() != day:
                parser.error("成分快照日期需使用 YYYY-MM-DD 格式")
        from index_pool import resolve
        from pipeline.index_snapshots import collect_snapshots

        try:
            identity = index_identity(settings)
            if not identity:
                raise ValueError("采集成分快照需要配置 index_membership")
            pack = resolve(identity, ROOT.parent / "stock_robot/data/index_mapping.csv")
            output = collect_snapshots(settings, cache, args.date, pack, refresh=args.refresh, offline=args.offline)
        except (OSError, ValueError, RuntimeError) as error:
            parser.error(str(error))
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
            ("fetch-daily.py", ("0", "1")), ("fetch-interface-financial.py", ()),
            ("fetch-issuer-dividend-history.py", ()),
        ):
            run(script, env, *parameters)
        expected = [cache / "daily" / f"{code}.json" for code in [settings["benchmark"], *codes]]
        expected += [cache / directory / f"{code[3:]}.json" for code in codes
                     for directory in ("eastmoney-financial-snapshots", "dividends-by-issuer")]
        missing = [path.relative_to(cache).as_posix() for path in expected if not path.is_file()]
        if missing:
            print(f"缺少 {len(missing)} 个缓存文件：{', '.join(missing[:12])}", file=sys.stderr)
            return 1
        return 0
    if args.reuse_scores_from is not None:
        previous = args.reuse_scores_from.resolve()
        if not previous.is_file():
            raise FileNotFoundError(previous)
        with closing(read_db(previous)) as cached:
            for table in ("verified_daily_scores", "verified_daily_dividend_yields", "verified_daily_score_inputs"):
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
        # 独立输出目录确保失败或同时执行的评分不会修改原始基础库。
        raw_sources = (args.base / "sources.json").read_bytes()
        if hashlib.sha256(raw_sources).hexdigest() != base_manifest["source_manifest_sha256"]:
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
                parser.error("--score-config 须包含 thresholds 对象")
            settings.update(overrides)
        if "thresholds" not in settings:
            settings["thresholds"] = definitions["scoring_thresholds"]
        thresholds = settings["thresholds"]
        if not isinstance(thresholds, dict) or any(
            type(thresholds.get(name)) not in (int, float) for name in ("attack", "watch")
        ) or not 0 < thresholds["watch"] < thresholds["attack"] <= 10:
            parser.error("评分阈值须为数字，并满足 0 < watch < attack <= 10")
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
        shutil.copy2(events if events.is_file() else ROOT / "config/corporate-actions.json",
                     snapshot / "corporate-actions.json")
        if settings["rejected"]:
            print("名单中未覆盖的代码", settings["rejected"], flush=True)
        stage_financial_evidence(snapshot)
        config = snapshot / "fixed-config.json"
        write_json(config, settings)
        env["DATASET_CONFIG"] = str(config)
        if not args.offline and args.action == "build":
            supplement_industry(snapshot, settings["symbols"])
            collection = dict(env, DATASET_WORK=str(snapshot), DATASET_CODES=",".join(codes),
                              DATASET_REFRESH="1" if args.refresh else "0")
            for script, parameters in (("fetch-daily.py", ("0", "1")), ("fetch-interface-financial.py", ()),
                                       ("fetch-issuer-dividend-history.py", ())):
                try:
                    run(script, collection, *parameters)
                except subprocess.CalledProcessError as error:
                    print(f"采集未完整：{script}，退出码 {error.returncode}", flush=True)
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
        if args.repair_evidence or evidence_path.is_file() or industry_source.is_dir() or args.sw_industry_source:
            codes = set(settings["symbols"]) if args.symbols else {
                symbol.split(".")[1] for symbol in required_codes(work, settings, pool_input)
            }
        if args.repair_evidence or evidence_path.is_file():
            evidence = json.loads(evidence_path.read_bytes())
            write_json(work / "data-gap-evidence.json", evidence)
            if args.symbols:
                write_json(snapshot / "data-gap-evidence.json", evidence)
            audit.update(repair_snapshot(work, evidence, codes))
        if industry_source.is_dir() or args.sw_industry_source:
            audit["industry_history_repaired"] = repair_industry_history(work, industry_source, codes)
            if args.symbols:
                shutil.copytree(work / "sw-industry-source", snapshot / "sw-industry-source")
        if periods := evidence.get("industry_name_periods"):
            audit["industry_names_repaired"] = repair_industry_names(work, periods, codes)
        if audit:
            write_json(work / "data-gap-repair-audit.json", audit)
    elapsed["stage_input"] = round(perf_counter() - started, 3)
    if args.action == "base":
        write_json(work / "base-config.json", settings)
        env.update(DATASET_CONFIG=str(work / "base-config.json"), DATASET_WORK=str(work))
        started = perf_counter()
        input_hashes = folder_manifest(work)
        builder_files = freeze_builder(work, env)
        write_json(work / "sources.json", {"inputs": input_hashes, "builder_files": builder_files})
        elapsed["source_hashes"] = round(perf_counter() - started, 3)
        for stage in STAGES[:2]:
            started = perf_counter()
            run(stage, env, offline=True)
            elapsed[stage] = round(perf_counter() - started, 3)
        database = (work / DB_NAME).rename(work / "base.sqlite")
        with closing(read_db(database)) as db:
            coverage = dict(db.execute("SELECT horizon,count(*) FROM price_samples GROUP BY horizon"))
        observed = json.loads((work / CANDIDATES_MANIFEST).read_bytes())["last_observed_quote"]
        manifest = {"kind": "base", "settings": settings, "stage_seconds": elapsed, "staging": staged,
                    "last_observed_quote": observed,
                    "builder_revision": json.loads((work / "builder-source/builder-revision.json").read_bytes()),
                    "database_sha256": fingerprint(database), "training_rows_by_horizon": coverage,
                    "source_manifest_sha256": fingerprint(work / "sources.json")}
        write_json(work / "manifest.json", manifest)
        write_json(output / (work.name + ".json"), {"database": str(database), "manifest": str(work / "manifest.json")})
        return 0
    if not (args.base or args.symbols or pool_input or args.frozen_input):
        effective_config = work / "build-config.json"
        write_json(effective_config, settings)
        env["DATASET_CONFIG"] = str(effective_config)
    started = perf_counter()
    input_hashes = inputs if args.base else folder_manifest(work)
    if args.base:
        input_hashes = {**input_hashes, "score-config.json": fingerprint(work / "score-config.json")}
    frozen_model = work / "model-source"
    revision_file = model.parent / "stock-robot-revision.txt"
    model_revision = revision_file.read_text().strip() if revision_file.is_file() else None
    if work.is_relative_to(model):
        raise ValueError("构建输出不能位于模型源码目录内")
    shutil.copytree(model, frozen_model, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    source_hashes = folder_manifest(frozen_model)
    env["DATASET_MODEL_SRC"] = str(frozen_model)
    builder_files = freeze_builder(work, env)
    env["PYTHONPATH"] = os.pathsep.join((str(frozen_model), env["DATASET_PIPELINE"], str(LOCAL / "vendor")))
    write_json(work / "sources.json", {"inputs": input_hashes, "model_files": source_hashes, "builder_files": builder_files})
    elapsed["source_hashes"] = round(perf_counter() - started, 3)
    env["DATASET_WORK"] = str(work)
    concurrency = {}
    for stage in (STAGES[2:] if args.base else STAGES):
        started = perf_counter()
        run(stage, env, offline=True)
        elapsed[stage] = round(perf_counter() - started, 3)
        if stage == "build-interface-financial.py":
            started = perf_counter()
            concurrency = score(work, env, args.cpu_workers, args.score_workers)
            elapsed["score"] = round(perf_counter() - started, 3)
    database = work / DB_NAME
    with closing(read_db(database)) as db:
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("SQLite 完整性检查失败")
        if settings.get("holdout_start"):
            eligible = dict(db.execute("""
                SELECT split, count(*) FROM daily_model_eligibility
                WHERE model_status='eligible' GROUP BY split
            """))
        else:
            eligible = dict(db.execute("SELECT horizon,count(*) FROM training_samples GROUP BY horizon"))
    if args.base:
        observed = base_manifest.get("last_observed_quote")
    else:
        observed = json.loads((work / CANDIDATES_MANIFEST).read_bytes())["last_observed_quote"]
    manifest = {"settings": settings, "eligible": eligible, "database_sha256": fingerprint(database),
                "last_observed_quote": observed,
                "python": sys.version, "model_src": str(model),
                "model_revision": model_revision,
                "builder_revision": json.loads((work / "builder-source/builder-revision.json").read_bytes()),
                "dependencies": {name: metadata.version(name) for name in
                                 ("akshare", "numpy", "pandas", "pydantic", "PyYAML")},
                "source_manifest_sha256": fingerprint(work / "sources.json"),
                "release_audit_sha256": fingerprint(work / RELEASE_AUDIT)}
    if not settings.get("holdout_start"):
        manifest["training_rows_by_horizon"] = manifest.pop("eligible")
    if settings.get("fixed_pool"):
        with closing(read_db(database)) as db:
            manifest["coverage"] = [{"code": code, "horizon": h, "reason": status, "rows": n}
                for code,h,status,n in db.execute("SELECT code,horizon,status,count(*) FROM training_candidates GROUP BY 1,2,3")]
            manifest["training_rows_by_horizon"] = dict(db.execute("SELECT horizon,count(*) FROM training_samples GROUP BY horizon"))
            seen = {r["code"] for r in manifest["coverage"]}
            manifest["without_observations"] = sorted(set(settings["symbols"]) - seen)
        manifest["label_basis"] = "个股不复权价格收益率，下一交易日开盘至第 N 个交易日收盘"
        industry = json.loads((work / "sw-industry-coverage.json").read_bytes())["history"]
        manifest["missing_industry_history"] = [code for code in settings["symbols"] if not industry.get(code)]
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
    write_json(pointer, {"database": str(database), "manifest": str(work / "manifest.json")})
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

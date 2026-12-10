"""沪深 300 数据集的采集、离线构建与复现检查入口。"""

import argparse
import csv
import hashlib
import json
from importlib import metadata
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from time import perf_counter
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from multiprocessing import get_context

from pipeline.concurrency import balanced_batches, initialize_worker, score_batch, score_budget
from pipeline.score_tables import create_score_tables
from contextlib import closing
from datetime import date
from itertools import zip_longest
from pathlib import Path

from pipeline.fixed_pool import fixed_settings, prepare_pool, supplement_industry
from pipeline.data_gap_repair import repair_industry_history, repair_industry_names, repair_snapshot
from pipeline.dataset_docs import generate_docs
from pipeline.membership import read_membership
from pipeline.price_samples import create_price_views

ROOT = Path(__file__).resolve().parent
LOCAL = ROOT / "local"
DB_NAME = "hs300-daily-interface-candidates.sqlite"
STAGES = (
    "build-hs300-daily-candidates.py", "build-interface-financial.py",
    "audit-daily-release.py", "annotate-interface-gaps.py",
)
TABLES = {
    "daily_samples": "code,day",
    "daily_financial_catalog": "code,day",
    "verified_daily_financial": "code,day",
    "daily_model_eligibility": "code,day",
    "daily_data_exclusions": "code,day,field,instrument",
    "verified_daily_scores": "code,day",
    "interface_financial_days": "code,day",
    "interface_financial_snapshots": "id",
}


def read_db(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def compare(baseline, output):
    result = {}
    with closing(read_db(baseline)) as expected, closing(read_db(output)) as actual:
        tables = dict(TABLES)
        if any(db.execute("SELECT 1 FROM sqlite_schema WHERE name='training_candidates'").fetchone()
               for db in (expected, actual)):
            tables["training_candidates"] = "code,day,horizon"
            tables["training_samples"] = "code,day,horizon"
        for table, order in tables.items():
            query = f"SELECT * FROM {table} ORDER BY {order}"
            left, right = expected.execute(query), actual.execute(query)
            if left.description != right.description:
                raise ValueError(f"{table} 列定义不同")
            count, differences, examples = 0, 0, []
            for a, b in zip_longest(left, right):
                count += 1
                if a != b:
                    differences += 1
                    if len(examples) < 3:
                        examples.append({"baseline": a, "rebuilt": b})
            result[table] = {"rows": count, "differences": differences, "examples": examples}
    return result


def fingerprint(path):
    with path.open("rb") as content:
        return hashlib.file_digest(content, "sha256").hexdigest()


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
    script = str(ROOT / "pipeline" / stage)
    command = [sys.executable, "-X", "utf8"]
    if offline:
        command += [str(ROOT / "pipeline" / "offline.py")]
    subprocess.run(
        [*command, script, *args],
        env=env, check=True, cwd=ROOT,
    )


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
    if pool_input:
        codes = {code for code, start, end in read_membership(pool_input[0])
                 if start <= settings["end"] and (not end or end > settings["start"])}
    else:
        with (directory / settings["membership"]).open(encoding="utf-8-sig") as source:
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
    stats = dict(copied_files=0, copied_bytes=0, linked_files=0, linked_bytes=0)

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

    for source in cache.iterdir():
        if source.name == ".collection-locks":
            continue
        if source.is_file():
            stage_file(source, work / source.name)
        elif source.is_dir():
            shutil.copytree(source, work / source.name, copy_function=stage_file)
    stage_financial_evidence(work)
    if not (work / "corporate-actions.json").exists():
        shutil.copy2(ROOT / "config/corporate-actions.json", work / "corporate-actions.json")
    membership = settings["membership"]
    if Path(membership).name != membership:
        raise ValueError("成分文件名须位于缓存根目录")
    if pool_input:
        raw, manifest = pool_input
        (work / "csi300_membership_intervals.csv").write_bytes(raw)
        (work / "index-membership-manifest.json").write_bytes(manifest)
    elif membership != "csi300_membership_intervals.csv":
        shutil.copy2(work / membership, work / "csi300_membership_intervals.csv")
    return stats


def copy_verified_inputs(base, work, inputs):
    """并发复制各自独立的文件，在副本上校验基础库清单。"""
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
    return {"copied_files": len(inputs), "copied_bytes": size, "io_threads": 4}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["base", "score", "build", "reproduce", "compare", "collect", "collect-membership", "docs"])
    parser.add_argument("--catalog", type=Path, help="docs 使用的快照目录 JSON")
    parser.add_argument("--base", type=Path, help="score 使用的基础构建目录")
    parser.add_argument("--score-config", type=Path, help="score 使用的规则设置 JSON，可覆盖 thresholds")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--index-pool", type=Path, help="index_pool.py 导出的历史成分目录，须与 --config 日期一致")
    parser.add_argument("--symbols", type=Path, help="每行一个六位 A 股代码")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--holdout-start", help="仅用于复现旧版带固定分组的构建")
    parser.add_argument("--offline", action="store_true", help="仅使用现有缓存构建固定股票池")
    parser.add_argument("--cache", type=Path, default=LOCAL / "cache")
    parser.add_argument("--repair-evidence", type=Path,
                        help="按已核验的分红和市净率证据补齐构建快照")
    parser.add_argument("--sw-industry-source", type=Path,
                        help="包含申万个股行业历史和 2021 版行业字典工作簿的目录")
    parser.add_argument("--model-src", type=Path, default=LOCAL / "model/src")
    parser.add_argument("--baseline", type=Path, default=LOCAL / "baseline" / DB_NAME)
    parser.add_argument("--reuse-scores-from", type=Path, help="从已有构建按输入指纹增量复用评分")
    parser.add_argument("--score-workers", choices=["auto", *map(str, range(1, 9))])
    parser.add_argument("--cpu-workers", help="整次构建的 CPU 进程上限，auto 或正整数")
    parser.add_argument("--date", action="append", default=[], help="历史成分快照日期，可重复")
    parser.add_argument("--refresh", action="store_true", help="重新拉取现有行情、财务和分红缓存")
    parser.add_argument("--output", type=Path, default=LOCAL / "builds")
    args = parser.parse_args()
    if args.action == "docs":
        try:
            count = generate_docs(args.catalog or LOCAL / "datasets/catalog.json", ROOT)
        except (OSError, ValueError) as error:
            parser.error(str(error))
        print(f"已核对并生成 {count} 份数据集文档")
        return 0
    if args.catalog:
        parser.error("--catalog 仅适用于 docs")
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
    if not args.symbols and any((args.start, args.end, args.holdout_start, args.offline)):
        parser.error("自选区间选项需要 --symbols")
    if args.symbols and args.config:
        parser.error("自选股票池使用 v4 财务规则；离线复现可直接指定快照配置")
    config = (args.config or ROOT / "config" / ("hs300-five-windows.json" if args.action == "base" else "hs300-v4.json" if args.symbols else "hs300.json")).resolve()
    settings = json.loads(config.read_bytes())
    pool_input = None
    if args.index_pool:
        if not args.config or args.symbols or args.action not in ("collect", "base", "build", "reproduce"):
            parser.error("--index-pool 需要 --config，支持 collect、base、build 和 reproduce")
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
        settings["membership"] = "csi300_membership_intervals.csv"
        settings["index_membership"] = info["index"]
        settings["reference_hs300"] = settings.get("reference_hs300", False) and info["index"] == "000300.XSHG"
    if args.symbols:
        fixed_settings(settings, args.start, args.end)
        if args.action == "reproduce" and args.holdout_start:
            settings["holdout_start"] = args.holdout_start
    if args.action not in ("reproduce", "score"):
        settings.pop("holdout_start", None)
    if args.action == "base":
        settings["horizons"] = [20, 40, 60, 120, 250]
        settings["per_window_training"] = True
    date_keys = ["start", "end", "quote_start", "quote_end", "financial_start"]
    if "holdout_start" in settings:
        date_keys.append("holdout_start")
    for key in date_keys:
        if date.fromisoformat(settings[key]).isoformat() != settings[key]:
            raise ValueError(f"日期需使用 YYYY-MM-DD 格式 {key}")
    horizons = settings["horizons"]
    if len(horizons) not in (3, 5) or sorted(set(horizons)) != horizons or min(horizons) < 1:
        raise ValueError("收益窗口须为三个或五个递增正整数")
    cache = args.cache.resolve()
    model = args.model_src.resolve()
    if args.action == "compare":
        result = compare(args.baseline, args.output)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return int(any(item["differences"] for item in result.values()))
    if args.action != "base" and not (model / "analysis/stock_model.py").is_file():
        raise FileNotFoundError(model / "analysis/stock_model.py")
    env = dict(os.environ, DATASET_CONFIG=str(config), DATASET_MODEL_SRC=str(model),
               PYTHONPATH=os.pathsep.join((str(model), str(ROOT / "pipeline"), str(LOCAL / "vendor"))),
               PYTHONDONTWRITEBYTECODE="1", STOCK_ROBOT_INTERFACE_DATASET="1")
    env.pop("STOCK_ROBOT_RESCORE_CODES", None)
    if args.action == "collect-membership":
        if not args.date:
            parser.error("collect-membership 至少需要一个 --date")
        for day in args.date:
            if date.fromisoformat(day).isoformat() != day:
                parser.error("成分快照日期需使用 YYYY-MM-DD 格式")
        env["DATASET_WORK"] = str(cache)
        env["DATASET_REFRESH"] = "1" if args.refresh else "0"
        run("fetch-hs300-snapshots.py", env, *args.date)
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
            settings["thresholds"] = json.loads((ROOT / "config/hs300.json").read_bytes())["thresholds"]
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
    if not args.base:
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
        write_json(work / "sources.json", {"inputs": folder_manifest(work)})
        elapsed["source_hashes"] = round(perf_counter() - started, 3)
        for stage in ("build-hs300-daily-candidates.py", "build-base.py"):
            started = perf_counter()
            run(stage, env, offline=True)
            elapsed[stage] = round(perf_counter() - started, 3)
        database = (work / DB_NAME).rename(work / "base.sqlite")
        with closing(read_db(database)) as db:
            coverage = dict(db.execute("SELECT horizon,count(*) FROM price_samples GROUP BY horizon"))
        manifest = {"kind": "base", "settings": settings, "stage_seconds": elapsed, "staging": staged,
                    "database_sha256": fingerprint(database), "training_rows_by_horizon": coverage,
                    "source_manifest_sha256": fingerprint(work / "sources.json")}
        write_json(work / "manifest.json", manifest)
        write_json(output / (work.name + ".json"), {"database": str(database), "manifest": str(work / "manifest.json")})
        return 0
    if not (args.base or args.symbols or pool_input):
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
    env["PYTHONPATH"] = os.pathsep.join((str(frozen_model), str(ROOT / "pipeline"), str(LOCAL / "vendor")))
    write_json(work / "sources.json", {"inputs": input_hashes, "model_files": source_hashes})
    elapsed["source_hashes"] = round(perf_counter() - started, 3)
    env["DATASET_WORK"] = str(work)
    concurrency = {}
    for stage in (STAGES[1:] if args.base else STAGES):
        started = perf_counter()
        run(stage, env, offline=True)
        elapsed[stage] = round(perf_counter() - started, 3)
        if stage == "audit-daily-release.py" and settings.get("index_membership"):
            audit = json.loads((work / "hs300-daily-interface-release-audit.json").read_bytes())
            if error := audit["pool_validation"].get("error"):
                raise ValueError(f"历史成分审计失败：{error}")
        if stage == "build-interface-financial.py":
            started = perf_counter()
            concurrency = score(work, env, args.cpu_workers, args.score_workers)
            elapsed["score"] = round(perf_counter() - started, 3)
    database = work / DB_NAME
    if settings.get("fixed_pool"):
        database = database.rename(work / "training.sqlite")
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
    manifest = {"settings": settings, "eligible": eligible, "database_sha256": fingerprint(database),
                "python": sys.version, "model_src": str(model),
                "model_revision": model_revision,
                "dependencies": {name: metadata.version(name) for name in
                                 ("akshare", "numpy", "pandas", "pydantic", "PyYAML")},
                "source_manifest_sha256": fingerprint(work / "sources.json")}
    if not settings.get("holdout_start"):
        manifest["training_rows_by_horizon"] = manifest.pop("eligible")
    if settings.get("fixed_pool"):
        with closing(read_db(database)) as db:
            manifest["coverage"] = [dict(code=code, horizon=h, reason=status, rows=n)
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

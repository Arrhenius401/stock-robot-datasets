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
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date
from itertools import zip_longest
from pathlib import Path

from pipeline.fixed_pool import fixed_settings, prepare_pool, supplement_industry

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
    return {
        path.relative_to(root).as_posix(): fingerprint(path)
        for path in sorted(root.rglob("*"))
        if path.is_file() and "__pycache__" not in path.parts
    }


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


def prepare_score_shards(database, work, workers):
    """为每个评分进程准备独立的 SQLite 写入目标。"""
    shards = []
    with closing(read_db(database)) as source:
        codes = [row[0] for row in source.execute("SELECT DISTINCT code FROM verified_daily_financial ORDER BY code")]
        schema = dict(source.execute("SELECT name, sql FROM sqlite_schema WHERE sql IS NOT NULL"))
    for index in range(min(workers, len(codes))):
        batch = codes[index::workers]
        shard = work / f"score-worker-{index}.sqlite"
        with closing(sqlite3.connect(shard, uri=True)) as target, target:
            target.execute("ATTACH DATABASE ? AS seed", (database.as_uri() + "?mode=ro",))
            target.execute("CREATE TEMP TABLE symbols(code TEXT PRIMARY KEY)")
            target.executemany("INSERT INTO symbols VALUES(?)", ((code,) for code in batch))
            for name in ("daily_samples", "verified_daily_financial", "interface_financial_days"):
                target.execute(schema[name])
                target.execute(f"INSERT INTO main.{name} SELECT s.* FROM seed.{name} s JOIN symbols USING(code)")
            name = "interface_financial_snapshots"
            target.execute(schema[name])
            target.execute("""
                INSERT INTO main.interface_financial_snapshots
                SELECT s.* FROM seed.interface_financial_snapshots s
                WHERE s.id IN (SELECT DISTINCT snapshot_id FROM main.interface_financial_days)
            """)
        shards.append(shard)
    return shards


def score(work, env, workers):
    if workers == 1:
        run("score-verified-daily.py", env, offline=True)
        return
    database = work / DB_NAME
    shards = prepare_score_shards(database, work, workers)
    if not shards:
        run("score-verified-daily.py", env, offline=True)
        return

    def score_shard(shard):
        run("score-verified-daily.py", dict(env, DATASET_SCORE_DB=str(shard)), offline=True)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(score_shard, shards))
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


def required_codes(directory, settings):
    with (directory / settings["membership"]).open(encoding="utf-8-sig") as source:
        codes = {row["code"] for row in csv.DictReader(source)
                 if row["start_date"] <= settings["end"]
                 and (not row["end_date"] or row["end_date"] > settings["start"])}
    return [f"{'sh' if code.startswith('6') else 'sz'}.{code}" for code in sorted(codes)]


def stage_financial_evidence(folder):
    evidence = folder / "financial-evidence.json"
    if not evidence.exists():
        shutil.copy2(ROOT / "config" / evidence.name, evidence)


def stage_input(cache, work, settings):
    for source in cache.iterdir():
        if source.is_file():
            shutil.copy2(source, work / source.name)
        elif source.is_dir():
            shutil.copytree(source, work / source.name)
    stage_financial_evidence(work)
    membership = settings["membership"]
    if Path(membership).name != membership:
        raise ValueError("成分文件名须位于缓存根目录")
    if membership != "csi300_membership_intervals.csv":
        shutil.copy2(cache / membership, work / "csi300_membership_intervals.csv")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["build", "reproduce", "compare", "collect", "collect-membership"])
    parser.add_argument("--config", type=Path)
    parser.add_argument("--symbols", type=Path, help="每行一个六位 A 股代码")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--holdout-start")
    parser.add_argument("--offline", action="store_true", help="仅使用现有缓存构建固定股票池")
    parser.add_argument("--cache", type=Path, default=LOCAL / "cache")
    parser.add_argument("--model-src", type=Path, default=LOCAL / "model/src")
    parser.add_argument("--baseline", type=Path, default=LOCAL / "baseline" / DB_NAME)
    parser.add_argument("--reuse-scores-from", type=Path, help="从已有构建按输入指纹增量复用评分")
    parser.add_argument("--score-workers", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--date", action="append", default=[], help="历史成分快照日期，可重复")
    parser.add_argument("--refresh", action="store_true", help="重新拉取现有行情、财务和分红缓存")
    parser.add_argument("--output", type=Path, default=LOCAL / "builds")
    args = parser.parse_args()
    if args.symbols and (not args.start or not args.end or args.action not in ("build", "reproduce")):
        parser.error("--symbols 需要 build 或 reproduce 和固定 --start、--end")
    if not args.symbols and any((args.start, args.end, args.holdout_start, args.offline)):
        parser.error("自选区间选项需要 --symbols")
    if args.symbols and args.config:
        parser.error("自选股票池使用 v4 财务规则；离线复现可直接指定快照配置")
    config = (args.config or ROOT / "config" / ("hs300-v4.json" if args.symbols else "hs300.json")).resolve()
    settings = json.loads(config.read_bytes())
    if args.symbols:
        fixed_settings(settings, args.start, args.end, args.holdout_start)
    for key in ("start", "end", "holdout_start", "quote_start", "quote_end", "financial_start"):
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
    if not (model / "analysis/stock_model.py").is_file():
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
        codes = required_codes(cache, settings)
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
    print(work, flush=True)
    if args.symbols:
        snapshot = work / "snapshot"
        snapshot.mkdir()
        codes = prepare_pool(cache, snapshot, args.symbols, settings)
        if settings["rejected"]:
            print("名单中未覆盖的代码", settings["rejected"], flush=True)
        stage_financial_evidence(snapshot)
        config = snapshot / "fixed-config.json"
        write_json(config, settings)
        env["DATASET_CONFIG"] = str(config)
        if not args.offline and args.action != "reproduce":
            supplement_industry(snapshot, settings["symbols"])
            collection = dict(env, DATASET_WORK=str(snapshot), DATASET_CODES=",".join(codes),
                              DATASET_REFRESH="1" if args.refresh else "0")
            for script, parameters in (("fetch-daily.py", ("0", "1")), ("fetch-interface-financial.py", ()),
                                       ("fetch-issuer-dividend-history.py", ())):
                try:
                    run(script, collection, *parameters)
                except subprocess.CalledProcessError as error:
                    print(f"采集未完整：{script}，退出码 {error.returncode}", flush=True)
        stage_input(snapshot, work, settings)
    else:
        stage_input(cache, work, settings)
    source_hashes = folder_manifest(model)
    input_hashes = folder_manifest(work)
    write_json(work / "sources.json", {"inputs": input_hashes, "model_files": source_hashes})
    env["DATASET_WORK"] = str(work)
    elapsed = {}
    for stage in STAGES:
        started = perf_counter()
        run(stage, env, offline=True)
        elapsed[stage] = round(perf_counter() - started, 3)
        if stage == "build-interface-financial.py":
            started = perf_counter()
            score(work, env, args.score_workers)
            elapsed["score"] = round(perf_counter() - started, 3)
    database = work / DB_NAME
    if settings.get("fixed_pool"):
        database = database.rename(work / "training.sqlite")
    with closing(read_db(database)) as db:
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("SQLite 完整性检查失败")
        eligible = dict(db.execute("""
            SELECT split, count(*) FROM daily_model_eligibility
            WHERE model_status='eligible' GROUP BY split
        """))
    manifest = {"settings": settings, "eligible": eligible, "database_sha256": fingerprint(database),
                "python": sys.version, "model_src": str(model),
                "model_revision": (model.parent / "stock-robot-revision.txt").read_text().strip()
                if (model.parent / "stock-robot-revision.txt").exists() else None,
                "dependencies": {name: metadata.version(name) for name in
                                 ("akshare", "numpy", "pandas", "pydantic", "PyYAML")},
                "source_manifest_sha256": fingerprint(work / "sources.json")}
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

import json
import sqlite3
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from multiprocessing import get_context
from time import perf_counter

from stock_datasets.compute.score_tables import create_score_tables
from stock_datasets.runtime.concurrency import (
    balanced_batches,
    initialize_worker,
    score_batch,
    score_budget,
)
from stock_datasets.snapshots.comparison import read_db
from stock_datasets.snapshots.files import write_json
from stock_datasets.snapshots.layout import DATABASE

DB_NAME = DATABASE


def prepare_score_shards(database, work, batches):
    """为每个评分进程准备独立的 SQLite 写入目标。"""
    shards = []
    with closing(read_db(database)) as source:
        schema = dict(
            source.execute("SELECT name, sql FROM sqlite_schema WHERE sql IS NOT NULL")
        )
    for index, batch in enumerate(batches):
        shard = work / f"score-worker-{index}.sqlite"
        with closing(sqlite3.connect(shard, uri=True)) as target, target:
            target.execute(
                "ATTACH DATABASE ? AS seed", (database.as_uri() + "?mode=ro",)
            )
            target.execute("CREATE TEMP TABLE symbols(code TEXT PRIMARY KEY)")
            target.executemany(
                "INSERT INTO symbols VALUES(?)", ((code,) for code in batch)
            )
            for name in ("verified_daily_financial", "interface_financial_days"):
                target.execute(schema[name])
                target.execute(
                    f"INSERT INTO main.{name} SELECT * FROM seed.{name} WHERE code IN (SELECT code FROM symbols)"
                )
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
        rows = dict(
            source.execute(
                "SELECT code,count(*) FROM verified_daily_financial GROUP BY code"
            )
        )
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
    with ProcessPoolExecutor(
        max_workers=workers,
        mp_context=get_context("spawn"),
        initializer=initialize_worker,
        initargs=(env,),
    ) as pool:
        stats["batches"] = list(pool.map(score_batch, shards or [None]))
    stats["pool_seconds"] = round(perf_counter() - started, 3)
    if workers == 1:
        return stats
    started = perf_counter()
    tables = (
        "verified_daily_scores",
        "verified_daily_dividend_yields",
        "verified_daily_score_inputs",
    )
    models = {}
    with closing(sqlite3.connect(database, uri=True)) as target:
        with closing(read_db(shards[0])) as first, target:
            for table in tables:
                target.execute(f"DROP TABLE IF EXISTS {table}")
                target.execute(
                    first.execute(
                        "SELECT sql FROM sqlite_schema WHERE name=?", (table,)
                    ).fetchone()[0]
                )
        for shard in shards:
            target.execute(
                "ATTACH DATABASE ? AS worker", (shard.as_uri() + "?mode=ro",)
            )
            with target:
                for table in tables:
                    target.execute(
                        f"INSERT INTO main.{table} SELECT * FROM worker.{table}"
                    )
            target.execute("DETACH DATABASE worker")
            for fingerprint_value, model in json.loads(
                shard.with_suffix(".json").read_bytes()
            ).items():
                if fingerprint_value in models and models[fingerprint_value] != model:
                    raise ValueError(
                        f"评分进程返回的模型定义不一致 {fingerprint_value}"
                    )
                models[fingerprint_value] = model
        expected = target.execute(
            "SELECT count(*) FROM verified_daily_financial"
        ).fetchone()[0]
        if any(
            target.execute(f"SELECT count(*) FROM {table}").fetchone()[0] != expected
            for table in tables
        ):
            raise ValueError("分片评分缺少输出")
    write_json(work / "interface-daily-models.json", models)
    for shard in shards:
        shard.unlink()
        shard.with_suffix(".json").unlink()
    stats["merge_seconds"] = round(perf_counter() - started, 3)
    return stats

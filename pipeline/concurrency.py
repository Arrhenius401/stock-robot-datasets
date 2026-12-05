"""按可用 CPU 与逐股工作量安排离线评分。"""

import os
import sys
from time import perf_counter


def usable_cpus():
    for name in ("process_cpu_count", "sched_getaffinity", "cpu_count"):
        probe = getattr(os, name, None)
        if probe is None:
            continue
        try:
            count = len(probe(0)) if name == "sched_getaffinity" else probe()
        except (OSError, NotImplementedError):
            continue
        if count and count > 0:
            return count, name
    return 1, "fallback"


def score_budget(cpu, score, rows):
    available, probe = usable_cpus()
    automatic = min(8, available - int(available >= 4))
    budget = automatic if cpu in (None, "auto") else int(cpu)
    target = score or ("auto" if cpu else "1")
    if target == "auto":
        workers = min(automatic, budget, max(1, (sum(rows.values()) + 999) // 1000))
    else:
        workers = min(int(target), budget) if cpu else int(target)
    return {"cpu_count": available, "probe": probe, "workers": min(len(rows), workers),
            "budget": budget if cpu or target == "auto" else int(target)}


def balanced_batches(rows, count):
    batches = [[] for _ in range(count)]
    loads = [0] * count
    for code in sorted(rows, key=lambda code: (-rows[code], code)):
        index = min(range(count), key=loads.__getitem__)
        batches[index].append(code)
        loads[index] += rows[code]
    return batches


def initialize_worker(env):
    from pipeline.offline import prohibit_network

    os.environ.update(env)
    sys.dont_write_bytecode = True
    for key in ("STOCK_ROBOT_RESCORE_CODES", "DATASET_REUSE_DB"):
        if key not in env:
            os.environ.pop(key, None)
    sys.path[:0] = env["PYTHONPATH"].split(os.pathsep)
    sys.addaudithook(prohibit_network)


def score_batch(shard):
    started = perf_counter()
    name = shard.name if shard else "all"
    try:
        from score_daily import score_database

        calculated, cached = score_database(shard)
    except Exception as exc:
        raise RuntimeError(f"评分批次失败 {name}") from exc
    return dict(batch=name, pid=os.getpid(), elapsed=round(perf_counter() - started, 3),
                calculated=calculated, reused=cached)

"""阶段进程入口，优先加载所在快照中的包，再构造显式运行上下文。"""

import importlib
import json
import os
import sys
from pathlib import Path


def main():
    source = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(source))
    from stock_datasets.config import RunContext
    from stock_datasets.runtime.offline import prohibit_network

    arguments = sys.argv[1:]
    stage = arguments.pop(0)
    offline = "--offline-worker" in arguments
    if offline:
        arguments.remove("--offline-worker")
        sys.addaudithook(prohibit_network)
    context = RunContext.from_environment()
    if stage == "compute.scores":
        from stock_datasets.compute.scoring_pool import score

        for path in context.work.glob("score-worker-*.sqlite"):
            path.unlink()
            path.with_suffix(".json").unlink(missing_ok=True)
        statistics = score(
            context.work,
            dict(os.environ),
            os.environ.get("DATASET_CPU_WORKERS"),
            os.environ.get("DATASET_SCORE_WORKERS"),
        )
        (context.work / "score-statistics.json").write_text(
            json.dumps(statistics), encoding="utf8"
        )
        return 0
    allowed = {
        "compute.observations",
        "compute.facts",
        "compute.financial",
        "quality.audit",
        "quality.exclusions",
        "sources.prices",
        "sources.eastmoney.financial",
        "sources.eastmoney.dividends",
    }
    if stage not in allowed:
        raise ValueError(f"Unknown build worker stage: {stage}")
    module = importlib.import_module("stock_datasets." + stage)
    return module.run(context, tuple(arguments)) or 0


if __name__ == "__main__":
    raise SystemExit(main())

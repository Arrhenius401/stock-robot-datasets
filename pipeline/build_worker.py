"""在可终止子进程中运行现有离线构建和评分阶段。"""

import json
import os
import sys
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root))
    from pipeline.offline import prohibit_network

    sys.addaudithook(prohibit_network)
    if sys.argv[1] == "score":
        from dataset import score

        work = Path(os.environ["DATASET_WORK"])
        for path in work.glob("score-worker-*.sqlite"):
            path.unlink()
            path.with_suffix(".json").unlink(missing_ok=True)
        statistics = score(work, dict(os.environ), os.environ.get("DATASET_CPU_WORKERS"),
                           os.environ.get("DATASET_SCORE_WORKERS"))
        (work / "score-statistics.json").write_text(json.dumps(statistics), encoding="utf8")
    else:
        raise ValueError("Unknown build worker action.")


if __name__ == "__main__":
    main()

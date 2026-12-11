"""以冻结源码启动阶段工作进程，环境协议只在进程边界使用。"""

import subprocess
import sys
from pathlib import Path

from stock_datasets.config import PROJECT_ROOT


def command(stage, env, parameters=(), *, offline=False):
    source = Path(env.get("DATASET_BUILDER_SRC", PROJECT_ROOT / "src"))
    worker = source / "stock_datasets/runtime/workers.py"
    arguments = [sys.executable, "-B", "-X", "utf8", str(worker), stage]
    if offline:
        arguments.append("--offline-worker")
    arguments.extend(parameters)
    return arguments


def run(stage, env, *parameters, offline=False):
    print(stage, flush=True)
    subprocess.run(
        command(stage, env, parameters, offline=offline),
        env=env,
        check=True,
        cwd=PROJECT_ROOT,
    )

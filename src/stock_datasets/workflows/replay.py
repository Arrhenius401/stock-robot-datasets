import subprocess
import sys

from stock_datasets.config import PROJECT_ROOT as ROOT
from stock_datasets.snapshots.layout import DATABASE, artifact
from stock_datasets.snapshots.verification import verify_snapshot


def replay_build(directory, output, cpu_workers):
    directory = directory.resolve(strict=True)
    database = artifact(directory, DATABASE)
    verify_snapshot(database, require_release=False)
    builder = directory / "builder-source" / "dataset.py"
    if not builder.is_file():
        raise ValueError("此快照未归档构建脚本，请使用历史版本的构建命令复现")
    command = [
        sys.executable,
        "-B",
        str(builder),
        "reproduce",
        "--frozen-input",
        str(directory),
        "--baseline",
        str(database),
        "--output",
        str(output.resolve()),
        "--model-src",
        str(directory / "model-source"),
    ]
    if cpu_workers:
        command.extend(("--cpu-workers", cpu_workers))
    return subprocess.run(command, cwd=ROOT, check=False).returncode

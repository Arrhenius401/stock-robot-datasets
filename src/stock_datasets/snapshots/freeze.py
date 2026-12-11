"""归档构建源码，并计算实际参与计算的源码身份。"""

import shutil
import subprocess

from stock_datasets.config import PROJECT_ROOT
from stock_datasets.snapshots.files import fingerprint, folder_manifest, write_json
from stock_datasets.universe.pools import digest


def builder_identity(root):
    paths = [root / name for name in ("dataset.py", "index_pool.py", "pyproject.toml")]
    paths.extend(sorted((root / "src/stock_datasets").rglob("*.py")))
    paths.extend((root / "config/hs300.json", root / "config/datasets.json"))
    return digest(
        {path.relative_to(root).as_posix(): fingerprint(path) for path in paths}
    )


def freeze_builder(work, env):
    directory = work / "builder-source"
    directory.mkdir()
    for name in ("dataset.py", "index_pool.py", "pyproject.toml"):
        shutil.copy2(PROJECT_ROOT / name, directory / name)
    for name in ("src", "config"):
        shutil.copytree(
            PROJECT_ROOT / name,
            directory / name,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.egg-info"),
        )
    receipt = PROJECT_ROOT / "builder-revision.json"
    if receipt.is_file():
        shutil.copy2(receipt, directory / receipt.name)
    else:
        revision = (
            subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=PROJECT_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            if shutil.which("git")
            else None
        )
        write_json(
            directory / receipt.name,
            {
                "git_commit": revision.stdout.strip()
                if revision and revision.returncode == 0
                else None
            },
        )
    env["DATASET_BUILDER_SRC"] = str(directory / "src")
    return folder_manifest(directory)

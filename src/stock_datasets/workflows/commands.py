import json
import re
import sqlite3
from importlib import util
from pathlib import Path

from stock_datasets.config import LOCAL, UsageError
from stock_datasets.config import PROJECT_ROOT as ROOT
from stock_datasets.exports.docs import generate_docs
from stock_datasets.snapshots.catalog import publish
from stock_datasets.snapshots.layout import DATABASE, artifact
from stock_datasets.workflows.legacy import execute_legacy
from stock_datasets.workflows.replay import replay_build


def execute(args, confirm):
    args.output = args.output or LOCAL / (
        "exports" if args.action == "export" else "builds"
    )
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
            from stock_datasets.workflows.reproduce import reproduce

            return reproduce(args)
    if args.action == "export":
        if not args.dataset or not args.format:
            raise UsageError("export requires --dataset and --format.")
        from stock_datasets.exports.dataset import export_dataset

        try:
            return export_dataset(args)
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            raise UsageError(str(error))
    if args.format or args.table:
        raise UsageError("--format and --table are used with export.")
    if args.action == "build" and (args.index or args.symbols):
        if (
            args.config
            or args.dataset
            or args.index_pool
            or args.base
            or args.holdout_start
        ):
            raise UsageError(
                "Direct build requests use --index or --symbols and --start/--end. Use legacy configuration options separately."
            )
        from stock_datasets.workflows.build import build

        try:
            return build(args, confirm=confirm)
        except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error) as error:
            raise UsageError(str(error))
    if args.index or args.current or args.type != "comprehensive":
        raise UsageError(
            "--index, --current and --type are used with direct build requests."
        )
    if args.dataset and (not re.fullmatch("[a-z0-9][a-z0-9-]*", args.dataset)):
        raise UsageError("--dataset 需要小写数据集标识")
    if args.action == "restore":
        if (
            not args.dataset
            or not args.snapshot
            or (not args.sha256)
            or (not re.fullmatch("[a-fA-F0-9]{64}", args.sha256))
        ):
            raise UsageError(
                "restore 需要 --dataset、--snapshot 和原目录清单中的 --sha256"
            )
        try:
            entry = publish(
                args.catalog or LOCAL / "datasets/catalog.json",
                args.dataset,
                artifact(args.snapshot, DATABASE),
                restore_sha=args.sha256,
            )
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            raise UsageError(str(error))
        print(json.dumps(entry, ensure_ascii=False, indent=2))
        return 0
    if args.action == "reproduce" and args.snapshot:
        try:
            return replay_build(args.snapshot, args.output, args.cpu_workers)
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            raise UsageError(str(error))
    if args.action == "publish":
        if not args.dataset or not args.candidate:
            raise UsageError("publish 需要 --dataset 和 --candidate")
        try:
            entry = publish(
                args.catalog or LOCAL / "datasets/catalog.json",
                args.dataset,
                args.candidate,
            )
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            raise UsageError(str(error))
        print(json.dumps(entry, ensure_ascii=False, indent=2))
        return 0
    if args.action == "docs":
        try:
            count = generate_docs(args.catalog or LOCAL / "datasets/catalog.json", ROOT)
        except (OSError, ValueError) as error:
            raise UsageError(str(error))
        print(f"已核对并生成 {count} 份数据集文档")
        return 0
    return execute_legacy(args)

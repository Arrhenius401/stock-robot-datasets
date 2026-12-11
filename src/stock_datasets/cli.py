"""CLI参数与用户交互；业务执行交给工作流。"""

import argparse
from datetime import date
from pathlib import Path

from stock_datasets.config import LOCAL, UsageError
from stock_datasets.snapshots.layout import DATABASE, artifact


def make_parser():
    parser = argparse.ArgumentParser(
        description="Collect, build, verify and export Shanghai/Shenzhen A-share datasets."
    )

    parser.add_argument(
        "action",
        choices=[
            "base",
            "score",
            "build",
            "export",
            "reproduce",
            "compare",
            "collect",
            "collect-calendar",
            "collect-membership",
            "publish",
            "restore",
            "docs",
        ],
    )

    parser.add_argument("--index", help="Shanghai/Shenzhen index code or exact name")

    parser.add_argument(
        "--current", action="store_true", help="Use a frozen current constituent list"
    )

    parser.add_argument(
        "--type",
        choices=["comprehensive", "prices"],
        default="comprehensive",
        help="Dataset type (default: comprehensive)",
    )

    parser.add_argument("--format", choices=["csv", "xlsx"], help="Export format")

    parser.add_argument(
        "--table",
        action="append",
        help="Export an underlying table (repeatable; default: daily wide table)",
    )

    parser.add_argument("--catalog", type=Path, help="Dataset catalog JSON")

    parser.add_argument(
        "--dataset", help="Registered dataset identifier or legacy configuration"
    )

    parser.add_argument(
        "--candidate", type=Path, help="Candidate SQLite database for publish"
    )

    parser.add_argument(
        "--snapshot",
        type=Path,
        help="Frozen snapshot directory for restore or reproduce",
    )

    parser.add_argument("--sha256", help="Archived database SHA-256 for restore")

    parser.add_argument("--frozen-input", type=Path, help=argparse.SUPPRESS)

    parser.add_argument("--base", type=Path, help="Base snapshot directory for score")

    parser.add_argument(
        "--score-config", type=Path, help="Scoring threshold overrides as JSON"
    )

    parser.add_argument("--config", type=Path)

    parser.add_argument(
        "--index-pool",
        type=Path,
        help="Legacy verified constituent directory matching the configuration dates",
    )

    parser.add_argument(
        "--symbols",
        type=Path,
        help="UTF-8 stock list or CSV with optional membership dates",
    )

    parser.add_argument("--start")

    parser.add_argument("--end")

    parser.add_argument(
        "--holdout-start",
        help="Legacy split date, only for historical reproduce commands",
    )

    parser.add_argument(
        "--offline",
        action="store_true",
        help="Use available local inputs without network requests",
    )

    parser.add_argument("--cache", type=Path, help="Existing source input directory")

    parser.add_argument(
        "--repair-evidence",
        type=Path,
        help="Verified dividend and book-value repair evidence",
    )

    parser.add_argument(
        "--sw-industry-source",
        type=Path,
        help="Directory with SW industry history and dictionary workbooks",
    )

    parser.add_argument(
        "--model-src",
        type=Path,
        help="Scoring source directory (frozen local model or installed Stock Robot by default)",
    )

    parser.add_argument(
        "--baseline",
        type=Path,
        default=artifact(LOCAL / "baseline", DATABASE),
        help="Baseline SQLite database for compare or reproduce",
    )

    parser.add_argument(
        "--reuse-scores-from",
        type=Path,
        help="Reuse matching scoring input fingerprints from a database",
    )

    parser.add_argument("--score-workers", choices=["auto", *map(str, range(1, 9))])

    parser.add_argument(
        "--cpu-workers", help="CPU process budget, auto or a positive integer"
    )

    parser.add_argument(
        "--date",
        action="append",
        default=[],
        help="Constituent snapshot date (repeatable)",
    )

    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Refresh applicable source data into a new version",
    )

    parser.add_argument("--output", type=Path)
    return parser


def main():
    from stock_datasets.workflows.commands import execute

    parser = make_parser()
    args = parser.parse_args()
    try:
        return execute(args, confirm=ask_acceptance)
    except UsageError as error:
        parser.error(str(error))


def ask_acceptance(report, directory, *, read_input=input):
    if not report["gap_count"]:
        return True
    print(f"Data gaps detected: {report['gap_count']}", flush=True)
    for gap in report["examples"]:
        print(
            f"  {gap['code'] or '-'} {gap['day'] or '-'} {gap['field']}: {gap['reason']}",
            flush=True,
        )
    print(f"Full gap report: {directory / report['gap_file']}", flush=True)
    while True:
        try:
            answer = (
                read_input("Accept these gaps and finalize the dataset? [yes/no] ")
                .strip()
                .lower()
            )
        except EOFError:
            return False
        if answer in {"yes", "no"}:
            return answer == "yes"
        print("Please enter yes or no.", flush=True)


def index_main():
    parser = argparse.ArgumentParser(
        description="Export a historical index stock pool."
    )

    parser.add_argument(
        "--index", required=True, help="指数名称、代码或带交易所后缀的代码"
    )

    parser.add_argument("--start", required=True, type=date.fromisoformat)

    parser.add_argument("--end", required=True, type=date.fromisoformat)

    parser.add_argument(
        "--output", type=Path, default=LOCAL.parent / "local/index-pools"
    )

    parser.add_argument(
        "--catalog",
        type=Path,
        default=LOCAL.parent.parent / "stock_robot/data/index_mapping.csv",
        help="主仓的指数名称和别名目录",
    )

    parser.add_argument("--cache", type=Path, default=LOCAL.parent / "local/cache")

    parser.add_argument("--offline", action="store_true", help="仅使用已缓存的公开来源")

    inputs = parser.add_mutually_exclusive_group()

    inputs.add_argument("--membership-file", type=Path, help="导入历史成分区间 CSV")

    inputs.add_argument("--sina-universe", type=Path, help="按清单逐股查询新浪历史成分")

    parser.add_argument(
        "--evidence", type=Path, help="覆盖区间、预期规模和独立名单 JSON"
    )

    parser.add_argument(
        "--calendar", type=Path, help="核对成分日期用的独立日历 JSON，兼容旧日线 JSON"
    )

    args = parser.parse_args()

    from stock_datasets.workflows.index_pool import export_pool

    try:
        return export_pool(args)
    except UsageError as error:
        parser.error(str(error))

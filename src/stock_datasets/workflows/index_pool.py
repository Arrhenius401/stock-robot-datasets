import csv
import hashlib
import json
import tempfile
from pathlib import Path
from typing import Any

from stock_datasets.config import UsageError
from stock_datasets.runtime.clock import market_day
from stock_datasets.snapshots.layout import registry
from stock_datasets.universe.calendar import TRADING_CALENDAR, independent_calendar
from stock_datasets.universe.indices import resolve
from stock_datasets.universe.membership import (
    calendar_days,
    intervals_for,
    read_membership,
    validate_days,
)


def export_pool(args):
    start, end = (args.start.isoformat(), args.end.isoformat())
    if args.start > args.end or args.end > market_day():
        raise UsageError("请输入有效的历史日期区间")
    if (args.membership_file or args.sina_universe) and (not args.evidence):
        raise UsageError("导入或逐股补录需要 --evidence 核对覆盖范围和独立名单")
    evidence = None
    try:
        pack = resolve(args.index, args.catalog)
        if args.evidence:
            evidence = json.loads(args.evidence.read_bytes())
            lower, upper = evidence["coverage"]
            if not lower <= start <= end <= upper:
                raise ValueError(f"证据覆盖 {lower} 至 {upper}，请求 {start} 至 {end}")
            if not any(
                start <= check["day"] <= end for check in evidence.get("checks", [])
            ):
                raise ValueError("请求的区间缺少独立名单核对")
            default_calendar = args.cache / TRADING_CALENDAR
            if not default_calendar.is_file():
                default_calendar = (
                    args.cache / "daily" / (registry()["default_calendar"] + ".json")
                )
            calendar = args.calendar or default_calendar
            calendar_raw = calendar.read_bytes()
            if "trading_days" in json.loads(calendar_raw):
                sessions, _ = independent_calendar(calendar, args.start, args.end)
                days = [day for day in sessions if start <= day <= end]
            else:
                days = calendar_days(calendar_raw, start, end)
            if not days:
                raise ValueError("请求的区间缺少交易日")
        if args.membership_file:
            raw = args.membership_file.read_bytes()
            history = read_membership(raw)
            pack = {
                **pack,
                "start": lower,
                "end": upper,
                "sources": [
                    {
                        "file": args.membership_file.name,
                        "sha256": hashlib.sha256(raw).hexdigest(),
                    }
                ],
            }
        elif args.sina_universe:
            from stock_datasets.sources.indices.sina import sina_history

            history, sources = sina_history(
                pack["code"],
                args.sina_universe,
                args.cache / "index-history/sina.sqlite",
                args.offline,
            )
            pack = {**pack, "start": lower, "end": upper, "sources": sources}
        elif "start" in pack and pack["start"] <= start and (end <= pack["end"]):
            history = intervals_for(pack, args.cache)
        else:
            from stock_datasets.sources.indices.history import backfill

            history, lower, upper, sources = backfill(
                pack["code"], args.start, args.end, args.cache, args.offline
            )
            pack = {**pack, "start": lower, "end": upper, "sources": sources}
        intervals = [
            (code, first, last)
            for code, first, last in history
            if first <= end and (not last or last > start)
        ]
        if evidence:
            evidence = {
                **evidence,
                "coverage": [start, end],
                "checks": [
                    row for row in evidence["checks"] if start <= row["day"] <= end
                ],
                "exceptions": {
                    day: value
                    for day, value in evidence.get("exceptions", {}).items()
                    if start <= day <= end
                },
            }
            evidence["transitions"] = [
                row
                for row in evidence.get("transitions", [])
                if start <= row["before"] < row["day"] <= end
            ]
            validate_days(intervals, evidence, days)
    except (ValueError, OSError, KeyError, TypeError) as error:
        raise UsageError(str(error))
    index = pack["code"] + "." + pack["exchange"]
    source = pack["name"]
    if not intervals:
        raise UsageError("指定区间没有可导出的成员记录")
    codes = sorted({row[0] for row in intervals})
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.output) as staging:
        folder = Path(staging) / "pool"
        folder.mkdir()
        (folder / "symbols.txt").write_text("\n".join(codes) + "\n", encoding="utf8")
        with (folder / "membership.csv").open(
            "w", encoding="utf-8-sig", newline=""
        ) as stream:
            writer = csv.writer(stream)
            writer.writerow(("code", "start_date", "end_date"))
            writer.writerows(sorted(intervals))
        raw_membership = (folder / "membership.csv").read_bytes()
        try:
            read_membership(raw_membership)
        except ValueError as error:
            raise UsageError(str(error))
        manifest: dict[str, Any] = {
            "index": index,
            "name": source,
            "start": start,
            "end": end,
            "coverage": [pack["start"], pack["end"]],
            "sources": pack["sources"],
            "membership_sha256": hashlib.sha256(raw_membership).hexdigest(),
        }
        if evidence:
            manifest.update(
                {
                    key: evidence[key]
                    for key in (
                        "coverage",
                        "expected_size",
                        "checks",
                        "exceptions",
                        "transitions",
                    )
                }
            )
            manifest["trading_days"] = days
            manifest["calendar"] = {
                "file": calendar.name,
                "sha256": hashlib.sha256(calendar_raw).hexdigest(),
            }
            if evidence.get("sources"):
                manifest["sources"] = [*pack["sources"], *evidence["sources"]]
        (folder / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf8"
        )
        target = args.output / f"{index}_{start}_{end}_{Path(staging).name}"
        folder.rename(target)
    print(
        f"{source}，共 {len(codes)} 只，{len(intervals)} 段成员记录\n{target.resolve()}"
    )

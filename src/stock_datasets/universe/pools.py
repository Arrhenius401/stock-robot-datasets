"""规范化 CLI 请求与用户股票池，日期仅用于成员标记。"""

import csv
import hashlib
import io
import json
import re
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from stock_datasets.runtime.clock import market_day


def digest(value):
    content = json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )
    return hashlib.sha256(content.encode("utf8")).hexdigest()


def read_pool(path, start, end, *, content=None):
    text = (Path(path).read_bytes() if content is None else content).decode("utf-8-sig")
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines:
        raise ValueError("The stock pool is empty.")
    if "," in lines[0] or lines[0] == "code":
        reader = csv.DictReader(io.StringIO(text))
        fields = set(reader.fieldnames or ())
        if "code" not in fields:
            raise ValueError("A CSV stock pool must contain a code column.")
        dated = bool(fields & {"start_date", "end_date"})
        if dated and not {"start_date", "end_date"} <= fields:
            raise ValueError(
                "A dated stock pool requires start_date and end_date columns."
            )
        source = list(reader)
    else:
        dated = False
        source = [{"code": line} for line in lines]
    intervals = {}
    rejected = {}
    stop = (date.fromisoformat(end) + timedelta(days=1)).isoformat()
    for row in source:
        code = (row.get("code") or "").strip()
        if not re.fullmatch(r"(?:60|68|00|30)[0-9]{4}", code):
            rejected[code] = (
                "A six-digit Shanghai or Shenzhen A-share code is required."
            )
            continue
        first = (row.get("start_date") or "").strip() if dated else start
        last = (row.get("end_date") or "").strip() if dated else stop
        if not first or date.fromisoformat(first).isoformat() != first:
            raise ValueError(f"Invalid start_date for {code}.")
        if last and (date.fromisoformat(last).isoformat() != last or last <= first):
            raise ValueError(f"Invalid end_date for {code}. The end date is exclusive.")
        intervals.setdefault(code, []).append((first, last))
    merged = []
    for code, windows in sorted(intervals.items()):
        result = []
        for first, last in sorted(windows):
            if result and (not result[-1][1] or first <= result[-1][1]):
                result[-1][1] = (
                    "" if not last or not result[-1][1] else max(last, result[-1][1])
                )
            else:
                result.append([first, last])
        merged.extend([code, first, last] for first, last in result)
    if not merged:
        raise ValueError(
            f"The stock pool has no supported codes. Rejected entries: {rejected}"
        )
    return {
        "intervals": merged,
        "dated": dated,
        "rejected": dict(sorted(rejected.items())),
    }


@dataclass(frozen=True)
class BuildRequest:
    specification: dict
    dataset_id: str
    source_bytes: bytes | None = None

    @classmethod
    def from_arguments(cls, args, catalog):
        from stock_datasets.universe.indices import resolve

        if not args.start or not args.end:
            raise ValueError("build requires --start and --end.")
        start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
        if (
            start.isoformat() != args.start
            or end.isoformat() != args.end
            or start > end
            or end > market_day()
        ):
            raise ValueError(
                "Use an ordered historical observation period in YYYY-MM-DD format."
            )
        if bool(args.index) == bool(args.symbols):
            raise ValueError("Choose exactly one of --index and --symbols.")
        if args.current and not args.index:
            raise ValueError("--current requires --index.")
        specification = {
            "start": args.start,
            "end": args.end,
            "type": args.type,
            "tracking_scope": "full",
            "schema_version": 1,
        }
        source_bytes = None
        if args.index:
            try:
                pack = resolve(args.index, catalog)
            except ValueError as error:
                raise ValueError(
                    f"Unable to resolve index {args.index!r}. Use an exact Shanghai/Shenzhen index code."
                ) from error
            specification.update(
                input="index",
                index=f"{pack['code']}.{pack['exchange']}",
                mode="current" if args.current else "historical",
            )
            prefix = pack["code"].lower()
        else:
            source_bytes = Path(args.symbols).read_bytes()
            specification.update(
                input="file",
                mode="file",
                pool=read_pool(
                    args.symbols, args.start, args.end, content=source_bytes
                ),
            )
            prefix = "pool"
        dataset_id = (
            f"{prefix}-{start:%Y%m%d}-{end:%Y%m%d}-{args.type}-"
            f"{specification['mode']}-{digest(specification)[:10]}"
        )
        return cls(specification, dataset_id, source_bytes)

"""按指数采集指定日期的成分快照。"""

import json
import socket
from datetime import date
from hashlib import sha256

from stock_datasets.runtime.clock import market_day
from stock_datasets.runtime.files import atomic_json
from stock_datasets.runtime.locks import collection_lock
from stock_datasets.snapshots.layout import evidence_file, membership_file
from stock_datasets.universe.membership import (
    intervals_for,
    iso_day,
    read_membership,
    stock_code,
    validate_days,
)


def baostock_snapshots(pack, days):
    import baostock

    query = getattr(baostock, pack["snapshot_query"])
    old_timeout = socket.getdefaulttimeout()
    socket.setdefaulttimeout(40)
    try:
        session = baostock.login()
        if session.error_code != "0":
            raise RuntimeError(session.error_msg)
        try:
            for day in days:
                result = query(date=day)
                rows = []
                while result.error_code == "0" and result.next():
                    rows.append(dict(zip(result.fields, result.get_row_data())))
                if result.error_code != "0":
                    raise RuntimeError(result.error_msg)
                codes = {stock_code(row["code"].split(".")[-1]) for row in rows}
                if len(rows) != pack["expected_size"] or len(codes) != len(rows):
                    raise ValueError(f"{day} 的指数快照缺少成分")
                if any(iso_day(row["updateDate"]) > day for row in rows):
                    raise ValueError(f"{day} 的指数快照包含未来更新")
                yield (
                    day,
                    codes,
                    {"provider": "BaoStock", "query": pack["snapshot_query"]},
                )
        finally:
            baostock.logout()
    finally:
        socket.setdefaulttimeout(old_timeout)


def collect_snapshots(settings, cache, days, pack, *, refresh=False, offline=False):
    index = f"{pack['code']}.{pack['exchange']}"
    dates = sorted({iso_day(day) for day in days})
    if not dates or dates[-1] > market_day().isoformat():
        raise ValueError("成分快照需要已发生的日期")
    output = cache / "index-snapshots" / index
    output.mkdir(parents=True, exist_ok=True)
    with collection_lock(cache, f"index-snapshots-{index}"):
        pending = [
            day for day in dates if refresh or not (output / f"{day}.json").is_file()
        ]
        if not pending:
            return output

        validated = {}
        source = evidence_file(cache, settings)
        membership = membership_file(cache, settings)
        if source.is_file() and membership.is_file():
            evidence = json.loads(source.read_bytes())
            raw = membership.read_bytes()
            if (
                evidence["index"] != index
                or evidence["membership_sha256"] != sha256(raw).hexdigest()
            ):
                raise ValueError("成分表的来源或摘要与指数不符")
            lower, upper = evidence["coverage"]
            local_days = [day for day in pending if lower <= day <= upper]
            if local_days:
                match = validate_days(read_membership(raw), evidence, local_days)
                validated = {
                    day: (codes, evidence["sources"]) for day, codes in match.items()
                }

        packaged = [
            day
            for day in pending
            if day not in validated
            and pack.get("start", "") <= day <= pack.get("end", "")
        ]
        if packaged:
            rows = intervals_for(pack, cache)
            for day in packaged:
                codes = {
                    code
                    for code, start, stop in rows
                    if start <= day and (not stop or day < stop)
                }
                if not codes:
                    raise ValueError(f"{index} 在 {day} 没有可用成分")
                validated[day] = codes, pack["sources"]

        missing = [day for day in pending if day not in validated]
        if missing and pack.get("snapshot_source") == "baostock" and not offline:
            for day, codes, origin in baostock_snapshots(pack, missing):
                validated[day] = codes, [origin]
        elif missing:
            from stock_datasets.sources.indices.history import backfill

            rows, lower, upper, sources = backfill(
                pack["code"],
                date.fromisoformat(missing[0]),
                date.fromisoformat(missing[-1]),
                cache,
                offline,
            )
            for day in missing:
                if not lower <= day <= upper:
                    raise ValueError(f"{index} 缺少 {day} 的成分来源")
                codes = {
                    code
                    for code, start, stop in rows
                    if start <= day and (not stop or day < stop)
                }
                if not codes:
                    raise ValueError(f"{index} 在 {day} 没有可用成分")
                validated[day] = codes, sources

        for day, (codes, sources) in validated.items():
            atomic_json(
                output / f"{day}.json",
                {
                    "index": index,
                    "day": day,
                    "members": sorted(codes),
                    "sources": sources,
                },
            )
    return output

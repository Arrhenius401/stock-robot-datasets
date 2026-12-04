"""导出指定指数在一段历史区间内的成员并集。"""

import argparse
import csv
import hashlib
import json
import re
import tempfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def resolve(query, catalog):
    packs = [json.loads(p.read_bytes()) for p in sorted((ROOT / "config/index-membership").glob("*.json"))]
    key = query.strip().upper()
    matches = {}
    for pack in packs:
        names = [pack["code"], pack["name"], *pack["aliases"], pack["code"] + "." + pack["exchange"]]
        if key in {name.upper() for name in names}:
            matches[pack["code"]] = pack["name"]
    if catalog.is_file():
        with catalog.open(encoding="utf-8-sig", newline="") as stream:
            for row in csv.DictReader(stream):
                names = [row["symbol"], row["name"], *row["aliases"].split("|")]
                if row["market"] == "a-shares" and key in {name.upper() for name in names}:
                    matches[row["symbol"]] = row["name"]
    if len(matches) > 1:
        raise ValueError(f"指数名称有歧义，请指定代码：{matches}")
    if matches:
        code = next(iter(matches))
        for pack in packs:
            if pack["code"] == code:
                return pack
        return dict(code=code, name=matches[code], exchange="XSHE" if code.startswith(("399", "98")) else "XSHG")
    match = re.fullmatch(r"([0-9]{6}|[A-Z][0-9]{5})(?:\.(XSHE|XSHG))?", key)
    if match:
        code = match[1]
        exchange = "XSHE" if code.startswith(("399", "98")) else "XSHG"
        if match[2] and match[2] != exchange:
            raise ValueError("指数后缀与市场不符")
        return dict(code=code, name=code, exchange=exchange)
    raise ValueError(f"未找到指数 {query}。已支持：" + "、".join(p["name"] for p in packs))


def members(values):
    codes = set(values)
    if len(codes) != len(values) or any(not re.fullmatch(r"(?:6[0-9]|00|30)[0-9]{4}", c) for c in codes):
        raise ValueError("成员含重复代码或非沪深 A 股代码")
    return codes


def intervals_for(pack, cache):
    if "interval_file" in pack:
        path = cache / pack["interval_file"]
        if hashlib.sha256(path.read_bytes()).hexdigest() != pack["sha256"]:
            raise ValueError(f"成分表与已核验版本不一致：{path}")
        with path.open(encoding="utf-8-sig", newline="") as stream:
            return [(r["code"], r["start_date"], r["end_date"]) for r in csv.DictReader(stream)]

    active = dict.fromkeys(members(pack["initial"]), pack["start"])
    intervals = []
    timeline = [(event["day"], 0, event) for event in pack["events"]]
    timeline.extend((check["day"], 1, check) for check in pack["checks"])
    for day, kind, row in sorted(timeline, key=lambda item: item[:2]):
        if not pack["start"] <= day <= pack["end"]:
            raise ValueError(f"{day} 超出证据覆盖区间")
        if kind == 1:
            if members(row["members"]) != active.keys():
                raise ValueError(f"{day} 重建成员与完整名单不一致")
            continue
        added, removed = members(row["added"]), members(row["removed"])
        if added & active.keys() or not removed <= active.keys():
            raise ValueError(f"{day} 的调入调出与上一期成员冲突")
        for code in removed:
            intervals.append((code, active.pop(code), day))
        active.update(dict.fromkeys(added, day))
    return intervals + [(code, first, "") for code, first in active.items()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index", required=True, help="指数名称、代码或带交易所后缀的代码")
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--output", type=Path, default=ROOT / "local/index-pools")
    parser.add_argument("--catalog", type=Path, default=ROOT.parent / "stock_robot/data/index_mapping.csv",
                        help="主仓的指数名称和别名目录")
    parser.add_argument("--cache", type=Path, default=ROOT / "local/cache")
    parser.add_argument("--offline", action="store_true", help="仅使用已缓存的公开来源")
    args = parser.parse_args()
    start, end = args.start.isoformat(), args.end.isoformat()
    if args.start > args.end or args.end > date.today():
        parser.error("请输入有效的历史日期区间")
    try:
        pack = resolve(args.index, args.catalog)
        if "start" in pack and pack["start"] <= start and end <= pack["end"]:
            history = intervals_for(pack, args.cache)
        else:
            from pipeline.index_history import backfill
            history, lower, upper, sources = backfill(
                pack["code"], args.start, args.end, args.cache, args.offline)
            pack = {**pack, "start": lower, "end": upper, "sources": sources}
        intervals = [(code, first, last) for code, first, last in history
                     if first <= end and (not last or last > start)]
    except (ValueError, OSError) as error:
        parser.error(str(error))
    index = pack["code"] + "." + pack["exchange"]
    source = pack["name"]
    if not intervals:
        parser.error("指定区间没有可导出的成员记录")
    codes = sorted({row[0] for row in intervals})
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.output) as staging:
        folder = Path(staging) / "pool"
        folder.mkdir()
        (folder / "symbols.txt").write_text("\n".join(codes) + "\n", encoding="utf8")
        with (folder / "membership.csv").open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(("code", "start_date", "end_date"))
            writer.writerows(sorted(intervals))
        manifest = dict(index=index, name=source, start=start, end=end,
                        coverage=[pack["start"], pack["end"]], sources=pack["sources"])
        (folder / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2),
                                              encoding="utf8")
        target = args.output / f"{index}_{start}_{end}_{Path(staging).name}"
        folder.rename(target)
    print(f"{source}，共 {len(codes)} 只，{len(intervals)} 段成员记录\n{target.resolve()}")


if __name__ == "__main__":
    main()

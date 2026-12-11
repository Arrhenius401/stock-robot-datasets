"""从国证调样明细还原完整成员，用独立月末名单核验。"""

import hashlib
import io
import os
import re
import tempfile
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import requests


def read_sheet(blob, columns):
    if not blob.startswith(b"PK"):
        raise ValueError("国证未提供该指数的历史工作簿")
    frame = pd.read_excel(io.BytesIO(blob), dtype=str, keep_default_na=False)
    if frame.empty or not columns.issubset(frame.columns):
        raise ValueError("历史表为空或缺少必要列")
    return frame


def stock_set(values):
    codes = set(values)
    if len(codes) != len(values) or any(
        not re.fullmatch(r"(?:60|68|00|30)[0-9]{4}", code) for code in codes
    ):
        raise ValueError("名单含重复或不受支持的股票代码")
    return codes


def replay(
    changes, snapshot, start, end, *, allow_partial=False
) -> tuple[list[tuple[str, str, str]], str, str]:
    table = read_sheet(changes, {"开始日期", "结束日期", "调整类型", "样本代码"})
    anchor = read_sheet(snapshot, {"日期", "样本代码"})
    dates = anchor["日期"].unique()
    if len(dates) != 1:
        raise ValueError("核对快照日期不唯一")
    cutoff = date.fromisoformat(dates[0])
    active = {}
    intervals = []
    lower = None
    through = None
    for key, group in table.groupby(["开始日期", "结束日期"], sort=True):
        if not isinstance(key, tuple) or len(key) != 2:
            raise ValueError("调样区间格式异常")
        first, last = key
        day, until = date.fromisoformat(str(first)), date.fromisoformat(str(last))
        if day > cutoff:
            break
        types = group["调整类型"]
        if until < day or set(types) - {"OLD", "+", "-", "备选"}:
            raise ValueError(f"{day} 调整类型或日期异常")
        current = stock_set(group.loc[types.isin(["+", "OLD"]), "样本代码"])
        previous = stock_set(group.loc[types.isin(["-", "OLD"]), "样本代码"])
        if through is not None:
            gap = through + timedelta(days=1)
            while gap < day and gap.weekday() >= 5:
                gap += timedelta(days=1)
            if gap < day or previous != active.keys():
                raise ValueError(f"{day} 与前一期名单或日期不衔接")
        lower = lower or day
        through = until
        for code in active.keys() - current:
            intervals.append((code, active.pop(code), day.isoformat()))
        active.update(dict.fromkeys(current - active.keys(), day.isoformat()))
    if (
        through is None
        or through < cutoff
        or active.keys() != stock_set(anchor["样本代码"])
    ):
        raise ValueError(f"{cutoff} 的调样重建结果未通过完整快照核对")
    overlaps = lower is not None and max(lower, start) <= min(cutoff, end)
    if lower is None or (
        not lower <= start <= end <= cutoff and not (allow_partial and overlaps)
    ):
        raise ValueError(f"国证资料可核对区间为 {lower} 至 {cutoff}")
    return (
        intervals + [(code, first, "") for code, first in active.items()],
        str(lower),
        str(cutoff),
    )


def backfill(
    code, start, end, cache, offline, *, allow_partial=False
) -> tuple[list[tuple[str, str, str]], str, str, list[dict[str, Any]]]:
    from stock_datasets.sources.indices.exchange import replay_exchange

    reasons = []
    partial = []
    for provider in (cni_history, replay_exchange, csi_snapshot):
        try:
            options = (
                {"allow_partial": allow_partial} if provider is cni_history else {}
            )
            result = provider(code, start, end, cache, offline, **options)
            if result[1] <= start.isoformat() <= end.isoformat() <= result[2]:
                return result
            partial.append(result)
        except (ValueError, requests.RequestException) as error:
            reasons.append(str(error))
    if partial:
        return max(
            partial,
            key=lambda item: (
                (
                    min(end, date.fromisoformat(item[2]))
                    - max(start, date.fromisoformat(item[1]))
                ).days
            ),
        )
    raise ValueError("无法还原完整历史成员：" + "；".join(reasons))


def cni_history(
    code, start, end, cache, offline, *, allow_partial=False
) -> tuple[list[tuple[str, str, str]], str, str, list[dict[str, Any]]]:
    urls = [
        f"https://www.cnindex.com.cn/sample-detail/download-{kind}?indexcode={code}"
        for kind in ("adjustment", "history")
    ]
    folder = cache / "index-history" / code
    reasons = []
    partial = []
    for path in sorted(folder.glob("*/adjustment.xlsx")):
        blobs = (path.read_bytes(), path.with_name("history.xlsx").read_bytes())
        if hashlib.sha256(b"".join(blobs)).hexdigest() != path.parent.name:
            raise ValueError("成分来源缓存校验失败")
        try:
            result = replay(*blobs, start, end)
            source_folder = path.parent
            break
        except ValueError as error:
            reasons.append(str(error))
            if allow_partial:
                try:
                    candidate = replay(*blobs, start, end, allow_partial=True)
                    partial.append((path.parent, blobs, candidate))
                except ValueError as partial_error:
                    reasons.append(str(partial_error))
    else:
        if offline:
            if not partial:
                raise ValueError("离线缓存无法覆盖请求：" + "；".join(reasons))
            source_folder, blobs, result = max(
                partial,
                key=lambda item: (
                    (
                        min(end, date.fromisoformat(item[2][2]))
                        - max(start, date.fromisoformat(item[2][1]))
                    ).days
                ),
            )
        else:
            blobs = []
            for url in urls:
                response = requests.get(url, timeout=(5, 25))
                response.raise_for_status()
                blobs.append(response.content)
            if not blobs[0].startswith(b"PK"):
                raise ValueError("国证缺少该指数的历史调样表")
            result = replay(blobs[0], blobs[1], start, end, allow_partial=allow_partial)
            folder.mkdir(exist_ok=True, parents=True)
            source_folder = folder / hashlib.sha256(b"".join(blobs)).hexdigest()
            with tempfile.TemporaryDirectory(dir=folder) as tmp:
                stage = Path(tmp) / "sources"
                stage.mkdir()
                for name, blob in zip(
                    ("adjustment.xlsx", "history.xlsx"), blobs, strict=True
                ):
                    (stage / name).write_bytes(blob)
                if not source_folder.exists():
                    try:
                        os.rename(stage, source_folder)
                    except OSError:
                        if not source_folder.is_dir():
                            raise
    sources = [
        {
            "url": url,
            "sha256": hashlib.sha256(blob).hexdigest(),
            "file": (source_folder / name).relative_to(cache).as_posix(),
        }
        for url, blob, name in zip(
            urls, blobs, ("adjustment.xlsx", "history.xlsx"), strict=True
        )
    ]
    intervals, lower, upper = result
    return intervals, lower, upper, sources


def csi_snapshot(code, start, end, cache, offline):
    folder = cache / "index-history" / code / "csi"
    url = f"https://oss-ch.csindex.com.cn/static/html/csindex/public/uploads/file/autofile/cons/{code}cons.xls"
    snapshots = {}
    files = sorted(folder.glob("*.xls"))
    blobs = []
    for file in files:
        blob = file.read_bytes()
        if hashlib.sha256(blob).hexdigest() != file.stem:
            raise ValueError("中证样本缓存校验失败")
        blobs.append(blob)
    if not offline:
        response = requests.get(url, timeout=(5, 25))
        response.raise_for_status()
        blobs.append(response.content)
    for blob in blobs:
        table = pd.read_excel(io.BytesIO(blob), dtype=str)
        cols = {str(col).split()[0]: col for col in table.columns}
        date_col = next(
            (col for col in table.columns if str(col).startswith("日期")), None
        )
        code_col = next(
            (col for col in table.columns if "Constituent Code" in str(col)), None
        )
        if not date_col or not code_col or "指数代码" not in cols:
            raise ValueError("中证成分表字段不完整")
        days = table[date_col].unique()
        if len(days) != 1 or set(table[cols["指数代码"]]) != {code}:
            raise ValueError("中证工作簿指数或日期不一致")
        day = date.fromisoformat(str(days[0]))
        members = stock_set(table[code_col].str.zfill(6))
        digest = hashlib.sha256(blob).hexdigest()
        if day in snapshots and snapshots[day][0] != members:
            raise ValueError(f"中证同日名单冲突：{day}")
        snapshots[day] = members, digest
        path = folder / (digest + ".xls")
        if not path.exists():
            folder.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=folder, delete=False) as temp:
                temp.write(blob)
            os.replace(temp.name, path)
    active = {}
    intervals = []
    sources = []
    day = start
    while day <= end:
        if day not in snapshots:
            from stock_datasets.sources.indices.notices import search_changes

            changes = search_changes(code, start, end, cache, offline)
            raise ValueError(
                f"{code} 在 {day} 缺少基准名单或连续调样资料；"
                f"检索到含该指数的调样工作簿 {len(changes)} 份；"
                f"中证已取得的快照日期：{', '.join(map(str, sorted(snapshots)))}"
            )
        current, digest = snapshots[day]
        for symbol in active.keys() - current:
            intervals.append((symbol, active.pop(symbol), day.isoformat()))
        active.update(dict.fromkeys(current - active.keys(), day.isoformat()))
        sources.append(
            {
                "url": url,
                "sha256": digest,
                "date": day.isoformat(),
                "file": (folder / (digest + ".xls")).relative_to(cache).as_posix(),
            }
        )
        day += timedelta(days=1)
    intervals.extend((symbol, first, "") for symbol, first in active.items())
    return intervals, str(start), str(end), sources

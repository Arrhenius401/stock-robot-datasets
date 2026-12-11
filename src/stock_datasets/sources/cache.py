"""记录采集覆盖的自然日区间，只在完整响应落盘后确认覆盖。"""

import hashlib
import json
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from stock_datasets.runtime.clock import market_day
from stock_datasets.runtime.files import atomic_json

DAY = timedelta(days=1)

def missing_ranges(first, last, covered):
    """计算闭区间差集；周末、停牌等无行日期也可以已经查询。"""
    pending = first
    result = []
    for start, end in sorted(covered):
        if end < pending:
            continue
        if start > last:
            break
        if pending < start:
            result.append((pending, start - DAY))
        pending = max(pending, end + DAY)
    if pending <= last:
        result.append((pending, last))
    return result

def coverage_path(path):
    return path.parent / ".coverage" / path.name

def known_ranges(path, data, *, live_from=None):
    marker = coverage_path(path)
    if not marker.is_file() or data is None:
        return []
    try:
        info = json.loads(marker.read_bytes())
        if hashlib.sha256(data).hexdigest() != info["sha256"]:
            return []
        intervals = [
            (date.fromisoformat(a), date.fromisoformat(b)) for a, b in info["ranges"]
        ]
        fetched = (
            datetime.fromisoformat(info["fetched_at"])
            .astimezone(ZoneInfo("Asia/Shanghai"))
            .date()
        )
    except (KeyError, ValueError, TypeError):
        return []
    if live_from is not None and fetched < market_day():
        intervals = [
            (a, min(b, live_from - DAY)) for a, b in intervals if a < live_from
        ]
    return intervals

def publish(path, data, intervals):
    atomic_json(path, data)
    marker = coverage_path(path)
    marker.parent.mkdir(exist_ok=True)
    merged = []
    for start, end in sorted(intervals):
        if merged and start <= merged[-1][1] + DAY:
            merged[-1][1] = max(end, merged[-1][1])
        elif start <= end:
            merged.append([start, end])
    atomic_json(
        marker,
        {
            "ranges": merged,
            "fetched_at": datetime.now().astimezone().isoformat(),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        },
    )

def _shared_execution():
    """采集入口共用版本检查，基础构建导入本模块仍不加载主仓。"""
    try:
        from data import collection_runtime as shared
    except ImportError as error:
        raise RuntimeError(
            "主仓缺少公共采集执行接口，请升级主仓或通过 --model-src 指定兼容源码目录"
        ) from error
    if getattr(shared, "API_VERSION", None) != 1:
        raise RuntimeError("公共采集执行接口版本不兼容，请升级数据仓或切换 --model-src")
    return shared

def __getattr__(name):
    if name == "SourceRequests":
        return _shared_execution().SourceRequests
    raise AttributeError(name)

def collection_runtime(workers):
    return _shared_execution().CollectionRuntime(max_workers=workers, interval=0.10)

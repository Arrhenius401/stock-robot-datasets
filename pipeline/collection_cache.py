"""记录采集覆盖的自然日区间，只在完整响应落盘后确认覆盖。"""
import hashlib
import json
import os
import sqlite3
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock
from time import monotonic, sleep
from zoneinfo import ZoneInfo

DAY = timedelta(days=1)


@contextmanager
def collection_lock(root, source):
    """在同一缓存内协调同源采集，进程退出后 SQLite 自动释放写锁。"""
    folder = root / ".collection-locks"
    folder.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(folder / f"{source}.sqlite", timeout=600)) as lock:
        lock.execute("BEGIN IMMEDIATE")
        yield


def market_day():
    return datetime.now(ZoneInfo("Asia/Shanghai")).date()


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


def atomic_json(path, value):
    with NamedTemporaryFile("w", encoding="utf8", dir=path.parent, delete=False) as temp:
        name = Path(temp.name)
        try:
            json.dump(value, temp, ensure_ascii=False, allow_nan=False, default=str, separators=(",", ":"))
        except (ValueError, TypeError, OSError):
            temp.close()
            name.unlink(missing_ok=True)
            raise
    try:
        os.replace(name, path)
    finally:
        name.unlink(missing_ok=True)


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
        intervals = [(date.fromisoformat(a), date.fromisoformat(b)) for a,b in info["ranges"]]
        fetched = datetime.fromisoformat(info["fetched_at"]).astimezone(ZoneInfo("Asia/Shanghai")).date()
    except (KeyError, ValueError, TypeError):
        return []
    if live_from is not None and fetched < market_day():
        intervals = [(a, min(b, live_from - DAY)) for a,b in intervals if a < live_from]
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
    atomic_json(marker, dict(ranges=merged, fetched_at=datetime.now().astimezone().isoformat(),
                             sha256=hashlib.sha256(path.read_bytes()).hexdigest()))


class SourceRequests:
    """同一采集脚本中的线程共享请求间隔和实际并发统计。"""

    def __init__(self, interval):
        self.interval = interval
        self.lock = Lock()
        self.next_start = 0.0
        self.active = self.peak = self.requests = self.failures = 0

    @contextmanager
    def request(self):
        with self.lock:
            wait = max(0, self.next_start - monotonic())
            self.next_start = monotonic() + wait + self.interval
        sleep(wait)
        with self.lock:
            self.active += 1
            self.requests += 1
            self.peak = max(self.peak, self.active)
        try:
            yield
        except BaseException:
            with self.lock:
                self.failures += 1
            raise
        finally:
            with self.lock:
                self.active -= 1

    def summary(self):
        return dict(requests=self.requests, peak=self.peak, failures=self.failures)

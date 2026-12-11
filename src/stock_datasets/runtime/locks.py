"""进程退出自动释放的SQLite资源锁。"""

import sqlite3
from contextlib import closing, contextmanager


@contextmanager
def collection_lock(root, source):
    """在同一缓存内协调同源采集，进程退出后 SQLite 自动释放写锁。"""
    folder = root / ".collection-locks"
    folder.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(folder / f"{source}.sqlite", timeout=600)) as lock:
        lock.execute("BEGIN IMMEDIATE")
        yield

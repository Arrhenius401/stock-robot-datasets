"""为已发布的 SQLite 快照独立回填日级字段。"""

import hashlib
import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date
from itertools import groupby
from math import isfinite
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True)
class FieldValue:
    """某只股票在一个观察日的字段值及其最早可用日。"""

    day: date
    value: int | float | str
    available_on: date


class FieldSource(Protocol):
    def load(
        self, snapshot: sqlite3.Connection, code: str, days: tuple[date, ...], /
    ) -> Iterable[FieldValue]:
        """读取一只股票的目标观察日，缺值的日期可省略。"""
        ...


@dataclass(frozen=True)
class BackfillCoverage:
    target_rows: int
    filled_rows: int
    member_target_rows: int
    member_filled_rows: int
    scope: str

    @property
    def missing_rows(self) -> int:
        return self.target_rows - self.filled_rows

    @property
    def coverage(self) -> float:
        return self.filled_rows / self.target_rows

    @property
    def member_coverage(self) -> float | None:
        return (
            self.member_filled_rows / self.member_target_rows
            if self.member_target_rows
            else None
        )


def _verify_snapshot(
    db: sqlite3.Connection, snapshot_path: Path, schema: str = "main"
) -> None:
    with snapshot_path.open("rb") as content:
        snapshot_sha256 = hashlib.file_digest(content, "sha256").hexdigest()
    if db.execute(f"SELECT sha256 FROM {schema}.feature_snapshot").fetchall() != [
        (snapshot_sha256,)
    ]:
        raise ValueError("特征库绑定了另一份快照")


@contextmanager
def open_feature_snapshot(
    snapshot_path: Path,
    feature_path: Path,
    *,
    field: str,
    version: str,
) -> Iterator[sqlite3.Connection]:
    """核验快照和字段版本，再提供可查询 features 的只读连接。"""
    snapshot_path = snapshot_path.resolve(strict=True)
    feature_path = feature_path.resolve(strict=True)
    with closing(sqlite3.connect(snapshot_path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute(
            "ATTACH DATABASE ? AS features", (feature_path.as_uri() + "?mode=ro",)
        )
        db.execute("BEGIN")
        _verify_snapshot(db, snapshot_path, "features")
        if not db.execute(
            "SELECT 1 FROM features.feature_versions WHERE field = ? AND version = ?",
            (field, version),
        ).fetchone():
            raise ValueError(f"特征库没有指定的字段版本：{field} / {version}")
        yield db


def _prepare_store(db: sqlite3.Connection, snapshot_path: Path) -> None:
    objects = set(db.execute("SELECT type, name FROM sqlite_schema"))
    if ("table", "feature_snapshot") in objects:
        _verify_snapshot(db, snapshot_path)
        columns = {row[1] for row in db.execute("PRAGMA table_info(feature_versions)")}
        if "scope" not in columns:
            db.execute(
                "ALTER TABLE feature_versions ADD COLUMN scope TEXT NOT NULL DEFAULT 'all'"
            )
            db.execute(
                "ALTER TABLE feature_versions ADD COLUMN member_target_rows INTEGER"
            )
            db.execute(
                "ALTER TABLE feature_versions ADD COLUMN member_filled_rows INTEGER"
            )
        return
    if objects:
        raise ValueError("目标数据库已经包含其他表，请指定特征库路径")

    db.execute("CREATE TABLE feature_snapshot (sha256 TEXT NOT NULL)")
    with snapshot_path.open("rb") as content:
        snapshot_sha256 = hashlib.file_digest(content, "sha256").hexdigest()
    db.execute("INSERT INTO feature_snapshot VALUES (?)", (snapshot_sha256,))
    db.execute("""
        CREATE TABLE feature_versions (
            field TEXT NOT NULL, version TEXT NOT NULL, source TEXT NOT NULL,
            start_day TEXT, end_day TEXT, target_rows INTEGER NOT NULL, filled_rows INTEGER NOT NULL,
            scope TEXT NOT NULL, member_target_rows INTEGER, member_filled_rows INTEGER,
            PRIMARY KEY (field, version)
        ) WITHOUT ROWID
    """)
    db.execute("""
        CREATE TABLE feature_values (
            field TEXT NOT NULL, version TEXT NOT NULL, code TEXT NOT NULL, day TEXT NOT NULL,
            value NOT NULL, available_on TEXT NOT NULL,
            PRIMARY KEY (field, version, code, day),
            FOREIGN KEY (field, version) REFERENCES feature_versions (field, version)
                DEFERRABLE INITIALLY DEFERRED
        ) WITHOUT ROWID
    """)


def _checked_values(
    values: Iterable[FieldValue], code: str, days: tuple[date, ...]
) -> Iterable[FieldValue]:
    pending = set(days)
    for item in values:
        if type(item.day) is not date or item.day not in pending:
            raise ValueError(f"{code} 的观察日超出请求范围或重复：{item.day}")
        if type(item.available_on) is not date or item.available_on > item.day:
            raise ValueError(
                f"{code} 在 {item.day} 无法使用 {item.available_on} 才可用的值"
            )
        if not isinstance(item.value, (int, float, str)) or (
            isinstance(item.value, float) and not isfinite(item.value)
        ):
            raise ValueError(f"{code} 在 {item.day} 的字段值须为整数、有限浮点数或文本")
        pending.remove(item.day)
        yield item


def backfill(
    snapshot_path: Path,
    feature_path: Path,
    adapter: FieldSource,
    *,
    field: str,
    version: str,
    source: str,
    start: date | None = None,
    end: date | None = None,
    members_only: bool = False,
) -> BackfillCoverage:
    """把一个字段版本写入特征库。所有值及覆盖统计在同一事务中写入。"""
    if any(not name.strip() for name in (field, version, source)):
        raise ValueError("请填写字段名、版本和来源")
    first, last = start or date.min, end or date.max
    if first > last:
        raise ValueError("回填开始日不能晚于结束日")

    snapshot_path = snapshot_path.resolve(strict=True)
    feature_path = feature_path.resolve()
    if feature_path.exists() and feature_path.samefile(snapshot_path):
        raise ValueError("特征库需要独立于原快照")

    with closing(
        sqlite3.connect(snapshot_path.as_uri() + "?mode=ro", uri=True)
    ) as snapshot:
        snapshot.execute("BEGIN")
        rows = snapshot.execute(
            """
            SELECT code, day, can_open_position FROM daily_samples
            WHERE day BETWEEN ? AND ? AND (NOT ? OR can_open_position) ORDER BY code, day
        """,
            (first.isoformat(), last.isoformat(), members_only),
        )

        with closing(sqlite3.connect(feature_path)) as db, db:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("BEGIN IMMEDIATE")
            _prepare_store(db, snapshot_path)
            if db.execute(
                "SELECT 1 FROM feature_versions WHERE field = ? AND version = ?",
                (field, version),
            ).fetchone():
                raise ValueError(f"字段版本已存在：{field} / {version}")

            target_rows = filled_rows = member_target_rows = member_filled_rows = 0
            for code, observations in groupby(rows, key=lambda row: row[0]):
                observation_days = {
                    date.fromisoformat(day): bool(member)
                    for _, day, member in observations
                }
                days = tuple(observation_days)
                values = list(
                    _checked_values(adapter.load(snapshot, code, days), code, days)
                )
                inserted = db.executemany(
                    "INSERT INTO feature_values VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        (
                            field,
                            version,
                            code,
                            item.day.isoformat(),
                            item.value,
                            item.available_on.isoformat(),
                        )
                        for item in values
                    ),
                )
                target_rows += len(days)
                filled_rows += inserted.rowcount
                member_target_rows += sum(observation_days.values())
                member_filled_rows += sum(observation_days[item.day] for item in values)

            if not target_rows:
                raise ValueError("指定范围内没有可回填的观察日")
            scope = "members" if members_only else "all"
            db.execute(
                "INSERT INTO feature_versions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    field,
                    version,
                    source,
                    start.isoformat() if start else None,
                    end.isoformat() if end else None,
                    target_rows,
                    filled_rows,
                    scope,
                    member_target_rows,
                    member_filled_rows,
                ),
            )

    return BackfillCoverage(
        target_rows, filled_rows, member_target_rows, member_filled_rows, scope
    )

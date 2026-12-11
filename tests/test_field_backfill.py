"""通过公开入口验证回填结果和事务边界。"""

import sqlite3
from contextlib import closing
from datetime import date

import pytest

from stock_datasets.snapshots.backfill import (
    FieldValue,
    backfill,
    open_feature_snapshot,
)

FIRST = date(2025, 1, 2)
SECOND = date(2025, 1, 3)
THIRD = date(2025, 1, 6)


@pytest.fixture
def snapshot(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE daily_samples (code TEXT, day TEXT, can_open_position, PRIMARY KEY (code, day))")
        db.executemany("INSERT INTO daily_samples VALUES (?, ?, ?)", [
            ("000001", FIRST.isoformat(), 1), ("000001", SECOND.isoformat(), 0),
            ("600001", SECOND.isoformat(), 1),
        ])
    return path


class FixtureSource:
    def load(self, snapshot, code, days):
        for day in days:
            if code == "000001":
                # 适配器可以通过传入的连接读取当前观察记录。
                (stored_day,) = snapshot.execute(
                    "SELECT day FROM daily_samples WHERE code = ? AND day = ?", (code, day.isoformat())
                ).fetchone()
                yield FieldValue(date.fromisoformat(stored_day), day.day, FIRST)


def test_backfill_can_join_versions_to_the_original_observations(snapshot, tmp_path):
    features = tmp_path / "features.sqlite"
    original = snapshot.read_bytes()
    source = FixtureSource()
    coverage = backfill(snapshot, features, source, field="test", version="v1", source="fixture")
    subset = backfill(snapshot, features, source, field="test", version="v2", source="fixture", start=SECOND)
    backfill(snapshot, features, source, field="other", version="v2", source="fixture")
    assert (coverage.target_rows, coverage.filled_rows, coverage.missing_rows) == (3, 2, 1)
    assert coverage.coverage == 2 / 3
    assert coverage.member_coverage == 1 / 2
    assert (subset.target_rows, subset.filled_rows) == (2, 1)
    assert snapshot.read_bytes() == original

    with open_feature_snapshot(snapshot, features, field="test", version="v2") as db:
        result = db.execute("""
            SELECT s.code, s.day, f.value, f.available_on
            FROM daily_samples s
            LEFT JOIN features.feature_values f
                ON f.code = s.code AND f.day = s.day AND f.field = 'test' AND f.version = 'v2'
            ORDER BY s.code, s.day
        """).fetchall()
        assert result == [
            ("000001", FIRST.isoformat(), None, None),
            ("000001", SECOND.isoformat(), 3, FIRST.isoformat()),
            ("600001", SECOND.isoformat(), None, None),
        ]
        assert db.execute("""
            SELECT field, version, source, start_day, target_rows, filled_rows
            FROM features.feature_versions ORDER BY field, version
        """).fetchall() == [
            ("other", "v2", "fixture", None, 3, 2),
            ("test", "v1", "fixture", None, 3, 2),
            ("test", "v2", "fixture", SECOND.isoformat(), 2, 1),
        ]


def test_training_feature_reads_require_matching_snapshot_and_version(snapshot, tmp_path):
    features = tmp_path / "features.sqlite"
    source = FixtureSource()
    coverage = backfill(
        snapshot, features, source, field="test", version="v1", source="fixture", members_only=True,
    )
    assert (coverage.scope, coverage.target_rows, coverage.filled_rows) == ("members", 2, 1)
    with pytest.raises(ValueError, match="指定的字段版本"), open_feature_snapshot(
        snapshot, features, field="test", version="absent",
    ):
        pytest.fail("缺少版本时不应返回连接")
    other = tmp_path / "other.sqlite"
    other.write_bytes(snapshot.read_bytes())
    with closing(sqlite3.connect(other)) as db, db:
        db.execute("UPDATE daily_samples SET can_open_position=0")
    with pytest.raises(ValueError, match="另一份快照"), open_feature_snapshot(
        other, features, field="test", version="v1",
    ):
        pytest.fail("快照不一致时不应返回连接")


@pytest.mark.parametrize(("invalid", "error", "message"), [
    (FieldValue(FIRST, 8, FIRST), ValueError, "重复"),
    (FieldValue(THIRD, 8, FIRST), ValueError, "超出"),
    (FieldValue(SECOND, 8, THIRD), ValueError, "无法使用"),
    (ConnectionError("取数中断"), ConnectionError, "取数中断"),
])
def test_backfill_rolls_back_when_source_fails(snapshot, tmp_path, invalid, error, message):
    class InvalidSource:
        def load(self, _snapshot, _code, _days):
            yield FieldValue(FIRST, 3, FIRST)
            if isinstance(invalid, ConnectionError):
                raise invalid
            yield invalid

    features = tmp_path / "features.sqlite"
    backfill(snapshot, features, FixtureSource(), field="test", version="v1", source="fixture")
    original = features.read_bytes()
    with pytest.raises(error, match=message):
        backfill(snapshot, features, InvalidSource(), field="test", version="v2", source="invalid")
    assert features.read_bytes() == original


def test_backfill_rejects_duplicate_versions_and_other_snapshots(snapshot, tmp_path):
    features = tmp_path / "features.sqlite"
    source = FixtureSource()
    backfill(snapshot, features, source, field="test", version="v1", source="fixture")
    with pytest.raises(ValueError, match="版本已存在"):
        backfill(snapshot, features, source, field="test", version="v1", source="fixture")

    other = tmp_path / "other.sqlite"
    other.write_bytes(snapshot.read_bytes())
    with closing(sqlite3.connect(other)) as db, db:
        db.execute("INSERT INTO daily_samples VALUES (?, ?, ?)", ("600001", THIRD.isoformat(), 1))
    with pytest.raises(ValueError, match="绑定了另一份快照"):
        backfill(other, features, source, field="test", version="v2", source="fixture")
    with pytest.raises(ValueError, match="独立"):
        backfill(snapshot, snapshot, source, field="test", version="v2", source="fixture")

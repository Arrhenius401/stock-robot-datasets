import json
import sqlite3
from contextlib import closing
from datetime import date

import pytest

from stock_datasets.compute.labels import write_label_maturity
from stock_datasets.quality.coverage import new_range_gaps
from stock_datasets.snapshots.catalog import AUDIT_NAME, publish
from stock_datasets.snapshots.comparison import compare
from stock_datasets.snapshots.files import copy_verified_inputs, fingerprint
from stock_datasets.universe.calendar import calendar_document, label_calendar


def test_label_calendar_distinguishes_missing_quotes_and_pending_maturity(tmp_path):
    (tmp_path / "label-calendar.json").write_text(json.dumps({
        "verified_from": "2026-12-01", "verified_through": "2026-12-10", "weekday_closures": [],
    }))
    calendar = ["2026-12-03", "2026-12-04", "2026-12-08"]
    observed, sessions, cutoff, verified = label_calendar(tmp_path, calendar, "2026-12-07")
    assert observed == calendar[:2]
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE daily_samples (day, can_open_position)")
        db.execute("INSERT INTO daily_samples VALUES ('2026-12-04', 1)")
        write_label_maturity(db, observed, sessions, cutoff, verified, [1, 2])
        assert db.execute("SELECT status, expected_end_day FROM label_maturity ORDER BY horizon").fetchall() == [
            ("matured_quote_missing", "2026-12-07"),
            ("pending_maturity", "2026-12-08"),
        ]
    assert cutoff == date(2026, 12, 7)


def test_independent_calendar_keeps_an_open_day_without_benchmark_prices(tmp_path):
    start, end = date(2026, 12, 7), date(2026, 12, 9)
    quotes = ["2026-12-07", "2026-12-09"]
    with pytest.raises(ValueError, match="不完整"):
        calendar_document([(day, "1") for day in quotes], start, end, "fixture")
    calendar = calendar_document(
        [("2026-12-07", "1"), ("2026-12-08", "1"), ("2026-12-09", "1")],
        start, end, "fixture",
    )
    (tmp_path / "trading-calendar.json").write_text(json.dumps(calendar))
    days, *_ = label_calendar(tmp_path, quotes, end.isoformat(), allow_legacy=False)
    assert days == ["2026-12-07", "2026-12-08", "2026-12-09"]


def make_candidate(directory, volume, *, ready=True, identity=None):
    directory.mkdir()
    db_path = directory / "training.sqlite"
    with closing(sqlite3.connect(db_path)) as db, db:
        db.executescript("""
            CREATE TABLE daily_samples (code, day, can_open_position, PRIMARY KEY(code,day));
            INSERT INTO daily_samples VALUES ('000001', '2025-01-02', 1);
            CREATE TABLE observation_facts (code,day,volume,PRIMARY KEY(code,day));
            CREATE TABLE label_maturity (day,horizon,status,expected_end_day,PRIMARY KEY(day,horizon));
            CREATE TABLE daily_data_exclusions (code,day,field,status,requested_day);
            CREATE VIEW daily_model_eligibility AS
                SELECT *, day AS next_open_date, 1 AS next_open, 1 AS signal_close,
                       1 AS financial, 1 AS technical, 1 AS valuation, 1 AS final,
                       'ok' AS signal, 0 AS dividend_yield, day AS end_20, 0.1 AS return_20
                FROM daily_samples;
            CREATE VIEW training_candidates AS
                SELECT code,day,20 AS horizon,day AS end_day,0.1 AS stock_return,'eligible' AS status
                FROM daily_samples;
            CREATE VIEW training_samples AS SELECT * FROM training_candidates;
        """)
        db.execute("INSERT INTO observation_facts VALUES ('000001','2025-01-02',?)", (volume,))
    sources = directory / "sources.json"
    sources.write_text(json.dumps({"inputs": {}, "model_files": {}}))
    audit = directory / AUDIT_NAME
    audit.write_text(json.dumps({
        "release_ready": ready, "release_blockers": [], "pool_validation": {"index": identity},
    }))
    (directory / "manifest.json").write_text(json.dumps({
        "settings": {"benchmark": "test", "index_membership": identity, "start": "2025-01-01", "end": "2025-01-02",
                     "quote_end": "2025-06-01", "horizons": [20]},
        "database_sha256": fingerprint(db_path),
        "release_audit_sha256": fingerprint(audit),
        "source_manifest_sha256": fingerprint(sources),
        "training_rows_by_horizon": {"20": 1},
    }))
    return db_path


def test_release_gates_preserve_current_snapshot_and_compare_includes_observation_facts(tmp_path):
    previous = make_candidate(tmp_path / "previous", 100)
    catalog = tmp_path / "catalog.json"
    catalog.write_text(json.dumps({"datasets": [{
        "index": "test", "start": "2025-01-01", "end": "2025-01-02", "horizons": [20],
        "database": "previous/training.sqlite", "manifest": "previous/manifest.json",
    }]}))
    before = catalog.read_bytes()

    missing = make_candidate(tmp_path / "missing", None)
    assert compare(previous, missing)["observation_facts"]["differences"] == 1
    with pytest.raises(ValueError, match="000001.*volume"):
        publish(catalog, "test", missing)
    blocked = make_candidate(tmp_path / "blocked", 100, ready=False)
    with pytest.raises(ValueError, match="发布审计未通过"):
        publish(catalog, "test", blocked)
    assert catalog.read_bytes() == before

    eligible = make_candidate(tmp_path / "eligible", 100)
    assert publish(catalog, "test", eligible)["database_sha256"] == fingerprint(eligible)
    assert json.loads(catalog.read_bytes())["datasets"][0]["database"] == "eligible/training.sqlite"


def test_pending_label_and_suspension_do_not_hide_missing_fields(tmp_path):
    candidate = make_candidate(tmp_path / "candidate", 100)
    with closing(sqlite3.connect(candidate)) as db, db:
        db.executescript("""
            DROP VIEW daily_model_eligibility;
            CREATE VIEW daily_model_eligibility AS
                SELECT *, '2025-01-03' AS next_open_date, NULL AS next_open, 1 AS signal_close,
                       NULL AS financial, 1 AS technical, 1 AS valuation, 1 AS final,
                       'ok' AS signal, 0 AS dividend_yield, NULL AS end_20, NULL AS return_20
                FROM daily_samples;
            INSERT INTO label_maturity VALUES ('2025-01-02',20,'pending_maturity','2025-02-03');
            INSERT INTO daily_data_exclusions VALUES ('000001','2025-01-02','next_open','suspended','2025-01-03');
        """)
    assert new_range_gaps(candidate) == [{
        "code": "000001", "day": "2025-01-02", "horizon": None,
        "field": "financial", "reason": "unexplained_missing",
    }]


def test_first_release_uses_index_from_dataset_registry(tmp_path, monkeypatch):
    from stock_datasets.snapshots import catalog as dataset_release

    monkeypatch.setattr(dataset_release, "registry", lambda: {
        "datasets": {"third-index": {"index": "399006.XSHE", "name": "创业板指"}},
    })
    catalog = tmp_path / "catalog.json"
    catalog.write_text('{"datasets":[]}')
    wrong = make_candidate(tmp_path / "wrong", 100, identity="000300.XSHG")
    with pytest.raises(ValueError, match="对应指数"):
        publish(catalog, "third-index", wrong)
    candidate = make_candidate(tmp_path / "new", 100, identity="399006.XSHE")
    assert publish(catalog, "third-index", candidate)["database"] == "new/training.sqlite"


def test_restore_checks_archived_digest_and_can_create_catalog(tmp_path):
    restored = make_candidate(tmp_path / "transferred", 100, identity="H30269.XSHG")
    catalog = tmp_path / "missing-catalog" / "catalog.json"
    with pytest.raises(ValueError, match="归档登记"):
        publish(catalog, "h30269", restored, restore_sha="0" * 64)
    assert not catalog.exists()
    digest = fingerprint(restored)
    result = publish(catalog, "h30269", restored, restore_sha=digest)
    assert result["database"] == "../transferred/training.sqlite"
    assert json.loads(catalog.read_bytes())["datasets"][0]["database_sha256"] == digest
    with pytest.raises(ValueError, match="已有数据集"):
        publish(catalog, "h30269", restored, restore_sha=digest)


def test_scoring_copy_is_independent_from_base_input(tmp_path):
    base, work = tmp_path / "base", tmp_path / "work"
    base.mkdir()
    source = base / "prices.json"
    source.write_bytes(b"original")
    stats = copy_verified_inputs(base, work, {"prices.json": fingerprint(source)})
    assert stats["copied_files"] == 1
    assert stats["linked_files"] == 0
    (work / source.name).write_bytes(b"modified")
    assert source.read_bytes() == b"original"

"""从正式命令核对数据范围、续建、缺口交付与两种导出。"""

import csv
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_package_imports_without_task_environment_or_side_effects(tmp_path):
    # 同时防止模块导入时读取任务配置、创建产物或触发网络请求。
    environment = {key: value for key, value in os.environ.items()
                   if not key.startswith(("DATASET_", "STOCK_ROBOT_"))}
    script = """
import importlib
import pkgutil
import sys
import stock_datasets
def offline(event, args):
    if event in {'socket.connect', 'socket.getaddrinfo', 'socket.sendto'}:
        raise AssertionError('Package imports must not request external data')
sys.addaudithook(offline)
for module in pkgutil.walk_packages(stock_datasets.__path__, stock_datasets.__name__ + '.'):
    importlib.import_module(module.name)
"""
    result = subprocess.run([sys.executable, "-I", "-B", "-c", script], cwd=tmp_path,
                            env=environment, capture_output=True, text=True, timeout=30, check=False)
    assert result.returncode == 0, result.stdout + result.stderr
    assert list(tmp_path.iterdir()) == []


def write_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf8")


@pytest.fixture
def inputs(tmp_path):
    cache = tmp_path / "cache"
    days = []
    day = date(2022, 1, 1)
    while day <= date(2026, 12, 4):
        if day.weekday() < 5:
            days.append(day.isoformat())
        day += timedelta(days=1)
    write_json(cache / "trading-calendar.json", {
        "start": "2022-01-01", "end": "2026-12-04", "trading_days": days, "source": "synthetic test calendar",
    })
    write_json(cache / "baostock-listing.json", [
        {"code": "sz.000001", "code_name": "股票甲", "ipoDate": "2000-01-01", "outDate": "", "type": "1"},
        {"code": "sh.600000", "code_name": "股票乙", "ipoDate": "2024-01-03", "outDate": "", "type": "1"},
    ])
    fields = ["date", "open", "high", "low", "close", "volume", "tradestatus", "peTTM", "pbMRQ", "amount"]
    for symbol in ("sz.000001", "sh.600000", "sh.000300"):
        write_json(cache / "daily" / f"{symbol}.json", {
            "fields": fields,
            "rows": [[day, "10", "11", "9", "10", "1000", "1", "10", "1", "10000"] for day in days
                     if symbol != "sh.600000" or day >= "2024-01-03"],
        })
    history = {}
    for code in ("000001", "600000"):
        history[code] = [["2000-01-01", "2026-12-04", "640000", "机械设备"]]
        financial = []
        for year in range(2020, 2024):
            for month, notice in (("09-30", f"{year}-10-30"), ("12-31", f"{year + 1}-03-01")):
                financial.append({"REPORT_DATE": f"{year}-{month}", "NOTICE_DATE": notice, "UPDATE_DATE": notice,
                                  "CURRENCY": "CNY", "TOTALOPERATEREVE": 10_000_000_000,
                                  "PARENTNETPROFIT": 1_000_000_000, "KCFJCXSYJLR": 900_000_000,
                                  "TOTAL_ASSETS_PK": 50_000_000_000, "TOTAL_EQUITY_PK": 20_000_000_000,
                                  "NETCASH_OPERATE_PK": 1_300_000_000, "MGJYXJJE": 1.3,
                                  "EPSJB": 1, "ROEJQ": 12, "XSMLL": 30})
        write_json(cache / "eastmoney-financial-snapshots" / f"{code}.json", financial)
        write_json(cache / "dividends-by-issuer" / f"{code}.json", [])
    write_json(cache / "sw-industry-coverage.json", {"history": history})
    pool = tmp_path / "pool.csv"
    pool.write_text("code,start_date,end_date\n000001,2024-01-03,2024-01-04\n600000,2025-01-01,\n", encoding="utf8")
    return cache, pool


def cli(tmp_path, *arguments, answer="", timeout=90):
    return subprocess.run([sys.executable, str(ROOT / "dataset.py"), *arguments,
                           "--catalog", str(tmp_path / "catalog.json"), "--output", str(tmp_path / "output")],
                          cwd=ROOT, input=answer, capture_output=True, text=True, encoding="utf8", timeout=timeout, check=False)


def build_prices(tmp_path, inputs, *extra, answer=""):
    cache, pool = inputs
    return cli(tmp_path, "build", "--symbols", str(pool), "--start", "2024-01-02", "--end", "2024-01-05",
               "--type", "prices", "--offline", "--cache", str(cache), *extra, answer=answer)


def current_entry(tmp_path):
    return json.loads((tmp_path / "catalog.json").read_bytes())["datasets"][0]


def test_dated_pool_tracks_all_days_and_reuses_or_refreshes_versions(tmp_path, inputs):
    first = build_prices(tmp_path, inputs)
    assert first.returncode == 0, first.stdout + first.stderr
    entry = current_entry(tmp_path)
    database = tmp_path / entry["database"]
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("SELECT code, count(*) FROM price_observations GROUP BY code").fetchall() == [
            ("000001", 4), ("600000", 3)]
        assert db.execute("SELECT day,pool_member FROM price_observations WHERE code='000001' ORDER BY day").fetchall() == [
            ("2024-01-02", 0), ("2024-01-03", 1), ("2024-01-04", 0), ("2024-01-05", 0)]
        assert db.execute("SELECT sum(pool_member) FROM price_observations WHERE code='600000'").fetchone() == (0,)
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='training_samples'").fetchone()
    original = database.read_bytes()
    replay = cli(tmp_path, "reproduce", "--snapshot", str(database.parent), timeout=180)
    assert replay.returncode == 0, replay.stdout + replay.stderr
    assert "all database tables and views" in replay.stdout
    pool = inputs[1]
    lines = pool.read_text(encoding="utf8").splitlines()
    pool.write_text("\n".join([lines[0], *reversed(lines[1:])]) + "\n", encoding="utf8")
    reused = build_prices(tmp_path, inputs)
    assert reused.returncode == 0, reused.stdout + reused.stderr
    assert current_entry(tmp_path)["version"] == entry["version"]
    assert "Reusing the completed dataset" in reused.stdout
    refreshed = build_prices(tmp_path, inputs, "--refresh")
    assert refreshed.returncode == 0, refreshed.stdout + refreshed.stderr
    latest = current_entry(tmp_path)
    assert latest["version"] != entry["version"]
    assert latest["versions"][0]["version"] == entry["version"]
    assert database.read_bytes() == original


def test_gaps_require_yes_and_exports_keep_codes_nulls_and_acceptance(tmp_path, inputs):
    cache, _ = inputs
    quote = cache / "daily/sz.000001.json"
    payload = json.loads(quote.read_bytes())
    payload["rows"] = [row for row in payload["rows"] if row[0] != "2024-01-04"]
    write_json(quote, payload)
    rejected = build_prices(tmp_path, inputs, answer="invalid\nno\n")
    assert rejected.returncode == 2, rejected.stdout + rejected.stderr
    assert "Please enter yes or no" in rejected.stdout
    assert not (tmp_path / "catalog.json").exists()
    accepted = build_prices(tmp_path, inputs, answer="yes\n")
    assert accepted.returncode == 0, accepted.stdout + accepted.stderr
    entry = current_entry(tmp_path)
    assert entry["status"] == "ready_with_gaps"
    assert entry["gap_count"] > 0
    for kind in ("csv", "xlsx"):
        exported = cli(tmp_path, "export", "--dataset", entry["index"], "--format", kind)
        assert exported.returncode == 0, exported.stdout + exported.stderr
        folder = next(path for path in (tmp_path / "output").iterdir() if path.is_dir() and (path / "export-manifest.json").is_file()
                      and json.loads((path / "export-manifest.json").read_bytes())["format"] == kind)
        metadata = json.loads((folder / "export-manifest.json").read_bytes())
        assert metadata["version"] == entry["version"]
        assert metadata["accepted_gaps"]["gap_count"] == entry["gap_count"]
        part = folder / metadata["tables"][0]["parts"][0]["file"]
        if kind == "csv":
            with part.open(encoding="utf-8-sig", newline="") as stream:
                rows = list(csv.DictReader(stream))
            missing = next(row for row in rows if row["code"] == "000001" and row["day"] == "2024-01-04")
            assert missing["close"] == ""
        else:
            from openpyxl import load_workbook

            workbook = load_workbook(part, read_only=True)
            rows = list(workbook.active.iter_rows())
            assert rows[1][0].value == "000001"
            assert rows[1][0].data_type == "s"
            workbook.close()
    from stock_datasets.snapshots.verification import verify_snapshot

    database = tmp_path / entry["database"]
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("UPDATE price_observations SET close=999 WHERE code='000001'")
    with pytest.raises(ValueError, match="摘要|digest"):
        verify_snapshot(database.resolve())


def test_comprehensive_scores_and_labels_cover_before_and_after_membership(tmp_path, inputs):
    cache, pool = inputs
    result = cli(tmp_path, "build", "--symbols", str(pool), "--start", "2024-01-02", "--end", "2024-01-05",
                 "--offline", "--cache", str(cache), answer="yes\n", timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    entry = current_entry(tmp_path)
    with closing(sqlite3.connect(tmp_path / entry["database"])) as db:
        assert db.execute("SELECT count(*) FROM daily_samples").fetchone() == (7,)
        assert db.execute("SELECT count(*) FROM daily_samples WHERE code='000001' AND can_open_position=0").fetchone() == (3,)
        assert db.execute("SELECT count(*) FROM verified_daily_scores WHERE code='000001'").fetchone() == (4,)
        assert db.execute("SELECT count(*) FROM training_samples WHERE code='000001'").fetchone() == (20,)
        assert db.execute("SELECT DISTINCT stock_return FROM training_samples WHERE code='000001'").fetchall() == [(0.0,)]
        assert "split" not in {row[1] for row in db.execute("PRAGMA table_info(daily_samples)")}
    exported = cli(tmp_path, "export", "--dataset", entry["index"], "--format", "csv")
    assert exported.returncode == 0, exported.stdout + exported.stderr
    replay = cli(tmp_path, "reproduce", "--snapshot", str((tmp_path / entry["database"]).parent), timeout=180)
    assert replay.returncode == 0, replay.stdout + replay.stderr
    assert "Reproduction verified" in replay.stdout
    snapshot = (tmp_path / entry["database"]).parent
    base_output = tmp_path / "legacy-base"
    base = subprocess.run([sys.executable, str(ROOT / "dataset.py"), "base", "--config",
                           str(snapshot / "build-config.json"), "--cache", str(snapshot),
                           "--output", str(base_output)], cwd=ROOT, capture_output=True,
                          text=True, encoding="utf8", timeout=90, check=False)
    assert base.returncode == 0, base.stdout + base.stderr
    base_snapshot = next(path for path in base_output.iterdir() if path.is_dir())
    score_output = tmp_path / "legacy-scores"
    scored = subprocess.run([sys.executable, str(ROOT / "dataset.py"), "score", "--base", str(base_snapshot),
                             "--model-src", str(snapshot / "model-source"), "--output", str(score_output),
                             "--cpu-workers", "2", "--score-workers", "2"], cwd=ROOT,
                            capture_output=True, text=True, encoding="utf8", timeout=90, check=False)
    assert scored.returncode == 0, scored.stdout + scored.stderr
    score_snapshot = next(path for path in score_output.iterdir() if path.is_dir())
    manifest = json.loads((score_snapshot / "manifest.json").read_bytes())
    assert manifest["concurrency"]["workers"] == 2
    assert all(Path(batch["source"]).is_relative_to(score_snapshot / "builder-source/src")
               for batch in manifest["concurrency"]["batches"])


@pytest.mark.parametrize(("index", "size"), [("000300", 300), ("H30269", 50)])
def test_two_index_sizes_share_the_same_build_entry(tmp_path, inputs, index, size):
    cache, _ = inputs
    codes = [f"{number:06d}" for number in range(1, size + 1)]
    write_json(cache / "baostock-listing.json", [
        {"code": f"sz.{code}", "code_name": code, "ipoDate": "2000-01-01", "outDate": "", "type": "1"}
        for code in codes])
    days = ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"]
    fields = ["date", "open", "high", "low", "close", "volume", "tradestatus", "peTTM", "pbMRQ", "amount"]
    for code in codes:
        write_json(cache / "daily" / f"sz.{code}.json", {
            "fields": fields, "rows": [[day, "10", "11", "9", "10", "1000", "1", "10", "1", "10000"] for day in days]})
    membership = cache / "membership.csv"
    membership.write_text("code,start_date,end_date\n" + "".join(f"{code},2024-01-02,2024-01-06\n" for code in codes))
    proof = cache / "constituent-proof.json"
    write_json(proof, {"members": codes, "day": days[0]})
    write_json(cache / "index-membership-manifest.json", {
        "index": f"{index}.XSHG", "coverage": [days[0], days[-1]], "expected_size": size,
        "membership_sha256": sha256(membership.read_bytes()).hexdigest(),
        "checks": [{"day": days[0], "members": codes, "source": "synthetic independently specified constituents"}],
        "sources": [{"provider": "frozen test input", "file": proof.name,
                     "sha256": sha256(proof.read_bytes()).hexdigest()}], "trading_days": days,
    })
    result = cli(tmp_path, "build", "--index", index, "--start", days[0], "--end", days[-1],
                 "--type", "prices", "--offline", "--cache", str(cache))
    assert result.returncode == 0, result.stdout + result.stderr
    entry = current_entry(tmp_path)
    assert entry["request"]["index"] == f"{index}.XSHG"
    snapshot = (tmp_path / entry["database"]).parent
    archived = list((snapshot / "selection-sources").iterdir())
    assert len(archived) == 1 and archived[0].read_bytes() == proof.read_bytes()
    with closing(sqlite3.connect(tmp_path / entry["database"])) as db:
        assert db.execute("SELECT count(*) FROM securities").fetchone() == (size,)
        assert db.execute("SELECT count(*) FROM price_observations").fetchone() == (size * 4,)


def test_current_membership_is_frozen_until_explicit_refresh(tmp_path, inputs):
    cache, _ = inputs
    snapshot = {"index": "399006.XSHE", "day": "2026-11-30", "members": ["000001"],
                "sources": [{"provider": "synthetic current snapshot"}], "fetched_at": "2026-12-01T10:00:00+08:00"}
    write_json(cache / "current-constituents.json", snapshot)
    arguments = ("build", "--index", "399006", "--current", "--start", "2024-01-02", "--end", "2024-01-05",
                 "--type", "prices", "--offline", "--cache", str(cache))
    first = cli(tmp_path, *arguments)
    assert first.returncode == 0, first.stdout + first.stderr
    original = current_entry(tmp_path)
    snapshot["members"].append("600000")
    write_json(cache / "current-constituents.json", snapshot)
    reused = cli(tmp_path, *arguments)
    assert reused.returncode == 0, reused.stdout + reused.stderr
    assert current_entry(tmp_path)["version"] == original["version"]
    refreshed = cli(tmp_path, *arguments, "--refresh")
    assert refreshed.returncode == 0, refreshed.stdout + refreshed.stderr
    entry = current_entry(tmp_path)
    with closing(sqlite3.connect(tmp_path / entry["database"])) as db:
        assert db.execute("SELECT count(*) FROM securities").fetchone() == (2,)
    assert entry["version"] != original["version"]


def test_interrupted_build_resumes_committed_sources(tmp_path, inputs, monkeypatch):
    import dataset
    from stock_datasets.workflows import collect as collection_steps
    from stock_datasets.workflows import execution as managed_build

    cache, pool = inputs
    arguments = ["dataset.py", "build", "--symbols", str(pool), "--start", "2024-01-02", "--end", "2024-01-05",
                 "--type", "prices", "--offline", "--cache", str(cache), "--output", str(tmp_path / "output"),
                 "--catalog", str(tmp_path / "catalog.json")]
    monkeypatch.setattr(sys, "argv", arguments)
    original = managed_build.build_prices

    def interrupted(*args):
        original(*args)
        raise KeyboardInterrupt

    monkeypatch.setattr(managed_build, "build_prices", interrupted)
    assert dataset.main() == 130
    monkeypatch.setattr(managed_build, "build_prices", original)

    def repeated_reference(*args, **kwargs):
        raise AssertionError("A completed source must be reused on resume.")

    monkeypatch.setattr(collection_steps, "collect_reference", repeated_reference)
    assert dataset.main() == 0
    entry = current_entry(tmp_path)
    assert entry["status"] == "ready"


@pytest.mark.parametrize("kind", ["csv", "xlsx"])
def test_export_parts_are_complete_and_text_is_not_evaluated(tmp_path, monkeypatch, kind):
    from stock_datasets.exports import writers as dataset_export

    monkeypatch.setattr(dataset_export, "ROWS_PER_FILE", 2)
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE records (code TEXT, payload TEXT)")
        db.executemany("INSERT INTO records VALUES (?,?)", [("000001", "=1+1"), ("000002", "value"), ("000003", None)])
        result = dataset_export.export_table(db, "SELECT * FROM records ORDER BY code", "records", kind, tmp_path)
    assert [part["rows"] for part in result["parts"]] == [2, 1]
    assert result["rows"] == 3
    if kind == "xlsx":
        from openpyxl import load_workbook

        workbook = load_workbook(tmp_path / result["parts"][0]["file"], read_only=True)
        rows = list(workbook.active.iter_rows())
        assert rows[1][1].value == "=1+1"
        assert rows[1][1].data_type == "s"
        workbook.close()


def test_incomplete_dataset_reads_newly_supplied_cache_data(tmp_path, inputs):
    cache, _ = inputs
    path = cache / "daily/sz.000001.json"
    complete = json.loads(path.read_bytes())
    partial = {**complete, "rows": [row for row in complete["rows"] if row[0] != "2024-01-04"]}
    write_json(path, partial)
    first = build_prices(tmp_path, inputs, answer="no\n")
    assert first.returncode == 2, first.stdout + first.stderr
    write_json(path, complete)
    resumed = build_prices(tmp_path, inputs)
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr
    assert "Accept these gaps" not in resumed.stdout
    assert current_entry(tmp_path)["gap_count"] == 0


def test_newly_verified_security_is_collected_in_the_same_resume(tmp_path, inputs, monkeypatch):
    import dataset
    from stock_datasets import cli as cli_entry
    from stock_datasets.workflows import collect as collection_steps

    cache, pool = inputs
    listing = cache / "baostock-listing.json"
    complete_listing = json.loads(listing.read_bytes())
    write_json(listing, complete_listing[:1])
    missing = cache / "daily/sh.600000.json"
    quote = json.loads(missing.read_bytes())
    missing.unlink()
    reference, calendar = collection_steps.collect_reference, collection_steps.collect_calendar
    monkeypatch.setattr(collection_steps, "collect_reference", lambda directory, cache, **kwargs:
                        reference(directory, cache, offline=True))
    monkeypatch.setattr(collection_steps, "collect_calendar", lambda directory, cache, first, last, **kwargs:
                        calendar(directory, cache, first, last, offline=True))

    def collect(pipeline, script, env, *args, **kwargs):
        assert script == "sources.prices"
        if "sh.600000" in env["DATASET_CODES"]:
            write_json(Path(env["DATASET_WORK"]) / "daily/sh.600000.json", quote)
        return 0

    monkeypatch.setattr(collection_steps, "run_script", collect)
    monkeypatch.setattr(cli_entry, "ask_acceptance", lambda report, work: not report["gap_count"])
    monkeypatch.setattr(sys, "argv", ["dataset.py", "build", "--symbols", str(pool), "--start", "2024-01-02",
                                     "--end", "2024-01-05", "--type", "prices", "--cache", str(cache),
                                     "--output", str(tmp_path / "output"), "--catalog", str(tmp_path / "catalog.json")])
    assert dataset.main() == 2
    write_json(listing, complete_listing)
    assert dataset.main() == 0
    entry = current_entry(tmp_path)
    assert entry["gap_count"] == 0
    with closing(sqlite3.connect(tmp_path / entry["database"])) as db:
        assert db.execute("SELECT count(*) FROM price_observations WHERE code='600000'").fetchone() == (3,)


def test_interrupting_gap_confirmation_can_resume_again(tmp_path, inputs, monkeypatch):
    import dataset
    from stock_datasets import cli as cli_entry

    cache, pool = inputs
    payload = json.loads((cache / "daily/sz.000001.json").read_bytes())
    payload["rows"] = [row for row in payload["rows"] if row[0] != "2024-01-04"]
    write_json(cache / "daily/sz.000001.json", payload)
    first = build_prices(tmp_path, inputs, answer="no\n")
    assert first.returncode == 2, first.stdout + first.stderr
    monkeypatch.setattr(sys, "argv", ["dataset.py", "build", "--symbols", str(pool), "--start", "2024-01-02",
                                     "--end", "2024-01-05", "--type", "prices", "--offline", "--cache", str(cache),
                                     "--output", str(tmp_path / "output"), "--catalog", str(tmp_path / "catalog.json")])

    def interrupted(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(cli_entry, "ask_acceptance", interrupted)
    assert dataset.main() == 130
    monkeypatch.setattr(cli_entry, "ask_acceptance", lambda *args: True)
    assert dataset.main() == 0
    assert current_entry(tmp_path)["status"] == "ready_with_gaps"


@pytest.mark.parametrize("phase", ["facts", "score_merge"])
def test_partial_derived_tables_are_rebuilt_on_resume(tmp_path, inputs, monkeypatch, phase):
    import dataset
    from stock_datasets import cli as cli_entry
    from stock_datasets.workflows import execution as managed_build

    cache, pool = inputs
    arguments = ["dataset.py", "build", "--symbols", str(pool), "--start", "2024-01-02", "--end", "2024-01-05",
                 "--offline", "--cache", str(cache), "--output", str(tmp_path / "output"),
                 "--catalog", str(tmp_path / "catalog.json"), "--cpu-workers", "2", "--score-workers", "2"]
    monkeypatch.setattr(sys, "argv", arguments)
    monkeypatch.setattr(cli_entry, "ask_acceptance", lambda *args: True)
    original = managed_build.run_script
    failed = False

    def partial_write(pipeline, script, env, *args, **kwargs):
        nonlocal failed
        expected = "compute.facts" if phase == "facts" else "compute.scores"
        if script == expected and not failed:
            failed = True
            with closing(sqlite3.connect(Path(env["DATASET_WORK"]) / "training.sqlite")) as db, db:
                name = "financial_reports" if phase == "facts" else "verified_daily_scores"
                db.execute(f"CREATE TABLE {name} (unfinished TEXT)")
            raise KeyboardInterrupt
        return original(pipeline, script, env, *args, **kwargs)

    monkeypatch.setattr(managed_build, "run_script", partial_write)
    assert dataset.main() == 130
    monkeypatch.setattr(managed_build, "run_script", original)
    assert dataset.main() == 0
    entry = current_entry(tmp_path)
    with closing(sqlite3.connect(tmp_path / entry["database"])) as db:
        assert db.execute("SELECT count(*) FROM training_samples WHERE code='000001'").fetchone() == (20,)

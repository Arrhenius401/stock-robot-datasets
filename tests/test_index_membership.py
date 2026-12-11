import socket
import sqlite3
import unittest
from hashlib import sha256

from stock_datasets.sources.indices.sina import parse_history
from stock_datasets.sources.indices.snapshots import collect_snapshots
from stock_datasets.sources.quote_retry import (
    EofAwareSocket,
    RetryableQuoteError,
    query_with_retry,
)
from stock_datasets.universe.membership import (
    audit_membership,
    calendar_days,
    read_membership,
    validate_days,
)


def test_snapshot_uses_requested_index_and_verified_inputs(tmp_path):
    import json

    raw = b"code,start_date,end_date\n000001,2025-01-02,\n"
    (tmp_path / "membership.csv").write_bytes(raw)
    (tmp_path / "index-membership-manifest.json").write_text(json.dumps({
        "index": "399006.XSHE", "coverage": ["2025-01-02", "2025-01-03"], "expected_size": 1,
        "membership_sha256": sha256(raw).hexdigest(), "sources": ["核验名单"],
        "checks": [{"day": "2025-01-02", "members": ["000001"], "source": "公告"}],
    }), encoding="utf-8")
    output = collect_snapshots(
        {"index_membership": "399006.XSHE"}, tmp_path, ["2025-01-02"],
        {"code": "399006", "exchange": "XSHE"}, offline=True,
    )
    assert output.name == "399006.XSHE"
    assert json.loads((output / "2025-01-02.json").read_bytes()) == {
        "index": "399006.XSHE", "day": "2025-01-02", "members": ["000001"], "sources": ["核验名单"],
    }


class MembershipTests(unittest.TestCase):
    def test_audit_detects_wrong_members_even_when_count_matches(self):
        raw = b"code,start_date,end_date\n000001,2025-01-02,\n"
        evidence = {
            "coverage": ["2025-01-02", "2025-01-03"], "expected_size": 1,
            "membership_sha256": sha256(raw).hexdigest(),
            "checks": [{"day": "2025-01-02", "members": ["000001"], "source": "公告"}],
        }
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE daily_samples(code,day,can_open_position)")
            db.executemany("INSERT INTO daily_samples VALUES(?,?,1)", [
                ("000001", "2025-01-02"), ("000002", "2025-01-03"),
            ])
            with self.assertRaisesRegex(ValueError, "2025-01-03"):
                audit_membership(db, raw, evidence, ["2025-01-02", "2025-01-03"])

    def test_uncovered_day_is_rejected_and_exception_is_date_specific(self):
        rows = read_membership(b"code,start_date,end_date\n000001,2025-01-02,\n")
        evidence = {"coverage": ["2025-01-02", "2025-01-03"], "expected_size": 2,
                    "exceptions": {"2025-01-02": {"size": 1, "source": "公告"}}}
        self.assertEqual(validate_days(rows, evidence, ["2025-01-02"]), {"2025-01-02": {"000001"}})
        with self.assertRaisesRegex(ValueError, "2025-01-03"):
            validate_days(rows, evidence, ["2025-01-03"])

    def test_sina_uses_requested_index_and_preserves_end_boundary(self):
        page = """<table id="Table2"><tr><td>所属指数</td></tr>
        <tr><td>指数甲</td><td><div>399006</div></td><td>2020-01-02</td><td>2023-01-03</td></tr>
        <tr><td>指数乙</td><td>H30269</td><td>2024-01-02</td><td></td></tr></table>"""
        self.assertEqual(parse_history(page.encode("gb18030"), "399006"), [("2020-01-02", "2023-01-03")])
        with self.assertRaises(ValueError):
            parse_history(b"<html>invalid response</html>", "399006")

    def test_reconnect_retries_transport_errors_and_surfaces_exhaustion(self):
        waits = []
        reached_new_connection = False

        def reconnect():
            nonlocal reached_new_connection
            reached_new_connection = True

        def query():
            if not reached_new_connection:
                raise RetryableQuoteError("会话断开")
            return ["报价"]

        self.assertEqual(query_with_retry(query, reconnect, pause=waits.append), ["报价"])
        self.assertEqual(waits, [1])

        def unavailable():
            raise TimeoutError("行情请求超时")

        waits.clear()
        with self.assertRaises(TimeoutError):
            query_with_retry(unavailable, reconnect, pause=waits.append)
        self.assertEqual(waits, [1, 2])

    def test_closed_connection_is_a_retryable_socket_failure(self):
        reader, writer = socket.socketpair()
        with EofAwareSocket(reader.family, reader.type, reader.proto, fileno=reader.detach()) as connection:
            writer.close()
            connection.settimeout(1)
            with self.assertRaises(ConnectionResetError):
                connection.recv(1024)

    def test_calendar_truncation_is_rejected(self):
        raw = b'{"rows":[["2025-01-02"],["2025-01-03"]]}'
        self.assertEqual(calendar_days(raw, "2025-01-02", "2025-01-03"), ["2025-01-02", "2025-01-03"])
        with self.assertRaisesRegex(ValueError, "2025-01-06"):
            calendar_days(raw, "2025-01-02", "2025-01-06")

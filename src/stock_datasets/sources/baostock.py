import json
import socket
from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
from types import SimpleNamespace

from stock_datasets.runtime.files import atomic_json
from stock_datasets.sources.quote_retry import (
    EofAwareSocket,
    RetryableQuoteError,
    query_with_retry,
)


@contextmanager
def baostock_session():
    import baostock as bs
    from baostock.common import context
    from baostock.util import socketutil

    previous = socket.getdefaulttimeout()
    transport = socketutil.socket
    socketutil.socket = SimpleNamespace(
        socket=EofAwareSocket, AF_INET=socket.AF_INET, SOCK_STREAM=socket.SOCK_STREAM
    )
    socket.setdefaulttimeout(18)
    try:
        result = bs.login()
        if result.error_code != "0":
            raise RuntimeError(f"BaoStock login failed ({result.error_code}).")
        try:
            yield bs
        finally:
            bs.logout()
    finally:
        connection = getattr(context, "default_socket", None)
        if connection is not None:
            connection.close()
            context.default_socket = None
        socketutil.socket = transport
        socket.setdefaulttimeout(previous)


def sdk_rows(result):
    from baostock.common import contants

    if result is None:
        raise RetryableQuoteError("BaoStock did not return a response.")
    rows = []
    while result.error_code == "0" and result.next():
        rows.append(dict(zip(result.fields, result.get_row_data())))
    if result.error_code != "0":
        retryable = {
            contants.BSERR_NO_LOGIN,
            contants.BSERR_SENDSOCK_FAIL,
            contants.BSERR_SENDSOCK_TIMEOUT,
            contants.BSERR_RECVSOCK_FAIL,
            contants.BSERR_RECVSOCK_TIMEOUT,
        }
        if result.error_code in retryable:
            raise RetryableQuoteError(
                f"BaoStock transport failed ({result.error_code})."
            )
        raise RuntimeError(
            f"BaoStock request failed ({result.error_code}): {result.error_msg}"
        )
    return rows


def sdk_query(bs, method, **parameters):
    from baostock.common import context

    def reconnect():
        connection = getattr(context, "default_socket", None)
        if connection is not None:
            connection.close()
            context.default_socket = None
        result = bs.login()
        if result.error_code != "0":
            raise RetryableQuoteError(
                f"BaoStock reconnect failed ({result.error_code})."
            )

    return query_with_retry(
        lambda: sdk_rows(getattr(bs, method)(**parameters)), reconnect
    )


def collect_reference(directory, cache, *, offline=False):
    path = directory / "baostock-listing.json"
    if offline:
        source = cache / path.name
        if not source.is_file():
            raise ValueError(
                "Offline security metadata is missing: baostock-listing.json."
            )
        payload = json.loads(source.read_bytes())
    else:
        with baostock_session() as bs:
            payload = sdk_query(bs, "query_stock_basic")
    if not payload or any(
        not {"code", "type", "ipoDate", "outDate"} <= row.keys() for row in payload
    ):
        raise ValueError("Security metadata is empty or has an invalid schema.")
    atomic_json(path, payload)
    return {
        "provider": "BaoStock",
        "query": "query_stock_basic",
        "offline": offline,
        "sha256": sha256(path.read_bytes()).hexdigest(),
        "fetched_at": datetime.now().astimezone().isoformat(),
    }


def collect_calendar(directory, cache, first, last, *, offline=False):
    from stock_datasets.universe.calendar import calendar_document, independent_calendar

    path = directory / "trading-calendar.json"
    if offline:
        source = cache / path.name
        if not source.is_file():
            raise ValueError(
                "Offline trading calendar is missing: trading-calendar.json."
            )
        independent_calendar(source, first, last)
        original = json.loads(source.read_bytes())
        document = {
            **original,
            "start": first.isoformat(),
            "end": last.isoformat(),
            "trading_days": [
                day
                for day in original["trading_days"]
                if first.isoformat() <= day <= last.isoformat()
            ],
        }
    else:
        with baostock_session() as bs:
            rows = sdk_query(
                bs,
                "query_trade_dates",
                start_date=first.isoformat(),
                end_date=last.isoformat(),
            )
        document = calendar_document(
            [(row["calendar_date"], row["is_trading_day"]) for row in rows],
            first,
            last,
            "BaoStock query_trade_dates",
        )
    atomic_json(path, document)
    return document

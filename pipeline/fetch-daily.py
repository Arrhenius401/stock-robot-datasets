"""补齐 BaoStock 不复权日线，单会话顺序查询。"""
import json
import socket
import sys
from datetime import date
from types import SimpleNamespace

import baostock as bs
from baostock.common import contants, context
from baostock.util import socketutil
from collection_cache import (
    DAY,
    SourceRequests,
    atomic_json,
    collection_lock,
    known_ranges,
    market_day,
    missing_ranges,
    publish,
)
from label_maturity import TRADING_CALENDAR, calendar_document, independent_calendar
from quote_retry import EofAwareSocket, RetryableQuoteError, query_with_retry
from settings import BENCHMARK, CODES, REFRESH, ROOT, SETTINGS

socket.setdefaulttimeout(18)
FIELDS = "date,open,high,low,close,volume,tradestatus,peTTM,pbMRQ"
RETRYABLE_CODES = {
    contants.BSERR_NO_LOGIN, contants.BSERR_SENDSOCK_FAIL, contants.BSERR_SENDSOCK_TIMEOUT,
    contants.BSERR_RECVSOCK_FAIL, contants.BSERR_RECVSOCK_TIMEOUT,
}


def check_result(result):
    if result is None:
        raise RetryableQuoteError("BaoStock 未返回响应")
    if result.error_code in RETRYABLE_CODES:
        raise RetryableQuoteError(result.error_msg)
    if result.error_code != "0":
        raise RuntimeError(result.error_msg)


def reconnect():
    disconnect()
    check_result(bs.login())


def disconnect():
    connection = getattr(context, "default_socket", None)
    if connection is not None:
        connection.close()
        context.default_socket = None


def query_chunks(gaps):
    # SDK 在读取下一页时可能将断线误报为正常结束。每个自然日最多一根日线。
    for start, end in gaps:
        while start <= end:
            stop = min(end, start + 1998 * DAY)
            yield start, stop
            start = stop + DAY


def query(code, fields, start, end, requests):
    with requests.request():
        result = bs.query_history_k_data_plus(code, fields, start_date=start.isoformat(),
                                              end_date=end.isoformat(), frequency="d", adjustflag="3")
        if result is None:
            raise RetryableQuoteError("BaoStock 未返回行情响应")
        check_result(result)
        rows = []
        while result.error_code == "0" and result.next():
            rows.append(result.get_row_data())
        check_result(result)
        if any(len(row) != len(fields.split(",")) or not start.isoformat() <= row[0] <= end.isoformat()
               for row in rows):
            raise ValueError(f"行情响应字段或日期错误 {code}")
        return rows


def collect_calendar(first, last):
    path = ROOT / TRADING_CALENDAR
    if path.is_file() and not REFRESH:
        try:
            independent_calendar(path, first, last)
        except ValueError as error:
            print(f"重新采集交易日历：{error}", flush=True)
        else:
            return

    def read_chunk(start, end):
        result = bs.query_trade_dates(start.isoformat(), end.isoformat())
        check_result(result)
        rows = []
        while result.error_code == "0" and result.next():
            rows.append(result.get_row_data())
        check_result(result)
        return rows

    rows = []
    try:
        for start, end in query_chunks([(first, last)]):
            def fetch(start=start, end=end):
                if getattr(context, "default_socket", None) is None:
                    check_result(bs.login())
                return read_chunk(start, end)

            rows.extend(query_with_retry(fetch, reconnect))
        document = calendar_document(rows, first, last, "BaoStock query_trade_dates")
        atomic_json(path, document)
    finally:
        if getattr(context, "default_socket", None) is not None:
            bs.logout()


def main(start, step):
    out = ROOT / "daily"
    out.mkdir(exist_ok=True)
    listing_path = ROOT / "baostock-listing.json"
    listing = {row["code"]: row for row in json.loads(listing_path.read_bytes())} if listing_path.exists() else {}
    first = date.fromisoformat(SETTINGS["quote_start"])
    today = market_day()
    last = min(today, date.fromisoformat(SETTINGS["quote_end"]))
    if start == 0:
        collect_calendar(first, date.fromisoformat(SETTINGS["quote_end"]))
    requests = SourceRequests(0)
    logged_in = False
    failures = []
    try:
        benchmark = [BENCHMARK] if start == 0 and SETTINGS.get("dataset_type") != "prices" else []
        symbols = list(dict.fromkeys(benchmark + list(CODES[start::step])))
        for completed, code in enumerate(symbols, 1):
            path = out / f"{code}.json"
            fields = FIELDS.split(",")[:6] if code == BENCHMARK else FIELDS.split(",")
            if SETTINGS.get("include_amount") and code != BENCHMARK:
                fields.append("amount")
            data = path.read_bytes() if path.exists() else None
            payload = json.loads(data) if data else dict(fields=fields, rows=[])
            upgrading = payload["fields"] != fields and set(payload["fields"]) < set(fields)
            if upgrading:
                original_fields = payload["fields"]
                payload = {"fields": fields, "rows": [
                    [dict(zip(original_fields, row)).get(field, "") for field in fields] for row in payload["rows"]
                ]}
            elif payload["fields"] != fields:
                raise ValueError(f"行情缓存字段不符 {code}")
            rows = {row[0]: row for row in payload["rows"]}
            covered = [] if upgrading else known_ranges(path, data)
            security = listing.get(code, {})
            left = max(first, date.fromisoformat(security.get("ipoDate") or first.isoformat()))
            right = min(last, date.fromisoformat(security.get("outDate") or last.isoformat()))
            if left > right:
                if data is None:
                    publish(path, payload, [])
                if SETTINGS.get("managed_request"):
                    print(f"DATASET_PROGRESS {completed} {len(symbols)} {len(failures)}", flush=True)
                continue
            gaps = missing_ranges(left, right, [] if REFRESH else covered)
            if not gaps:
                if SETTINGS.get("managed_request"):
                    print(f"DATASET_PROGRESS {completed} {len(symbols)} {len(failures)}", flush=True)
                continue
            for a, b in query_chunks(gaps):
                def fetch_chunk():
                    nonlocal logged_in
                    if not logged_in:
                        check_result(bs.login())
                        logged_in = True
                    return query(code, ",".join(fields), a, b, requests)

                def reopen():
                    nonlocal logged_in
                    logged_in = False
                    reconnect()
                    logged_in = True

                try:
                    added = query_with_retry(fetch_chunk, reopen)
                    if REFRESH:
                        rows = {day: row for day,row in rows.items() if not a.isoformat() <= day <= b.isoformat()}
                    for row in added:
                        rows[row[0]] = row
                    # 当天数据仍可能更新，下一次构建重新查当天。
                    if a < today:
                        covered.append((a, min(b, today - DAY)))
                    publish(path, dict(fields=fields, rows=[rows[k] for k in sorted(rows)]), covered)
                except (RuntimeError, OSError, ValueError) as error:
                    if isinstance(error, (OSError, RetryableQuoteError)):
                        disconnect()
                        logged_in = False
                    failures.append(dict(code=code, start=a.isoformat(), end=b.isoformat()))
                    print(code, a, b, str(error), flush=True)
                    break
            if SETTINGS.get("managed_request"):
                print(f"DATASET_PROGRESS {completed} {len(symbols)} {len(failures)}", flush=True)
    finally:
        if logged_in:
            bs.logout()
    print(json.dumps(dict(source="BaoStock", failed_symbols=sorted({item["code"] for item in failures}),
                          failed_ranges=failures, **requests.summary())))
    return int(bool(failures))


if __name__ == "__main__":
    # SDK 只通过本模块引用创建连接，此处不修改进程中其他库的 socket。
    socketutil.socket = SimpleNamespace(socket=EofAwareSocket, AF_INET=socket.AF_INET, SOCK_STREAM=socket.SOCK_STREAM)
    with collection_lock(ROOT, "baostock"):
        if sys.argv[1:] == ["--calendar-only"]:
            collect_calendar(date.fromisoformat(SETTINGS["quote_start"]), date.fromisoformat(SETTINGS["quote_end"]))
        else:
            raise SystemExit(main(*map(int, sys.argv[1:])))

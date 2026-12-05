"""补齐 BaoStock 不复权日线，单会话顺序查询。"""
import json
import socket
import sys
from datetime import date

import baostock as bs

from collection_cache import DAY, SourceRequests, collection_lock, known_ranges, market_day, missing_ranges, publish
from settings import BENCHMARK, CODES, REFRESH, ROOT, SETTINGS

socket.setdefaulttimeout(40)
FIELDS = "date,open,high,low,close,volume,tradestatus,peTTM,pbMRQ"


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
            raise RuntimeError("BaoStock 未返回行情响应")
        rows = []
        while result.error_code == "0" and result.next():
            rows.append(result.get_row_data())
        if result.error_code != "0":
            raise RuntimeError(result.error_msg)
        if any(len(row) != len(fields.split(",")) or not start.isoformat() <= row[0] <= end.isoformat()
               for row in rows):
            raise ValueError(f"行情响应字段或日期错误 {code}")
        return rows


def main(start, step):
    out = ROOT / "daily"
    out.mkdir(exist_ok=True)
    listing_path = ROOT / "baostock-listing.json"
    listing = {row["code"]: row for row in json.loads(listing_path.read_bytes())} if listing_path.exists() else {}
    first = date.fromisoformat(SETTINGS["quote_start"])
    today = market_day()
    last = min(today, date.fromisoformat(SETTINGS["quote_end"]))
    requests = SourceRequests(0)
    logged_in = False
    failures = []
    try:
        for code in dict.fromkeys(([BENCHMARK] if start == 0 else []) + list(CODES[start::step])):
            path = out / f"{code}.json"
            fields = FIELDS.split(",")[:6] if code == BENCHMARK else FIELDS.split(",")
            data = path.read_bytes() if path.exists() else None
            payload = json.loads(data) if data else dict(fields=fields, rows=[])
            if payload["fields"] != fields:
                raise ValueError(f"行情缓存字段不符 {code}")
            rows = {row[0]: row for row in payload["rows"]}
            covered = known_ranges(path, data)
            security = listing.get(code, {})
            left = max(first, date.fromisoformat(security.get("ipoDate") or first.isoformat()))
            right = min(last, date.fromisoformat(security.get("outDate") or last.isoformat()))
            if left > right:
                if data is None:
                    publish(path, payload, [])
                continue
            gaps = missing_ranges(left, right, [] if REFRESH else covered)
            if not gaps:
                continue
            if not logged_in:
                if bs.login().error_code != "0":
                    raise RuntimeError("BaoStock 登录失败")
                logged_in = True
            try:
                for a,b in query_chunks(gaps):
                    try:
                        added = query(code, ",".join(fields), a, b, requests)
                    except RuntimeError as error:
                        if "未登录" not in str(error) or bs.login().error_code != "0":
                            raise
                        added = query(code, ",".join(fields), a, b, requests)
                    if REFRESH:
                        rows = {day: row for day,row in rows.items() if not a.isoformat() <= day <= b.isoformat()}
                    for row in added:
                        rows[row[0]] = row
                    # 当天数据仍可能更新，下一次构建重新查当天。
                    if a < today:
                        covered.append((a, min(b, today - DAY)))
                publish(path, dict(fields=fields, rows=[rows[k] for k in sorted(rows)]), covered)
            except (RuntimeError, OSError, ValueError) as error:
                failures.append(code)
                print(code, str(error), flush=True)
    finally:
        if logged_in:
            bs.logout()
    print(json.dumps(dict(source="BaoStock", failed_symbols=failures, **requests.summary())))
    return int(bool(failures))


if __name__ == "__main__":
    with collection_lock(ROOT, "baostock"):
        raise SystemExit(main(*map(int, sys.argv[1:])))

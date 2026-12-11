"""按证券查询公开的新浪历史指数成分，缓存解析后的区间。"""

import json
import re
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime
from hashlib import sha256
from time import sleep

import requests
from bs4 import BeautifulSoup

from stock_datasets.universe.membership import iso_day, stock_code

SOURCE = "https://vip.stock.finance.sina.com.cn/corp/go.php/vCI_CorpXiangGuan/stockid/{}.phtml"
TABLE = re.compile(
    r'<table\b[^>]*\bid=["\']?Table2\b[^>]*>.*?</table>', re.IGNORECASE | re.DOTALL
)
PARSER_VERSION = 1


def parse_history(raw, index):
    body = raw.decode("gb18030", errors="replace")
    tables = [table for table in TABLE.findall(body) if "所属指数" in table]
    if not tables:
        raise ValueError("新浪公司资料页缺少可识别的指数成分表")
    intervals = set()
    for table in tables:
        for row in re.findall(r"<tr\b[^>]*>.*?</tr>", table, re.IGNORECASE | re.DOTALL):
            if index not in row:
                continue
            cells = [
                cell.get_text(" ", strip=True)
                for cell in BeautifulSoup(row, "html.parser").select("td")
            ]
            if len(cells) < 2 or cells[1] != index:
                continue
            if len(cells) != 4:
                raise ValueError(f"{index} 的新浪成分记录列数异常")
            start, end = iso_day(cells[2]), cells[3]
            if end and iso_day(end) <= start:
                raise ValueError(f"{index} 的调出日期不晚于调入日期 {start}")
            intervals.add((start, end))
    return sorted(intervals)


def fetch_security(code, index):
    url = SOURCE.format(code)
    for attempt in range(3):
        try:
            response = requests.get(url, timeout=(6, 15))
            response.raise_for_status()
            rows = parse_history(response.content, index)
            return (
                code,
                url,
                datetime.now(UTC).isoformat(),
                sha256(response.content).hexdigest(),
                json.dumps(rows, ensure_ascii=False),
            ), None
        except (ValueError, requests.RequestException) as error:
            if attempt == 2:
                return None, f"{code}: {error}"
            sleep(attempt + 1)
    raise AssertionError("新浪请求重试次数异常")


def sina_history(index, symbols, cache, offline):
    codes = sorted(
        {
            stock_code(line.strip())
            for line in symbols.read_text(encoding="utf-8-sig").splitlines()
            if line.strip()
        }
    )
    if not codes:
        raise ValueError("新浪补录需要非空候选证券清单")
    if offline and not cache.is_file():
        raise ValueError("缺少新浪成分离线缓存")
    cache.parent.mkdir(parents=True, exist_ok=True)
    uri = cache.resolve().as_uri() + ("?mode=ro" if offline else "?mode=rwc")
    with closing(sqlite3.connect(uri, uri=True, timeout=30)) as db:
        if not offline:
            with db:
                db.execute("""CREATE TABLE IF NOT EXISTS history(
                    index_code TEXT, version INTEGER, code TEXT, url TEXT, fetched_at TEXT,
                    sha256 TEXT, intervals TEXT, PRIMARY KEY(index_code,version,code)
                )""")
        saved = {
            row[0]: row
            for row in db.execute(
                "SELECT code,url,fetched_at,sha256,intervals FROM history WHERE index_code=? AND version=?",
                (index, PARSER_VERSION),
            )
        }
        missing = sorted(set(codes) - saved.keys())
        if missing and offline:
            raise ValueError(
                f"新浪离线缓存缺少 {len(missing)} 只证券，示例 {missing[:8]}"
            )
        if missing:
            failures = []
            with ThreadPoolExecutor(max_workers=4) as pool:
                for record, error in pool.map(
                    fetch_security, missing, [index] * len(missing)
                ):
                    if record is None:
                        failures.append(error)
                        continue
                    with db:
                        db.execute(
                            "INSERT OR REPLACE INTO history VALUES(?,?,?,?,?,?,?)",
                            (index, PARSER_VERSION, *record),
                        )
                    saved[record[0]] = record
            if failures:
                raise ValueError(
                    f"新浪成分补录有 {len(failures)} 只证券失败，示例 {failures[:8]}"
                )
    intervals = []
    sources = []
    for code in codes:
        _, url, fetched_at, digest, raw = saved[code]
        rows = json.loads(raw)
        intervals.extend((code, start, end) for start, end in rows)
        sources.append(
            {
                "code": code,
                "url": url,
                "fetched_at": fetched_at,
                "sha256": digest,
                "intervals": len(rows),
                "parser_version": PARSER_VERSION,
            }
        )
    return intervals, sources

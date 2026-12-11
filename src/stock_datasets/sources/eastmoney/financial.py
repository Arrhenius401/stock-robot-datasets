"""东方财富财报采集与覆盖发布。"""

import json
from datetime import date

from data.a_financial_sources import _EM_MAIN, _em_rows
from requests import RequestException

from stock_datasets.runtime.clock import market_day
from stock_datasets.runtime.locks import collection_lock
from stock_datasets.sources.cache import (
    DAY,
    collection_runtime,
    known_ranges,
    missing_ranges,
    publish,
)


def create_collector(context, runtime):
    root = context.work
    SETTINGS = context.settings
    REFRESH = context.refresh
    output = root / "eastmoney-financial-snapshots"

    output.mkdir(exist_ok=True)

    def fetch_range(symbol, start, end):
        market, code = symbol.split(".")
        if runtime is None:
            raise RuntimeError("采集执行器尚未启动")
        page = 1
        result = {}
        while True:
            params = {
                "type": "RPT_F10_FINANCE_MAINFINADATA",
                "sty": "ALL",
                "filter": f"""(SECUCODE="{code}.{market.upper()}")(REPORT_DATE>='{start}')(REPORT_DATE<='{end}')""",
                "p": str(page),
                "ps": "100",
                "sr": "-1",
                "st": "REPORT_DATE",
                "source": "HSF10",
                "client": "PC",
            }
            response = runtime.get(_EM_MAIN, params=params, timeout=10)
            response.raise_for_status()
            payload = response.json()
            if (
                page == 1
                and payload.get("code") == 9201
                and payload.get("message") == "返回数据为空"
            ):
                return result
            if payload.get("success") is False:
                raise ValueError("东财财报请求失败")
            responses = payload["result"]["data"]
            cny = [row for row in responses if row.get("CURRENCY") == "CNY"]
            checked = {**payload, "result": {**payload["result"], "data": cny}}
            rows = _em_rows(checked, code, main=True)
            # 保留非人民币财报的日期，避免旧报告误当作最新报告。
            for row in responses:
                if row.get("CURRENCY") != "CNY":
                    period = date.fromisoformat(row["REPORT_DATE"][:10])
                    if (
                        row.get("SECUCODE") != f"{code}.{market.upper()}"
                        or period in rows
                    ):
                        raise ValueError("财报标的或同报告期币种冲突")
                    rows[period] = row
            if any(not start <= period <= end or period in result for period in rows):
                raise ValueError("财报响应越界或分页重复")
            result.update(rows)
            if page > 1 and not responses:
                raise ValueError("财报分页提前返回空页")
            pages = payload["result"].get("pages")
            last_page = (
                page >= int(pages) if pages is not None else len(responses) < 100
            )
            if last_page:
                count = payload["result"].get("count")
                if count is not None and len(result) != int(count):
                    raise ValueError("财报分页总行数不符")
                return result
            if not responses:
                raise ValueError("财报分页提前返回空页")
            page += 1

    def fetch(symbol):
        _, code = symbol.split(".")
        path = output / f"{code}.json"
        try:
            raw = path.read_bytes() if path.is_file() else None
            rows = (
                {date.fromisoformat(r["REPORT_DATE"][:10]): r for r in json.loads(raw)}
                if raw
                else {}
            )
            first = date.fromisoformat(SETTINGS["financial_start"])
            # 下一报告期可能已经结束但尚未披露，跨日后重新检查尾段。
            live_from = max(rows) + DAY if rows else first
            covered = known_ranges(path, raw, live_from=live_from)
            today = market_day()
            last = min(today, date.fromisoformat(SETTINGS["end"]))
            gaps = missing_ranges(first, last, [] if REFRESH else covered)
            if not gaps:
                return None
            for start, end in gaps:
                fetched = fetch_range(symbol, start, end)
                if REFRESH:
                    rows = {
                        period: row
                        for period, row in rows.items()
                        if not start <= period <= end
                    }
                rows.update(fetched)
                if start < today:
                    covered.append((start, min(end, today - DAY)))
            if not rows:
                raise ValueError("未取得财报")
            publish(path, [rows[k] for k in sorted(rows, reverse=True)], covered)
            return code, len(rows)
        except (RequestException, ValueError, TypeError, KeyError, OSError) as error:
            return code, type(error).__name__, str(error)

    return fetch


def run(context, parameters=()):
    root = context.work
    SETTINGS = context.settings
    CODES = context.codes
    symbols = sorted(set(CODES))

    with collection_lock(root, "eastmoney"), collection_runtime(8) as runtime:
        fetch = create_collector(context, runtime)
        failures = 0
        for completed, result in enumerate(runtime.map_completed(fetch, symbols), 1):
            if SETTINGS.get("managed_request"):
                print(
                    f"DATASET_PROGRESS {completed} {len(symbols)} {failures + int(result is not None and len(result) == 3)}",
                    flush=True,
                )
            if result is None:
                continue
            failures += len(result) == 3
            print(*result, flush=True)

    print(
        json.dumps(
            dict(source="东财财报", failed_symbols=failures, **runtime.summary())
        )
    )

    if failures:
        return 1
    return 0

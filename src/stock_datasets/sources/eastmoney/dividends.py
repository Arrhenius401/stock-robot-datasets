"""东方财富分红采集与覆盖发布。"""

import json
from datetime import date

from requests import RequestException

from stock_datasets.runtime.clock import market_day
from stock_datasets.runtime.locks import collection_lock
from stock_datasets.sources.cache import (
    collection_runtime,
    known_ranges,
    missing_ranges,
    publish,
)


def create_collector(context, runtime):
    ROOT = context.work
    SETTINGS = context.settings
    REFRESH = context.refresh
    OUT = ROOT / "dividends-by-issuer"

    URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"

    FIELDS = {
        "REPORT_DATE": "报告期",
        "PLAN_NOTICE_DATE": "业绩披露日期",
        "BONUS_IT_RATIO": "送转股份-送转总比例",
        "BONUS_RATIO": "送转股份-送股比例",
        "IT_RATIO": "送转股份-转股比例",
        "PRETAX_BONUS_RMB": "现金分红-现金分红比例",
        "IMPL_PLAN_PROFILE": "现金分红-现金分红比例描述",
        "DIVIDENT_RATIO": "现金分红-股息率",
        "BASIC_EPS": "每股收益",
        "BVPS": "每股净资产",
        "PER_CAPITAL_RESERVE": "每股公积金",
        "PER_UNASSIGN_PROFIT": "每股未分配利润",
        "PNP_YOY_RATIO": "净利润同比增长",
        "TOTAL_SHARES": "总股本",
        "PUBLISH_DATE": "预案公告日",
        "EQUITY_RECORD_DATE": "股权登记日",
        "EX_DIVIDEND_DATE": "除权除息日",
        "ASSIGN_PROGRESS": "方案进度",
        "NOTICE_DATE": "最新公告日期",
    }

    def fetch_records(symbol):
        if runtime is None:
            raise RuntimeError("采集执行器尚未启动")
        rows = []
        page = 1
        while True:
            params = {
                "reportName": "RPT_SHAREBONUS_DET",
                "columns": "ALL",
                "source": "WEB",
                "client": "WEB",
                "filter": f'(SECURITY_CODE="{symbol}")',
                "pageNumber": page,
                "pageSize": 500,
                "sortColumns": "REPORT_DATE",
                "sortTypes": "-1",
            }
            response = runtime.get(URL, params=params, timeout=12)
            response.raise_for_status()
            payload = response.json()
            if (
                page == 1
                and payload.get("code") == 9201
                and payload.get("message") == "返回数据为空"
            ):
                return []
            result = payload["result"]
            if not result or not result["data"]:
                raise ValueError("分红响应缺少数据")
            for row in result["data"]:
                if row["SECURITY_CODE"] != symbol:
                    raise ValueError("分红响应证券代码不符")
                rows.append(
                    {
                        name: str(row[key])[:10]
                        if key.endswith("_DATE") and row[key]
                        else row[key]
                        for key, name in FIELDS.items()
                    }
                )
            if page >= int(result["pages"]):
                if len(rows) != int(result["count"]):
                    raise ValueError("分红分页总行数不符")
                return sorted(rows, key=lambda row: row["报告期"])
            page += 1

    def fetch(symbol):
        dest = OUT / f"{symbol}.json"
        try:
            today = market_day()
            last = min(today, date.fromisoformat(SETTINGS["end"]))
            raw = dest.read_bytes() if dest.exists() else None
            if not REFRESH and not missing_ranges(last, last, known_ranges(dest, raw)):
                return True
            records = fetch_records(symbol)
            publish(dest, records, [(date.min, today)])
            print(symbol, len(records), flush=True)
            return True
        except (RequestException, ValueError, OSError, KeyError, TypeError) as exc:
            print(symbol, type(exc).__name__, str(exc), flush=True)
            return False

    return fetch


def run(context, parameters=()):
    ROOT = context.work
    SETTINGS = context.settings
    CODES = context.codes
    (ROOT / "dividends-by-issuer").mkdir(exist_ok=True)

    with collection_lock(ROOT, "eastmoney"), collection_runtime(5) as runtime:
        fetch = create_collector(context, runtime)
        symbols = sorted({s[3:] for s in CODES})
        results = []
        for completed, result in enumerate(runtime.map_completed(fetch, symbols), 1):
            results.append(result)
            if SETTINGS.get("managed_request"):
                print(
                    f"DATASET_PROGRESS {completed} {len(symbols)} {results.count(False)}",
                    flush=True,
                )

    print(
        json.dumps(
            dict(
                source="东财分红",
                failed_symbols=results.count(False),
                **runtime.summary(),
            )
        )
    )

    if not all(results):
        return 1
    return 0

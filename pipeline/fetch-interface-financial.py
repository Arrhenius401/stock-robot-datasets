"""下载东方财富结构化财务指标，缓存逐股原始响应。"""
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

from requests import RequestException

from data.a_financial_sources import _EM_MAIN, _em_rows, _json

from settings import CODES, REFRESH, ROOT as root, SETTINGS
output = root / "eastmoney-financial-snapshots"
output.mkdir(exist_ok=True)


def fetch(symbol):
    market, code = symbol.split(".")
    path = output / f"{code}.json"
    if path.exists() and not REFRESH:
        return None
    try:
        payload = _json(_EM_MAIN, {
            "type": "RPT_F10_FINANCE_MAINFINADATA", "sty": "ALL",
            "filter": f'(SECUCODE="{code}.{market.upper()}")(REPORT_DATE>=\'{SETTINGS["financial_start"]}\')(REPORT_DATE<=\'{SETTINGS["end"]}\')',
            "p": "1", "ps": "100", "sr": "-1", "st": "REPORT_DATE",
            "source": "HSF10", "client": "PC",
        })
        responses = payload["result"]["data"]
        cny = [row for row in responses if row.get("CURRENCY") == "CNY"]
        checked = {**payload, "result": {**payload["result"], "data": cny}}
        rows = _em_rows(checked, code, main=True)
        # 保留非人民币财报的日期，避免旧报告误当作最新报告。
        for row in responses:
            if row.get("CURRENCY") != "CNY":
                period = date.fromisoformat(row["REPORT_DATE"][:10])
                if row.get("SECUCODE") != f"{code}.{market.upper()}" or period in rows:
                    raise ValueError("财报标的或同报告期币种冲突")
                rows[period] = row
        if not rows or len(rows) >= 100:
            raise ValueError("历史财务响应为空或达到分页上限")
        pending = path.with_suffix(".part")
        pending.write_text(json.dumps(list(rows.values()), ensure_ascii=False, allow_nan=False), encoding="utf8")
        pending.replace(path)
        return code, len(rows)
    except (RequestException, ValueError, TypeError, KeyError, OSError) as error:
        return code, type(error).__name__, str(error)


if __name__ == "__main__":
    symbols = sorted(set(CODES))
    with ThreadPoolExecutor(max_workers=8) as pool:
        failures = 0
        for result in pool.map(fetch, symbols):
            if result is None:
                continue
            failures += len(result) == 3
            print(*result, flush=True)
    if failures:
        raise SystemExit(1)

import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from data.dividend_yield import a_share_dividend_records
from requests import RequestException

from settings import CODES, REFRESH, ROOT
OUT = ROOT / "dividends-by-issuer"
OUT.mkdir(exist_ok=True)
symbols = [s[3:] for s in CODES]

def fetch(symbol):
    dest = OUT / f"{symbol}.json"
    if dest.exists() and not REFRESH:
        return True
    try:
        records = a_share_dividend_records(symbol)
        tmp = dest.with_suffix(".part")
        tmp.write_text(json.dumps(records, ensure_ascii=False, default=str),encoding="utf8")
        tmp.replace(dest)
        print(symbol, len(records), flush=True)
        return True
    except (RequestException, ValueError, OSError, KeyError, TypeError) as exc:
        print(symbol, type(exc).__name__, str(exc), flush=True)
        return False

with ThreadPoolExecutor(max_workers=5) as pool:
    results = list(pool.map(fetch, symbols))
if not all(results):
    raise SystemExit(1)

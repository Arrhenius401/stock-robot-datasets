import json
import sys
import socket
import time
import baostock as bs

from settings import BENCHMARK, CODES, REFRESH, ROOT as root, SETTINGS
socket.setdefaulttimeout(40)
def records(result):
    while result.error_code == "0" and result.next():
        yield result.get_row_data()
    if result.error_code != "0":
        raise RuntimeError(result.error_msg)

fields = "date,open,high,low,close,volume,tradestatus,peTTM,pbMRQ"
start, step = map(int,sys.argv[1:])
codes = list(CODES)
out = root/"daily"
out.mkdir(exist_ok=True)
def needs_quotes(code):
    path = out / f"{code}.json"
    if REFRESH or not path.exists():
        return True
    if not SETTINGS.get("fixed_pool"):
        return False
    rows = json.loads(path.read_bytes())["rows"]
    return not rows or rows[0][0] > SETTINGS["quote_start"] or rows[-1][0] < SETTINGS["quote_end"]


targets = [code for code in ([BENCHMARK] if start == 0 else []) + codes[start::step]
           if needs_quotes(code)]
if not targets:
    sys.exit(0)
if bs.login().error_code != "0":
    raise RuntimeError("BaoStock 登录失败")
failures = set()
try:
    for code in targets:
        path = out / f"{code}.json"
        try:
            query_fields = "date,open,high,low,close,volume" if code == BENCHMARK else fields
            result = bs.query_history_k_data_plus(code,query_fields,start_date=SETTINGS["quote_start"],end_date=SETTINGS["quote_end"],frequency="d",adjustflag="3")
            data = list(records(result))
            if not data:
                failures.add(code)
                print(code,"无行情",flush=True)
                continue
            tmp = path.with_suffix(".part")
            tmp.write_text(json.dumps({"fields":query_fields.split(","),"rows":data},separators=(",",":")),encoding="utf8")
            tmp.replace(path)
            print(code,len(data),flush=True)
        except (RuntimeError,OSError,ValueError) as error:
            failures.add(code)
            print(code,repr(error),flush=True)
            if "未登录" in str(error):
                time.sleep(3)
                if bs.login().error_code != "0":
                    raise RuntimeError("会话失效，重新登录失败") from error
                result = bs.query_history_k_data_plus(code,query_fields,start_date=SETTINGS["quote_start"],end_date=SETTINGS["quote_end"],frequency="d",adjustflag="3")
                data = list(records(result))
                if data:
                    tmp = path.with_suffix(".part")
                    tmp.write_text(json.dumps({"fields":query_fields.split(","),"rows":data},separators=(",",":")),encoding="utf8")
                    tmp.replace(path)
                    print(code,len(data),flush=True)
finally:
    bs.logout()


if failures:
    raise SystemExit(1)

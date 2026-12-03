"""采集 BaoStock 沪深 300 历史成分快照，供成分区间交叉核对。"""

import json
import socket
import sys

import baostock

from settings import REFRESH, ROOT


def main(days):
    output = ROOT / "hs300-members"
    output.mkdir(parents=True, exist_ok=True)
    dates = sorted(set(day for day in days if REFRESH or not (output / f"{day}.json").is_file()))
    if not dates:
        return
    socket.setdefaulttimeout(40)
    session = baostock.login()
    if session.error_code != "0":
        raise RuntimeError(session.error_msg)
    try:
        for day in dates:
            result = baostock.query_hs300_stocks(date=day)
            rows = []
            while result.error_code == "0" and result.next():
                rows.append(dict(zip(result.fields, result.get_row_data())))
            if result.error_code != "0":
                raise RuntimeError(result.error_msg)
            if len(rows) != 300 or len({row["code"] for row in rows}) != 300:
                raise ValueError(f"{day} 的指数快照缺少成分")
            if any(row["updateDate"] > day for row in rows):
                raise ValueError(f"{day} 的指数快照包含未来更新")
            target = output / f"{day}.json"
            pending = target.with_suffix(".part")
            pending.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf8")
            pending.replace(target)
            print(day, rows[0]["updateDate"], len(rows), flush=True)
    finally:
        baostock.logout()


if __name__ == "__main__":
    main(sys.argv[1:])

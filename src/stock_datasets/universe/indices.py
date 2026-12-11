"""指数代码、别名及配置识别。"""

import csv
import json
import re

from stock_datasets.config import PROJECT_ROOT as ROOT


def resolve(query, catalog):
    packs = [
        json.loads(p.read_bytes())
        for p in sorted((ROOT / "config/index-membership").glob("*.json"))
    ]
    key = query.strip().upper()
    matches = {}
    for pack in packs:
        names = [
            pack["code"],
            pack["name"],
            *pack["aliases"],
            pack["code"] + "." + pack["exchange"],
        ]
        if key in {name.upper() for name in names}:
            matches[pack["code"]] = pack["name"]
    if catalog.is_file():
        with catalog.open(encoding="utf-8-sig", newline="") as stream:
            for row in csv.DictReader(stream):
                names = [row["symbol"], row["name"], *row["aliases"].split("|")]
                if row["market"] == "a-shares" and key in {
                    name.upper() for name in names
                }:
                    matches[row["symbol"]] = row["name"]
    if len(matches) > 1:
        raise ValueError(f"指数名称有歧义，请指定代码：{matches}")
    if matches:
        code = next(iter(matches))
        for pack in packs:
            if pack["code"] == code:
                return pack
        return {
            "code": code,
            "name": matches[code],
            "exchange": "XSHE" if code.startswith(("399", "98")) else "XSHG",
        }
    match = re.fullmatch(r"([0-9]{6}|[A-Z][0-9]{5})(?:\.(XSHE|XSHG))?", key)
    if match:
        code = match[1]
        exchange = "XSHE" if code.startswith(("399", "98")) else "XSHG"
        if match[2] and match[2] != exchange:
            raise ValueError("指数后缀与市场不符")
        return {"code": code, "name": code, "exchange": exchange}
    raise ValueError(
        f"未找到指数 {query}。已支持：" + "、".join(p["name"] for p in packs)
    )

"""通过公开公告目录定位交易所原件，按生效日回放成员。"""

import hashlib
import io
import json
import re
import zipfile
from datetime import date
from xml.etree import ElementTree

import pandas as pd
import requests
from bs4 import BeautifulSoup

from stock_datasets.sources.indices.notices import atomic_write

CATALOG = (
    "https://raw.githubusercontent.com/rootSunc/CNEquity/"
    "325cd3e7a1bb3deb002e75b38467cd31c608b750/"
    "src/cnequity/datasets/index_constituents/seeds/"
)


def archive(url, folder, offline, sources):
    key = hashlib.sha256(url.encode()).hexdigest()
    matches = sorted(folder.glob(f"{key}.*"))
    if matches:
        path = matches[0]
        blob = path.read_bytes()
        if hashlib.sha256(blob).hexdigest() != path.suffix[1:]:
            raise ValueError("历史公告缓存校验失败")
    else:
        if offline:
            raise ValueError("缺少离线公告原件")
        response = requests.get(url, timeout=(5, 20))
        response.raise_for_status()
        blob = response.content
        path = folder / f"{key}.{hashlib.sha256(blob).hexdigest()}"
        atomic_write(path, blob)
    sources.append(
        {
            "url": url,
            "sha256": path.suffix[1:],
            "file": path.relative_to(folder.parents[2]).as_posix(),
        }
    )
    return blob


def adjustment_rows(blob, kind, name):
    heading = name + "指数样本调整名单"
    if kind == "shtml":
        html = BeautifulSoup(blob.decode("utf8"), "html.parser")
        for table in html.select("table"):
            title = table.find_previous("p")
            if title and heading in "".join(title.get_text().split()):
                rows = [
                    [c.get_text(strip=True) for c in row.select("th,td")]
                    for row in table.select("tr")
                ]
                if rows and rows[0] == ["调出名单", "调入名单"]:
                    return rows[2:]
    elif kind in {"wps", "pdf"}:
        if kind == "pdf":
            from pypdf import PdfReader

            lines = [
                line
                for page in PdfReader(io.BytesIO(blob)).pages
                for line in page.extract_text().splitlines()
            ]
        else:
            with zipfile.ZipFile(io.BytesIO(blob)) as book:
                doc = ElementTree.fromstring(book.read("word/document.xml"))
            lines = ["".join(p.itertext()) for p in doc.findall(".//{*}p")]
        section = []
        reading = False
        for line in lines:
            compact = "".join(line.split())
            if heading in compact:
                reading = True
            elif reading and (
                "名单" in compact
                and compact not in {"调出名单", "调入名单", "调出名单调入名单"}
            ):
                break
            elif reading:
                section.extend(re.findall(r"(?<!\d)\d{6}(?!\d)", line))
        if section and len(section) % 2 == 0:
            return [
                [a, "", b, ""] for a, b in zip(section[::2], section[1::2], strict=True)
            ]
    raise ValueError(f"公告缺少可识别的{name}调出调入表")


def replay_exchange(code, start, end, cache, offline):
    from stock_datasets.sources.indices.history import stock_set

    folder = cache / "index-history" / code / "exchange"
    sources = []
    catalog = json.loads(
        archive(CATALOG + code + "-history.json", folder, offline, sources)
    )
    lower = date.fromisoformat(catalog["opening_date"])
    upper = date.fromisoformat(catalog["closing_date"])
    if (
        catalog["schema_version"] != 1
        or catalog["index_symbol"] != code + ".SH"
        or not lower <= start <= end <= upper
    ):
        raise ValueError(f"交易所公告目录不覆盖 {code} 请求区间")
    opening = catalog["opening"]
    blob = archive(opening["url"], folder, offline, sources)
    if hashlib.sha256(blob).hexdigest() != opening["sha256"]:
        raise ValueError("交易所期初附件版本不符")
    frame = pd.read_excel(io.BytesIO(blob), sheet_name=code, dtype=str)
    frame.columns = [str(c).split()[0] for c in frame.columns]
    if set(frame["指数代码"]) != {code}:
        raise ValueError("期初附件指数不符")
    active = dict.fromkeys(stock_set(frame["证券代码"]), str(lower))
    if len(active) != catalog["member_count"]:
        raise ValueError("交易所期初名单不完整")
    intervals = []
    events = sorted(catalog["events"], key=lambda event: event["effective_date"])
    for event in events:
        day = date.fromisoformat(event["effective_date"]).isoformat()
        if day > str(end):
            break
        page = archive(event["payload"]["url"], folder, offline, sources)
        kind = event["payload"]["format"]
        if kind != "shtml" and sources[-1]["sha256"] != event["payload"]["sha256"]:
            raise ValueError(f"{day} 的附件版本不符")
        rows = adjustment_rows(page, kind, frame["指数名称"].iloc[0])
        if not rows or any(
            len(row) != 4 or not all(re.fullmatch(r"\d{6}", row[i]) for i in (0, 2))
            for row in rows
        ):
            raise ValueError(f"{day} 的调样表字段不完整")
        removed = stock_set([row[0] for row in rows])
        added = stock_set([row[2] for row in rows])
        if not removed <= active.keys() or added & active.keys():
            raise ValueError(f"{day} 调样与前期名单冲突")
        for symbol in removed:
            intervals.append((symbol, active.pop(symbol), day))
        active.update(dict.fromkeys(added, day))
    if end == upper and active.keys() != {
        s.split(".")[0] for s in catalog["closing_reference"]["members"]
    }:
        raise ValueError("期末名单与公告回放不一致")
    intervals.extend((symbol, first, "") for symbol, first in active.items())
    return intervals, str(lower), str(end), sources

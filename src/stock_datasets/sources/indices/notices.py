"""按历史日期检索中证官方调样公告，保留能定位到目标指数的附件记录。"""

import hashlib
import io
import json
import os
import tempfile
from datetime import timedelta
from urllib.parse import unquote, urlsplit

import pandas as pd
import requests
from bs4 import BeautifulSoup

BASE = "https://www.csindex.com.cn/csindex-home/announcement/"


def atomic_write(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temp.write(content)
    os.replace(temp.name, path)


def notice_index(start, end):
    page = 1
    found = {}
    while True:
        body = {
            "lang": "cn",
            "searchInput": "调整",
            "startDate": str(start),
            "endDate": str(end),
            "classList": [],
            "indexList": [],
            "relatedTopics": [],
            "typeList": [],
            "page": {"key": "", "page": page, "rows": 50},
        }
        response = requests.post(
            BASE + "queryAnnouncementByVonew", json=body, timeout=(5, 20)
        )
        response.raise_for_status()
        data = response.json()
        if str(data["code"]) != "200":
            raise ValueError("中证公告检索失败")
        rows = data["data"]
        previous = len(found)
        found.update((r["id"], r) for r in rows)
        if len(found) >= int(data["total"]):
            return found.values()
        if len(found) == previous:
            raise ValueError("中证公告分页记录不完整")
        page += 1


def adjustments(blob, code):
    result = {}
    with pd.ExcelFile(io.BytesIO(blob)) as book:
        for label in ("调入", "调出"):
            if label not in book.sheet_names:
                continue
            frame = book.parse(label, dtype=str)
            if not isinstance(frame, pd.DataFrame):
                raise ValueError("公告工作表格式异常")  # noqa: TRY004 — 供应商工作簿格式统一按解析错误处理。
            if {"指数代码", "证券代码"} <= set(frame.columns):
                selected = frame.loc[frame["指数代码"].str.zfill(6) == code, "证券代码"]
                result[label] = sorted(selected.str.zfill(6))
    return result if any(result.values()) else {}


def search_changes(code, start, end, cache, offline):
    folder = cache / "index-history" / code / "notices"
    catalog = folder / f"{start}_{end}.json"
    if offline or catalog.exists():
        return json.loads(catalog.read_bytes()) if catalog.exists() else []
    findings = []
    for row in notice_index(start - timedelta(days=45), end):
        if row["noticeType"] != "announcement" or row.get("theme") != "指数调样":
            continue
        response = requests.get(
            BASE + "queryAnnouncementById", params={"id": row["id"]}, timeout=(5, 20)
        )
        response.raise_for_status()
        notice = response.json()["data"]
        html = BeautifulSoup(notice["content"], "html.parser")
        urls = {a.get("fileUrl", "") for a in notice.get("enclosureList", [])}
        urls.update(str(a["href"]) for a in html.select("a[href]"))
        for url in sorted(urls):
            parsed = urlsplit(url)
            if parsed.scheme != "https" or parsed.hostname != "oss-ch.csindex.com.cn":
                continue
            if not unquote(parsed.path).lower().endswith((".xls", ".xlsx")):
                continue
            response = requests.get(url, timeout=(5, 25))
            response.raise_for_status()
            blob = response.content
            if not blob.startswith((b"PK", bytes.fromhex("D0CF11E0"))):
                continue
            changed = adjustments(blob, code)
            if changed:
                digest = hashlib.sha256(blob).hexdigest()
                atomic_write(folder / (digest + ".xls"), blob)
                findings.append(
                    {
                        "id": row["id"],
                        "published": row["publishDate"],
                        "title": row["title"],
                        "text": html.get_text(" ", strip=True),
                        "url": url,
                        "sha256": digest,
                        "changes": changed,
                    }
                )
    atomic_write(catalog, json.dumps(findings, ensure_ascii=False, indent=2).encode())
    return findings

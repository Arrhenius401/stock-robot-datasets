"""复用数据仓来源，准备证券、日历及两种指数成员选择。"""

import csv
import io
import json
import shutil
import socket
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace

from requests import RequestException

from .collection_cache import atomic_json, collection_runtime, market_day
from .dataset_layout import CONFIG_DIR, MEMBERSHIP, artifact, evidence_file
from .index_history import backfill, stock_set
from .membership import read_membership, validate_days
from .quote_retry import EofAwareSocket, RetryableQuoteError, query_with_retry


@contextmanager
def baostock_session():
    import baostock as bs
    from baostock.common import context
    from baostock.util import socketutil

    previous = socket.getdefaulttimeout()
    transport = socketutil.socket
    socketutil.socket = SimpleNamespace(socket=EofAwareSocket, AF_INET=socket.AF_INET, SOCK_STREAM=socket.SOCK_STREAM)
    socket.setdefaulttimeout(18)
    try:
        result = bs.login()
        if result.error_code != "0":
            raise RuntimeError(f"BaoStock login failed ({result.error_code}).")
        try:
            yield bs
        finally:
            bs.logout()
    finally:
        connection = getattr(context, "default_socket", None)
        if connection is not None:
            connection.close()
            context.default_socket = None
        socketutil.socket = transport
        socket.setdefaulttimeout(previous)


def sdk_rows(result):
    from baostock.common import contants

    if result is None:
        raise RetryableQuoteError("BaoStock did not return a response.")
    rows = []
    while result.error_code == "0" and result.next():
        rows.append(dict(zip(result.fields, result.get_row_data())))
    if result.error_code != "0":
        retryable = {contants.BSERR_NO_LOGIN, contants.BSERR_SENDSOCK_FAIL, contants.BSERR_SENDSOCK_TIMEOUT,
                     contants.BSERR_RECVSOCK_FAIL, contants.BSERR_RECVSOCK_TIMEOUT}
        if result.error_code in retryable:
            raise RetryableQuoteError(f"BaoStock transport failed ({result.error_code}).")
        raise RuntimeError(f"BaoStock request failed ({result.error_code}): {result.error_msg}")
    return rows


def sdk_query(bs, method, **parameters):
    from baostock.common import context

    def reconnect():
        connection = getattr(context, "default_socket", None)
        if connection is not None:
            connection.close()
            context.default_socket = None
        result = bs.login()
        if result.error_code != "0":
            raise RetryableQuoteError(f"BaoStock reconnect failed ({result.error_code}).")

    return query_with_retry(lambda: sdk_rows(getattr(bs, method)(**parameters)), reconnect)


def collect_reference(directory, cache, *, offline=False):
    path = directory / "baostock-listing.json"
    if offline:
        source = cache / path.name
        if not source.is_file():
            raise ValueError("Offline security metadata is missing: baostock-listing.json.")
        payload = json.loads(source.read_bytes())
    else:
        with baostock_session() as bs:
            payload = sdk_query(bs, "query_stock_basic")
    if not payload or any(not {"code", "type", "ipoDate", "outDate"} <= row.keys() for row in payload):
        raise ValueError("Security metadata is empty or has an invalid schema.")
    atomic_json(path, payload)
    return {"provider": "BaoStock", "query": "query_stock_basic", "offline": offline,
            "sha256": sha256(path.read_bytes()).hexdigest(), "fetched_at": datetime.now().astimezone().isoformat()}


def collect_calendar(directory, cache, first, last, *, offline=False):
    from .label_maturity import calendar_document, independent_calendar

    path = directory / "trading-calendar.json"
    if offline:
        source = cache / path.name
        if not source.is_file():
            raise ValueError("Offline trading calendar is missing: trading-calendar.json.")
        independent_calendar(source, first, last)
        original = json.loads(source.read_bytes())
        document = {**original, "start": first.isoformat(), "end": last.isoformat(),
                    "trading_days": [day for day in original["trading_days"]
                                     if first.isoformat() <= day <= last.isoformat()]}
    else:
        with baostock_session() as bs:
            rows = sdk_query(bs, "query_trade_dates", start_date=first.isoformat(), end_date=last.isoformat())
        document = calendar_document([(row["calendar_date"], row["is_trading_day"]) for row in rows],
                                     first, last, "BaoStock query_trade_dates")
    atomic_json(path, document)
    return document


def _current_cni(pack, runtime):
    import pandas as pd

    url = f"https://www.cnindex.com.cn/sample-detail/download-history?indexcode={pack['code']}"
    response = runtime.get(url, source="cni", timeout=(5, 25))
    if not response.content.startswith(b"PK"):
        raise ValueError("CNI does not provide a current constituent workbook for this index.")
    frame = pd.read_excel(io.BytesIO(response.content), dtype=str)
    if not {"日期", "样本代码"} <= set(frame.columns) or frame.empty:
        raise ValueError("The CNI constituent workbook has an invalid schema.")
    dates = frame["日期"].unique()
    if len(dates) != 1:
        raise ValueError("The CNI constituent workbook contains multiple observation dates.")
    day = date.fromisoformat(str(dates[0])[:10]).isoformat()
    members = stock_set(frame["样本代码"].str.zfill(6))
    return members, day, {"provider": "CNI", "url": url, "sha256": sha256(response.content).hexdigest(),
                          "raw_content": response.content, "extension": ".xlsx"}


def _current_csi(pack, runtime):
    import pandas as pd

    code = pack["code"]
    url = f"https://oss-ch.csindex.com.cn/static/html/csindex/public/uploads/file/autofile/cons/{code}cons.xls"
    response = runtime.get(url, source="csi", timeout=(5, 25))
    frame = pd.read_excel(io.BytesIO(response.content), dtype=str)
    code_column = next((column for column in frame if "Constituent Code" in str(column)), None)
    day_column = next((column for column in frame if str(column).startswith("日期")), None)
    index_column = next((column for column in frame if str(column).startswith("指数代码")), None)
    if not code_column or not day_column or not index_column or frame.empty:
        raise ValueError("The CSI constituent workbook has an invalid schema.")
    if set(frame[index_column]) != {code} or len(frame[day_column].unique()) != 1:
        raise ValueError("The CSI workbook index identity or observation date is inconsistent.")
    members = stock_set(frame[code_column].str.zfill(6))
    day = date.fromisoformat(str(frame[day_column].iloc[0])[:10]).isoformat()
    return members, day, {"provider": "CSI", "url": url, "sha256": sha256(response.content).hexdigest(),
                          "raw_content": response.content, "extension": ".xls"}


def current_members(pack, directory, *, offline=False):
    cached = directory / "current-constituents.json"
    if offline:
        if not cached.is_file():
            raise ValueError("No frozen current constituent snapshot is available offline.")
        result = json.loads(cached.read_bytes())
        if result["index"] != f"{pack['code']}.{pack['exchange']}":
            raise ValueError("The current constituent snapshot belongs to another index.")
        stock_set(result["members"])
        if date.fromisoformat(result["day"]) > market_day():
            raise ValueError("The current constituent snapshot is dated in the future.")
        if pack.get("expected_size") and len(result["members"]) != pack["expected_size"]:
            raise ValueError("The current constituent count does not match the index definition.")
        return result
    if pack.get("snapshot_source") == "baostock":
        with baostock_session() as bs:
            rows = sdk_query(bs, pack["snapshot_query"])
        members = stock_set([row["code"].split(".")[-1] for row in rows])
        dates = {row["updateDate"] for row in rows}
        if len(dates) != 1:
            raise ValueError("BaoStock returned inconsistent constituent dates.")
        day = next(iter(dates))
        content = json.dumps(rows, ensure_ascii=False, sort_keys=True).encode("utf8")
        source = {"provider": "BaoStock", "query": pack["snapshot_query"], "raw_content": content,
                  "sha256": sha256(content).hexdigest(), "extension": ".json"}
    else:
        providers = (_current_cni, _current_csi) if pack["exchange"] == "XSHE" else (_current_csi, _current_cni)
        errors = []
        with collection_runtime(1) as runtime:
            for provider in providers:
                try:
                    members, day, source = provider(pack, runtime)
                    break
                except (RequestException, ValueError, KeyError, OSError) as error:
                    errors.append(str(error))
            else:
                print("Current constituent source diagnostics: " + " | ".join(errors))
                raise ValueError(f"Current constituents for {pack['code']} are unavailable from the configured providers.")
    if date.fromisoformat(day) > market_day() or not members:
        raise ValueError("The current constituent snapshot is empty or dated in the future.")
    if pack.get("expected_size") and len(members) != pack["expected_size"]:
        raise ValueError("The current constituent count does not match the index definition.")
    origin = directory / "selection-sources" / (source["sha256"] + source.pop("extension"))
    origin.parent.mkdir(exist_ok=True)
    origin.write_bytes(source.pop("raw_content"))
    source["file"] = origin.relative_to(directory).as_posix()
    result = {"index": f"{pack['code']}.{pack['exchange']}", "day": day, "members": sorted(members),
              "sources": [source], "fetched_at": datetime.now().astimezone().isoformat()}
    atomic_json(cached, result)
    return result


def archive_selection_sources(evidence, cache, directory):
    sources = []
    missing = []
    for original in evidence.get("sources", []):
        source = dict(original)
        relative = source.get("file")
        if relative:
            local = (directory / relative).resolve()
            path = local if local.is_relative_to(directory.resolve()) and local.is_file() else (cache / relative).resolve()
            if not (path.is_relative_to(cache.resolve()) or path.is_relative_to(directory.resolve())):
                raise ValueError("A constituent source path leaves the declared input cache.")
            if path.is_file():
                expected = source.get("sha256")
                actual = sha256(path.read_bytes()).hexdigest()
                if expected and actual != expected:
                    raise ValueError(f"Constituent evidence digest mismatch: {relative}.")
                target = directory / "selection-sources" / (actual + path.suffix)
                target.parent.mkdir(exist_ok=True)
                if path != target.resolve():
                    shutil.copy2(path, target)
                source.update(file=target.relative_to(directory).as_posix(), sha256=actual)
            else:
                missing.append(f"Referenced constituent source is unavailable: {relative}.")
        elif source.get("url") and source.get("sha256"):
            missing.append(f"The original constituent source is unavailable: {source['url']}.")
        sources.append(source)
    return {**evidence, "sources": sources, "source_gaps": missing}


def historical_members(pack, cache, start, end, days, *, offline=False):
    identity = f"{pack['code']}.{pack['exchange']}"
    membership = artifact(cache, MEMBERSHIP)
    candidates = [cache / "index-membership-manifest.json", cache / "hs300-membership-evidence.json",
                  evidence_file(cache, {"index_membership": identity})]
    partial = []
    for path in dict.fromkeys(candidates):
        if not path.is_file() or not membership.is_file():
            continue
        evidence = json.loads(path.read_bytes())
        if evidence.get("index") != identity:
            continue
        lower, upper = evidence["coverage"]
        if max(lower, start) <= min(upper, end):
            raw = membership.read_bytes()
            if sha256(raw).hexdigest() != evidence["membership_sha256"]:
                raise ValueError("The historical constituent file does not match its evidence digest.")
            intervals = read_membership(raw)
            covered_days = [day for day in days if lower <= day <= upper]
            validate_days(intervals, evidence, covered_days)
            result = intervals, {**evidence, "validation": "frozen_membership_evidence"}
            if lower <= start <= end <= upper:
                return result
            partial.append(result)
    try:
        intervals, lower, upper, sources = backfill(pack["code"], date.fromisoformat(start), date.fromisoformat(end),
                                                   cache, offline, allow_partial=True)
        return intervals, {"index": identity, "coverage": [lower, upper], "sources": sources,
                           "validation": "source_replay_and_anchor_check"}
    except (OSError, ValueError, RequestException) as error:
        if not partial:
            raise ValueError(f"Historical constituents for {identity} could not be verified for {start} through {end}. "
                             "Use --current, a stock-pool file, or supported frozen local inputs.") from error
        intervals, evidence = max(partial, key=lambda item: min(item[1]["coverage"][1], end))
        return intervals, {**evidence, "retrieval_error": str(error)}


def prepare_selection(request, directory, cache, days, catalog, *, offline=False, frozen_current=False):
    from index_pool import resolve

    start, end = request["start"], request["end"]
    rejected = {}
    if request["input"] == "file":
        intervals = request["pool"]["intervals"]
        rejected.update(request["pool"]["rejected"])
        evidence = {"mode": "file", "sources": [{"provider": "user_file"}], "dated": request["pool"]["dated"]}
    else:
        pack = resolve(request["index"], catalog)
        if request["mode"] == "current":
            snapshot = current_members(pack, directory, offline=offline or frozen_current)
            stop = (date.fromisoformat(end) + timedelta(days=1)).isoformat()
            intervals = [(code, start, stop) for code in snapshot["members"]]
            evidence = {**snapshot, "mode": "current", "membership_semantics": "fixed_selection"}
        else:
            history, evidence = historical_members(pack, cache, start, end, days, offline=offline)
            selected = {code for code, first, last in history if first <= end and (not last or last > start)}
            intervals = [row for row in history if row[0] in selected]
            evidence = {**evidence, "mode": "historical"}
            lower, upper = evidence["coverage"]
            gaps = []
            if start < lower:
                gaps.append([start, (date.fromisoformat(lower) - timedelta(days=1)).isoformat()])
            if end > upper:
                gaps.append([(date.fromisoformat(upper) + timedelta(days=1)).isoformat(), end])
            evidence["coverage_gaps"] = gaps
    if request["input"] == "index":
        evidence["name"] = pack["name"]
        evidence = archive_selection_sources(evidence, cache, directory)
    securities = {row["code"]: row for row in json.loads((directory / "baostock-listing.json").read_bytes())
                  if row["type"] == "1" and row["code"].startswith(("sh.", "sz."))}
    selected = set()
    for code in {row[0] for row in intervals}:
        symbol = f"{'sh' if code.startswith('6') else 'sz'}.{code}"
        if symbol not in securities or not securities[symbol].get("ipoDate"):
            rejected[code] = "Shanghai/Shenzhen A-share identity or listing date could not be verified."
        else:
            selected.add(code)
    if not selected:
        raise ValueError("No verified Shanghai or Shenzhen A shares were selected.")
    path = directory / MEMBERSHIP
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("code", "start_date", "end_date"))
        writer.writerows(sorted(row for row in intervals if row[0] in selected))
    evidence.update(symbols=sorted(selected), rejected=rejected,
                    membership_sha256=sha256(path.read_bytes()).hexdigest(),
                    fetched_at=evidence.get("fetched_at", datetime.now().astimezone().isoformat()))
    atomic_json(directory / "selection.json", evidence)
    return evidence


def supplement_reference_inputs(directory, cache, symbols, *, offline=False, retry=False):
    """沿用现有证据和申万历史源，资料缺失交由质量检查说明。"""
    from .data_gap_repair import repair_industry_history

    for name, default in (
        ("sw-industry-coverage.json", {"history": {}}),
        ("financial-evidence.json", json.loads((CONFIG_DIR / "financial-evidence.json").read_bytes())),
        ("template-evidence.json", {}), ("eastmoney-announced-annual-roe.json", {}),
        ("corporate-actions.json", json.loads((CONFIG_DIR / "corporate-actions.json").read_bytes())),
        ("verified-prelisting-dividends.json", []),
    ):
        target = directory / name
        if not target.is_file():
            source = cache / name
            atomic_json(target, json.loads(source.read_bytes()) if source.is_file() else default)
    history_file = directory / "sw-industry-coverage.json"
    if retry and (cache / history_file.name).is_file():
        current = json.loads(history_file.read_bytes())
        incoming = json.loads((cache / history_file.name).read_bytes())
        for code in symbols:
            merged = {row[0]: row for row in current["history"].get(code, [])}
            merged.update({row[0]: row for row in incoming["history"].get(code, [])})
            if merged:
                current["history"][code] = [merged[day] for day in sorted(merged)]
        atomic_json(history_file, current)
    source = cache / "sw-industry-source"
    if all((source / name).is_file() for name in ("SwClassCode_2021.xls", "StockClassifyUse_stock.xls")):
        repair_industry_history(directory, source, set(symbols))
    elif not offline:
        history = json.loads(history_file.read_bytes())["history"]
        missing = [code for code in symbols if not history.get(code)]
        if not missing:
            return
        import pandas as pd

        source = directory / "sw-industry-source"
        source.mkdir(exist_ok=True)
        receipts = []
        with collection_runtime(1) as runtime:
            for name, required in (
                ("SwClassCode_2021.xls", {"行业代码", "一级行业名称"}),
                ("StockClassifyUse_stock.xls", {"股票代码", "行业代码", "计入日期", "更新日期"}),
            ):
                url = "https://www.swsresearch.com/swindex/pdf/SwClass2021/" + name
                response = runtime.get(url, source="sw", timeout=(5, 15))
                frame = pd.read_excel(io.BytesIO(response.content), dtype=str)
                if frame.empty or not required <= set(frame.columns):
                    raise ValueError(f"The SW industry workbook has an invalid schema: {name}.")
                (source / name).write_bytes(response.content)
                receipts.append({"url": url, "file": f"sw-industry-source/{name}",
                                 "sha256": sha256(response.content).hexdigest(),
                                 "fetched_at": datetime.now().astimezone().isoformat()})
        repair_industry_history(directory, source, set(symbols))
        atomic_json(directory / "industry-sources.json", receipts)

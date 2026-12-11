import io
import json
from datetime import date, datetime
from hashlib import sha256

from requests import RequestException

from stock_datasets.runtime.clock import market_day
from stock_datasets.runtime.files import atomic_json
from stock_datasets.sources.baostock import baostock_session, sdk_query
from stock_datasets.sources.cache import collection_runtime
from stock_datasets.sources.indices.history import stock_set


def _current_cni(pack, runtime):
    import pandas as pd

    url = f"https://www.cnindex.com.cn/sample-detail/download-history?indexcode={pack['code']}"
    response = runtime.get(url, source="cni", timeout=(5, 25))
    if not response.content.startswith(b"PK"):
        raise ValueError(
            "CNI does not provide a current constituent workbook for this index."
        )
    frame = pd.read_excel(io.BytesIO(response.content), dtype=str)
    if not {"日期", "样本代码"} <= set(frame.columns) or frame.empty:
        raise ValueError("The CNI constituent workbook has an invalid schema.")
    dates = frame["日期"].unique()
    if len(dates) != 1:
        raise ValueError(
            "The CNI constituent workbook contains multiple observation dates."
        )
    day = date.fromisoformat(str(dates[0])[:10]).isoformat()
    members = stock_set(frame["样本代码"].str.zfill(6))
    return (
        members,
        day,
        {
            "provider": "CNI",
            "url": url,
            "sha256": sha256(response.content).hexdigest(),
            "raw_content": response.content,
            "extension": ".xlsx",
        },
    )

def _current_csi(pack, runtime):
    import pandas as pd

    code = pack["code"]
    url = f"https://oss-ch.csindex.com.cn/static/html/csindex/public/uploads/file/autofile/cons/{code}cons.xls"
    response = runtime.get(url, source="csi", timeout=(5, 25))
    frame = pd.read_excel(io.BytesIO(response.content), dtype=str)
    code_column = next(
        (column for column in frame if "Constituent Code" in str(column)), None
    )
    day_column = next(
        (column for column in frame if str(column).startswith("日期")), None
    )
    index_column = next(
        (column for column in frame if str(column).startswith("指数代码")), None
    )
    if not code_column or not day_column or not index_column or frame.empty:
        raise ValueError("The CSI constituent workbook has an invalid schema.")
    if set(frame[index_column]) != {code} or len(frame[day_column].unique()) != 1:
        raise ValueError(
            "The CSI workbook index identity or observation date is inconsistent."
        )
    members = stock_set(frame[code_column].str.zfill(6))
    day = date.fromisoformat(str(frame[day_column].iloc[0])[:10]).isoformat()
    return (
        members,
        day,
        {
            "provider": "CSI",
            "url": url,
            "sha256": sha256(response.content).hexdigest(),
            "raw_content": response.content,
            "extension": ".xls",
        },
    )

def current_members(pack, directory, *, offline=False):
    cached = directory / "current-constituents.json"
    if offline:
        if not cached.is_file():
            raise ValueError(
                "No frozen current constituent snapshot is available offline."
            )
        result = json.loads(cached.read_bytes())
        if result["index"] != f"{pack['code']}.{pack['exchange']}":
            raise ValueError(
                "The current constituent snapshot belongs to another index."
            )
        stock_set(result["members"])
        if date.fromisoformat(result["day"]) > market_day():
            raise ValueError("The current constituent snapshot is dated in the future.")
        if (
            pack.get("expected_size")
            and len(result["members"]) != pack["expected_size"]
        ):
            raise ValueError(
                "The current constituent count does not match the index definition."
            )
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
        source = {
            "provider": "BaoStock",
            "query": pack["snapshot_query"],
            "raw_content": content,
            "sha256": sha256(content).hexdigest(),
            "extension": ".json",
        }
    else:
        providers = (
            (_current_cni, _current_csi)
            if pack["exchange"] == "XSHE"
            else (_current_csi, _current_cni)
        )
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
                raise ValueError(
                    f"Current constituents for {pack['code']} are unavailable from the configured providers."
                )
    if date.fromisoformat(day) > market_day() or not members:
        raise ValueError(
            "The current constituent snapshot is empty or dated in the future."
        )
    if pack.get("expected_size") and len(members) != pack["expected_size"]:
        raise ValueError(
            "The current constituent count does not match the index definition."
        )
    origin = (
        directory / "selection-sources" / (source["sha256"] + source.pop("extension"))
    )
    origin.parent.mkdir(exist_ok=True)
    origin.write_bytes(source.pop("raw_content"))
    source["file"] = origin.relative_to(directory).as_posix()
    result = {
        "index": f"{pack['code']}.{pack['exchange']}",
        "day": day,
        "members": sorted(members),
        "sources": [source],
        "fetched_at": datetime.now().astimezone().isoformat(),
    }
    atomic_json(cached, result)
    return result

from dataclasses import replace

from stock_datasets.config import RunContext

"""两条采集入口复用主仓执行器，保留覆盖与失败发布约束。"""
import importlib
import json
from datetime import date

import pytest
import requests
from data.collection_runtime import CollectionRuntime

from stock_datasets.sources.cache import collection_runtime, coverage_path


def response(payload):
    result = requests.Response()
    result.status_code = 200
    result._content = json.dumps(payload).encode()
    return result


@pytest.mark.parametrize("name", ["sources.eastmoney.financial", "sources.eastmoney.dividends"])
def test_success_is_cached_and_failed_refresh_preserves_coverage(monkeypatch, tmp_path, name):
    module = importlib.import_module("stock_datasets." + name)
    context = RunContext(tmp_path, {"financial_start": "2024-01-01", "end": "2024-12-31"}, tmp_path,
                         codes=("sh.600519",))
    financial = name == "sources.eastmoney.financial"
    row = ({"SECUCODE": "600519.SH", "SECURITY_CODE": "600519", "CURRENCY": "CNY",
            "REPORT_DATE": "2024-12-31"} if financial else
           {key: None for key in ("REPORT_DATE", "PLAN_NOTICE_DATE", "BONUS_IT_RATIO", "BONUS_RATIO", "IT_RATIO", "PRETAX_BONUS_RMB", "IMPL_PLAN_PROFILE", "DIVIDENT_RATIO", "BASIC_EPS", "BVPS", "PER_CAPITAL_RESERVE", "PER_UNASSIGN_PROFIT", "PNP_YOY_RATIO", "TOTAL_SHARES", "PUBLISH_DATE", "EQUITY_RECORD_DATE", "EX_DIVIDEND_DATE", "ASSIGN_PROGRESS", "NOTICE_DATE")})
    row["SECURITY_CODE"] = "600519"
    payload = {"success": True, "result": {"data": [row], "pages": 1, "count": 1}}
    calls = []

    def get(*args, **kwargs):
        calls.append(1)
        return response(payload)

    monkeypatch.setattr(requests.Session, "get", get)
    if not financial:
        (tmp_path / "dividends-by-issuer").mkdir()
    with collection_runtime(2) as runtime:
        assert isinstance(runtime, CollectionRuntime)
        fetch = module.create_collector(context, runtime)
        symbol = "sh.600519" if financial else "600519"
        fetch(symbol)
        dest = (tmp_path / ("eastmoney-financial-snapshots" if financial else "dividends-by-issuer")) / "600519.json"
        original = dest.read_bytes(), coverage_path(dest).read_bytes()
        fetch(symbol)
        assert len(calls) == 1
        fetch = module.create_collector(replace(context, refresh=True), runtime)
        payload["result"]["data"][0]["SECURITY_CODE"] = "000001"
        result = fetch(symbol)
        assert (len(result) == 3) if financial else (result is False)
        assert (dest.read_bytes(), coverage_path(dest).read_bytes()) == original


def test_incompatible_runtime_fails_with_actionable_message(monkeypatch):
    import data.collection_runtime as shared

    monkeypatch.setattr(shared, "API_VERSION", 999)
    with pytest.raises(RuntimeError, match="model-src"):
        collection_runtime(2)
    from stock_datasets.sources import cache as collection_cache

    with pytest.raises(RuntimeError, match="model-src"):
        _ = collection_cache.SourceRequests


def test_offline_cache_helpers_do_not_load_collection_runtime():
    # CPU 预算与覆盖区间工具不需要创建执行器或连接。
    from stock_datasets.sources.cache import missing_ranges

    assert missing_ranges(date(2024, 1, 1), date(2024, 1, 3), []) == [(date(2024, 1, 1), date(2024, 1, 3))]

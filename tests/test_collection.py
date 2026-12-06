"""两条采集入口复用主仓执行器，保留覆盖与失败发布约束。"""
import importlib.util
import json
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests

from data.collection_runtime import CollectionRuntime
from pipeline.collection_cache import collection_runtime, coverage_path


def load_script(monkeypatch, tmp_path, name):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.syspath_prepend(str(root / "pipeline"))
    monkeypatch.setitem(sys.modules, "settings", SimpleNamespace(
        CODES=("sh.600519",), REFRESH=False, ROOT=tmp_path,
        SETTINGS={"financial_start": "2024-01-01", "end": "2024-12-31"}))
    spec = importlib.util.spec_from_file_location("collection_test_" + name, root / "pipeline" / name)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def response(payload):
    result = requests.Response()
    result.status_code = 200
    result._content = json.dumps(payload).encode()
    return result


@pytest.mark.parametrize("name", ["fetch-interface-financial.py", "fetch-issuer-dividend-history.py"])
def test_success_is_cached_and_failed_refresh_preserves_coverage(monkeypatch, tmp_path, name):
    module = load_script(monkeypatch, tmp_path, name)
    financial = name == "fetch-interface-financial.py"
    row = ({"SECUCODE": "600519.SH", "SECURITY_CODE": "600519", "CURRENCY": "CNY",
            "REPORT_DATE": "2024-12-31"} if financial else
           {key: None for key in module.FIELDS})
    row["SECURITY_CODE"] = "600519"
    payload = {"success": True, "result": {"data": [row], "pages": 1, "count": 1}}
    calls = []

    def get(*args, **kwargs):
        calls.append(1)
        return response(payload)

    monkeypatch.setattr(requests.Session, "get", get)
    if not financial:
        module.OUT.mkdir()
    with collection_runtime(2) as runtime:
        assert isinstance(runtime, CollectionRuntime)
        module.runtime = runtime
        symbol = "sh.600519" if financial else "600519"
        module.fetch(symbol)
        dest = (module.output if financial else module.OUT) / "600519.json"
        original = dest.read_bytes(), coverage_path(dest).read_bytes()
        module.fetch(symbol)
        assert len(calls) == 1
        module.REFRESH = True
        payload["result"]["data"][0]["SECURITY_CODE"] = "000001"
        result = module.fetch(symbol)
        assert (len(result) == 3) if financial else (result is False)
        assert (dest.read_bytes(), coverage_path(dest).read_bytes()) == original


def test_incompatible_runtime_fails_with_actionable_message(monkeypatch):
    import data.collection_runtime as shared

    monkeypatch.setattr(shared, "API_VERSION", 999)
    with pytest.raises(RuntimeError, match="model-src"):
        collection_runtime(2)
    from pipeline import collection_cache

    with pytest.raises(RuntimeError, match="model-src"):
        collection_cache.SourceRequests


def test_offline_cache_helpers_do_not_load_collection_runtime():
    # CPU 预算与覆盖区间工具不需要创建执行器或连接。
    from pipeline.collection_cache import missing_ranges

    assert missing_ranges(date(2024, 1, 1), date(2024, 1, 3), []) == [(date(2024, 1, 1), date(2024, 1, 3))]

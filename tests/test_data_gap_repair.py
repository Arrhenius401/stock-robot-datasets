"""构建快照中的公告证据补值。"""

import json

import pytest

from stock_datasets.compute.repairs import repair_industry_names, repair_snapshot


def test_price_to_book_uses_published_equity_and_preserves_provider_values(tmp_path):
    daily = tmp_path / "daily"
    daily.mkdir()
    quotes = daily / "sz.000001.json"
    quotes.write_text(json.dumps({
        "fields": ["date", "close", "pbMRQ", "tradestatus"],
        "rows": [["2024-04-30", "12", "0", "1"], ["2024-05-06", "12", "2.5", "1"],
                 ["2024-05-07", "12", "0", "0"]],
    }), encoding="utf-8")
    rules = {"prelisting_dividends": [], "price_to_book": [{
        "code": "000001", "disclosure": "2024-04-29", "equity": "600", "shares": 100,
        "source": "report", "share_source": "listing",
        "days": ["2024-04-30", "2024-05-06", "2024-05-07"],
    }]}
    repair_snapshot(tmp_path, rules, {"000002"})
    assert json.loads(quotes.read_bytes())["rows"][0][2] == "0"
    repair_snapshot(tmp_path, rules, {"000001"})
    assert [row[2] for row in json.loads(quotes.read_bytes())["rows"]] == ["2.000000", "2.5", "0"]
    rules["price_to_book"][0]["disclosure"] = "2024-04-30"
    with pytest.raises(ValueError, match="披露"):
        repair_snapshot(tmp_path, rules, {"000001"})


def test_industry_name_stays_within_dictionary_version(tmp_path):
    path = tmp_path / "sw-industry-coverage.json"
    path.write_text(json.dumps({"history": {
        "000001": [["2013-01-01", "2013-01-02", "420201", None],
                   ["2015-01-01", "2015-01-02", "720101", None]],
        "000002": [["2015-01-01", "2015-01-02", "720101", "原有分类"]],
    }}), encoding="utf-8")
    period = {"start": "2014-02-21", "end": "2021-07-30", "source": "dictionary",
              "names": {"420201": "交通运输", "720101": "传媒"}}

    assert repair_industry_names(tmp_path, [period], {"000001", "000002"}) == {"000001": 1}
    history = json.loads(path.read_bytes())["history"]
    assert history["000001"] == [
        ["2013-01-01", "2013-01-02", "420201", None],
        ["2015-01-01", "2015-01-02", "720101", "传媒"],
        ["2021-07-30", "2015-01-02", "720101", None],
    ]
    assert history["000002"][0][3] == "原有分类"
    assert repair_industry_names(tmp_path, [period], {"000001", "000002"}) == {}
    continuity = {**period, "include_carry_in": True}
    assert repair_industry_names(tmp_path, [continuity], {"000001"}) == {"000001": 1}
    history = json.loads(path.read_bytes())["history"]
    assert history["000001"][:3] == [
        ["2013-01-01", "2013-01-02", "420201", None],
        ["2014-02-21", "2013-01-02", "420201", "交通运输"],
        ["2015-01-01", "2015-01-02", "720101", "传媒"],
    ]
    assert repair_industry_names(tmp_path, [continuity], {"000001"}) == {}
    issuer_period = {**continuity, "start": "2013-02-01", "end": "2014-02-21",
                     "symbols": ["000001"]}
    assert repair_industry_names(tmp_path, [issuer_period], {"000001", "000002"}) == {"000001": 1}
    assert json.loads(path.read_bytes())["history"]["000001"][1] == [
        "2013-02-01", "2013-01-02", "420201", "交通运输",
    ]

"""构建快照中的公告证据补值。"""

import json

import pytest

from pipeline.data_gap_repair import repair_snapshot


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

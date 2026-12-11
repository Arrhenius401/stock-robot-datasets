"""根据输入快照解析财报披露证据和申万历史行业。"""

import json
from datetime import date

from data.a_financial_sources import _number

# 申万 2021 版修订说明第 17 页。旧代码用于当前计分模板匹配。
# https://wxweb.swsresearch.com/swsreport/2021_08/328340.pdf#page=17
legacy_industry_for_template = {
    "210101": "石油石化",
    "210201": "煤炭",
    "210202": "煤炭",
    "210401": "石油石化",
}


class FinancialEvidence:
    def __init__(self, root, settings):
        evidence = json.loads((root / "financial-evidence.json").read_bytes())
        self.names = evidence["historic_industry_names"]
        self.statuses = evidence["annual_roe_not_applicable"]
        # 旧版快照把用于评分的披露证据直接写在配置中。
        self.legacy_statuses = settings.get("annual_roe_not_applicable", {})
        self.score_status = settings.get("use_disclosed_roe_status", False)
        supplements = root / "eastmoney-announced-annual-roe.json"
        self.supplements = (
            json.loads(supplements.read_bytes()) if supplements.exists() else {}
        )
        self.mappings = {}
        self.template_fallbacks = {}
        repair_file = root / "data-gap-evidence.json"
        if repair_file.is_file():
            for record in json.loads(repair_file.read_bytes()).get(
                "scoring_template_fallbacks", ()
            ):
                start, end = record["start"], record["end"]
                if (
                    date.fromisoformat(start) >= date.fromisoformat(end)
                    or not record["source"]
                ):
                    raise ValueError("评分模板补充证据的日期或来源无效")
                intervals = self.template_fallbacks.setdefault(record["code"], [])
                if any(
                    start < item["end"] and item["start"] < end for item in intervals
                ):
                    raise ValueError(f"评分模板补充证据日期重叠 {record['code']}")
                intervals.append(record)
        mapping_file = settings.get("historical_scoring_template")
        if mapping_file:
            records = json.loads((root / mapping_file).read_bytes())
            if isinstance(records, dict):
                records = [records] if records else []
            for record in records:
                key = record["code"], record["historic_industry_code"]
                if key in self.mappings:
                    raise ValueError(f"历史行业模板记录重复 {key}")
                self.mappings[key] = record

    def industry(self, code, historic_code, industry, day=None):
        if industry is not None:
            return industry, None
        template = legacy_industry_for_template.get(historic_code)
        if template:
            return template, None
        record = self.mappings.get((code, historic_code))
        if record:
            return record["scoring_template"], record
        if day is not None:
            for record in self.template_fallbacks.get(code, ()):
                if (
                    record.get("historic_industry_code") == historic_code
                    and record["start"] <= day < record["end"]
                ):
                    return record["scoring_template"], record
        return None, None

    def annual_roe(self, code, period, notice, report, source):
        value = _number(report.get("ROEJQ"))
        supplement = self.supplements.get(code, {}).get(period)
        if value is None and supplement and supplement["notice"] == notice:
            value, source = supplement["roe_percent"], supplement["source"]
        record = self.legacy_statuses.get(code, {}).get(period) or self.statuses.get(
            code, {}
        ).get(period)
        if value is None and record and record["notice"] == notice:
            return value, source, record
        return value, source, None

    def apply_roe_status(self, code, period):
        return self.score_status or period in self.legacy_statuses.get(code, {})

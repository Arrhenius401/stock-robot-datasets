"""根据未接受的实际缺口补采，保留已完成的来源和覆盖。"""

import json
from collections import defaultdict
from contextlib import closing
from datetime import date, timedelta

from stock_datasets.runtime.files import atomic_json
from stock_datasets.snapshots.comparison import read_db
from stock_datasets.snapshots.files import fingerprint
from stock_datasets.snapshots.layout import DATABASE


def plan_retries(tasks, state, work):
    manifest = work / "manifest.json"
    if not manifest.is_file():
        return
    candidate_sha = fingerprint(manifest)
    if state.get("retry", {}).get("candidate_sha256") == candidate_sha:
        return
    with closing(read_db(work / DATABASE)) as db:
        gaps = db.execute("SELECT code,day,field,horizon FROM data_gaps")
        settings = json.loads((work / "build-config.json").read_bytes())
        plans = defaultdict(lambda: {"stocks": {}, "all": False, "prepared": False})
        price_fields = {
            "open",
            "high",
            "low",
            "close",
            "volume",
            "amount",
            "tradestatus",
            "signal_close",
            "next_open",
            "stock_return",
            "technical",
            "valuation",
            "pe_ttm",
            "pb_mrq",
        }
        for code, day, field, horizon in gaps:
            if field in {"prices", "financial", "dividends", "industry"} and not code:
                plans[field]["all"] = True
            elif (
                field == "security_identity"
                and code
                and len(code) == 6
                and code.isdigit()
            ):
                plans["reference"]["all"] = True
                plans["selection"]["all"] = True
            elif field in {"constituents", "constituent_source"}:
                plans["selection"]["all"] = True
            elif code and day:
                if field in price_fields:
                    first = last = day
                    if field in {"technical", "valuation", "pe_ttm", "pb_mrq"}:
                        first = settings["quote_start"]
                    elif (
                        field in {"next_open", "stock_return"}
                        and settings["dataset_type"] == "comprehensive"
                    ):
                        column = (
                            f"end_{int(horizon)}"
                            if field == "stock_return" and horizon
                            else "next_open_date"
                        )
                        row = db.execute(
                            f"SELECT {column} FROM daily_samples WHERE code=? AND day=?",
                            (code, day),
                        ).fetchone()
                        if row and row[0]:
                            first = last = row[0]
                        else:
                            plans["calendar"]["all"] = True
                    plans["prices"]["stocks"].setdefault(code, []).append([first, last])
                elif field in {"financial", "final", "signal"}:
                    plans["financial"]["stocks"][code] = [
                        [settings["financial_start"], settings["end"]]
                    ]
                    plans["industry"]["stocks"][code] = []
                elif field == "dividend_yield":
                    plans["dividends"]["stocks"][code] = [
                        [settings["end"], settings["end"]]
                    ]
    for stage in plans:
        state["stages"].pop(stage, None)
    state["retry"] = {"candidate_sha256": candidate_sha, "plans": dict(plans)}
    tasks.save(state)


def subtract_ranges(ranges, missing):
    result = [
        (date.fromisoformat(first), date.fromisoformat(last)) for first, last in ranges
    ]
    for lower, upper in sorted({tuple(row) for row in missing}):
        first, last = date.fromisoformat(lower), date.fromisoformat(upper)
        remaining = []
        for a, b in result:
            if b < first or a > last:
                remaining.append((a, b))
                continue
            if a < first:
                remaining.append((a, first - timedelta(days=1)))
            if b > last:
                remaining.append((last + timedelta(days=1), b))
        result = remaining
    return [[first.isoformat(), last.isoformat()] for first, last in result]


def supplement_cached_file(source, target, stage):
    if not source.is_file() or source.resolve() == target.resolve():
        return
    incoming = json.loads(source.read_bytes())
    if not target.is_file():
        target.parent.mkdir(parents=True, exist_ok=True)
        atomic_json(target, incoming)
        return
    previous = json.loads(target.read_bytes())
    if stage == "prices":
        fields = list(dict.fromkeys([*previous["fields"], *incoming["fields"]]))
        rows = {row[0]: dict(zip(previous["fields"], row)) for row in previous["rows"]}
        for row in incoming["rows"]:
            values = rows.setdefault(row[0], {})
            values.update(
                {
                    key: value
                    for key, value in zip(incoming["fields"], row)
                    if value not in (None, "")
                }
            )
        merged = {
            "fields": fields,
            "rows": [
                [rows[day].get(field, "") for field in fields] for day in sorted(rows)
            ],
        }
    elif stage == "financial":
        rows = {row["REPORT_DATE"]: row for row in previous}
        rows.update({row["REPORT_DATE"]: row for row in incoming})
        merged = [rows[key] for key in sorted(rows, reverse=True)]
    else:
        merged = incoming
    if merged != previous:
        atomic_json(target, merged)


def prepare_source_retry(tasks, state, directory, cache, stage, *, offline=False):
    plan = state.get("retry", {}).get("plans", {}).get(stage)
    if not plan:
        return None
    if not plan["prepared"]:
        folders = {
            "prices": "daily",
            "financial": "eastmoney-financial-snapshots",
            "dividends": "dividends-by-issuer",
        }
        for code, ranges in plan["stocks"].items():
            if stage not in folders:
                continue
            name = (
                f"{'sh' if code.startswith('6') else 'sz'}.{code}"
                if stage == "prices"
                else code
            )
            relative = f"{folders[stage]}/{name}.json"
            target = directory / relative
            before = fingerprint(target) if target.is_file() else None
            if offline:
                supplement_cached_file(cache / relative, target, stage)
            marker = target.parent / ".coverage" / target.name
            if marker.is_file():
                coverage = json.loads(marker.read_bytes())
                if coverage["sha256"] != before:
                    raise ValueError(
                        f"The saved coverage receipt does not match {target.name}."
                    )
                coverage["sha256"] = fingerprint(target)
                coverage["ranges"] = subtract_ranges(coverage["ranges"], ranges)
                atomic_json(marker, coverage)
        plan["prepared"] = True
        tasks.save(state)
    return None if plan["all"] else sorted(plan["stocks"])

import json
from datetime import date
from hashlib import sha256

from requests import RequestException

from stock_datasets.snapshots.layout import MEMBERSHIP, artifact, evidence_file
from stock_datasets.sources.indices.history import backfill
from stock_datasets.universe.membership import read_membership, validate_days


def historical_members(pack, cache, start, end, days, *, offline=False):
    identity = f"{pack['code']}.{pack['exchange']}"
    membership = artifact(cache, MEMBERSHIP)
    candidates = [
        cache / "index-membership-manifest.json",
        cache / "hs300-membership-evidence.json",
        evidence_file(cache, {"index_membership": identity}),
    ]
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
                raise ValueError(
                    "The historical constituent file does not match its evidence digest."
                )
            intervals = read_membership(raw)
            covered_days = [day for day in days if lower <= day <= upper]
            validate_days(intervals, evidence, covered_days)
            result = intervals, {**evidence, "validation": "frozen_membership_evidence"}
            if lower <= start <= end <= upper:
                return result
            partial.append(result)
    try:
        intervals, lower, upper, sources = backfill(
            pack["code"],
            date.fromisoformat(start),
            date.fromisoformat(end),
            cache,
            offline,
            allow_partial=True,
        )
        return intervals, {
            "index": identity,
            "coverage": [lower, upper],
            "sources": sources,
            "validation": "source_replay_and_anchor_check",
        }
    except (OSError, ValueError, RequestException) as error:
        if not partial:
            raise ValueError(
                f"Historical constituents for {identity} could not be verified for {start} through {end}. "
                "Use --current, a stock-pool file, or supported frozen local inputs."
            ) from error
        intervals, evidence = max(
            partial, key=lambda item: min(item[1]["coverage"][1], end)
        )
        return intervals, {**evidence, "retrieval_error": str(error)}

import csv
import os
import shutil
from pathlib import Path

from stock_datasets.config import PROJECT_ROOT as ROOT
from stock_datasets.snapshots.layout import (
    INDEX_EVIDENCE,
    MEMBERSHIP,
    evidence_file,
    index_identity,
    membership_file,
)
from stock_datasets.universe.membership import read_membership


def required_codes(directory, settings, pool_input=None):
    if settings.get("tracking_scope") == "full":
        return [
            f"{'sh' if code.startswith('6') else 'sz'}.{code}"
            for code in settings["symbols"]
        ]
    if pool_input:
        codes = {
            code
            for code, start, end in read_membership(pool_input[0])
            if start <= settings["end"] and (not end or end > settings["start"])
        }
    else:
        with membership_file(directory, settings).open(encoding="utf-8-sig") as source:
            codes = {
                row["code"]
                for row in csv.DictReader(source)
                if row["start_date"] <= settings["end"]
                and (not row["end_date"] or row["end_date"] > settings["start"])
            }
    return [
        f"{'sh' if code.startswith('6') else 'sz'}.{code}" for code in sorted(codes)
    ]


def stage_financial_evidence(folder):
    evidence = folder / "financial-evidence.json"
    if not evidence.exists():
        shutil.copy2(ROOT / "config" / evidence.name, evidence)


def stage_input(cache, work, settings, pool_input=None):
    if work.is_relative_to(cache):
        raise ValueError("构建输出目录不能位于输入缓存中")
    internal = cache.parent == work
    stats = {"copied_files": 0, "copied_bytes": 0, "linked_files": 0, "linked_bytes": 0}

    def stage_file(source, destination):
        size = Path(source).stat().st_size
        if internal:
            # 仅复用本次构建私有快照。外部缓存更新不能改变已生成的数据集。
            try:
                os.link(source, destination)
            except OSError:
                pass
            else:
                stats["linked_files"] += 1
                stats["linked_bytes"] += size
                return
        shutil.copy2(source, destination)
        stats["copied_files"] += 1
        stats["copied_bytes"] += size

    market_codes = required_codes(cache, settings, pool_input)
    security_codes = [code.split(".")[1] for code in market_codes]
    for directory, names in (
        ("daily", [settings["benchmark"], *market_codes]),
        ("eastmoney-financial-snapshots", security_codes),
        ("dividends-by-issuer", security_codes),
    ):
        for code in names:
            for parent in (Path(directory), Path(directory) / ".coverage"):
                relative = parent / f"{code}.json"
                if (cache / relative).is_file():
                    (work / parent).mkdir(parents=True, exist_ok=True)
                    stage_file(cache / relative, work / relative)
    file_names = {
        "baostock-listing.json",
        "sw-industry-coverage.json",
        "eastmoney-announced-annual-roe.json",
        "financial-evidence.json",
        "corporate-actions.json",
        "verified-prelisting-dividends.json",
        "data-gap-evidence.json",
        "data-gap-repair-audit.json",
        "trading-calendar.json",
        "label-calendar.json",
        "label-cutoff.json",
        settings.get("historical_scoring_template"),
        settings.get("negative_valuation_proofs"),
        "selection.json",
        "current-constituents.json",
        "collection-provenance.json",
        "request.json",
        "pool-source.txt",
        "pool-source.json",
        "industry-sources.json",
    }
    for name in sorted(file_names - {None}):
        if Path(name).name != name:
            raise ValueError(f"输入文件须位于缓存根目录：{name}")
        if (cache / name).is_file():
            stage_file(cache / name, work / name)
    stage_financial_evidence(work)
    if not (work / "corporate-actions.json").exists():
        shutil.copy2(
            ROOT / "config/corporate-actions.json", work / "corporate-actions.json"
        )
    if pool_input:
        raw, manifest = pool_input
        (work / MEMBERSHIP).write_bytes(raw)
        (work / INDEX_EVIDENCE).write_bytes(manifest)
    else:
        stage_file(membership_file(cache, settings), work / MEMBERSHIP)
        if index_identity(settings) and not settings.get("fixed_pool"):
            stage_file(evidence_file(cache, settings), work / INDEX_EVIDENCE)
    settings["membership"] = MEMBERSHIP
    return stats

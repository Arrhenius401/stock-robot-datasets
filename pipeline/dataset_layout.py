"""构建目录约定及旧快照的读取兼容。"""

import json
from pathlib import Path

CONFIG_DIR = Path(__file__).resolve().parents[1] / "config"
DATABASE = "training.sqlite"
MEMBERSHIP = "membership.csv"
CANDIDATES_MANIFEST = "daily-candidates-manifest.json"
RELEASE_AUDIT = "release-audit.json"
INDEX_EVIDENCE = "index-membership-manifest.json"
LEGACY_NAMES = {
    DATABASE: "hs300-daily-interface-candidates.sqlite",
    MEMBERSHIP: "csi300_membership_intervals.csv",
    CANDIDATES_MANIFEST: "hs300-daily-candidates-manifest.json",
    RELEASE_AUDIT: "hs300-daily-interface-release-audit.json",
}


def registry():
    return json.loads((CONFIG_DIR / "datasets.json").read_bytes())


def artifact(directory, name):
    current = directory / name
    if current.is_file() or name not in LEGACY_NAMES:
        return current
    legacy = directory / LEGACY_NAMES[name]
    return legacy if legacy.is_file() else current


def membership_file(directory, settings):
    configured = settings.get("membership", MEMBERSHIP)
    if Path(configured).name != configured:
        raise ValueError("成分文件名须位于输入根目录")
    path = directory / configured
    if path.is_file() or configured not in (MEMBERSHIP, LEGACY_NAMES[MEMBERSHIP]):
        return path
    return artifact(directory, MEMBERSHIP)


def index_identity(settings):
    if settings.get("index_membership"):
        return settings["index_membership"]
    # 旧版的参考指数与基准日线对应，已有快照通过它保留原身份。
    if settings.get("reference_hs300"):
        market, code = settings["benchmark"].split(".")
        exchange = {"sh": "XSHG", "sz": "XSHE"}[market]
        return f"{code}.{exchange}"
    return None


def evidence_file(directory, settings):
    local = directory / INDEX_EVIDENCE
    index = index_identity(settings)
    if local.is_file() or not index:
        return local
    return CONFIG_DIR / "index-evidence" / f"{index.split('.')[0]}.json"

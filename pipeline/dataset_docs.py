"""从已登记的 SQLite 快照生成数据集介绍。"""

import json
import os
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile

from .dataset_layout import (
    INDEX_EVIDENCE,
    RELEASE_AUDIT,
    artifact,
    index_identity,
    registry,
)


def markdown_link(label, path, page):
    relative = Path(os.path.relpath(path, page.parent)).as_posix()
    return f"[{label}](<{relative}>)"


def render_dataset(entry, directory, page):
    database = (directory / entry["database"]).resolve()
    manifest_path = (directory / entry["manifest"]).resolve()
    manifest = json.loads(manifest_path.read_bytes())
    snapshot = database.parent
    settings = manifest["settings"]
    membership_path = snapshot / INDEX_EVIDENCE
    if membership_path.is_file():
        membership = json.loads(membership_path.read_bytes())
        name = membership["name"]
        code = membership["index"].split(".")[0]
    else:
        definition = registry()["datasets"].get(entry["index"], {})
        name = entry.get("name") or definition.get("name", entry["index"])
        identity = index_identity(settings) or definition.get("index", entry["index"])
        code = entry.get("code") or identity.split(".")[0]
    title = f"{name}（{code}）" if name != code else name

    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        first, last, days, stocks, observations = db.execute("""
            SELECT min(day),max(day),count(DISTINCT day),count(DISTINCT code),count(*)
            FROM daily_samples WHERE can_open_position
        """).fetchone()
        # 旧库先判跨分界、再判评分完整性。重新核对跨界行的评分和股息率。
        statistics = {h: (a, b, e, n) for h, a, b, e, n in db.execute("""
            SELECT c.horizon,min(c.day),max(c.day),max(c.end_day),count(*)
            FROM training_candidates c
            WHERE c.status='eligible' OR (
                c.status='overlaps_holdout' AND c.signal_close IS NOT NULL
                AND c.end_day > c.day AND c.stock_return IS NOT NULL
                AND c.financial IS NOT NULL AND c.technical IS NOT NULL
                AND c.valuation IS NOT NULL AND c.final IS NOT NULL AND c.signal IS NOT NULL
                AND c.dividend_yield IS NOT NULL AND EXISTS (
                    SELECT 1 FROM verified_daily_scores s
                    WHERE s.code=c.code AND s.day=c.day AND s.fingerprint IS NOT NULL
                )
            )
            GROUP BY c.horizon
        """)}
    horizons = settings["horizons"]
    table = "\n".join(
        f"| {h} | {a or '—'} | {b or '—'} | {end or '—'} | {n:,} |"
        for h in horizons
        for a, b, end, n in (statistics.get(h, (None, None, None, 0)),)
    )
    total = sum(row[-1] for row in statistics.values())
    audit_path = artifact(snapshot, RELEASE_AUDIT)
    audit = json.loads(audit_path.read_bytes()) if audit_path.is_file() else None
    if audit is None:
        quality = "该快照暂无发布审计报告。"
    elif audit["release_ready"]:
        quality = "该快照通过了构建时的发布审计。"
    else:
        quality = "发布审计记录了以下待处理事项。" + "、".join(audit["release_blockers"]) + "。"
    if audit and audit.get("point_in_time_eligibility"):
        quality += (
            "审计按该快照当时的入选条件统计财报版本覆盖，"
            "见报告中的 `point_in_time_eligibility`。"
        )
    if audit is not None:
        quality += " " + markdown_link("发布审计", audit_path, page)
    cutoff_path = snapshot / "label-cutoff.json"
    cutoff = manifest.get("last_observed_quote")
    if cutoff is None:
        cutoff = json.loads(cutoff_path.read_bytes())["through"] if cutoff_path.is_file() else settings["quote_end"]
    references = [("构建清单", manifest_path)]
    for label, path in (
        ("成分核对记录", membership_path),
        ("旧版成分核对记录", snapshot / "csi300-reconstruction-validation.json"),
        ("构建配置", next((snapshot / name for name in (
            "build-config.json", "index-build-config.json", "base-config.json",
        ) if (snapshot / name).is_file()), snapshot / "base-config.json")),
        ("数据来源与文件摘要", snapshot / "sources.json"),
        ("数据缺口修复审计", snapshot / "data-gap-repair-audit.json"),
    ):
        if path.is_file():
            references.append((label, path))
    evidence_links = " · ".join(markdown_link(label, path, page) for label, path in references)
    legacy_note = ""
    if settings.get("holdout_start"):
        legacy_note = (
            "\n这份快照的 `training_samples` 带有当时的固定日期筛选。"
            "表中的样本数包含跨过旧分界日且资料齐全的样本。"
            "重新划分训练和验证样本时，请使用 README 中的 Python 接口。\n"
        )
    return title, f"""<!-- 由 dataset.py docs 生成。 -->

# {title}历史成分训练数据集

## 当前快照

取样、训练划分和字段含义见 [读取数据](../../README.md#读取数据)。

| 项目 | 覆盖范围 |
|---|---|
| 快照 | {entry.get("version", snapshot.name)} |
| 观察日 | {first or '—'} 至 {last or '—'}，共 {days:,} 个交易日 |
| 股票范围 | {stocks:,} 只股票，共 {observations:,} 条成分观察记录 |
| 收益标签所用行情 | 截至 {cutoff} |
| 各期限可用样本合计 | {total:,} 条 |
| SQLite | {markdown_link("数据库", database, page)} |

## 各期限的可用样本

观察日是模型使用当天收盘特征的日期。标签结束日是计算实际收益用到的最后一个交易日。下表统计每个期限所有资料齐全的样本，训练时再选择日期范围。

| 预测期限（交易日） | 首个观察日 | 最后观察日 | 最晚标签结束日 | 可用样本数 |
|---:|---|---|---|---:|
{table}
{legacy_note}
## 审计和来源

{quality}

观察日历与个股日线来自 BaoStock，财报来自东方财富。成分核对及补值证据随快照保存。

{evidence_links}

重建这份数据集时，先看 [构建数据](../../README.md#构建数据)。发布和复现命令见 [进阶操作](../../README.md#进阶操作)。
"""


def write_page(path, contents):
    payload = contents.encode("utf-8")
    if path.is_file() and path.read_bytes() == payload:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".part", delete=False) as stream:
        temporary = Path(stream.name)
        stream.write(payload)
    try:
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def generate_docs(catalog, root):
    catalog = catalog.resolve()
    document = json.loads(catalog.read_bytes())
    readme = root / "README.md"
    original = readme.read_text(encoding="utf-8")
    marker = re.compile(r"<!-- datasets:start -->.*?<!-- datasets:end -->", re.DOTALL)
    if len(marker.findall(original)) != 1:
        raise ValueError(f"{readme} 缺少唯一的数据集目录标记")
    pages = {}
    links = []
    for entry in document["datasets"]:
        slug = entry["index"]
        page = root / "docs" / "datasets" / f"{slug}.md"
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", slug) or page in pages:
            raise ValueError(f"{catalog} 包含重复或无效的数据集标识 {slug!r}")
        try:
            title, pages[page] = render_dataset(entry, catalog.parent, page)
        except (OSError, ValueError, KeyError, sqlite3.Error) as error:
            raise ValueError(f"生成 {slug} 文档失败，输入为 {entry.get('database', catalog)}：{error}") from error
        links.append("- " + markdown_link(title, page, readme))
    if not pages:
        raise ValueError(f"{catalog} 未登记数据集")
    block = "<!-- datasets:start -->\n\n" + "\n".join(links) + "\n\n<!-- datasets:end -->"
    pages[readme] = marker.sub(lambda _: block, original)
    for path, contents in pages.items():
        write_page(path, contents)
    return len(links)

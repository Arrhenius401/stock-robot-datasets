"""从已登记的 SQLite 快照生成数据集介绍。"""

import json
import os
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile


def markdown_link(label, path, page):
    relative = Path(os.path.relpath(path, page.parent)).as_posix()
    return f"[{label}](<{relative}>)"


def render_dataset(entry, directory, page):
    database = (directory / entry["database"]).resolve()
    manifest_path = (directory / entry["manifest"]).resolve()
    manifest = json.loads(manifest_path.read_bytes())
    snapshot = database.parent
    settings = manifest["settings"]
    membership_path = snapshot / "index-membership-manifest.json"
    if membership_path.is_file():
        membership = json.loads(membership_path.read_bytes())
        name = membership["name"]
        code = membership["index"].split(".")[0]
    elif entry["index"] == "hs300":
        name, code = "沪深 300", "000300"
        membership_path = snapshot / "csi300-reconstruction-validation.json"
    else:
        name, code = entry.get("name", entry["index"]), entry.get("code", entry["index"])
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
    audit_path = snapshot / "hs300-daily-interface-release-audit.json"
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
            "下例直接按样本质量与本次实验的日期取数。表中的样本数包含跨过旧分界日且资料齐全的样本。\n"
        )
    return title, f"""<!-- 由 dataset.py docs 生成。 -->

# {title}历史成分训练数据集

## 1. 数据集概览

数据集提供历史成分股的收盘特征和未来价格收益。每条可用样本对应一只股票、一个观察日和一个预测期限。

| 项目 | 覆盖范围 |
|---|---|
| 快照 | {entry.get("version", snapshot.name)} |
| 观察日 | {first or '—'} 至 {last or '—'}，共 {days:,} 个交易日 |
| 股票范围 | {stocks:,} 只股票，共 {observations:,} 条成分观察记录 |
| 收益标签所用行情 | 截至 {cutoff} |
| 各期限可用样本合计 | {total:,} 条 |
| SQLite | {markdown_link("数据库", database, page)} |

## 2. 时间覆盖与样本规模

观察日是模型使用当天收盘特征的日期。标签结束日是计算实际收益用到的最后一个交易日。下表统计每个期限所有资料齐全的样本，训练时再选择日期范围。

| 预测期限（交易日） | 首个观察日 | 最后观察日 | 最晚标签结束日 | 可用样本数 |
|---:|---|---|---|---:|
{table}

## 3. 数据访问与样本查询

在 Stock Robot 的项目环境中导入 `backtest.daily_dataset`。以下示例选择 {horizons[0]} 个交易日作为预测期限，将 2025-01-01 及以后的观察留作验证。
{legacy_note}
```python
from pathlib import Path
from backtest.daily_dataset import load_model_samples, load_training

database = Path("此快照的 SQLite 路径")
boundary = "2025-01-01"
horizons = ({horizons[0]},)
training, _ = load_training(database, boundary=boundary, horizons=horizons)
validation = load_model_samples(database, start=boundary, horizons=horizons)
```

训练样本的标签在分界日前结束。留出样本从分界日开始观察。分界日前观察、标签在分界日当天或之后才结束的样本会跨过分界，本次实验跳过这些样本。训练时用估值、股息率和评分等特征预测 `return_{horizons[0]}`。评估时把留出样本的同一组特征输入训练好的模型，再把预测值与这批样本的实际收益比较。

## 4. 特征定义与收益标签口径

- `pe_ttm`、`pb_mrq` 和 `dividend_yield` 是观察日的市盈率、市净率与股息率。`financial`、`technical`、`valuation` 分别为财务、技术和估值评分。
- 标签按观察日后的第一个交易日开盘价和第 N 个交易日收盘价计算。以 10 元开盘、11 元收盘为例，价格收益为 `11 ÷ 10 − 1 = 0.10`。现金分红、送转调整和交易成本均在计算范围之外。
- 财报从披露后的下一个交易日纳入。样本采用供应商在构建时返回的数值，其中可能包含观察日之后的修订。

## 5. 数据质量与使用限制

{quality}

停牌、退市、评分资料不足或缺少期末价格会影响样本入选。可在 `training_candidates` 中按股票代码、观察日和期限查看 `status`。要求使用观察日当时可见的财报版本时，可按读取结果的 `point_in_time_status` 筛选。

## 6. 数据来源与复现

观察日历与个股日线来自 BaoStock，财报来自东方财富。成分与补值来源见快照保存的记录。复现实验时记录快照、预测期限和分界日。

{evidence_links}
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

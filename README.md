# 用 A 股历史数据训练收益预测模型

给程序一份股票名单和一段历史日期，它会生成一个 SQLite 数据库。每条训练样本回答一个问题：用某天收盘时的行情、估值和评分作判断，这只股票随后 20、40、60、120 或 250 个交易日的价格涨了多少？

## 已登记的数据集

<!-- datasets:start -->

- [沪深 300（000300）](<docs/datasets/hs300.md>)
- [红利低波（H30269）](<docs/datasets/h30269.md>)

<!-- datasets:end -->

训练时从 `local/datasets/catalog.json` 读取当前 SQLite 路径。切换当前数据集后，运行 `python dataset.py docs` 更新这里的样本统计和数据集介绍。

## 运行环境

在本仓库根目录运行下文的命令。只从已有快照构建基础库时，使用 Python 3.11 及以上即可。采集或评分时，使用已安装 Stock Robot 和相关依赖的环境，并把 `--model-src` 指向兼容主仓的 `src/`。主仓中的开发环境及安装步骤见[开发与维护](https://github.com/Arrhenius401/stock_robot/blob/main/docs/开发与维护.md)。

下文的 `python` 指所选环境中的解释器。激活环境后可以原样运行，也可以把 `python` 换成解释器的完整路径。Windows 的项目虚拟环境通常使用 `.venv/Scripts/python.exe`，Linux 使用 `.venv/bin/python`。`../stock_robot/src` 是两仓并排时的示例路径，可以换成你的实际路径。

## 先建基础库，按实验选择评分

在仓库根目录用已有的本地数据运行以下命令。基础构建依赖原始数据快照，使用 Python 标准库；默认沪深 300 五期限配置，也支持下文的自选名单和日期参数。

```text
python dataset.py base --cache local/cache --output local/base-builds
```

打开终端打印的构建目录中的 `base.sqlite`。以下查询从行情样本读取所有可用的 20 日收益标签。

```sql
SELECT p.code, p.day, p.signal_close, f.volume, p.end_day, p.stock_return
FROM price_samples p JOIN observation_facts f USING (code, day)
WHERE p.horizon = 20
ORDER BY p.code, p.day;
```

需要规则评分时，将下例中的目录换成上一步打印的路径。`score` 验证基础库及快照清单，创建独立的带评分数据库。可用 `--reuse-scores-from` 指定同类旧库以按输入指纹复用。构建清单记录实际工作进程数。

```text
python dataset.py score --base "local/base-builds/你的构建目录" --model-src "../stock_robot/src" --cpu-workers auto
```

如果要在同一份基础库上研究不同的信号阈值，可为 `score` 增加 `--score-config thresholds.json`。例如，文件内容可以是 `{"thresholds":{"attack":8,"watch":5}}`。评分目录里的 `score-config.json` 和 `model-source/` 保存这一次实际使用的配置及模型源码。基础配置可省略 `thresholds`。

`--cpu-workers auto` 按当前进程可使用的逻辑 CPU 数设置预算，自动档最多使用 8 个进程。也可指定 `--cpu-workers 4` 设置上限。评分清单记录实际工作进程、批次及复用行数。行情采集复用 BaoStock 登录会话，财报和分红采集按数据源限制网络请求频率。 采集命令现在复用主仓公共执行接口 v1；请使用包含该接口的主仓源码，或用 `--model-src` 指向兼容目录。离线评分仍可使用旧的冻结源码，CPU 探测、预算和进程池规则保持不变。

在新的带评分库中，按选定的模型指纹关联观察日。下面用 SQLite 绑定参数 `:fingerprint` 选择 `interface-daily-models.json` 中的模型，旧实验可直接读取原有的 `training_samples`。

```sql
SELECT p.code, p.day, p.stock_return, s.final, s.signal
FROM price_samples p JOIN verified_daily_scores s USING (code, day)
WHERE p.horizon = 20 AND s.fingerprint = :fingerprint
ORDER BY p.code, p.day;
```

## 用自己的股票名单生成训练库

准备有权使用的证券基本资料、历史行业和评分所需资料，放在 `local/cache/`。首次构建真实训练库需要这些输入。

新建 UTF-8 文本文件 `symbols.txt`，每行写一个六位代码，保留开头的零。例如：

```text
000001
600926
```

下面的命令取 2019 至 2024 年的观察日。重复代码只计算一次，上市前的日期会跳过。目前支持沪深 A 股。

```text
python dataset.py build --symbols symbols.txt --start 2019-01-01 --end 2024-12-31 --model-src "../stock_robot/src"
```

程序会复用本地资料并尝试补采缺项。只使用已有资料时，加上 `--offline`。每次构建会在 `local/builds/` 下创建独立目录，终端会打印实际路径。

## 打开数据库，取出模型要学的样本

用 SQLite 工具打开构建目录里的 `training.sqlite`，选择 `training_samples`。一行对应一只股票、一个观察日和一个预测期限。同一观察日可以有多行，它们共用当天的特征，各自有一个未来收益标签。

| 字段 | 怎么读 |
|---|---|
| `code`、`day` | 股票代码、观察日。观察时点是当天收盘。 |
| `signal_close`、`pe_ttm`、`pb_mrq`、`dividend_yield` | 当日收盘价、市盈率、市净率、股息率。 |
| `financial`、`technical`、`valuation` | Stock Robot 的财务、技术、估值评分。 |
| `final`、`signal` | 综合评分和当天的信号。 |
| `horizon`、`end_day` | 预测的交易日数、标签使用的最后一个交易日。 |
| `stock_return` | 个股自身的价格收益率。0.10 表示上涨 10%。 |

例如，观察日之后第一个交易日以 10 元开盘，第 20 个交易日以 11 元收盘，20 日标签就是 `11 / 10 - 1 = 0.10`。计算使用个股不复权价格，未计入现金分红和送转股份。沪深 300 行情用于确定交易日期。

开始训练时选择预测期限和留出分界日。例如选择 120 个交易日和 `2025-01-01`，可用下列查询读取训练样本。用三项评分作为模型输入，用 `stock_return` 作为预测目标。

```sql
SELECT code, day, financial, technical, valuation, stock_return
FROM training_samples
WHERE horizon = 120 AND end_day < '2025-01-01'
ORDER BY code, day;
```

验证同一个模型时仍选择 120 个交易日，按 `day >= '2025-01-01'` 取留出样本，再用 `stock_return` 评价预测结果。分界日前观察、分界日当天或之后才结束的标签会跨过分界，因此本次实验的两个集合都跳过这些行。新构建的 `training_samples` 保留这些可用样本，换分界日时可重新使用。旧快照的冻结视图包含当时的筛选口径，读取旧库时可使用 Stock Robot 的 `backtest.daily_dataset` 取数入口。

财报特征采用东方财富提供的数值，从披露后的下一个交易日起使用。供应商后续修订可能反映在返回值中。接口更新时间用于审计。

## 给已有快照补一个字段

有具体字段需要补历史数据时，实现 `FieldSource.load(snapshot, code, days)`，再在 Python 中调用 `backfill`。每次调用适配器时会传入只读的 SQLite 连接、一只股票的代码及其目标观察日。适配器可以读取快照、计算数据或向数据源取数。 [接口定义](pipeline/field_backfill.py)

每个结果用 `FieldValue(day, value, available_on)` 表示。日期用 Python 的 `date` 对象，值可以是整数、有限浮点数或文本。若数据在某日收盘后才发布，最早可用日填下一次可用于训练的观察日。遇到缺值可以省略该日。重复或超出请求范围的日期、观察日后才可用的值以及适配器异常都会回滚本次写入。

```python
from pathlib import Path

from pipeline.field_backfill import backfill

# adapter 是为目标字段实现的 FieldSource 实例。
coverage = backfill(
    Path("path/to/snapshot.sqlite"),
    Path("path/to/features.sqlite"),
    adapter,
    field="example_field",
    version="v1",
    source="计算口径或数据来源",
)
print(coverage.filled_rows, coverage.target_rows, coverage.missing_rows)
```

省略 `start`、`end` 时处理快照中的全部观察日，传入 `date` 可限定范围，两端都包含。特征库以 SHA-256 绑定原快照，并在 `feature_versions` 中记录字段、版本、来源、日期范围及覆盖行数。相同字段版本只能写入一次。数据源或计算口径变化后，给该字段指定一个新版本。

读取原快照时，用 SQLite 的 `ATTACH` 加载特征库，按股票与观察日关联，再指定字段和版本。以下查询保留样本行，特征缺失时 `value` 为 `NULL`。使用基础库时，可以将 `training_samples` 换为 `price_samples`。

```sql
ATTACH DATABASE 'path/to/features.sqlite' AS features;
SELECT s.code, s.day, s.horizon, s.stock_return, f.value
FROM training_samples AS s
LEFT JOIN features.feature_values AS f
  ON f.code = s.code AND f.day = s.day
 AND f.field = 'example_field' AND f.version = 'v1';
```

## 查找缺少的样本

某只股票完全没有记录时，先看构建目录的 `manifest.json`，其中的 `settings.rejected` 列出未被接受的代码。股票已被接受时，在 `training_candidates` 里按 `code`、`day` 和 `horizon` 查 `status`。

- 停牌或缺少期末价格时，相应期限的收益可能无法计算。已有 20 日行情时，即使缺少 250 日行情，仍可保留符合条件的短期样本。
- 评分资料不全时，可在候选记录中查看原因。历史行业资料的缺口也会写入构建清单。

`--end` 指定最后一个观察日。为了计算这个观察日对应的标签，程序还需要之后相应期限的行情。

## 用指数选股票

要找到某段时间内曾进入一个指数的股票，用前面选定的 Python 环境运行：

```text
python index_pool.py --index 399006 --start 2024-01-01 --end 2024-12-31
```

每次运行都在 `local/index-pools/` 下新建目录。把其中的 `symbols.txt` 传给训练命令的 `--symbols`，得到的是整个历史区间的**固定股票池**。若研究某一天的实际成分，应查看 `membership.csv` 中每只股票的起止日期。调出日当天已离开指数，空结束日期表示截至资料覆盖的最后一天仍在池内。

程序会尝试读取国证历史调样表并与月末名单核对，也能通过公开公告目录定位交易所原件，按生效日还原科创 50 等有资料的指数。单日快照只覆盖表中注明的日期。资料不足以还原所选区间时，程序会报告缺口。导出成功后，`manifest.json` 记录来源和覆盖日期，`--offline` 可复用已保存的资料。

指数可直接输入代码。主仓与本仓并排存放时，也可以使用主仓目录中的名称或别名，或用 `--catalog` 指定自己的指数目录。开发版还附有红利低波在 2025-11-28 至 2026-12-03 的调样记录，可用 `--index 红利低波` 选择。

### 用历史成分构建数据集

使用 `index_pool.py` 导出目标日期。随命令提供 `--evidence 证据.json`，用于核对成分覆盖区间、每日数量和独立名单。证据文件包含以下字段。

| 字段 | 填写内容 |
|---|---|
| `coverage` | 两个日期，依次为来源已覆盖的起日和止日，均包含当天。 |
| `expected_size` | 每个交易日的预期成分数。 |
| `checks` | 独立名单数组，每项含 `day`、`members`（六位代码数组）和 `source`（原件或可追溯的来源）。请求区间内至少要有一份。 |
| `exceptions` | 可省略。按日期记录 `size` 和 `source`，用于公告确认的临时成分数变化。 |
| `sources` | 可省略。补充成分区间来源及其摘要。 |

默认沿用指数档案和公开来源。也可加 `--membership-file 成分.csv` 导入现有文件。CSV 包含 `code,start_date,end_date` 三列，调出日不属于该股票的成分区间，仍在池内的记录留空结束日。只有在需要逐股补录时才传入 `--sina-universe 股票.txt`，清单每行一个沪深 A 股代码。新浪使用最多 4 个请求线程，已缓存的证券可用 `--offline` 重放。导出时默认读取缓存中的沪深 300 日线作为交易日历，也可加 `--calendar 基准日线.json` 指定日历。导出日历须覆盖请求区间的两端，建库会将基准行情的交易日与导出清单逐日比对。

把导出的**目录**传给数据集命令，并提供起止日期一致的构建配置。可以从 `config/hs300.json` 复制配置，按研究区间调整观察日和行情起止。目录内的成分 CSV 与来源清单会一起写入构建快照。

```text
python dataset.py collect --config 指数构建.json --index-pool "导出的指数目录" --model-src "../stock_robot/src"
python dataset.py base --config 指数构建.json --index-pool "导出的指数目录"
```

`base` 的发布指针给出 SQLite 路径。需要规则分数时，再对该基础库执行 `python dataset.py score --base "基础构建目录" --model-src "../stock_robot/src" --cpu-workers auto`。成分缺档或独立名单冲突会在导出或基础库验收时报出日期。BaoStock 采集失败时会列出未完成的证券和日期区间，修复连接后可重跑原命令。

构建时加上 `--repair-evidence config/data-gap-evidence.json`，可应用已核验的分红和历史市净率修复。同一份证据可以用于不同股票池，构建只处理当前股票池内的证券。原始缓存保留原始记录，构建目录中的 `data-gap-repair-audit.json` 记录本次应用的证据和计算结果。用构建快照重跑时，入口会读取其中保存的 `data-gap-evidence.json`。

如需补入申万行业历史，加上 `--sw-industry-source 工作簿目录`，目录中放置申万发布的 `StockClassifyUse_stock.xls` 和 `SwClassCode_2021.xls`。入口保留已有行业区间，补入原先缺失的历史记录，并随构建保存工作簿。补值证据中的旧版行业字典只用于相应版本内的历史记录。

### 重建和发布当前数据集

当前构建配置分别是 `config/hs300.json` 和 `config/h30269.json`，两份都提供 20、40、60、120 和 250 日收益。`--dataset` 默认读取 `local/datasets/<数据集>/inputs/`，其中应有成分记录和核验清单、行情、财报、分红及补值证据。`--cache` 可指定另一份输入。新建或延长指数历史观察区间时，用上文的 `--index-pool` 提供核对过的每日成分。历史实验配置保存在 `config/legacy/`。

```text
python dataset.py build --dataset hs300 --model-src "../stock_robot/src"
python dataset.py publish --dataset hs300 --candidate "构建输出的SQLite路径"
python dataset.py docs
```

`build` 生成候选库与构建清单。`publish` 核验候选库和输入摘要、发布审计，并逐行检查当前快照已有的样本和非空字段。新增观察日或新到期标签有未解释的缺口时，命令列出示例并保留原来的当前快照。通过后，目录指针切换到候选 SQLite。已被实验或回填特征库引用的快照应保留。

行情截止日以配置的 `quote_end` 为上限。输入中提供 `label-cutoff.json` 时，使用其中更早的 `through`。随输入提供已核验的 `label-calendar.json`，可标明尚未到期的标签日期。行情更新后，先同步截止日和日历，再构建候选库。

## 离线复现一次构建

保留完整构建目录和当时使用的 Stock Robot 评分源码。`snapshot/` 保存了该次固定股票池构建所用的输入和配置。将下面的路径换成终端打印的目录：

```text
python dataset.py reproduce --config "local/builds/你的构建目录/snapshot/fixed-config.json" --cache "local/builds/你的构建目录/snapshot" --baseline "local/builds/你的构建目录/training.sqlite" --model-src "../stock_robot/src"
```

程序另建数据库，逐行与原库比较。打开新构建的 `manifest.json`，检查 `comparison` 下各项的 `differences`。全部为 0 表示所比较的记录一致。

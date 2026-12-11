# Stock Robot 数据仓

指定沪深 A 股指数或股票池及日期区间，生成可复现的 SQLite 数据集，并可导出 CSV 或 XLSX。默认综合集包含行情、估值、财务、规则评分，以及未来 **20、40、60、120、250 个交易日**的价格收益标签；也可只构建行情集。

[现有数据集](#现有数据集) · [读取数据](#读取数据) · [构建数据](#构建数据) · [进阶操作](#进阶操作)

## 现有数据集

<!-- datasets:start -->

- [沪深 300（000300）](<docs/datasets/hs300.md>)
- [红利低波（H30269）](<docs/datasets/h30269.md>)

<!-- datasets:end -->

点击数据集查看覆盖日期、样本数和审计。训练时从本地 `local/datasets/catalog.json` 找到对应条目，打开 `database` 指向的 SQLite。路径相对于目录清单所在位置。刚克隆仓库时，可以准备一份已有快照，或用本地输入建库。

## 读取数据

综合集的 `training_samples` 每行是一只股票、一个观察日和一个预测期限。新入口不预设开发集或留出集，使用者自行划分。下面的查询以 **2025-01-01** 划分数据，取 **120 日**预测的训练样本。

```sql
SELECT code, day, financial, technical, valuation, stock_return
FROM training_samples
WHERE horizon = 120 AND end_day < '2025-01-01'
ORDER BY code, day;
```

验证集沿用同一期限，以 `day >= '2025-01-01'` 筛选。观察日在分界日前、标签在分界日当天或之后结束的样本，两组都跳过。

<details>
<summary>字段含义、Python 取样和缺失排查</summary>

| 字段 | 含义 |
|---|---|
| `code`、`day` | 股票代码、观察日。观察时点是当天收盘。 |
| `signal_close`、`pe_ttm`、`pb_mrq`、`dividend_yield` | 收盘价、市盈率、市净率、股息率。 |
| `financial`、`technical`、`valuation`、`final`、`signal` | 财务、技术、估值及综合评分和当日信号。 |
| `horizon`、`end_day`、`stock_return` | 期限、标签结束日、个股价格收益率。 |

收益用观察日后第一个交易日的开盘价和第 N 个交易日的收盘价计算。例如 10 元开盘、11 元收盘，收益为 `11 / 10 - 1 = 0.10`。个股使用不复权价格，现金分红、送转股份和交易成本均在计算范围之外。

财报从披露后的下一个交易日起使用。东方财富在构建时返回的数值可能包含后续修订。需要核验历史可用版本时，可按 Python 读取结果的 `point_in_time_status` 筛选。

旧快照的 `training_samples` 可能带有旧的分界筛选。用 Stock Robot 的读取接口，可以为当次实验重新指定分界日。

```python
from pathlib import Path

from backtest.daily_dataset import load_model_samples, load_training

database = Path("实际的 SQLite 路径")
boundary = "2025-01-01"
horizons = (120,)
training, _ = load_training(database, boundary=boundary, horizons=horizons)
validation = load_model_samples(database, start=boundary, horizons=horizons)
```

这个接口返回的 120 日标签列为 `return_120`。记录快照、期限和分界日，以便复现实验。

- **整只股票缺失**。查构建清单 `manifest.json`。自选股票池中，`settings.rejected` 列出未接受的代码。
- **个别日期或期限缺失**。按 `code`、`day`、`horizon` 查询 `training_candidates.status`。停牌、退市、缺评分或标签未到期都可能影响入选。
- **长周期缺失**。先核对观察期结束后的行情是否足够。短周期资料齐全的样本仍可入选。

</details>

## 构建数据

在仓库根目录、安装了 Stock Robot 的 Python 环境中运行。Windows 可直接使用 `../stock_robot/.venv/Scripts/python.exe`。综合评分默认选择 `local/model/src`，没有时使用已安装模型；需要指定版本时传 `--model-src ../stock_robot/src`。[主仓环境说明](https://github.com/Arrhenius401/stock_robot/blob/main/docs/开发与维护.md)

代码采用 `src/stock_datasets/` 包布局。首次使用或切换到此版本后，在已有项目环境中执行一次可编辑安装，使测试和工作进程都能导入同一份源码。本机使用已有的 uv：

```text
uv pip install --python ../stock_robot/.venv/Scripts/python.exe -e . --no-deps --no-build-isolation
```

已有 pip 的环境也可运行 `python -m pip install -e . --no-deps --no-build-isolation`。这里复用已准备好的 Stock Robot 和采集依赖，不升级环境。两个根目录脚本继续作为兼容命令入口；快照中的入口优先加载其归档源码，无须将每份快照重新安装到环境中。

构建2022—2024年的创业板指综合集：

```text
python dataset.py build --index 399006 --start 2022-01-01 --end 2024-12-31
```

历史模式取观察期内曾入选的股票并集，每只股票在整个观察期生成适用记录，上市前和退市后的日期除外。每日成员标记保留，调入前、调出后也继续观察和评分。支持范围取决于实际成分证据，无法核验时命令会说明原因。

只需当前成分这批股票的历史数据，加 `--current`；只需行情、成交量额、估值与交易状态，加 `--type prices`：

```text
python dataset.py build --index 399006 --current --start 2022-01-01 --end 2024-12-31
python dataset.py build --index 399006 --start 2022-01-01 --end 2024-12-31 --type prices
```

`--current` 只获取当前名单，保存供应商名单日期，之后复用这份冻结名单。综合集沿用现有沪深300和红利低波的计算内容与口径，自动准备观察期前的365日行情和财务回看资料，并按交易日历准备最长250日标签所需后续行情。尚未到期、缺行情和缺财报会分别记录；行情集不采集财务，也不计算评分和标签。

命令前台显示英文进度。按 Ctrl+C 保存进度，重跑原命令续建；相同请求默认复用完成版本。加 `--refresh` 建立独立新版本，保留旧版。来源补采失败不会把未完成版本切为当前版本。

发现缺口时，终端最多展示20条，完整列表写入 `data-gaps.csv`，然后询问：

```text
Accept these gaps and finalize the dataset? [yes/no]
```

输入 `yes` 交付 `ready_with_gaps` 数据集，并保存绑定本次缺口的接受记录；输入 `no` 或没有输入时保留 `incomplete` 任务。缺口不会填成零或被静默删行。执行失败和摘要损坏需要先排查，不能通过接受缺口绕过。

完成后终端显示数据集标识、版本、股票数、行数、缺口数及路径。`local/builds/<数据集标识>/<版本>/build/` 保存 `training.sqlite`、清单、来源原件、模型及构建源码；`local/datasets/catalog.json` 登记当前可用版本及旧版路径。综合集读取 `daily_samples` 和 `training_samples`，行情集读取 `price_observations`。请归档整个 `build/` 目录，以便离线复现。

### 导出 CSV 或 XLSX

从构建结果复制数据集标识：

```text
python dataset.py export --dataset <数据集标识> --format csv
python dataset.py export --dataset <数据集标识> --format xlsx
python dataset.py export --dataset <数据集标识> --format csv --table training_samples
```

默认导出逐日宽表，一只股票、一个观察日一行；综合集将各期限收益和状态展开为列。缺值保留为空，同时附带字段单位、原版本、审计及缺口说明。`--table` 可重复，用 SQLite 中实际存在的表名或视图名选择底层资料。

默认保存到 `local/exports/`。CSV为带BOM的UTF-8，在表格软件中应将股票代码按文本导入。XLSX将代码写为文本。每卷最多100万条数据，超出自动分文件，导出清单记录各卷顺序和行数；超过Excel单元格32767字符上限的原始文本需改用CSV导出。

`--output` 可指定任务或导出根目录，`--catalog` 可指定独立登记清单。复用本地资料可传 `--cache`，仅使用本地输入加 `--offline`。默认优先使用对应已登记指数的输入目录，其余请求使用 `local/cache/`。当前官方行业工作簿下载在实测环境出现TLS证书错误，已有行业缓存可复用，缺少部分会明确列入缺口。

<details>
<summary>用自己的股票名单建库</summary>

在 UTF-8 的 `symbols.txt` 中每行写一个六位沪深 A 股代码，例如 `000001`。也可使用含 `code` 列的CSV。重复代码会合并，代码的前导零须保留。

```text
python dataset.py build --symbols symbols.txt --start 2019-01-01 --end 2024-12-31 --model-src "../stock_robot/src"
```

带日期的CSV使用 `code,start_date,end_date`，起日包含、止日不包含，空止日表示持续在池内。日期只决定每日成员标记，文件中的全部有效股票仍在整个观察期追踪，即使成员日期与观察期没有交集。无效或非沪深A股代码会列为缺口，需要明确接受后才交付。

程序优先复用本地资料，再尝试补采。只使用本地输入时加 `--offline`。

</details>

<details>
<summary>旧版入口：手动配置历史成分与核验证据</summary>

用 `index_pool.py` 导出包含 `membership.csv` 和 `manifest.json` 的目录。导出需要独立的成分核验证据，以及覆盖起止日期的基准日线。下面以创业板指为例，替换证据和日线路径。

```text
python index_pool.py --index 399006 --start 2024-01-01 --end 2024-12-31 --evidence "成分证据.json" --calendar "基准日线.json"
python dataset.py collect --config "指数构建.json" --index-pool "导出的指数目录" --model-src "../stock_robot/src"
python dataset.py build --config "指数构建.json" --index-pool "导出的指数目录" --model-src "../stock_robot/src"
```

构建配置的观察期须与导出区间一致，`benchmark` 对应的交易日会与导出清单逐日核对。新增指数时，在 `config/datasets.json` 登记标识、指数代码和配置。采集需要主仓的公共采集执行接口 v1。请求失败时可根据输出的证券及日期区间排查，再重跑原命令。 [数据集和默认日历配置](config/datasets.json)

| 证据字段 | 填写内容 |
|---|---|
| `coverage` | 证据覆盖的起日和止日，两端都包含。 |
| `expected_size` | 每个交易日的正常成分数。 |
| `checks` | 独立名单，每条含 `day`、`members` 和 `source`。区间内至少一份。 |
| `exceptions`、`transitions` | 可选。前者以日期为键记录临时数量 `size` 和 `source`。后者记录调入调出，含 `code`、`before`、`day`、`member` 和 `source`。 |
| `sources` | 可选。成分区间来源和摘要。 |

- `--membership-file` 导入现有 CSV，列为 `code,start_date,end_date`。调出日当天已离开指数，空结束日期表示仍在池内。
- `--sina-universe` 按清单逐股补录。可用 `--offline` 复用已缓存的公开来源。省略 `--calendar` 时从缓存读取仓库配置的默认日线。
- 只需区间内曾入选的股票时，可以省略核验证据做名单导出，再用 `symbols.txt` 构建固定股票池。
- 只需单日成分时，可以运行 `python dataset.py collect-membership --dataset h30269 --date 2025-12-01 --offline`。结果保存在输入目录的 `index-snapshots/<指数代码>/`。

</details>

## 进阶操作

<details>
<summary>基础库、评分和补齐构建输入</summary>

用本地输入执行 `base` 只需 Python 3.11 或更高版本。打开输出中的 `base.sqlite`，查询 `price_samples`，可按 `(code, day)` 关联 `observation_facts` 读取成交量等事实。

旧登记配置仍可运行 `python dataset.py build --dataset hs300 --model-src ../stock_robot/src`，保持对应历史口径。日常新请求使用上面的 `build --index` 或 `build --symbols`；旧快照不自动迁移。

```text
python dataset.py base --dataset hs300 --output local/base-builds
python dataset.py score --base "基础构建目录" --model-src "../stock_robot/src" --cpu-workers auto
```

用 `--score-config thresholds.json` 覆盖阈值，例如 `{"thresholds":{"attack":8,"watch":5}}`。`--reuse-scores-from` 可按输入指纹复用旧库评分。自动并发最多 8 个工作进程，也可明确指定 `--cpu-workers 4`。评分配置和源码记录在 `score-config.json` 和 `model-source/`。如果查询只使用一个评分模型，从 `interface-daily-models.json` 取得指纹，按 `(code, day)` 关联 `verified_daily_scores` 并筛选 `fingerprint`。

评分目录保存独立的基础输入副本，评分前会核对副本摘要。两份目录可以分别归档，磁盘占用以清单中的 `staging.copied_bytes` 为准。

- 用 `--repair-evidence config/data-gap-evidence.json` 应用已核验的分红和历史市净率修复。应用情况写到 `data-gap-repair-audit.json`。
- 用 `--sw-industry-source` 提供 `StockClassifyUse_stock.xls` 和 `SwClassCode_2021.xls`，补齐缺少的申万行业历史。已有行业区间会保留。
- `end` 是最后一个观察日，收益标签还需要后续行情。`quote_end` 是行情截止上限。若输入有 `label-cutoff.json`，取两者较早的日期。新构建从输入目录的 `trading-calendar.json` 定位观察日和标签日期。正常采集会准备它，也可单独运行 `python dataset.py collect-calendar --dataset hs300 --model-src "../stock_robot/src"`。构建清单记录基准日线漏掉的交易日，发布检查会列出已有标签起止日的变化。

</details>

<details>
<summary>发布与复现</summary>

从构建结果清单复制 `database` 的路径。候选库和 `manifest.json`、`sources.json`、`release-audit.json` 一起保存。

```text
python dataset.py publish --dataset hs300 --candidate "候选SQLite路径"
python dataset.py docs
```

发布核验输入、审计和数据覆盖。检查会列出未解释缺口的股票、日期、字段和适用期限。停牌只解释相应价格缺失，标签待到期只解释对应的收益缺失。新增观察日、新期限和刚到期的收益都参加检查。检查通过后，再运行 `docs` 更新数据集页面。首次发布时，目录清单须已存在，可用 `{"datasets":[]}` 初始化。仍被实验或回填特征库引用的旧快照应保留。

换机器时复制整个已发布快照目录，并从原目录清单取出对应的 `database_sha256`。在新位置运行以下命令登记，目录清单缺失时会创建。恢复会校验 SQLite、审计、输入和归档代码。

```text
python dataset.py restore --dataset hs300 --snapshot "已发布快照目录" --sha256 "原登记的数据库SHA-256"
```

新快照保存冻结输入、评分源码和实际使用的数据仓脚本，清单同时记录构建代码的 Git 提交。安装与该次构建匹配的依赖后，可以直接离线复现。

```text
python dataset.py reproduce --snapshot "原构建目录" --output "复现输出目录"
```

复现旧版自选股票池时，可显式指定该次构建的输入和冻结模型源码。

```text
python dataset.py reproduce --config "原构建目录/snapshot/fixed-config.json" --cache "原构建目录/snapshot" --baseline "原构建目录/training.sqlite" --model-src "原构建目录/model-source"
```

新构建的 `manifest.json` 记录 `comparison`。所有 `differences` 都为 0 时，比较覆盖的表和视图一致。旧实验配置保存在 `config/legacy/`。

新CLI数据集的复现结果另存于指定输出目录，使用快照内的输入、构建源码和模型离线重算，并比较全部SQLite表与视图；不自动改动当前登记版本。原快照已接受的缺口仅在比较一致后继承。

</details>

<details>
<summary>给现有快照回填字段</summary>

实现 `FieldSource.load(snapshot, code, days)`，再调用 `backfill()`。适配器每次收到只读连接、一只股票和该股的目标观察日。返回 `FieldValue(day, value, available_on)`，缺值时省略该日。日期使用 Python 的 `date`，值可以是整数、有限浮点数或文本。若数据在收盘后才发布，`available_on` 填下一次可用的观察日。重复日期、越界、尚不可用的值或取数异常会回滚当次写入。 [接口定义](src/stock_datasets/snapshots/backfill.py)

```python
from pathlib import Path

from stock_datasets.snapshots.backfill import backfill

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

`adapter` 由调用方提供。可传 `start` 和 `end` 限定观察日期，两端都包含。默认回填 `daily_samples` 全部观察记录，传入 `members_only=True` 可只回填当日成分。结果中的 `member_coverage` 单独统计成分观察日，为空表示请求范围内没有成分记录。`feature_versions` 记录版本、回填范围和覆盖行数。口径变化时使用新版本。

读取时用 `open_feature_snapshot()` 校验快照摘要和字段版本。缺失字段保留为空。基础库查询可以改用 `price_samples`。

```python
from stock_datasets.snapshots.backfill import open_feature_snapshot

field, version = "example_field", "v1"
with open_feature_snapshot(
    Path("path/to/snapshot.sqlite"), Path("path/to/features.sqlite"),
    field=field, version=version,
) as db:
    samples = db.execute("""
        SELECT s.code, s.day, s.horizon, s.stock_return, f.value
        FROM training_samples AS s
        LEFT JOIN features.feature_values AS f
          ON f.code = s.code AND f.day = s.day AND f.field = ? AND f.version = ?
    """, (field, version)).fetchmany(100)
```

</details>

## 维护代码

`dataset.py` 和 `index_pool.py` 只加载CLI，业务代码位于 `src/stock_datasets/`：

| 目录或文件 | 修改什么行为时查这里 |
|---|---|
| `cli.py`、`config.py` | 参数解析、用户交互、项目位置和显式运行上下文 |
| `workflows/` | 构建、采集、计算阶段编排、冻结、恢复及复现的执行顺序 |
| `universe/` | 指数识别、股票池文件、成员区间和交易日历 |
| `sources/` | BaoStock、东方财富、成分及行业来源请求，缓存和采集覆盖 |
| `compute/` | 观察记录、事实、财务、规则评分、标签和证据修复 |
| `quality/` | 缺口、排除说明、评分及标签审计 |
| `snapshots/` | 文件摘要、输入和源码归档、清单、登记、比较及字段回填 |
| `exports/` | 宽表查询、CSV/XLSX写入及数据集页面生成 |
| `runtime/` | 原子写入、资源锁、工作进程、并发和离线限制 |

工作流组合这些模块，业务模块通过参数接收资料并返回结果。计算阶段使用 `RunContext` 显式接收输入目录、模型和配置，普通导入不会读取任务文件或执行阶段。环境变量协议只在工作进程入口转换成上下文。评分工作进程直接调用计算模块。

新快照归档 `src/`、配置及两个命令入口；旧快照继续执行其原有归档代码。读取、发布和恢复保留历史SQLite文件名及清单兼容。开发时使用同一项目环境运行 `python -m pytest tests`、Ruff和Pyright；`pyproject.toml` 声明源码包与依赖，`pyrightconfig.json` 维护类型检查范围。

跨指数的项目约束见 [AGENTS.md](AGENTS.md)。

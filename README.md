# 用自选 A 股生成训练数据集

给程序一份股票名单和一段历史日期，它会生成一个 `training.sqlite` 文件。你可以用其中的行情、估值和 Stock Robot 评分训练模型，预测一只股票在未来 **20、40、60、120 或 250 个交易日**的价格涨跌幅。

## 第一次使用

**1. 准备股票名单。** 在仓库根目录新建 `symbols.txt`，用 UTF-8 保存，每行写一个六位代码，保留开头的零。例如：

```text
000001
600926
```

同一个代码写两次只计算一次。名单在你指定的期间内固定使用，股票上市前的日期会跳过。目前支持沪深 A 股，北交所股票和无法识别的代码会列在构建清单中。

**2. 选择日期并运行。** 下面的 PowerShell 示例使用本机已有的 Stock Robot 环境。如果换一台机器，请准备对应的 Python 环境、Stock Robot 源码和本项目的 `local/cache/` 基础资料。行情、证券资料和历史行业等本地数据随 `local/` 目录单独备份，Git 仓库只保存代码和配置。

```powershell
Set-Location D:/code/stock-robot-datasets
$datasetPython = 'D:/code/stock_robot/.venv/Scripts/python.exe'
$modelSrc = 'D:/code/stock_robot/src'

& $datasetPython dataset.py build --symbols symbols.txt --start 2019-01-01 --end 2024-12-31 --holdout-start 2024-01-01 --model-src $modelSrc
```

这条命令生成 2019 至 2024 年的观察记录，把 2024 年留给模型验证。省略 `--holdout-start` 时，全部日期归入开发集。程序会复用本地数据，并尝试补采缺失资料；只想使用已有数据时，加上 `--offline`。

**3. 打开结果。** 程序会在终端打印本次构建目录，默认位于 `local/builds/build-…/`。用 SQLite 数据库工具打开其中的 **`training.sqlite`**，选择 **`training_samples`** 查看可用于训练和验证的记录。旁边的 `manifest.json` 列出了本次使用的代码、日期和各股票的样本数量。

## 一条训练记录怎么看？

每条记录对应**一只股票、一个观察日和一个预测期限**。例如，同一只股票在同一天可以同时有 20 日和 120 日记录。两条记录使用当天相同的特征，各自对应一个未来收益。

| 字段 | 表示什么 |
|---|---|
| `code`、`day` | 股票代码、观察日期。预测时点为当天收盘。 |
| `signal_close`、`pe_ttm`、`pb_mrq`、`dividend_yield` | 当日收盘价、市盈率、市净率和股息率。 |
| `financial`、`technical`、`valuation` | Stock Robot 给出的财务、技术和估值评分。 |
| `final`、`signal` | 综合评分和当天的信号。 |
| `horizon`、`end_day` | 预测期限（交易日数）和计算收益的最后一天。 |
| `stock_return` | 模型要预测的个股价格收益率。数值 `0.10` 表示上涨 10%。 |
| `split` | `development` 用于开发训练，`holdout` 是按日期留出的验证数据。 |

**收益从观察日之后的第一个交易日开盘算起。** 假设下一交易日开盘价为 10 元，第 20 个交易日收盘价为 11 元，20 日标签就是 `11 ÷ 10 − 1 = 10%`。计算只用个股的不复权价格，现金分红和送转股份未计入。沪深 300 日线用来确定交易日期。

在数据库工具中运行下面的查询，即可取出训练 120 日模型的一批样本。前三项评分是输入，最后一列是预测目标。

```sql
SELECT code, day, financial, technical, valuation, stock_return
FROM training_samples
WHERE horizon = 120 AND split = 'development'
ORDER BY code, day;
```

## 为什么有些股票或日期没有训练样本？

先看 `manifest.json` 中的 `settings.rejected`，确认股票代码是否被接受。代码已接受时，打开数据库里的 `training_candidates`，按股票、日期和预测期限查 `status`。常见情况包括：

- **没有买入或期末价格。** 例如股票停牌，或现有行情只够计算 20 日收益。五个期限独立判断，能算出的短期收益仍可使用。
- **标签用到了验证期的行情。** 例如验证期从 2024 年开始，某个 2023 年样本的 250 日收益要到 2024 年才知道。该样本会从 250 日模型的训练集中排除。
- **当时可用的财报版本无法核实，或评分资料不全。** 程序保留候选记录和原因。逐股缺少历史行业资料的情况也会记录在构建清单里。

`--end` 控制最后一个**观察日**。为了算出它的未来收益，程序可能读取这一天之后的行情。这些价格只用于计算标签。

## 怎样重建同一份数据？

保留整个构建目录和当时使用的 Stock Robot 评分源码。目录中的 `snapshot/` 保存了这次实际使用的输入数据和配置。把下面的 `$build` 改为你的构建目录，使用前面定义的 Python 和源码路径运行：

```powershell
$build = 'local/builds/你的构建目录'
& $datasetPython dataset.py reproduce --config "$build/snapshot/fixed-config.json" --cache "$build/snapshot" --baseline "$build/training.sqlite" --model-src $modelSrc
```

程序会离线生成一份新库，并逐行比较结果。新构建目录的 `manifest.json` 中，`comparison` 下各项的 `differences` 均为 0，表示比较的记录全部一致。

## 使用历史沪深 300 成分股

如果研究的是指数在各个交易日的实际成分股，可以使用仓库自带的 v4 配置。它覆盖 2018 至 2025 年，提供 20、40、60 日三个收益窗口。

```powershell
& $datasetPython dataset.py build --config config/hs300-v4.json --model-src $modelSrc
```

修正版指数数据集在 `daily_model_eligibility` 中提供 `return_20`、`return_40`、`return_60`。如果手里的旧库列名以 `excess_` 开头，这些数值表示相对沪深 300 的超额收益。需要个股自身涨跌幅时，请用上面的命令重建。

## 用指数的历史成员准备股票名单

在仓库根目录运行下面的命令，可获取 2018 至 2025 年间曾经进入沪深 300 的全部股票。

```powershell
& $datasetPython index_pool.py --index 000300.XSHG --start 2018-01-01 --end 2025-12-31
```

每次运行都会在 `local/index-pools/` 下新建一个目录。将其中的 `symbols.txt` 传给训练命令的 `--symbols` 即可使用整个区间的固定股票池。`membership.csv` 保留每一次成员身份区间，同一只股票调出后再次调入会占两行。调出日当天已不属于指数。

仓库自带沪深 300 的 2018-01-01 至 2025-12-31 成分表配置，以及红利低波的 2025-11-28 至 2026-12-03 调样记录。其他指数或区间会触发免费公开源查询。比如运行 `index_pool.py --index 399006 --start 2024-01-01 --end 2024-12-31`，程序会下载国证调样表，检查相邻期次的留任、调入及调出名单，再与月末完整名单核对。首次成功后可加 `--offline` 使用缓存重跑。每次导出的 `manifest.json` 记录覆盖区间和证据来源。

国证历史表覆盖不到所选日期时，程序还会按指数代码查询公开的交易所公告目录。例如科创 50 可以从 2020-07-23 的完整名单开始，按生效日逐次应用上交所的调入、调出名单。程序使用固定版本的 CNEquity 目录定位公告，并缓存交易所原件。

其他指数也可以直接输入代码尝试。只有中证单日快照时，该快照只覆盖表中写明的日期。若调样工作簿和现有名单仍不足以还原整个区间，命令会指出缺少的日期并停止导出。原始资料保存在 `local/cache/index-history/`，方便离线复现。

例如，在 2025 年 12 月红利低波调样前后取历史成员并集：

```powershell
& $datasetPython index_pool.py --index 红利低波 --start 2025-12-12 --end 2025-12-15
```

基准名单的开始日期表示首次确认日期。调出日当天起移出，结束日期为空表示截至证据截止日仍在池内。主仓与本仓并排存放时会自动读取主仓指数名称和别名，也可通过 `--catalog` 指定主仓的 `data/index_mapping.csv`。目录外的指数可直接输入代码。

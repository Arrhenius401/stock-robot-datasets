# Stock Robot 历史数据集

本仓库维护 A 股逐日研究数据的采集、构建与复现。研报和回测的评分实现来自指定的 Stock Robot `src` 快照，构建流程调用该快照里的财务、技术、估值和信号代码。

## 本地数据

- `local/cache/` 保存历史成分区间、BaoStock 日线和证券资料、东方财富财务与分红缓存、历史行业及补充记录。
- `local/baseline/` 保存迁移前的 SQLite 数据库及覆盖率记录。数据库 SHA-256 记在 `config/reference.json`。
- `local/model/src/` 保存实际使用的模型代码。可从 `config/reference.json` 指定的 Git 版本导出 `src`，应用 `config/stock-robot-model.patch` 后还原。文件校验值可用于确认还原结果。
- `local/builds/` 每次构建使用独立目录。成功后生成指向数据库和清单的 JSON 文件，前次构建保留。

Git 保存流程代码、配置和校验清单。本地目录随数据一起备份。

## 命令

在本仓库根目录运行。当前机器可使用已有的 Stock Robot 虚拟环境。用于本地采集的 BaoStock 0.9.4 已放入 `local/vendor/`，其他环境也可以安装对应版本。

```powershell
$datasetPython = 'D:/code/stock_robot/.venv/Scripts/python.exe'
& $datasetPython dataset.py reproduce --score-workers 6
& $datasetPython dataset.py build
& $datasetPython dataset.py collect
& $datasetPython dataset.py collect-membership --date 2024-01-31
```

`reproduce` 从缓存开始生成新的数据库，完成后与 `--baseline` 比对。构建阶段禁用 Python 网络连接。默认单进程评分，`--score-workers` 可按股票分片并行。默认配置使用 2018–2025 年样本，2025 年作为留出集，收益窗口为 20、40、60 个交易日。PE、PB 不满足估值门槛的记录按原口径保留状态。

`build` 和 `reproduce` 可用 `--reuse-scores-from <上一版 SQLite 路径>` 加速评分。程序只读打开上一版数据库，按资产日输入指纹复用现有评分，其余资产日重新计算。评分指纹升级后的首次构建需要重新评分。构建清单的 `stage_seconds` 记录各阶段耗时。

`collect` 按配置中的历史成分区间补齐行情、财务和分红缓存。扩展区间或切换股票池时，先准备来源可追溯的成分区间 CSV 和对应的历史行业及上市退市资料，再通过 `--config` 指定样本范围、基准、成分文件、收益窗口和阈值。建议用另一个 `--cache` 目录保留新批次，`collect --refresh` 可重新拉取已缓存标的以覆盖新增日期。BaoStock 缓存包含停牌交易状态，财务使用东方财富接口披露日期。

`collect-membership` 下载指定日期的 BaoStock 沪深 300 成分快照。补充日度成分区间时，以指数公司调样生效日确定边界，并用这些快照交叉核对。

`compare --output <SQLite 路径>` 可独立复查。它按主键顺序逐条比较行情候选、财务目录和得分、模型入样状态、标签、缺失原因和财务快照。

## 首版复现结果

从原始缓存离线重建通过。864,847 条候选记录中有 527,208 条入样，其中开发集 461,195 条，留出集 66,013 条。候选记录、财务快照、评分、信号、收益标签和缺失原因在 8 个数据表及视图中逐条相同。

本机验收清单位于 `local/builds/build-myi8ujz0/manifest.json`。迁移验证保留基准中的 PE、PB 和其他缺失状态。

## v2 估值规则重建

`config/hs300-v2.json` 使用 A 股三维评分 v2，接收东财原始公告证明及历史行业评分模板映射。当前工作树与配置一起传给构建程序。

```powershell
& $datasetPython dataset.py build --config config/hs300-v2.json --model-src '<Stock Robot 工作树>/src' --score-workers 6
```

带日期的历史原始公告证据位于本机 `local/cache/confirmed-original.json`，行业映射记录在 `local/cache/template-evidence.json`。SQLite 的 `daily_point_in_time_eligibility` 提供严格历史时点资格，财务快照有未来更新或版本日期缺失的资产日标为 `financial_version_unavailable`。原候选视图 `daily_model_eligibility` 依据东财披露日与当前结构化数据生成，适用于核对候选数量及新旧规则差异。

## v4 正式逐日数据集

使用 `config/hs300-v4.json` 和 Stock Robot 提交 `cd55a2672323aa329293a53fab56eca9294c2d07` 的 `src`。该提交的 438 个模型源文件与构建的 `sources.json` 一致。

```powershell
& $datasetPython dataset.py build --config config/hs300-v4.json --model-src 'D:/code/stock_robot/src' --score-workers 6
```

本机发布产物位于 `local/builds/optimization-acceptance/warm/build-tlfkisq_/`，包含 `hs300-daily-interface-candidates.sqlite`、`manifest.json` 和发布审计。研究入口为 `daily_model_eligibility`，筛选 `model_status = 'eligible'` 并按 `split` 区分开发集（484,801 条）和 2025 年留出集（72,123 条）。财务使用东方财富接口披露日与接口当前值，保留更新时间。用 `daily_point_in_time_eligibility` 做严格历史版本敏感性分析，用 `daily_data_exclusions` 查看逐日排除原因。

全量重建与优化前 v4 的八张表及视图逐条一致。增量复跑复用了 582,600 条评分，评分及合并耗时 24.576 秒，全量耗时 453.036 秒。两次构建的数据库散列一致，发布审计与优化前一致。缓存与 SQLite 产物保存在本机忽略目录 `local/`。

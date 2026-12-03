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

`collect` 按配置中的历史成分区间补齐行情、财务和分红缓存。扩展区间或切换股票池时，先准备来源可追溯的成分区间 CSV 和对应的历史行业及上市退市资料，再通过 `--config` 指定样本范围、基准、成分文件、收益窗口和阈值。建议用另一个 `--cache` 目录保留新批次，`collect --refresh` 可重新拉取已缓存标的以覆盖新增日期。BaoStock 缓存包含停牌交易状态，财务使用东方财富接口披露日期。

`collect-membership` 下载指定日期的 BaoStock 沪深 300 成分快照。补充日度成分区间时，以指数公司调样生效日确定边界，并用这些快照交叉核对。

`compare --output <SQLite 路径>` 可独立复查。它按主键顺序逐条比较行情候选、财务目录和得分、模型入样状态、标签、缺失原因和财务快照。

## 首版复现结果

从原始缓存离线重建通过。864,847 条候选记录中有 527,208 条入样，其中开发集 461,195 条，留出集 66,013 条。候选记录、财务快照、评分、信号、收益标签和缺失原因在 8 个数据表及视图中逐条相同。

本机验收清单位于 `local/builds/build-myi8ujz0/manifest.json`。迁移验证保留基准中的 PE、PB 和其他缺失状态。

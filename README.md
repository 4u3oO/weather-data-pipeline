# weather-data-pipeline

《基于 Web 的气象数据可视化分析系统的设计与实现》前置数据处理流水线（Python 全流程）。

> 大数据应用综合实习 II 实践项目 · 柯宇昊（数科 2 班，202325330205）· 2026-12
>
> 交付物：可复现代码仓库（本仓库） + 实践报告 PDF（[docs/实践报告.pdf](docs/实践报告.pdf)） + 数据质量报告（[docs/quality_report.md](docs/quality_report.md)） + 接口契约（[docs/interface_design.md](docs/interface_design.md)） + 接口 JSON 样例（[data/samples/](data/samples/)）

## 1. 项目简介

系统面向 NOAA ISD 地面观测、GHCN-Daily 日值与站点元数据，完成 **采集 → 原始探查 → 清洗标准化 → 统计分析与 ADS 预聚合 → MySQL 分层建模入库 → Redis 缓存 → 图表与报告** 的完整链路，为毕业设计的 Spring Boot + Vue + ECharts + MySQL + Redis 系统提供可直接对接的数据层。

**核心结果（2015–2024，300 站，33 个省级行政区）**

| 项目 | 实测结果 |
|---|---|
| 原始 ISD 文件 | 2999/3000 个（缺失 `2015/46740399999`），约 4.74 GB |
| 原始报文解析 | **12,174,997 行**（FM-12 3/6h 为主，FM-15 约三成半） |
| 清洗后 DWD 明细 | **11,672,300 行**（去重 502,697 条；短缺口插补 1,727,984 行，占 14.80%） |
| 清洗后有效率 | 气温 99.64%、露点 99.76%、相对湿度 99.44%、风速 96.13%、能见度 93.52%、海平面气压 72.46% |
| GHCN-Daily | 175 个匹配站（173 个不同 `.dly` 文件），628,730 行日值（PRCP 非空 428,222） |
| DWS 汇总 | 日 1,082,008 行、月 35,939 行、年 2,999 行 |
| ADS 预聚合 | 地图点位 300、热力 3,600、统计摘要 1,355、相关 1,527、极值 3,738、趋势序列 1,220,575、LTTB 抽样 600,000 |
| MySQL | 库 `weather_dw`，12 张表，DWD 行 11,672,300，按北京时间年度 RANGE 分区 |
| Redis | 3,335 个 `wx:ads:*` 键，TTL 86,400 秒（不可用时降级导出载荷样例） |
| 交叉校验 | DuckDB SQL vs pandas/numpy，100 项指标，最大绝对差 < 1e-11，通过 |
| LTTB 抽样（300 站日气温） | 365 点平均相对误差 6.94%；**2000 点 1.78%（P95 2.25%）**；等间隔基线 2.56% |

> 重要如实说明：原计划按 300 站×10 年逐时估算约 2600 万行、目标 ≥2000 万条；实际中国站以 3h/6h 报文为主，原始 1217.5 万行、清洗后 1167.2 万行，**未达到 2000 万条**；气压有效率 72.46% 未达到原定 95%；LTTB 365 点未达到 <2%，提高到 2000 点后平均误差 1.78% 达标、P95 2.25% 略超。详细原因、影响与改进见实践报告第 7 节与质量报告第 6 节。

## 2. 数据源

| 代号 | 数据源 | 实际入口 | 用途 |
|---|---|---|---|
| ISD | NOAA Integrated Surface Database（主源） | `https://noaa-global-hourly-pds.s3.amazonaws.com/{year}/{station_id}.csv` | 气温、露点、气压、风、能见度、时段降水 |
| GHCN | NOAA GHCN-Daily（辅源） | `https://www.ncei.noaa.gov/pub/data/ghcn/daily/all/{ghcn_id}.dly` | **日降水主口径**、日最高/最低/平均温 |
| META | isd-history.csv / ghcnd-stations.txt | `https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv` 等 | 站点主数据、GAWS 匹配、起止日期 |
| GEO | 阿里 DataV.GeoAtlas 省级 GeoJSON | `https://geo.datav.aliyun.com/areas_v3/bound/100000_full.json` | 站点→省份空间连接、地图底图 |

> NCEI 旧路径 `https://www.ncei.noaa.gov/data/global-hourly/access/{year}/{sid}.csv` 现 301 跳转至 S3 首页，已改用 S3 PDS 地址；采集器支持多候选 URL 探测、`.part` 续传、Range、重试退避、MD5 校验与 `manifest.csv` 血缘记录。

**站点选择**：`isd-history` 中 `CTRY ∈ {CH, HK, MO, TW}`、经纬度位于中国范围且活跃期覆盖研究期 → 候选 382 站；按 2024 年文件体量作为活跃度代理，每省级行政区至少保留 1 站后补足 **300 站**（覆盖 33 个省级行政区）。

## 3. 仓库结构

```
weather-data-pipeline/
├─ config/config.yaml          # 数据根目录、阈值、LTTB 点数、MySQL/Redis（密码用环境变量）
├─ requirements.txt / pyproject.toml
├─ src/wdp/
│  ├─ acquire.py               # 元数据、GeoJSON、选站、ISD/GHCN 下载
│  ├─ profile.py               # 原始报文分块探查（字段出现率/有效占比/报文类型）
│  ├─ clean.py                 # ISD 解析、源 QC、去重、R01–R05、≤3h 插补 → DWD Parquet
│  ├─ ghcn.py                  # GHCN .dly 解析 → staging/ghcn_daily.parquet
│  ├─ stats.py                 # DWS 日/月/年 + ADS 七表 + LTTB + 交叉校验
│  ├─ load.py                  # MySQL DDL/LOAD DATA 入库 + Redis 缓存/降级导出
│  ├─ report.py                # 图表、质量报告、接口样例、接口文档、实践报告 MD/PDF
│  └─ cli.py                   # 统一入口 python -m wdp <step>
├─ sql/ddl/01_schema.sql       # MySQL 8.0 表结构与 DWD 年度分区
├─ scripts/run_all.ps1|.sh     # 一键复现脚本
├─ scripts/build_dashboard.py  # 由本地 ADS/DWS/报告 JSON 生成单文件看板
├─ scripts/dashboard_template.html  # 看板模板（CSS/JS/SVG 全内联）
├─ frontend/weather-dashboard.html  # 单文件可视化看板（浏览器直接打开）
├─ tests/test_clean.py         # 清洗核心规则单元测试（6 项）
├─ docs/
│  ├─ data_dictionary.md       # 数据字典（分层、字段、单位、口径）
│  ├─ quality_rules.md         # 质控/插补规则与实测汇总
│  ├─ stats_definitions.md     # 统计口径公式（后端 Java 实现的唯一公式来源）
│  ├─ quality_report.md        # 数据质量报告（自动生成）
│  ├─ interface_design.md      # 后端接口与 Redis 键设计（自动生成）
│  ├─ 实践报告.md / 实践报告.pdf
│  └─ figures/fig1–fig7.png    # 自动生成图表
├─ data/samples/               # ADS 真实数据导出的接口 JSON 样例
└─ docs/interface_samples/     # 同上（与 data/samples 保持一致）
```

运行数据默认放在仓库外 `D:/weather_data/`（可用 `WDP_DATA_ROOT` 覆盖）：

```
D:/weather_data/
├─ raw/{isd,ghcn,meta,geo}/    # 原始数据与 manifest.csv
├─ staging/ghcn_daily.parquet
├─ dwd/dwd_obs_hourly/year=YYYY/part.parquet
├─ dws/dws_{daily,monthly,annual}_station.parquet
├─ ads/*.parquet, ads/redis_payload/
├─ reports/*.json              # clean/profile/ghcn/ads/lttb/stats_validation/mysql_load/redis_load
└─ logs/
```

## 4. 环境与安装

- Python ≥ 3.11（本机实测 **3.13.16**，与计划中的 3.11 存在版本差异，依赖均兼容）
- MySQL 8.0（需允许 `local_infile=1` 以使用 `LOAD DATA LOCAL INFILE`）
- Redis（可选；不可用时程序自动降级导出载荷样例）
- 操作系统：Windows 10/11（本机实测）或 Linux

```powershell
python -m pip install -r requirements.txt
$env:PYTHONPATH = "src"
python -m wdp doctor
```

`requirements.txt` 主要依赖：polars、pyarrow、duckdb、pandas、numpy、pymysql、sqlalchemy、redis、requests、tenacity、pyyaml、loguru、pydantic、pytest、matplotlib、shapely、reportlab、pillow。

## 5. 运行方式

### 5.1 一键运行

```powershell
# Windows PowerShell
$env:WDP_MYSQL_PASSWORD = "你的MySQL密码"     # 也可不设，则跳过 MySQL 入库
.\scripts\run_all.ps1                         # 全流程：采集→探查→GHCN→清洗→统计→入库→缓存→报告
.\scripts\run_all.ps1 -SkipAcquire            # 已有原始数据时跳过下载
.\scripts\run_all.ps1 -ReportOnly             # 仅重新生成图表/文档/PDF
```

```bash
# Linux / macOS / WSL
export WDP_MYSQL_PASSWORD="你的MySQL密码"
bash scripts/run_all.sh
SKIP_ACQUIRE=1 bash scripts/run_all.sh
REPORT_ONLY=1 bash scripts/run_all.sh
```

### 5.2 分步执行（`python -m wdp <step>`）

| 步骤 | 命令 | 说明 |
|---|---|---|
| 环境检查 | `python -m wdp doctor` | 检查依赖、Python 版本、数据目录 |
| 采集 | `python -m wdp acquire meta\|geo\|stations\|isd\|ghcn\|all --workers 32` | 支持续传/重试/MD5/manifest；ISD 约 4.74GB |
| 探查 | `python -m wdp profile` | 生成 `reports/profile_raw.json` |
| GHCN 解析 | `python -m wdp ghcn-parse` | 定宽 `.dly` → `staging/ghcn_daily.parquet` |
| 清洗 | `python -m wdp clean` | 生成 `dwd/dwd_obs_hourly/year=*/part.parquet` 与 `clean_metrics.json` |
| 统计 | `python -m wdp stats` | DWS/ADS、LTTB、DuckDB vs pandas 交叉校验 |
| MySQL 入库 | `python -m wdp load`（可加 `--skip-dwd`） | 建库 `weather_dw` + 12 张表 + LOAD DATA；结果 `reports/mysql_load_report.json` |
| Redis 缓存 | `python -m wdp redis`（可加 `--limit-stations N`） | 写入 `wx:ads:*`，TTL 86400；失败则降级导出样例 |
| 报告与样例 | `python -m wdp report --pdf` | 生成图表、质量报告、接口文档、接口样例、实践报告 MD/PDF |
| 全流程 | `python -m wdp run` | 顺序执行以上全部 |
| 单元测试 | `pytest -q` | 6 项清洗/LTTB 测试 |

### 5.3 环境变量

| 变量 | 说明 | 默认值（config.yaml） |
|---|---|---|
| `WDP_DATA_ROOT` | 数据根目录 | `D:/weather_data` |
| `WDP_MYSQL_PASSWORD` | MySQL 密码（**不要写进 config 或仓库**） | 空 |
| `WDP_REDIS_PASSWORD` | Redis 密码（可空） | 空 |

### 5.4 MySQL 说明

1. 服务端需开启：`SET GLOBAL local_infile = 1;`（或在 `my.ini` 设置 `local_infile=1` 后重启）。
2. 账号需有 `CREATE/DROP/LOAD DATA LOCAL INFILE` 权限；默认库名 `weather_dw`，表结构见 `sql/ddl/01_schema.sql`。
3. 大批量导入加速（可选，运行时参数，不持久化）：`innodb_buffer_pool_size=512M`、`innodb_flush_log_at_trx_commit=2`、`skip-log-bin`；`load.py` 在会话内关闭 `sql_log_bin` 并使用 `TRUNCATE + 普通 INSERT`（首次全量）与 `LOAD DATA LOCAL INFILE`。
4. 导入注意：TSV 的 NULL 为 `\N`，`LOAD DATA` 必须使用 `ESCAPED BY '\\'`；`year_month` 为保留字需加反引号；`usaf` 为 6 位。
5. **本机复现说明**：本次运行在 `D:\weather_data\mysql_data` 用同版本 mysqld（8.0.19）启动了专用实例，配置为 `D:\weather_data\my_wdp.ini`（`port=3306, local_infile=1, innodb_buffer_pool_size=512M, innodb_flush_log_at_trx_commit=2, skip-log-bin`），root 密码通过 `WDP_MYSQL_PASSWORD` 传入，未写入代码或文档。若本机原 MySQL80 服务占用 3306，请先停止/改为其他端口，或修改 `config/config.yaml` 的 `mysql.port` 后启动专用实例：

   ```powershell
   & "C:\Program Files\MySQL\MySQL Server 8.0\bin\mysqld.exe" --defaults-file="D:\weather_data\my_wdp.ini"
   ```

### 5.5 Redis 说明

- 默认连接 `127.0.0.1:6379`，命令：`python -m wdp redis`。
- 键空间：`wx:ads:map`、`wx:ads:heatmap:{station}`、`wx:ads:stats:{station}`、`wx:ads:corr:{station}`、`wx:ads:sampled:{station}`、`wx:ads:trend:{station}:{element}:{granularity}`，TTL 86400 秒。
- 本机使用便携版 Redis（`D:\tools\redis`，下载自 tporadowski/redis v5.0.14.1）：`redis-server.exe --port 6379 --appendonly no --dir D:\tools\redis`。
- Redis 不可用时：程序不会失败，会自动按完整键空间构造载荷并导出 8 个代表性 JSON 到 `{data_root}/ads/redis_payload/`，`reports/redis_load.json` 记录 `status=degraded: ...` 与 `keys_written`。

### 5.6 可视化看板（单文件 HTML）

- 构建：`python scripts/build_dashboard.py`（需 polars、shapely）。脚本读取 `{data_root}` 下的 `ads/*.parquet`、`dws/dws_annual_station.parquet`、`reports/*.json`、`raw/geo/china_provinces.json` 以及仓库 `data/samples/*.json`，把数据、CSS、原生 JS 与内联 SVG 全部嵌入 `frontend/weather-dashboard.html`，生成约 800 KB 单文件，无外部依赖。
- 预览：直接双击 `frontend/weather-dashboard.html` 即可在浏览器打开（`file://` 可用），无需启动后端服务。
- 视图：总览（KPI、六阶段链路、有效率、年度入库、数仓分层）、站点地图（300 站、5 种指标着色、省份筛选、搜索、联动画像）、单站画像（月气候态、相关矩阵、逐年变化、统计摘要、LTTB 日气温序列）、全国趋势（年均温/降水、OLS 趋势、省×月热力矩阵、TOP 8）、极值榜单（13 类 TOP 10）、数据质量（清洗前后对比、插补量、LTTB 误差、质控规则、局限与验证）、接口与交付（8 个接口样例弹窗、Redis 键、MySQL 12 表、交付物清单）。

## 6. 关键设计说明

### 6.1 清洗与质控（详见 [docs/quality_rules.md](docs/quality_rules.md)）

- **先溯源、再过滤、可疑保留标注、异常置空可回溯**：原始文件只读；DWD 记录 `qc_flag`（0 通过 / 1 可疑保留 / 2 异常置空）、`qc_rule_hits`、`is_imputed`、`imputed_fields`。
- **源 QC**：TMP/DEW/SLP/WND/VIS 质量码 2–8 或 9 一律置空；**AA1 例外**——探查发现 QC 码 3/9 仍存在有效非零降水，故仅按深度哨兵 `9999` 判缺测。
- **去重**：同站同时刻保留要素最全者，并列按 `FM-15 > FM-16 > FM-12 > FM-14 > FM-11 > SAO > FM-13`；共去重 502,697 条。
- **规则质控**：R01 物理界限、R02 露点>气温、R03 短时气温跳变、R05 连续冻结（≥4 次且跨度≥24h，保留并标可疑）。
- **短缺口插补**：同站前后有效观测跨度 ≤3h 时线性插值；>3h、序列首尾、降水与风向不插补。半小时报文的整点有值/半小时缺值是插补量较大的主要原因。
- **派生要素**：相对湿度（Magnus 公式）、蒲福风级、季节（北京时间）。`dwd_obs_hourly` 存逐条观测报文，并非每站严格逐时，日均值按有效记录计算并输出 `obs_count`/`temp_valid_count`。
- **降水口径**：ISD AA1 为 6/24h 时段累计且大量缺报，日/月/年降水统一采用 GHCN-Daily `PRCP`（GHCN 缺失则为 NULL，不用 ISD 回填）。

### 6.2 数据仓库分层（详见 [docs/data_dictionary.md](docs/data_dictionary.md)）

- **DIM**：`dim_station`（300 站，含省份/adcode/经纬度/海拔/GHCN 匹配号）。
- **DWD**：`dwd_obs_hourly`，主键 `(station_id, obs_time_bj)`，按北京时间年度 RANGE 分区。
- **DWS**：`dws_daily_station`（连接 GHCN 日值）、`dws_monthly_station`、`dws_annual_station`。聚合按北京时间将 DWD 截断在研究期 `[2015-01-01, 2025-01-01)` 内，避免 UTC 年末记录形成 2025 年“1 天年度值”。
- **ADS**：地图点位、站点×月气候态热力、统计摘要、相关矩阵、极值榜、日/月/年趋势序列、LTTB 抽样序列，共 7 张表。
- **统计口径**：见 [docs/stats_definitions.md](docs/stats_definitions.md)（均值/标准差/变异系数/分位数/OLS 趋势/Pearson & Spearman/极值/LTTB）。

### 6.3 LTTB 抽样与实测

默认 `stats.lttb_points = 2000`。对 300 站 10 年日气温序列（约 3653 点）评估，以线性插值重构整条序列计算 `RMSE / 序列极差`：

| threshold | 平均相对误差 | P95 相对误差 |
|---:|---:|---:|
| 365 | 6.94% | 8.85% |
| 500 | 5.80% | 7.28% |
| 730 | 4.51% | 5.47% |
| 1000 | 3.57% | 4.35% |
| 1500 | 2.43% | 3.02% |
| 2000 | **1.78%** | 2.25% |

2000 点平均 RMSE 约 0.760℃，等间隔抽样基线 RMSE 1.093℃、相对误差 2.56%。详细权衡与反思见实践报告第 6–7 节。

## 7. 质量报告、接口与实践报告

- **实践报告 PDF**：[docs/实践报告.pdf](docs/实践报告.pdf)（源 Markdown：[docs/实践报告.md](docs/实践报告.md)），含任务背景、数据源、探查、清洗、入库、统计与 LTTB 实验、问题反思、AI 辅助使用说明、复现步骤。
- **数据质量报告**：[docs/quality_report.md](docs/quality_report.md)（图表见 `docs/figures/`）。
- **接口与缓存设计**：[docs/interface_design.md](docs/interface_design.md)，定义 `/api/map/stations`、`/api/station/{id}/heatmap|stats|correlation|trend`、`/api/extremes`、`/api/provinces`、`/api/geo/provinces` 及 Redis 键规范。
- **接口 JSON 样例**：[data/samples/](data/samples/)，由 `ads_trend_sampled` 等真实 Parquet 数据导出（样例站 `58457099999` 浙江萧山站）。

## 8. 已知局限与反思（摘要）

1. 数据规模 1167 万行，未达原估算 2000 万条 —— 中国站以 3h/6h 报文为主；扩大规模需增加站点/年份或纳入全球站点。
2. 气压有效率 72.46%，未达 95% —— 多数站点不报 SLP 或长期缺测，不能靠 ≤3h 插补补全；前端应提示覆盖率。
3. LTTB 365 点平均误差 6.94% 未达 <2%；2000 点平均 1.78% 达标但 P95 2.25% 略超；LTTB 在噪声较大的日气温序列上相对等间隔抽样提升有限。
4. “逐时”表名语义需谨慎：实际为每条观测报文；日均温按有效记录算术平均并输出完整度计数。
5. 源数据缺口：ISD 2015 年 1 站文件 404；GHCN 175 匹配站对应 173 个不同站文件，`AWND` 全空；`AA1` QC 码 3/9 异常；全部记录在 `manifest.csv` 与 `reports/*.json`。
6. 原始数据约 4.9GB 与 Parquet 中间件不入 Git，仅保留代码、文档、图表与小样本 JSON；完整数据由流水线复现。

## 9. 测试

```powershell
$env:PYTHONPATH = "src"
pytest -q
```

`tests/test_clean.py` 覆盖：ISD 复合字段解析、R01 异常置空、同站同时刻去重优先级、≤3h 线性插补与 >4h 不插补、降水不插补、LTTB 峰值保留。

## 10. AI 辅助使用说明（摘要）

本实践使用豆包 AI 编程助手辅助需求梳理、代码骨架、调试排错与报告排版；所有数据指标均由脚本真实运行生成并经测试/交叉校验核对。各环节占比估计：方案设计 10%、采集与清洗代码 35%、调试与数据核查 25%、统计与仓库 15%、报告图表 15%。详见实践报告第 8 节。

## 11. 安全与隐私

- 仓库与报告不包含任何数据库密码、GitHub 密码或个人访问令牌（PAT）；请使用环境变量注入凭据。
- 若曾在聊天或其他不安全渠道暴露过账号密码，请立即修改密码并开启双重验证；GitHub 已停用 HTTPS 密码认证，推送代码请使用 Personal Access Token 或 `gh auth login`。
# 数据字典 v1（weather-data-pipeline）

> 对应开题报告：第三章 数据库设计 / 第四章 气象数据管理模块
> 总原则：原始层只追加不改写；明细层统一时间与单位口径并携带 QC 标记；汇总/应用层面向统计分析与可视化预聚合。

## 1. 数据源

| 代号 | 数据源 | 地址 | 粒度 | 用途 |
|---|---|---|---|---|
| ISD | NOAA NCEI Integrated Surface Database（逐时/加密地面观测） | `https://noaa-global-hourly-pds.s3.amazonaws.com/{year}/{station_id}.csv` | 站点 × 时刻（多为逐时/3 小时/半小时报文） | **主源**：气温、露点、海平面气压、风向风速、能见度、时段降水 |
| GHCN | NOAA GHCN-Daily | `https://www.ncei.noaa.gov/pub/data/ghcn/daily/all/{ghcn_id}.dly` | 站点 × 日 | **辅助源**：日降水量（主口径）、日最高/最低/平均温、日均风速 |
| META | isd-history.csv / ghcnd-stations.txt | NCEI | 站点 | 站点主数据、GAWS 匹配 |
| GEO | 阿里 DataV.GeoAtlas 全国省级 GeoJSON | `https://geo.datav.aliyun.com/areas_v3/bound/100000_full.json` | 省级行政面 | 站点→省份空间连接、地图底图 |

站点选择：isd-history 中 `CTRY∈{CH,HK,MO,TW}`、经纬度在中国范围、`BEGIN≤2015-01-01` 且 `END≥2024-12-31` 的候选 382 个；以 2024 年文件体量作为活跃度/完整度代理，每个省级行政区至少保留 1 站，其余按体量降序补足至 **300 站**（覆盖 33 个省级行政区）。其中 ISD 文件实际成功下载 2999/3000（2015 年 `46740399999` 不存在）。

## 2. 单位与时间口径

| 要素 | 原始单位/格式 | 标准化后 | 转换规则 |
|---|---|---|---|
| 时间 | UTC，`YYYY-MM-DDTHH:MM:SS` | 同时保留 `obs_time_utc` 与 `obs_time_bj`(UTC+8) | 日界、季节均按北京时间 |
| 气温 TMP | 0.1 ℃，`±9999` 缺测 | `temp_c`，℃（Float32） | ÷10 |
| 露点 DEW | 0.1 ℃，`±9999` 缺测 | `dew_c`，℃ | ÷10 |
| 海平面气压 SLP | 0.1 hPa，`99999` 缺测 | `slp_hpa`，hPa | ÷10（非本站气压） |
| 风向 WND[0] | 度，`999` 缺测 | `wind_dir_deg`，0–360° | 原值 |
| 风速 WND[3] | 0.1 m/s，`9999` 缺测 | `wind_speed_ms`，m/s | ÷10 |
| 能见度 VIS[0] | 米，`999999` 缺测 | `vis_km`，km | ÷1000 |
| 降水 AA1 | `period, depth, qc, cond`，depth 单位 mm，`9999` 缺测 | `precip_period_mm` + `precip_period_h` | 原值；**周期累计**（6h/24h），非小时降水 |
| 相对湿度 | 无原始列（本批文件不含 RHM） | `rh_pct`，%（派生） | Magnus 公式由 T、Td 计算 |
| 蒲福风级 | — | `wind_force` 0–12（派生） | 由风速分段 |
| 季节 | — | `season_code` 1春 2夏 3秋 4冬（派生） | 按北京月份：3–5/6–8/9–11/其余 |

> **降水口径说明**：ISD 中国站的 AA1 以 6 小时/24 小时累计为主，且对多数站点缺报或 QC=9；不把它当小时降水使用。**日/月/年降水总量统一以 GHCN-Daily `PRCP` 为主口径**，ISD 的 `precip_period_mm` 仅作过程性补充记录。这一点在实践报告的"反思与局限"中作为数据源差异案例说明。

## 3. 分层与表结构

### 3.1 ODS 原始层（磁盘归档，不入 MySQL）

- `raw/isd/{year}/{station_id}.csv`：NOAA 原始文件，原样保存。
- `raw/ghcn/{ghcn_id}.dly`：GHCN 原始定宽文件。
- `raw/meta/isd-history.csv`、`ghcnd-stations.txt`、`china_candidates.csv`、`selected_stations.csv`、`dim_station.csv`
- `raw/geo/china_provinces.json`
- `manifest.csv`：数据血缘 —— `dataset,item,url,local_path,status,bytes,md5,fetched_at,note`

### 3.2 DIM / DWD 明细层

#### dim_station

| 字段 | 类型 | 说明 |
|---|---|---|
| station_id | CHAR(11) PK | USAF(6)+WBAN(5)，如 `54511099999` |
| usaf / wban | CHAR(6) / CHAR(5) | 站号两段（USAF 为 6 位，WBAN 为 5 位） |
| station_name | VARCHAR(100) | 英文站名 |
| province / adcode | VARCHAR | 省级行政区名称与行政区划码（点面空间连接） |
| country | CHAR(2) | ISD CTRY 代码（CH=中国大陆站点，HK/TW 等） |
| lat / lon / elev_m | DECIMAL | 纬度、经度、海拔(m) |
| begin_date / end_date | DATE | isd-history 起止日期 |
| ghcn_id | VARCHAR(11) | 匹配到的 GHCN-Daily 站号（可空） |

#### dwd_obs_hourly（粒度：station_id × obs_time）

| 字段 | 类型 | 说明 |
|---|---|---|
| station_id | CHAR(11) | 联合主键 |
| obs_time_utc / obs_time_bj | DATETIME | UTC 与北京时间（MySQL 分区键为 obs_time_bj） |
| year | SMALLINT | 观测年（UTC 年，分区/统计辅助） |
| report_type | VARCHAR(8) | FM-12 / FM-15 等报文类型 |
| temp_c, dew_c, slp_hpa | FLOAT | 气温、露点、海平面气压 |
| wind_dir_deg | SMALLINT | 风向（度） |
| wind_speed_ms | FLOAT | 风速（m/s） |
| precip_period_mm / precip_period_h | FLOAT / TINYINT | AA1 时段累计降水量与时段长度(h) |
| vis_km | FLOAT | 能见度 km |
| rh_pct | FLOAT | 相对湿度（派生） |
| wind_force | TINYINT | 蒲福风级（派生） |
| season_code | TINYINT | 季节编码（派生，按北京时间） |
| qc_flag | TINYINT | 0 通过；1 可疑（保留值）；2 存在异常置空 |
| qc_rule_hits | VARCHAR(100) | 触发规则列表，如 `R01:temp_c;R03:temp_jump` |
| is_imputed | TINYINT | 是否存在插补值 |
| imputed_fields | VARCHAR(100) | 被插补字段列表 |

索引：`PRIMARY KEY(station_id, obs_time_bj)`，`KEY idx_bj(obs_time_bj)`，按 `obs_time_bj` 年 RANGE 分区。

### 3.3 DWS 汇总层

- **dws_daily_station**（PK `station_id, date`）：`temp_avg_c, temp_max_c, temp_min_c, temp_range_c, dew_avg_c, slp_avg_hpa, wind_speed_avg_ms, wind_speed_max_ms, wind_force_max, rh_avg_pct, vis_avg_km, obs_count, temp_valid_count`（来自 DWD），并左连接 GHCN 日值 `prcp_ghcn_mm, tmax_ghcn_c, tmin_ghcn_c, tavg_ghcn_c, awnd_ghcn_ms`。
- **dws_monthly_station**（PK `station_id, year_month`）：`temp_avg_c, temp_max_c, temp_min_c, temp_std_c, precip_total_mm, precip_days, wind_speed_avg_ms, wind_speed_max_ms, rh_avg_pct, slp_avg_hpa, vis_avg_km, obs_count, valid_days`。
- **dws_annual_station**（PK `station_id, year`）：`temp_avg_c, temp_max_c, temp_min_c, temp_std_c, precip_total_mm, precip_days, wind_speed_avg_ms, rh_avg_pct, slp_avg_hpa, obs_count`。

### 3.4 ADS 应用层（预聚合，供 ECharts/Spring Boot 接口，同步缓存 Redis）

| 表/文件 | 粒度 | 主要字段 | 服务图表 |
|---|---|---|---|
| ads_map_station_point | station_id | station_name, province, lat, lon, elev_m, temp_avg_c, precip_total_mm, wind_avg_ms, rh_avg_pct, latest_obs_time, complete_pct | 地图散点/气泡 |
| ads_heatmap_station_month | station_id × month | temp_clim_c, precip_clim_mm, rh_clim_pct | 热力图（站点×月份） |
| ads_trend_series | station_id × element × granularity × ts | value（日/月/年序列） | 折线图原始/聚合序列 |
| ads_trend_sampled | station_id × element × granularity × seq | ts, value（LTTB 抽样 ≤2000 点） | 折线图降维渲染（创新点 1） |
| ads_stats_summary | station_id × element | mean, max, min, std, cv, p05, p50, p95, trend_per_decade, n | 统计卡片/榜单 |
| ads_correlation | station_id × element_x × element_y | pearson_r, spearman_r, n | 相关性热力/矩阵 |
| ads_extremes | station_id × element × extreme_type | value, obs_time（各站极值） | 极值榜/大屏 |

Redis 键：`wx:ads:map`（JSON 数组）、`wx:ads:heatmap:{station}`、`wx:ads:stats:{station}`、`wx:ads:corr:{station}`、`wx:ads:sampled:{station}`、`wx:ads:trend:{station}:{element}:{granularity}`（月/年），TTL 24h；Redis 不可用时降级导出 `ads/redis_payload/` 样例。接口契约见 `docs/interface_design.md`。

> 统计口径补充：DWS 日/月/年聚合按北京时间将 DWD 截断在研究期 `[2015-01-01 00:00, 2025-01-01 00:00)` 内，避免 UTC 年末报文落入 2025 年产生仅 1 天的伪年度值；GHCN 日值天然在 2015–2024 内，全外连接后进入日/月/年汇总。

## 4. QC 与插补口径

见 `docs/quality_rules.md`。

## 5. 统计口径

见 `docs/stats_definitions.md`。
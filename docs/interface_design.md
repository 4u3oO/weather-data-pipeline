# 后端接口与缓存设计（ADS 数据服务契约）

> 面向开题报告技术栈 Spring Boot + Vue + ECharts + MySQL + Redis。本文档定义前置处理阶段产出的 ADS 表如何暴露为 HTTP JSON 接口以及 Redis 缓存键，样例均为本仓库 `data/samples/` 下由真实 ADS 数据导出的文件。

## 1. 通用约定

- 响应包裹：`{"code": 0, "message": "ok", "data": ...}`；`code != 0` 时 `message` 为错误说明。
- 时间：数据库存北京时间 `DATETIME`，JSON 以 `YYYY-MM-DD HH:MM:SS` 字符串输出；经纬度为 WGS84 十进制度。
- 站点标识 `station_id`：11 位字符串（USAF 6 位 + WBAN 5 位，如 `58457099999`）。注意 `ads_map_station_point` 在 Parquet 中为整型，接口层统一转字符串。
- 缓存策略：Redis 键前缀 `wx:ads:`，TTL 86400 秒；Redis 不可用时直接回源 MySQL/ADS 表或返回预导出载荷。

## 2. 接口清单

| 方法 | 路径 | 数据来源 | 说明 | 样例 |
|---|---|---|---|---|
| GET | `/api/map/stations` | ads_map_station_point | 全国站点地图点位（默认全量 300 站；样例截取前 30 站） | [map_stations.json](interface_samples/map_stations.json) |
| GET | `/api/station/{station_id}/heatmap` | ads_heatmap_station_month | 站点×12 月气候态（气温/降水/相对湿度） | [heatmap_58457099999.json](interface_samples/heatmap_58457099999.json) |
| GET | `/api/station/{station_id}/stats` | ads_stats_summary | 要素统计摘要（均值、极值、分位数、趋势） | [stats_58457099999.json](interface_samples/stats_58457099999.json) |
| GET | `/api/station/{station_id}/correlation` | ads_correlation | 多要素 Pearson/Spearman 相关 | [correlation_58457099999.json](interface_samples/correlation_58457099999.json) |
| GET | `/api/station/{station_id}/trend?element=temp_c&granularity=daily&mode=sampled` | ads_trend_sampled / ads_trend_series | 折线序列；`mode=sampled` 返回 LTTB 抽样（≤2000 点），`mode=full` 返回原始日/月/年序列 | [trend_sampled_58457099999_temp_c.json](interface_samples/trend_sampled_58457099999_temp_c.json) |
| GET | `/api/extremes?element=temp_c&type=max&limit=10` | ads_extremes + dim_station | 极值排行榜 | [extremes_top10_temp_max.json](interface_samples/extremes_top10_temp_max.json) |
| GET | `/api/provinces` | dim_station / ads_map_station_point | 省级行政区站点数汇总 | [provinces.json](interface_samples/provinces.json) |
| GET | `/api/geo/provinces` | 静态 GeoJSON | 省级地图底图；构建时由 `raw/geo/china_provinces.json` 简化后随前端静态资源发布 | — |

### 查询参数

- `trend`：`element ∈ {temp_c, precip_mm, rh_pct, wind_speed_ms}`；`granularity ∈ {daily, monthly, annual}`（注意 `precip_mm` 仅月/年）；`mode ∈ {sampled, full}`。
- `extremes`：`element` 同上；`type ∈ {max, min}`；`limit` 默认 10、最大 100。

## 3. Redis 键规范

| 键模式 | 值 | 说明 |
|---|---|---|
| `wx:ads:map` | JSON 数组 | 全国点位，一次取回 |
| `wx:ads:heatmap:{station_id}` | JSON 数组（12 项） | 月气候态 |
| `wx:ads:stats:{station_id}` | JSON 数组 | 统计摘要 |
| `wx:ads:corr:{station_id}` | JSON 数组 | 相关系数 |
| `wx:ads:trend:{station_id}:{element}:{granularity}` | JSON 数组（月/年完整序列） | 长序列按需回源 |
| `wx:ads:sampled:{station_id}` | JSON 数组（≤2000 点） | LTTB 抽样序列 |

当前本地 Redis（port 6379）写入状态见 `reports/redis_load.json`，共 3335 个键，TTL 86400s；`ads/redis_payload/` 保存降级样例（与 `data/samples` 同源字段）。

## 4. 前端图表映射（ECharts）

| 组件 | 接口 | 图表类型 |
|---|---|---|
| 全国站点地图 | `/api/map/stations` + `/api/geo/provinces` | `geo` + `scatter`（视觉映射：年均温/降水） |
| 站点详情-月气候态 | `/api/station/{id}/heatmap` | 柱线组合 / 热力图 |
| 趋势分析 | `/api/station/{id}/trend` | `line`（`sampling: 'lttb'` 可选前端二次抽样） |
| 统计卡片/要素对比 | `/api/station/{id}/stats`、`/correlation` | 指标卡 / 相关矩阵 |
| 极值大屏 | `/api/extremes` | 排行榜 + 地图飞线/标点 |

![站点分布](figures/fig5_station_map.png)

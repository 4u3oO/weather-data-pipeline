"""P5 统计分析与 ADS 预聚合（DuckDB SQL + Polars/NumPy 后处理）。

口径见 docs/stats_definitions.md：
  DWS：日（DWD 聚合 + GHCN 日值连接）、月、年
  ADS：地图点位、站点×月热力矩阵、日/月/年折线序列、LTTB 抽样、统计摘要、相关性、极值
"""
from __future__ import annotations

import json
import math
from datetime import datetime

import duckdb
import numpy as np
import polars as pl
from loguru import logger

from .config import Ctx, load_config

DWD_GLOB = "dwd_obs_hourly/year=*/part.parquet"


def _p(ctx: Ctx, *parts: str) -> str:
    return ctx.root.joinpath(*parts).as_posix()


def _connect(ctx: Ctx) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET threads=8; SET memory_limit='9GB'; SET preserve_insertion_order=false;")
    return con


def _pivot_daily_sql(ctx: Ctx) -> str:
    y0 = int(ctx.cfg["project"]["start_year"])
    y1 = int(ctx.cfg["project"]["end_year"])
    # 按北京时间截断到研究期 [y0-01-01, (y1+1)-01-01)，避免 UTC 年末记录落入次年产生“2025 年只有 1 天”的伪年度值
    return f"""
    WITH dwd AS (
      SELECT * FROM read_parquet('{_p(ctx, "dwd", DWD_GLOB)}', hive_partitioning=true)
      WHERE obs_time_bj >= TIMESTAMP '{y0}-01-01 00:00:00' AND obs_time_bj < TIMESTAMP '{y1 + 1}-01-01 00:00:00'
    ),
    d AS (
      SELECT station_id, CAST(obs_time_bj AS DATE) AS date,
             AVG(temp_c) AS temp_avg_c, MAX(temp_c) AS temp_max_c, MIN(temp_c) AS temp_min_c,
             AVG(dew_c) AS dew_avg_c, AVG(slp_hpa) AS slp_avg_hpa,
             AVG(wind_speed_ms) AS wind_speed_avg_ms, MAX(wind_speed_ms) AS wind_speed_max_ms,
             MAX(wind_force) AS wind_force_max, AVG(rh_pct) AS rh_avg_pct, AVG(vis_km) AS vis_avg_km,
             COUNT(*) AS obs_count, COUNT(temp_c) AS temp_valid_count
      FROM dwd GROUP BY 1, 2
    ),
    g AS (
      SELECT station_id, date, prcp_mm AS prcp_ghcn_mm, tmax_c AS tmax_ghcn_c, tmin_c AS tmin_ghcn_c,
             tavg_c AS tavg_ghcn_c, awnd_ms AS awnd_ghcn_ms
      FROM read_parquet('{_p(ctx, "staging", "ghcn_daily.parquet")}')
    )
    SELECT COALESCE(d.station_id, g.station_id) AS station_id,
           COALESCE(d.date, g.date) AS date,
           d.temp_avg_c, d.temp_max_c, d.temp_min_c,
           CAST(d.temp_max_c - d.temp_min_c AS FLOAT) AS temp_range_c,
           d.dew_avg_c, d.slp_avg_hpa, d.wind_speed_avg_ms, d.wind_speed_max_ms, d.wind_force_max,
           d.rh_avg_pct, d.vis_avg_km,
           COALESCE(d.obs_count, 0) AS obs_count, COALESCE(d.temp_valid_count, 0) AS temp_valid_count,
           g.prcp_ghcn_mm, g.tmax_ghcn_c, g.tmin_ghcn_c, g.tavg_ghcn_c, g.awnd_ghcn_ms
    FROM d FULL OUTER JOIN g ON d.station_id = g.station_id AND d.date = g.date
    """


def run_dws(ctx: Ctx) -> dict:
    con = _connect(ctx)
    metrics: dict = {}
    daily_path = ctx.path("dws", "dws_daily_station.parquet")
    con.execute(f"COPY ({_pivot_daily_sql(ctx)}) TO '{daily_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    n_daily = con.execute(f"SELECT COUNT(*) FROM read_parquet('{daily_path.as_posix()}')").fetchone()[0]
    metrics["dws_daily"] = n_daily

    monthly_path = ctx.path("dws", "dws_monthly_station.parquet")
    con.execute(f"""
      COPY (
        SELECT station_id, strftime(date, '%Y-%m') AS year_month,
               AVG(temp_avg_c) AS temp_avg_c, MAX(temp_max_c) AS temp_max_c, MIN(temp_min_c) AS temp_min_c,
               stddev_samp(temp_avg_c) AS temp_std_c,
               SUM(prcp_ghcn_mm) AS precip_total_mm,
               CAST(SUM(CASE WHEN prcp_ghcn_mm >= 0.1 THEN 1 ELSE 0 END) AS SMALLINT) AS precip_days,
               AVG(wind_speed_avg_ms) AS wind_speed_avg_ms, MAX(wind_speed_max_ms) AS wind_speed_max_ms,
               AVG(rh_avg_pct) AS rh_avg_pct, AVG(slp_avg_hpa) AS slp_avg_hpa, AVG(vis_avg_km) AS vis_avg_km,
               CAST(SUM(obs_count) AS INT) AS obs_count, CAST(COUNT(*) AS SMALLINT) AS valid_days
        FROM read_parquet('{daily_path.as_posix()}')
        GROUP BY 1, 2 ORDER BY 1, 2
      ) TO '{monthly_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    metrics["dws_monthly"] = con.execute(f"SELECT COUNT(*) FROM read_parquet('{monthly_path.as_posix()}')").fetchone()[0]

    annual_path = ctx.path("dws", "dws_annual_station.parquet")
    con.execute(f"""
      COPY (
        SELECT station_id, CAST(EXTRACT(year FROM date) AS SMALLINT) AS year,
               AVG(temp_avg_c) AS temp_avg_c, MAX(temp_max_c) AS temp_max_c, MIN(temp_min_c) AS temp_min_c,
               stddev_samp(temp_avg_c) AS temp_std_c,
               SUM(prcp_ghcn_mm) AS precip_total_mm,
               CAST(SUM(CASE WHEN prcp_ghcn_mm >= 0.1 THEN 1 ELSE 0 END) AS SMALLINT) AS precip_days,
               AVG(wind_speed_avg_ms) AS wind_speed_avg_ms, AVG(rh_avg_pct) AS rh_avg_pct, AVG(slp_avg_hpa) AS slp_avg_hpa,
               CAST(SUM(obs_count) AS INT) AS obs_count
        FROM read_parquet('{daily_path.as_posix()}')
        GROUP BY 1, 2 ORDER BY 1, 2
      ) TO '{annual_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    metrics["dws_annual"] = con.execute(f"SELECT COUNT(*) FROM read_parquet('{annual_path.as_posix()}')").fetchone()[0]
    con.close()
    logger.info(f"[stats] DWS 完成: {metrics}")
    return metrics


def lttb(x: np.ndarray, y: np.ndarray, threshold: int) -> np.ndarray:
    """Largest-Triangle-Three-Buckets 降采样，返回被选中的索引数组。"""
    n = len(y)
    if threshold >= n or threshold <= 2:
        return np.arange(n)
    idx = np.empty(threshold, dtype=np.int64)
    idx[0] = 0
    idx[-1] = n - 1
    bucket_size = (n - 2) / (threshold - 2)
    a = 0
    for i in range(threshold - 2):
        # 下一桶范围
        avg_start = int(math.floor((i + 1) * bucket_size)) + 1
        avg_end = int(math.floor((i + 2) * bucket_size)) + 1
        avg_end = min(avg_end, n)
        if avg_start >= avg_end:
            avg_start = min(avg_start, n - 1)
            avg_end = min(avg_start + 1, n)
        avg_x = x[avg_start:avg_end].mean()
        avg_y = y[avg_start:avg_end].mean()
        # 当前桶范围
        start = int(math.floor(i * bucket_size)) + 1
        end = int(math.floor((i + 1) * bucket_size)) + 1
        end = min(end, n)
        if end <= start:
            end = min(start + 1, n)
        area = np.abs((x[a] - avg_x) * (y[start:end] - y[a]) - (x[a] - x[start:end]) * (avg_y - y[a])) * 0.5
        idx[i + 1] = start + int(np.argmax(area))
        a = idx[i + 1]
    return idx


def run_lttb(ctx: Ctx) -> dict:
    """对每站逐日气温序列（2015–2024）做 LTTB，输出 threshold 点（配置 stats.lttb_points，默认 2000）；并量化重构误差。"""
    daily = pl.read_parquet(ctx.path("dws", "dws_daily_station.parquet"))
    threshold = int(ctx.cfg["stats"]["lttb_points"])
    daily = daily.filter(pl.col("temp_avg_c").is_not_null()).sort(["station_id", "date"])
    out_rows = []
    rel_errors = []
    rmse_list = []
    even_rmse_list = []
    even_rel_list = []
    curve_ths = sorted(set([365, 500, 730, 1000, 1500, 2000, threshold]))
    curve: dict[int, list[float]] = {t: [] for t in curve_ths}
    for (sid,), g in daily.group_by(["station_id"], maintain_order=True):
        if g.height < 30:
            continue
        x = (g["date"].cast(pl.Int64).to_numpy() / 86400.0)
        y = g["temp_avg_c"].to_numpy().astype(float)
        rng = float(np.nanmax(y) - np.nanmin(y)) or 1.0
        idx = lttb(x, y, threshold)
        # 以线性插值重构整条序列并计算误差
        rec = np.interp(x, x[idx], y[idx])
        resid = rec - y
        rmse = float(np.sqrt(np.mean(resid ** 2)))
        rmse_list.append(rmse)
        rel_errors.append(rmse / rng)
        # 等间隔抽样基线
        even_idx = np.unique(np.linspace(0, g.height - 1, min(threshold, g.height)).astype(int))
        rec_even = np.interp(x, x[even_idx], y[even_idx])
        even_rmse = float(np.sqrt(np.mean((rec_even - y) ** 2)))
        even_rmse_list.append(even_rmse)
        even_rel_list.append(even_rmse / rng)
        for tt in curve_ths:
            it = idx if tt == threshold else lttb(x, y, tt)
            rt = np.interp(x, x[it], y[it])
            curve[tt].append(float(np.sqrt(np.mean((rt - y) ** 2)) / rng))
        sub = g[idx.tolist()]
        for seq, (d, v) in enumerate(zip(sub["date"].to_list(), sub["temp_avg_c"].to_list())):
            out_rows.append({"station_id": sid, "element": "temp_c", "granularity": "daily", "seq": seq,
                             "ts": datetime.combine(d, datetime.min.time()), "value_v": float(v),
                             "raw_index": int(idx[seq]), "n_raw": g.height})
    out = pl.DataFrame(out_rows).with_columns(pl.col("ts").cast(pl.Datetime("us")))
    path = ctx.path("ads", "ads_trend_sampled.parquet")
    out.write_parquet(path, compression="zstd")
    metrics = {
        "series": len(rmse_list), "threshold": threshold,
        "avg_points": float(out.group_by("station_id").len()["len"].mean()) if out.height else 0,
        "rmse_mean_c": float(np.mean(rmse_list)) if rmse_list else None,
        "relative_rmse_vs_range_mean": float(np.mean(rel_errors)) if rel_errors else None,
        "relative_rmse_vs_range_p95": float(np.percentile(rel_errors, 95)) if rel_errors else None,
        "even_sampling_rmse_mean_c": float(np.mean(even_rmse_list)) if even_rmse_list else None,
        "even_sampling_rel_vs_range_mean": float(np.mean(even_rel_list)) if even_rel_list else None,
        "threshold_curve": {str(t): {"rel_rmse_vs_range_mean": float(np.mean(v)), "rel_rmse_vs_range_p95": float(np.percentile(v, 95))}
                            for t, v in curve.items() if v},
        "rows": out.height,
    }
    ctx.path("reports", "lttb_metrics.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info(f"[stats] LTTB: {metrics}")
    return metrics


def run_ads(ctx: Ctx) -> dict:
    con = _connect(ctx)
    daily = _p(ctx, "dws", "dws_daily_station.parquet")
    monthly = _p(ctx, "dws", "dws_monthly_station.parquet")
    annual = _p(ctx, "dws", "dws_annual_station.parquet")
    metrics: dict = {}

    # 1) 地图点位
    map_path = ctx.path("ads", "ads_map_station_point.parquet")
    con.execute(f"""
      COPY (
        WITH dwd AS (
          SELECT station_id, AVG(temp_c) AS temp_avg_c, AVG(wind_speed_ms) AS wind_avg_ms,
                 AVG(rh_pct) AS rh_avg_pct, MAX(obs_time_bj) AS latest_obs_time,
                 COUNT(temp_c) * 100.0 / NULLIF(COUNT(*), 0) AS complete_pct
          FROM read_parquet('{_p(ctx, "dwd", DWD_GLOB)}', hive_partitioning=true) GROUP BY station_id
        ),
        pr AS (
          SELECT station_id, SUM(prcp_ghcn_mm) AS precip_total_mm
          FROM read_parquet('{daily}') GROUP BY station_id
        )
        SELECT s.station_id, s.station_name, s.province, s.lat, s.lon, s.elev_m,
               CAST(d.temp_avg_c AS FLOAT) AS temp_avg_c, CAST(p.precip_total_mm AS FLOAT) AS precip_total_mm,
               CAST(d.wind_avg_ms AS FLOAT) AS wind_avg_ms, CAST(d.rh_avg_pct AS FLOAT) AS rh_avg_pct,
               d.latest_obs_time, CAST(d.complete_pct AS FLOAT) AS complete_pct
        FROM read_csv_auto('{_p(ctx, "raw", "meta", "dim_station.csv")}') s
        LEFT JOIN dwd d ON s.station_id = d.station_id
        LEFT JOIN pr p ON s.station_id = p.station_id
        ORDER BY s.province, s.station_id
      ) TO '{map_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    metrics["ads_map"] = con.execute(f"SELECT COUNT(*) FROM read_parquet('{map_path.as_posix()}')").fetchone()[0]

    # 2) 热力矩阵 站点×月份（10 年气候态）
    heat_path = ctx.path("ads", "ads_heatmap_station_month.parquet")
    con.execute(f"""
      COPY (
        SELECT station_id, CAST(SUBSTR(year_month, 6, 2) AS TINYINT) AS month,
               AVG(temp_avg_c) AS temp_clim_c, AVG(precip_total_mm) AS precip_clim_mm, AVG(rh_avg_pct) AS rh_clim_pct
        FROM read_parquet('{monthly}') GROUP BY 1, 2 ORDER BY 1, 2
      ) TO '{heat_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    metrics["ads_heatmap"] = con.execute(f"SELECT COUNT(*) FROM read_parquet('{heat_path.as_posix()}')").fetchone()[0]

    # 3) 折线序列（日：气温；月/年：气温、降水、风速、湿度）
    trend_path = ctx.path("ads", "ads_trend_series.parquet")
    con.execute(f"""
      COPY (
        SELECT station_id, 'temp_c' AS element, 'daily' AS granularity, CAST(date AS TIMESTAMP) AS ts,
               CAST(temp_avg_c AS DOUBLE) AS value_v
        FROM read_parquet('{daily}') WHERE temp_avg_c IS NOT NULL
        UNION ALL
        SELECT station_id, 'temp_c', 'monthly', CAST(strptime(year_month || '-01', '%Y-%m-%d') AS TIMESTAMP), CAST(temp_avg_c AS DOUBLE) FROM read_parquet('{monthly}') WHERE temp_avg_c IS NOT NULL
        UNION ALL
        SELECT station_id, 'precip_mm', 'monthly', CAST(strptime(year_month || '-01', '%Y-%m-%d') AS TIMESTAMP), CAST(precip_total_mm AS DOUBLE) FROM read_parquet('{monthly}') WHERE precip_total_mm IS NOT NULL
        UNION ALL
        SELECT station_id, 'wind_speed_ms', 'monthly', CAST(strptime(year_month || '-01', '%Y-%m-%d') AS TIMESTAMP), CAST(wind_speed_avg_ms AS DOUBLE) FROM read_parquet('{monthly}') WHERE wind_speed_avg_ms IS NOT NULL
        UNION ALL
        SELECT station_id, 'rh_pct', 'monthly', CAST(strptime(year_month || '-01', '%Y-%m-%d') AS TIMESTAMP), CAST(rh_avg_pct AS DOUBLE) FROM read_parquet('{monthly}') WHERE rh_avg_pct IS NOT NULL
        UNION ALL
        SELECT station_id, 'temp_c', 'annual', CAST(MAKE_DATE(CAST(year AS INTEGER), 1, 1) AS TIMESTAMP), CAST(temp_avg_c AS DOUBLE) FROM read_parquet('{annual}') WHERE temp_avg_c IS NOT NULL
        UNION ALL
        SELECT station_id, 'precip_mm', 'annual', CAST(MAKE_DATE(CAST(year AS INTEGER), 1, 1) AS TIMESTAMP), CAST(precip_total_mm AS DOUBLE) FROM read_parquet('{annual}') WHERE precip_total_mm IS NOT NULL
        UNION ALL
        SELECT station_id, 'wind_speed_ms', 'annual', CAST(MAKE_DATE(CAST(year AS INTEGER), 1, 1) AS TIMESTAMP), CAST(wind_speed_avg_ms AS DOUBLE) FROM read_parquet('{annual}') WHERE wind_speed_avg_ms IS NOT NULL
        UNION ALL
        SELECT station_id, 'rh_pct', 'annual', CAST(MAKE_DATE(CAST(year AS INTEGER), 1, 1) AS TIMESTAMP), CAST(rh_avg_pct AS DOUBLE) FROM read_parquet('{annual}') WHERE rh_avg_pct IS NOT NULL
      ) TO '{trend_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    metrics["ads_trend_series"] = con.execute(f"SELECT COUNT(*) FROM read_parquet('{trend_path.as_posix()}')").fetchone()[0]

    # 4) 统计摘要：基于日值序列（站点 × 要素），趋势基于年均值
    stats_path = ctx.path("ads", "ads_stats_summary.parquet")
    con.execute(f"""
      COPY (
        WITH long_daily AS (
          SELECT station_id, 'temp_c' AS element, CAST(date AS TIMESTAMP) AS ts, CAST(temp_avg_c AS DOUBLE) AS v FROM read_parquet('{daily}')
          UNION ALL SELECT station_id, 'rh_pct', CAST(date AS TIMESTAMP), CAST(rh_avg_pct AS DOUBLE) FROM read_parquet('{daily}')
          UNION ALL SELECT station_id, 'wind_speed_ms', CAST(date AS TIMESTAMP), CAST(wind_speed_avg_ms AS DOUBLE) FROM read_parquet('{daily}')
          UNION ALL SELECT station_id, 'slp_hpa', CAST(date AS TIMESTAMP), CAST(slp_avg_hpa AS DOUBLE) FROM read_parquet('{daily}')
          UNION ALL SELECT station_id, 'precip_mm', CAST(date AS TIMESTAMP), CAST(prcp_ghcn_mm AS DOUBLE) FROM read_parquet('{daily}')
        ),
        base AS (
          SELECT station_id, element,
                 AVG(v) AS mean_v, MAX(v) AS max_v, MIN(v) AS min_v,
                 stddev_samp(v) AS std_v, COUNT(v) AS n,
                 quantile_cont(v, 0.05) AS p05, quantile_cont(v, 0.50) AS p50, quantile_cont(v, 0.95) AS p95
          FROM long_daily WHERE v IS NOT NULL GROUP BY 1, 2
        ),
        annual_long AS (
          SELECT station_id, 'temp_c' AS element, CAST(EXTRACT(year FROM ts) AS INTEGER) AS yr, AVG(v) AS yv FROM long_daily WHERE element='temp_c' GROUP BY 1, 2, 3
          UNION ALL SELECT station_id, 'rh_pct', CAST(EXTRACT(year FROM ts) AS INTEGER), AVG(v) FROM long_daily WHERE element='rh_pct' GROUP BY 1, 2, 3
          UNION ALL SELECT station_id, 'wind_speed_ms', CAST(EXTRACT(year FROM ts) AS INTEGER), AVG(v) FROM long_daily WHERE element='wind_speed_ms' GROUP BY 1, 2, 3
          UNION ALL SELECT station_id, 'slp_hpa', CAST(EXTRACT(year FROM ts) AS INTEGER), AVG(v) FROM long_daily WHERE element='slp_hpa' GROUP BY 1, 2, 3
          UNION ALL SELECT station_id, 'precip_mm', CAST(EXTRACT(year FROM ts) AS INTEGER), SUM(v) FROM long_daily WHERE element='precip_mm' GROUP BY 1, 2, 3
        ),
        trend AS (
          SELECT station_id, element, regr_slope(yv, yr) * 10.0 AS trend_per_decade, COUNT(*) AS ny
          FROM annual_long WHERE yv IS NOT NULL GROUP BY 1, 2
        )
        SELECT b.station_id, b.element,
               CAST(b.mean_v AS DOUBLE) AS mean_v, CAST(b.max_v AS DOUBLE) AS max_v, CAST(b.min_v AS DOUBLE) AS min_v,
               CAST(b.std_v AS DOUBLE) AS std_v,
               CASE WHEN b.mean_v IS NULL OR b.mean_v = 0 THEN NULL ELSE CAST(b.std_v / ABS(b.mean_v) AS DOUBLE) END AS cv,
               CAST(b.p05 AS DOUBLE) AS p05, CAST(b.p50 AS DOUBLE) AS p50, CAST(b.p95 AS DOUBLE) AS p95,
               CASE WHEN t.ny >= 5 THEN CAST(t.trend_per_decade AS DOUBLE) ELSE NULL END AS trend_per_decade,
               b.n
        FROM base b LEFT JOIN trend t ON b.station_id = t.station_id AND b.element = t.element
        ORDER BY b.station_id, b.element
      ) TO '{stats_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    metrics["ads_stats"] = con.execute(f"SELECT COUNT(*) FROM read_parquet('{stats_path.as_posix()}')").fetchone()[0]

    # 5) 多要素相关性（日值，成对完整观测；Pearson + Spearman）
    pairs = [("temp_c", "rh_pct", "temp_avg_c", "rh_avg_pct"),
             ("temp_c", "precip_mm", "temp_avg_c", "prcp_ghcn_mm"),
             ("temp_c", "wind_speed_ms", "temp_avg_c", "wind_speed_avg_ms"),
             ("temp_c", "slp_hpa", "temp_avg_c", "slp_avg_hpa"),
             ("rh_pct", "precip_mm", "rh_avg_pct", "prcp_ghcn_mm"),
             ("wind_speed_ms", "rh_pct", "wind_speed_avg_ms", "rh_avg_pct")]
    corr_path = ctx.path("ads", "ads_correlation.parquet")
    corr_frames = []
    for ex, ey, cx, cy in pairs:
        q = f"""
          WITH p AS (
            SELECT station_id, CAST({cx} AS DOUBLE) AS x, CAST({cy} AS DOUBLE) AS y
            FROM read_parquet('{daily}') WHERE {cx} IS NOT NULL AND {cy} IS NOT NULL
          ),
          r AS (
            SELECT station_id, x, y, RANK() OVER (PARTITION BY station_id ORDER BY x) AS rx,
                   RANK() OVER (PARTITION BY station_id ORDER BY y) AS ry FROM p
          )
          SELECT station_id, '{ex}' AS element_x, '{ey}' AS element_y,
                 corr(x, y) AS pearson_r, corr(rx, ry) AS spearman_r, COUNT(*) AS n
          FROM r GROUP BY station_id HAVING COUNT(*) >= {int(ctx.cfg["stats"]["min_samples"])}
        """
        corr_frames.append(pl.from_arrow(con.execute(q).to_arrow_table()))
    corr_df = pl.concat(corr_frames, how="vertical_relaxed").with_columns([
        pl.col("pearson_r").cast(pl.Float64), pl.col("spearman_r").cast(pl.Float64), pl.col("n").cast(pl.Int64)
    ]).sort(["station_id", "element_x", "element_y"])
    corr_df.write_parquet(corr_path, compression="zstd")
    metrics["ads_correlation"] = corr_df.height

    # 6) 极值（站点 × 要素 × max/min；仅真实观测，不含插补值）
    ext_path = ctx.path("ads", "ads_extremes.parquet")
    elem_queries = []
    for el in ["temp_c", "dew_c", "slp_hpa", "wind_speed_ms", "rh_pct", "vis_km"]:
        elem_queries.append(f"""
          SELECT station_id, '{el}' AS element, 'max' AS extreme_type, MAX({el}) AS value_v,
                 arg_max(obs_time_bj, {el}) AS obs_time_bj
          FROM dwd_raw WHERE {el} IS NOT NULL AND is_imputed = 0 GROUP BY station_id
          UNION ALL
          SELECT station_id, '{el}', 'min', MIN({el}), arg_min(obs_time_bj, {el})
          FROM dwd_raw WHERE {el} IS NOT NULL AND is_imputed = 0 GROUP BY station_id
        """)
    elem_queries.append(f"""
      SELECT station_id, 'precip_mm' AS element, 'max' AS extreme_type, MAX(prcp_ghcn_mm) AS value_v,
             arg_max(CAST(date AS TIMESTAMP), prcp_ghcn_mm) AS obs_time_bj
      FROM read_parquet('{daily}') WHERE prcp_ghcn_mm IS NOT NULL GROUP BY station_id
    """)
    con.execute(f"""
      COPY (
        WITH dwd_raw AS (SELECT * FROM read_parquet('{_p(ctx, "dwd", DWD_GLOB)}', hive_partitioning=true))
        {' UNION ALL '.join(elem_queries)}
      ) TO '{ext_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    metrics["ads_extremes"] = con.execute(f"SELECT COUNT(*) FROM read_parquet('{ext_path.as_posix()}')").fetchone()[0]

    # 7) LTTB 抽样
    metrics.update(run_lttb(ctx))
    con.close()
    ctx.path("reports", "ads_metrics.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info(f"[stats] ADS 完成: {metrics}")
    return metrics


def run_validation(ctx: Ctx) -> dict:
    """用 pandas/numpy 朴素实现抽检 8 个站点：均值、样本标准差、趋势斜率、Pearson 相关，与产物比较。"""
    import pandas as pd
    rng = np.random.default_rng(42)
    daily = pd.read_parquet(ctx.path("dws", "dws_daily_station.parquet"))
    stats = pd.read_parquet(ctx.path("ads", "ads_stats_summary.parquet"))
    corr = pd.read_parquet(ctx.path("ads", "ads_correlation.parquet"))
    sids = sorted(daily["station_id"].unique().tolist())
    sample = rng.choice(sids, size=min(10, len(sids)), replace=False).tolist()
    diffs = []
    for sid in sample:
        d = daily[daily["station_id"] == sid].sort_values("date")
        for el, col in [("temp_c", "temp_avg_c"), ("rh_pct", "rh_avg_pct"), ("wind_speed_ms", "wind_speed_avg_ms")]:
            x = d[col].dropna().to_numpy(dtype=float)
            got = stats[(stats["station_id"] == sid) & (stats["element"] == el)].iloc[0]
            diffs.append(abs(np.mean(x) - got["mean_v"]))
            diffs.append(abs(np.std(x, ddof=1) - got["std_v"]))
            # 年度均值线性趋势
            dd = d[["date", col]].dropna().copy()
            dd["yr"] = pd.to_datetime(dd["date"]).dt.year
            ann = dd.groupby("yr")[col].mean().reset_index()
            if len(ann) >= 5:
                b = np.polyfit(ann["yr"].to_numpy(float), ann[col].to_numpy(float), 1)[0] * 10
                diffs.append(abs(b - got["trend_per_decade"]))
        # Pearson 相关
        sub = d[["temp_avg_c", "rh_avg_pct"]].dropna()
        if len(sub) >= 30:
            r = np.corrcoef(sub["temp_avg_c"], sub["rh_avg_pct"])[0, 1]
            got = corr[(corr["station_id"] == sid) & (corr["element_x"] == "temp_c") & (corr["element_y"] == "rh_pct")].iloc[0]
            diffs.append(abs(r - got["pearson_r"]))
    res = {"sample_stations": sample, "checks": len(diffs), "max_abs_diff": float(np.max(diffs)),
           "tolerance": 1e-6, "passed": bool(np.max(diffs) < 1e-6)}
    ctx.path("reports", "stats_validation.json").write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info(f"[stats] 交叉校验: {res}")
    return res


def run_stats(ctx: Ctx) -> dict:
    out = {}
    out["dws"] = run_dws(ctx)
    out["ads"] = run_ads(ctx)
    out["validation"] = run_validation(ctx)
    return out


def main(argv: list[str] | None = None) -> None:
    import argparse
    ap = argparse.ArgumentParser(description="统计分析与 ADS 预聚合")
    ap.add_argument("--skip-validation", action="store_true")
    args = ap.parse_args(argv)
    ctx = load_config()
    if args.skip_validation:
        run_dws(ctx); run_ads(ctx)
    else:
        run_stats(ctx)


if __name__ == "__main__":
    main()
"""P4 MySQL 建模/入库 + Redis 预聚合缓存。

- 建库建表：sql/ddl/*.sql
- 批量导入：把 Parquet/CSV 写成 TSV，用 LOAD DATA LOCAL INFILE（REPLACE INTO，幂等）
- Redis：把 ADS 预聚合结果写入 wx:ads:* 键（TTL 24h）；Redis 不可用时降级为导出缓存载荷样例
"""
from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pymysql
from loguru import logger

from .config import Ctx, load_config, mysql_params

TABLE_COLUMNS: dict[str, list[str]] = {
    "dim_station": ["station_id", "usaf", "wban", "station_name", "province", "adcode", "country", "lat", "lon",
                    "elev_m", "begin_date", "end_date", "ghcn_id"],
    "dwd_obs_hourly": ["station_id", "obs_time_bj", "obs_time_utc", "year", "report_type", "temp_c", "dew_c",
                       "slp_hpa", "wind_dir_deg", "wind_speed_ms", "precip_period_mm", "precip_period_h", "vis_km",
                       "rh_pct", "wind_force", "season_code", "qc_flag", "qc_rule_hits", "is_imputed", "imputed_fields"],
    "dws_daily_station": ["station_id", "date", "temp_avg_c", "temp_max_c", "temp_min_c", "temp_range_c", "dew_avg_c",
                          "slp_avg_hpa", "wind_speed_avg_ms", "wind_speed_max_ms", "wind_force_max", "rh_avg_pct",
                          "vis_avg_km", "obs_count", "temp_valid_count", "prcp_ghcn_mm", "tmax_ghcn_c", "tmin_ghcn_c",
                          "tavg_ghcn_c", "awnd_ghcn_ms"],
    "dws_monthly_station": ["station_id", "year_month", "temp_avg_c", "temp_max_c", "temp_min_c", "temp_std_c",
                            "precip_total_mm", "precip_days", "wind_speed_avg_ms", "wind_speed_max_ms", "rh_avg_pct",
                            "slp_avg_hpa", "vis_avg_km", "obs_count", "valid_days"],
    "dws_annual_station": ["station_id", "year", "temp_avg_c", "temp_max_c", "temp_min_c", "temp_std_c",
                           "precip_total_mm", "precip_days", "wind_speed_avg_ms", "rh_avg_pct", "slp_avg_hpa", "obs_count"],
    "ads_map_station_point": ["station_id", "station_name", "province", "lat", "lon", "elev_m", "temp_avg_c",
                              "precip_total_mm", "wind_avg_ms", "rh_avg_pct", "latest_obs_time", "complete_pct"],
    "ads_heatmap_station_month": ["station_id", "month", "temp_clim_c", "precip_clim_mm", "rh_clim_pct"],
    "ads_stats_summary": ["station_id", "element", "mean_v", "max_v", "min_v", "std_v", "cv", "p05", "p50", "p95",
                          "trend_per_decade", "n"],
    "ads_correlation": ["station_id", "element_x", "element_y", "pearson_r", "spearman_r", "n"],
    "ads_extremes": ["station_id", "element", "extreme_type", "value_v", "obs_time_bj"],
    "ads_trend_series": ["station_id", "element", "granularity", "ts", "value_v"],
    "ads_trend_sampled": ["station_id", "element", "granularity", "seq", "ts", "value_v"],
}


def mysql_connect(ctx: Ctx, with_db: bool = True):
    p = mysql_params(ctx.cfg)
    kw = dict(host=p["host"], port=int(p["port"]), user=p["user"], password=p["password"], charset=p.get("charset", "utf8mb4"),
              autocommit=True, local_infile=bool(p.get("local_infile", True)))
    if with_db:
        kw["database"] = p["database"]
    return pymysql.connect(**kw)


def create_schema(ctx: Ctx) -> None:
    db = ctx.cfg["mysql"]["database"]
    con = mysql_connect(ctx, with_db=False)
    with con.cursor() as cur:
        cur.execute(f"CREATE DATABASE IF NOT EXISTS `{db}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
        cur.execute(f"USE `{db}`")
        for sql_file in sorted((ctx.repo / "sql" / "ddl").glob("*.sql")):
            text = sql_file.read_text(encoding="utf-8")
            lines = [ln for ln in text.splitlines() if not ln.strip().startswith("--")]
            for stmt in "\n".join(lines).split(";"):
                s = stmt.strip()
                if s:
                    cur.execute(s)
    con.close()
    logger.info("[load] MySQL schema 就绪")


def _to_tsv(df: pl.DataFrame, columns: list[str], path: Path) -> int:
    """按表字段顺序导出 TSV，NULL -> \\N，日期时间转为 MySQL 字面量。"""
    exprs = []
    for c in columns:
        col = pl.col(c)
        dt = df.schema.get(c)
        if dt in (pl.Date,):
            col = col.cast(pl.Utf8)
        elif isinstance(dt, pl.Datetime):
            col = col.dt.strftime("%Y-%m-%d %H:%M:%S")
        else:
            col = col.cast(pl.Utf8)
        exprs.append(col.alias(c))
    out = df.select(exprs)
    out.write_csv(path, separator="\t", quote_char='"', null_value="\\N", include_header=True)
    return out.height


def _load_tsv(con, table: str, columns: list[str], tsv: Path, mode: str = "replace") -> int:
    cols = ",".join(f"`{c}`" for c in columns)
    mode_sql = {"replace": "REPLACE", "ignore": "IGNORE", "insert": ""}.get(mode, "REPLACE")
    sql = (f"LOAD DATA LOCAL INFILE %s {mode_sql} INTO TABLE `{table}` CHARACTER SET utf8mb4 "
           f"FIELDS TERMINATED BY '\\t' OPTIONALLY ENCLOSED BY '\"' ESCAPED BY '\\\\' "
           f"LINES TERMINATED BY '\\n' IGNORE 1 LINES ({cols})")
    with con.cursor() as cur:
        cur.execute(sql, (str(tsv).replace("\\", "/"),))
        n = cur.rowcount
    return n


def _count(con, table: str) -> int:
    with con.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM `{table}`")
        return int(cur.fetchone()[0])


def load_dim(ctx: Ctx, con) -> int:
    with con.cursor() as cur:
        cur.execute("TRUNCATE TABLE dim_station")
    df = pl.read_csv(ctx.raw("meta", "dim_station.csv"), infer_schema_length=0)
    df = df.with_columns([
        pl.col("lat").cast(pl.Float64), pl.col("lon").cast(pl.Float64), pl.col("elev_m").cast(pl.Float64),
        pl.when(pl.col("begin_date").str.len_chars() == 8).then(pl.col("begin_date").str.strptime(pl.Date, "%Y%m%d", strict=False)).otherwise(None).alias("begin_date"),
        pl.when(pl.col("end_date").str.len_chars() == 8).then(pl.col("end_date").str.strptime(pl.Date, "%Y%m%d", strict=False)).otherwise(None).alias("end_date"),
        pl.col("ghcn_id").replace("", None),
    ])
    tsv = ctx.path("staging", "load_dim_station.tsv")
    n = _to_tsv(df, TABLE_COLUMNS["dim_station"], tsv)
    _load_tsv(con, "dim_station", TABLE_COLUMNS["dim_station"], tsv, mode="insert")
    return n


def load_dwd(ctx: Ctx, con, years: list[int]) -> dict:
    res = {}
    # 全量重载：先清空分区表，再用普通 LOAD DATA（比 REPLACE 快数倍）
    with con.cursor() as cur:
        cur.execute("TRUNCATE TABLE dwd_obs_hourly")
    for y in years:
        p = ctx.path("dwd", "dwd_obs_hourly", f"year={y}", "part.parquet")
        if not p.exists():
            continue
        df = pl.read_parquet(p)
        tsv = ctx.path("staging", f"load_dwd_{y}.tsv")
        n = _to_tsv(df, TABLE_COLUMNS["dwd_obs_hourly"], tsv)
        with con.cursor() as cur:
            cur.execute("ALTER TABLE dwd_obs_hourly DISABLE KEYS")
        _load_tsv(con, "dwd_obs_hourly", TABLE_COLUMNS["dwd_obs_hourly"], tsv, mode="insert")
        with con.cursor() as cur:
            cur.execute("ALTER TABLE dwd_obs_hourly ENABLE KEYS")
        tsv.unlink(missing_ok=True)
        res[y] = n
        logger.info(f"[load] DWD {y} 导入 {n} 行")
    return res


def load_parquet_table(ctx: Ctx, con, table: str, parquet: Path) -> int:
    df = pl.read_parquet(parquet)
    tsv = ctx.path("staging", f"load_{table}.tsv")
    n = _to_tsv(df, TABLE_COLUMNS[table], tsv)
    with con.cursor() as cur:
        cur.execute(f"TRUNCATE TABLE `{table}`")
    _load_tsv(con, table, TABLE_COLUMNS[table], tsv, mode="insert")
    tsv.unlink(missing_ok=True)
    logger.info(f"[load] {table} 导入 {n} 行")
    return n


def run_load(ctx: Ctx, with_dwd: bool = True) -> dict:
    create_schema(ctx)
    con = mysql_connect(ctx)
    # 批量导入加速（会话级）：关闭 binlog；表为流水线自建数据，可安全关闭唯一/外键校验
    try:
        with con.cursor() as cur:
            cur.execute("SET SESSION sql_log_bin=0")
            cur.execute("SET SESSION unique_checks=0")
            cur.execute("SET SESSION foreign_key_checks=0")
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[load] 会话加速设置跳过: {e}")
    report: dict = {"tables": {}}
    report["tables"]["dim_station"] = load_dim(ctx, con)
    if with_dwd:
        report["dwd_years"] = load_dwd(ctx, con, list(range(int(ctx.cfg["project"]["start_year"]), int(ctx.cfg["project"]["end_year"]) + 1)))
    mapping = {
        "dws_daily_station": ctx.path("dws", "dws_daily_station.parquet"),
        "dws_monthly_station": ctx.path("dws", "dws_monthly_station.parquet"),
        "dws_annual_station": ctx.path("dws", "dws_annual_station.parquet"),
        "ads_map_station_point": ctx.path("ads", "ads_map_station_point.parquet"),
        "ads_heatmap_station_month": ctx.path("ads", "ads_heatmap_station_month.parquet"),
        "ads_stats_summary": ctx.path("ads", "ads_stats_summary.parquet"),
        "ads_correlation": ctx.path("ads", "ads_correlation.parquet"),
        "ads_extremes": ctx.path("ads", "ads_extremes.parquet"),
        "ads_trend_series": ctx.path("ads", "ads_trend_series.parquet"),
        "ads_trend_sampled": ctx.path("ads", "ads_trend_sampled.parquet"),
    }
    for table, pq in mapping.items():
        if pq.exists():
            report["tables"][table] = load_parquet_table(ctx, con, table, pq)
    # 行数核对
    report["db_counts"] = {t: _count(con, t) for t in TABLE_COLUMNS}
    con.close()
    ctx.path("reports", "mysql_load_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info(f"[load] MySQL 入库完成: {report['db_counts']}")
    return report


# ---------------------------------------------------------------- Redis
def run_redis(ctx: Ctx, limit_stations: int | None = None) -> dict:
    """将 ADS 预聚合结果写入 Redis；不可用时导出载荷样例并返回 degraded。"""
    import redis

    rc = ctx.cfg["redis"]
    payload_dir = ctx.path("ads", "redis_payload")
    payload_dir.mkdir(parents=True, exist_ok=True)
    mp = pl.read_parquet(ctx.path("ads", "ads_map_station_point.parquet"))
    sids = mp["station_id"].cast(pl.Utf8).to_list()  # 统一为字符串，与其余 ADS 表的 station_id 对齐
    if limit_stations:
        sids = sids[:limit_stations]
    heat = pl.read_parquet(ctx.path("ads", "ads_heatmap_station_month.parquet"))
    stats_df = pl.read_parquet(ctx.path("ads", "ads_stats_summary.parquet"))
    corr = pl.read_parquet(ctx.path("ads", "ads_correlation.parquet"))
    sampled = pl.read_parquet(ctx.path("ads", "ads_trend_sampled.parquet"))
    trend = pl.read_parquet(ctx.path("ads", "ads_trend_series.parquet")).filter(pl.col("granularity") != "daily")

    ttl = int(rc.get("ttl_seconds", 86400))
    status = "ok"
    r = None
    try:
        r = redis.Redis(host=rc["host"], port=int(rc["port"]), db=int(rc.get("db", 0)),
                        password=rc.get("password") or None, socket_connect_timeout=2, socket_timeout=3)
        r.ping()
    except Exception as e:  # noqa: BLE001
        status = f"degraded: {type(e).__name__}: {e}"
        r = None
        logger.warning(f"[redis] 不可用，降级导出载荷样例: {e}")

    keys = 0
    sample_written = 0

    def put(key: str, obj) -> None:
        nonlocal keys, sample_written
        data = json.dumps(obj, ensure_ascii=False, default=str)
        if r is not None:
            r.set(key, data, ex=ttl)
        if sample_written < 8:
            (payload_dir / (key.replace(":", "_") + ".json")).write_text(data, encoding="utf-8")
            sample_written += 1
        keys += 1

    # 1) 全国地图点位一个 key（数组）
    map_obj = [{k: (str(v) if isinstance(v, (date, datetime)) else v) for k, v in row.items()} for row in mp.iter_rows(named=True)]
    put("wx:ads:map", map_obj)

    heat_by = {sid: g.sort("month") for (sid,), g in heat.group_by(["station_id"], maintain_order=True)}
    trend_by = {sid: g for (sid,), g in trend.group_by(["station_id"])}
    samp_by = {sid: g.sort("seq") for (sid,), g in sampled.group_by(["station_id"])}
    stat_by = {sid: g for (sid,), g in stats_df.group_by(["station_id"])}
    corr_by = {sid: g for (sid,), g in corr.group_by(["station_id"])}
    for sid in sids:
        if sid in heat_by:
            g = heat_by[sid]
            put(f"wx:ads:heatmap:{sid}", g.select(["month", "temp_clim_c", "precip_clim_mm", "rh_clim_pct"]).to_dicts())
        if sid in stat_by:
            g = stat_by[sid]
            put(f"wx:ads:stats:{sid}", g.to_dicts())
        if sid in corr_by:
            put(f"wx:ads:corr:{sid}", corr_by[sid].to_dicts())
        if sid in samp_by:
            g = samp_by[sid]
            put(f"wx:ads:sampled:{sid}", g.select(["element", "granularity", "seq", "ts", "value_v"]).to_dicts())
        if sid in trend_by:
            g = trend_by[sid]
            for (el, gr), sg in g.group_by(["element", "granularity"]):
                put(f"wx:ads:trend:{sid}:{el}:{gr}", sg.sort("ts").select(["ts", "value_v"]).to_dicts())

    out = {"status": status, "keys_written": keys, "ttl": ttl, "stations": len(sids)}
    if r is not None:
        out["redis_dbsize"] = int(r.dbsize())
    ctx.path("reports", "redis_load.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info(f"[redis] {out}")
    return out


def main(argv: list[str] | None = None) -> None:
    import argparse
    ap = argparse.ArgumentParser(description="MySQL 入库 / Redis 缓存")
    ap.add_argument("--skip-dwd", action="store_true")
    ap.add_argument("--redis-only", action="store_true")
    args = ap.parse_args(argv)
    ctx = load_config()
    if args.redis_only:
        run_redis(ctx)
    else:
        run_load(ctx, with_dwd=not args.skip_dwd)


if __name__ == "__main__":
    main()
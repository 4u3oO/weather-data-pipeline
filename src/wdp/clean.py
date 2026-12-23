"""P3 清洗与标准化：ISD 原始 CSV -> DWD 标准化逐时明细（Parquet，按年分区）。

处理链：
  解析（逗号复合字段）-> 单位换算 -> 源 QC 过滤 -> UTC→北京时间 -> 去重
  -> R01 物理界限 -> R02 露点≤气温 -> R03 气温跳变(可疑) -> R05 冻结值(可疑)
  -> 短缺口线性插补(≤3h) -> 派生指标（相对湿度、蒲福风级、季节）

实现要点：所有规则命中先物化为布尔标记列，再做置空/插补，避免表达式在列被改写后重复求值失真。
"""
from __future__ import annotations

import glob
import json
from datetime import datetime
from pathlib import Path

import polars as pl
from loguru import logger

from .config import Ctx, load_config

DWD_SCHEMA = {
    "station_id": pl.Utf8,
    "obs_time_bj": pl.Datetime("us"),
    "obs_time_utc": pl.Datetime("us"),
    "year": pl.Int16,
    "report_type": pl.Utf8,
    "temp_c": pl.Float32,
    "dew_c": pl.Float32,
    "slp_hpa": pl.Float32,
    "wind_dir_deg": pl.Int16,
    "wind_speed_ms": pl.Float32,
    "precip_period_mm": pl.Float32,
    "precip_period_h": pl.Int8,
    "vis_km": pl.Float32,
    "rh_pct": pl.Float32,
    "wind_force": pl.Int8,
    "season_code": pl.Int8,
    "qc_flag": pl.UInt8,
    "qc_rule_hits": pl.Utf8,
    "is_imputed": pl.UInt8,
    "imputed_fields": pl.Utf8,
}

IMPUTABLE = ["temp_c", "dew_c", "slp_hpa", "wind_speed_ms", "vis_km", "rh_pct"]
ALL_NUM = IMPUTABLE + ["wind_dir_deg", "precip_period_mm"]

REPORT_PRIORITY = {"FM-15": 1, "FM-16": 2, "FM-12": 3, "FM-14": 4, "FM-11": 5, "SAO": 6, "FM-13": 7}


def _to_num(s: pl.Expr) -> pl.Expr:
    return s.str.strip_chars("+").cast(pl.Int64, strict=False)


def _pair(col: str, scale: float, sentinels: list[int]):
    """解析 'value,qc' 复合字段，返回 (物理值表达式, 源QC失败标记表达式)。"""
    parts = pl.col(col).str.split(",")
    raw = _to_num(parts.list.get(0))
    qc = parts.list.get(1).str.strip_chars().cast(pl.Int8, strict=False)
    src_bad = (qc.is_between(2, 8) | (qc == 9) | qc.is_null()).fill_null(True)
    val = pl.when(raw.is_null() | raw.is_in(sentinels) | src_bad).then(None).otherwise(raw.cast(pl.Float32) / scale)
    return val, (src_bad & raw.is_not_null() & ~raw.is_in(sentinels))


def parse_raw_file(path: str | Path) -> pl.DataFrame:
    cols = ["STATION", "DATE", "REPORT_TYPE", "WND", "VIS", "TMP", "DEW", "SLP", "AA1"]
    df = pl.read_csv(path, infer_schema_length=0, null_values=[""], ignore_errors=True)
    # 不同站点/年份的列集合可能不同（如机场站缺少 AA1），缺失列补 NULL
    missing = [c for c in cols if c not in df.columns]
    if missing:
        df = df.with_columns([pl.lit(None, dtype=pl.Utf8).alias(c) for c in missing])
    df = df.select(cols)

    tmp, bad_tmp = _pair("TMP", 10.0, [9999, -9999])
    dew, bad_dew = _pair("DEW", 10.0, [9999, -9999])
    slp, bad_slp = _pair("SLP", 10.0, [99999, -99999])

    wnd = pl.col("WND").str.split(",")
    wdir_raw = _to_num(wnd.list.get(0))
    wqc = wnd.list.get(1).str.strip_chars().cast(pl.Int8, strict=False)
    wspd_raw = _to_num(wnd.list.get(3))
    wbad = (wqc.is_between(2, 8) | (wqc == 9) | wqc.is_null()).fill_null(True)
    wind_dir = pl.when(wdir_raw.is_null() | (wdir_raw == 999) | wbad).then(None).otherwise(wdir_raw).cast(pl.Int16)
    wind_speed = pl.when(wspd_raw.is_null() | (wspd_raw == 9999) | wbad).then(None).otherwise(
        wspd_raw.cast(pl.Float32) / 10.0)

    vis_parts = pl.col("VIS").str.split(",")
    vis_raw = _to_num(vis_parts.list.get(0))
    vis_qc = vis_parts.list.get(1).str.strip_chars().cast(pl.Int8, strict=False)
    vis_bad = (vis_qc.is_between(2, 8) | (vis_qc == 9) | vis_qc.is_null()).fill_null(True)
    vis = pl.when(vis_raw.is_null() | (vis_raw == 999999) | vis_bad).then(None).otherwise(
        vis_raw.cast(pl.Float32) / 1000.0)

    aa = pl.col("AA1").str.split(",")
    p_raw = _to_num(aa.list.get(0))
    d_raw = _to_num(aa.list.get(1))
    precip = pl.when(d_raw.is_null() | d_raw.is_in([9999, 99999])).then(None).otherwise(d_raw.cast(pl.Float32))
    precip_h = pl.when(p_raw.is_null() | (p_raw == 99)).then(None).otherwise(p_raw).cast(pl.Int8)

    out = df.select(
        pl.col("STATION").str.strip_chars().str.zfill(11).alias("station_id"),
        pl.col("DATE").str.slice(0, 19).str.to_datetime("%Y-%m-%dT%H:%M:%S", strict=False).alias("obs_time_utc"),
        pl.col("REPORT_TYPE").str.strip_chars().alias("report_type"),
        tmp.alias("temp_c"), dew.alias("dew_c"), slp.alias("slp_hpa"),
        wind_dir.alias("wind_dir_deg"), wind_speed.alias("wind_speed_ms"),
        precip.alias("precip_period_mm"), precip_h.alias("precip_period_h"),
        vis.alias("vis_km"),
        (bad_tmp.fill_null(False) | bad_dew.fill_null(False) | bad_slp.fill_null(False)
         | (wbad & wqc.is_not_null() & wdir_raw.is_not_null() & (wdir_raw != 999))).alias("_src_qc_bad"),
    ).with_columns(
        (pl.col("obs_time_utc") + pl.duration(hours=8)).alias("obs_time_bj"),
        pl.col("obs_time_utc").dt.year().cast(pl.Int16).alias("year"),
    )
    return out


def _clean_year_df(df: pl.DataFrame, cfg_clean: dict) -> tuple[pl.DataFrame, dict]:
    bounds = cfg_clean["bounds"]
    m: dict = {"rows_parsed": df.height}
    outlier_counts: dict[str, int] = {}
    suspect_counts: dict[str, int] = {}
    outlier_flag_cols: list[str] = []
    suspect_flag_cols: list[str] = []
    rule_flag_cols: list[tuple[str, str]] = []

    # ---------- 去重 ----------
    n_core = pl.sum_horizontal([pl.col(c).is_not_null().cast(pl.Int8) for c in
                                ["temp_c", "dew_c", "slp_hpa", "wind_speed_ms", "vis_km", "precip_period_mm"]])
    prio = pl.col("report_type").replace_strict(REPORT_PRIORITY, default=99, return_dtype=pl.Int16)
    df = df.filter(pl.col("obs_time_utc").is_not_null())
    df = df.with_columns(n_core.alias("_n"), prio.alias("_prio")).sort(
        ["station_id", "obs_time_utc", "_n", "_prio"], descending=[False, False, True, False]
    ).unique(subset=["station_id", "obs_time_utc"], keep="first", maintain_order=True).drop(["_n", "_prio"])
    m["rows_dedup"] = df.height
    m["duplicates_removed"] = m["rows_parsed"] - m["rows_dedup"]
    m["src_qc_failed"] = int(df["_src_qc_bad"].sum())

    # ---------- R01 物理界限 ----------
    for col, (lo, hi) in bounds.items():
        fc = f"_f_R01_{col}"
        df = df.with_columns(
            (pl.col(col).is_not_null() & ((pl.col(col) < lo) | (pl.col(col) > hi))).fill_null(False).alias(fc)
        )
        outlier_counts[f"R01:{col}"] = int(df[fc].sum())
        df = df.with_columns(pl.when(pl.col(fc)).then(None).otherwise(pl.col(col)).alias(col))
        outlier_flag_cols.append(fc)
        rule_flag_cols.append((f"R01:{col}", fc))

    # ---------- R02 露点不得高于气温（+0.5℃ 容差） ----------
    fc = "_f_R02_dew"
    df = df.with_columns(
        (pl.col("dew_c").is_not_null() & pl.col("temp_c").is_not_null()
         & (pl.col("dew_c") > pl.col("temp_c") + 0.5)).fill_null(False).alias(fc)
    )
    outlier_counts["R02:dew_c>temp_c"] = int(df[fc].sum())
    df = df.with_columns(pl.when(pl.col(fc)).then(None).otherwise(pl.col("dew_c")).alias("dew_c"))
    outlier_flag_cols.append(fc)
    rule_flag_cols.append(("R02:dew_c>temp_c", fc))

    # ---------- 派生相对湿度（Magnus 公式，基于清洗后温露点） ----------
    t = pl.col("temp_c").cast(pl.Float64)
    td = pl.col("dew_c").cast(pl.Float64)
    rh = 100.0 * (((17.625 * td) / (243.04 + td)).exp() - ((17.625 * t) / (243.04 + t)).exp()).exp()
    df = df.with_columns(
        pl.when(t.is_not_null() & td.is_not_null()).then(rh.clip(0.0, 100.0)).otherwise(None).cast(pl.Float32).alias("rh_pct")
    ).sort(["station_id", "obs_time_utc"])

    # ---------- R03 相邻观测（≤3h）气温跳变 > 15℃ -> 可疑（保留值） ----------
    prev_t = pl.col("temp_c").shift(1).over("station_id")
    prev_time = pl.col("obs_time_utc").shift(1).over("station_id")
    gap_h = (pl.col("obs_time_utc") - prev_time).dt.total_seconds() / 3600.0
    df = df.with_columns(
        (((pl.col("temp_c") - prev_t).abs() > cfg_clean["temp_jump_suspect"]) & (gap_h <= 3) & (gap_h > 0))
        .fill_null(False).alias("_f_R03")
    )
    suspect_counts["R03:temp_jump"] = int(df["_f_R03"].sum())
    suspect_flag_cols.append("_f_R03")
    rule_flag_cols.append(("R03:temp_jump", "_f_R03"))

    # ---------- R05 气温冻结值（连续 >=4 次完全相同且时间跨度 >= 阈值小时）-> 可疑 ----------
    val = pl.col("temp_c")
    grp = (val != val.shift(1).over("station_id")).cum_sum().over("station_id")
    df = df.with_columns(grp.alias("_grp"))
    df = df.with_columns([
        pl.len().over(["station_id", "_grp"]).alias("_runlen"),
        ((pl.col("obs_time_utc").max().over(["station_id", "_grp"])
          - pl.col("obs_time_utc").min().over(["station_id", "_grp"])).dt.total_seconds() / 3600.0).alias("_runspan"),
    ])
    df = df.with_columns(
        (val.is_not_null() & (pl.col("_runlen") >= 4) & (pl.col("_runspan") >= float(cfg_clean["stuck_run_hours"])))
        .fill_null(False).alias("_f_R05")
    ).drop(["_grp", "_runlen", "_runspan"])
    suspect_counts["R05:temp_stuck"] = int(df["_f_R05"].sum())
    suspect_flag_cols.append("_f_R05")
    rule_flag_cols.append(("R05:temp_stuck", "_f_R05"))

    # 插补前缺失统计
    pre_null = {c: int(df[c].null_count()) for c in ALL_NUM}

    # ---------- 短缺口线性插补 ----------
    max_gap = float(cfg_clean["impute_max_gap_hours"])
    imputed_counts: dict[str, int] = {}
    imp_name_parts = []
    for col in IMPUTABLE:
        x = pl.col(col)
        fc = f"_imp_{col}"
        prev_val = x.forward_fill().over("station_id")
        next_val = x.backward_fill().over("station_id")
        prev_t = pl.when(x.is_not_null()).then(pl.col("obs_time_utc")).otherwise(None).forward_fill().over("station_id")
        next_t = pl.when(x.is_not_null()).then(pl.col("obs_time_utc")).otherwise(None).backward_fill().over("station_id")
        span = (next_t - prev_t).dt.total_seconds()
        pos = (pl.col("obs_time_utc") - prev_t).dt.total_seconds()
        w = pl.when(span > 0).then(pos / span).otherwise(None)
        filled = prev_val.cast(pl.Float64) + (next_val.cast(pl.Float64) - prev_val.cast(pl.Float64)) * w
        mask = (x.is_null() & prev_t.is_not_null() & next_t.is_not_null() & (span <= max_gap * 3600) & (span > 0)).fill_null(False)
        df = df.with_columns(mask.alias(fc))
        df = df.with_columns(pl.when(pl.col(fc)).then(filled.cast(pl.Float32)).otherwise(x).alias(col))
        imputed_counts[col] = int(df[fc].sum())
        imp_name_parts.append(pl.when(pl.col(fc)).then(pl.lit(col)).otherwise(pl.lit("")))
    for _c in ["wind_dir_deg", "precip_period_mm"]:
        imputed_counts[_c] = 0
    imp_cols = [f"_imp_{c}" for c in IMPUTABLE]

    # ---------- 派生：蒲福风级、季节 ----------
    v = pl.col("wind_speed_ms").cast(pl.Float64)
    bft = (
        pl.when(v < 0.3).then(0).when(v < 1.6).then(1).when(v < 3.4).then(2).when(v < 5.5).then(3)
        .when(v < 8.0).then(4).when(v < 10.8).then(5).when(v < 13.9).then(6).when(v < 17.2).then(7)
        .when(v < 20.8).then(8).when(v < 24.5).then(9).when(v < 28.5).then(10).when(v < 32.7).then(11)
        .otherwise(12)
    ).cast(pl.Int8)
    month = pl.col("obs_time_bj").dt.month()
    season = (pl.when(month.is_in([3, 4, 5])).then(1).when(month.is_in([6, 7, 8])).then(2)
              .when(month.is_in([9, 10, 11])).then(3).otherwise(4)).cast(pl.Int8)
    df = df.with_columns(bft.alias("wind_force"), season.alias("season_code"))

    # ---------- 汇总 qc_flag / qc_rule_hits / is_imputed / imputed_fields ----------
    any_outlier = pl.any_horizontal([pl.col(c) for c in outlier_flag_cols])
    any_suspect = pl.any_horizontal([pl.col(c) for c in suspect_flag_cols])
    qc_flag = pl.when(any_outlier).then(pl.lit(2, dtype=pl.UInt8)).when(any_suspect).then(pl.lit(1, dtype=pl.UInt8)).otherwise(pl.lit(0, dtype=pl.UInt8))
    hit_parts = [pl.when(pl.col(fc)).then(pl.lit(code)).otherwise(pl.lit("")) for code, fc in rule_flag_cols]
    hits = pl.concat_str(hit_parts, separator=";").str.strip_chars(";").str.replace_all(";;", ";").fill_null("")
    any_imp = pl.any_horizontal([pl.col(c) for c in imp_cols])
    imp_fields = pl.concat_str(imp_name_parts, separator=";").str.strip_chars(";").str.replace_all(";;", ";").fill_null("")
    df = df.with_columns(
        qc_flag.alias("qc_flag"), hits.alias("qc_rule_hits"),
        any_imp.cast(pl.UInt8).alias("is_imputed"), imp_fields.alias("imputed_fields"),
    )

    post_null = {c: int(df[c].null_count()) for c in ALL_NUM}
    m["outlier_rules"] = outlier_counts
    m["suspect_rules"] = suspect_counts
    m["imputed_by_field"] = imputed_counts
    m["rows_imputed"] = int(df["is_imputed"].sum())
    m["pre_null"] = pre_null
    m["post_null"] = post_null
    m["qc_flag_counts"] = {str(int(k)): int(v) for k, v in df["qc_flag"].value_counts().iter_rows()}

    df = df.select(list(DWD_SCHEMA.keys()))
    df = df.with_columns([pl.col(k).cast(v) for k, v in DWD_SCHEMA.items()])
    return df, m


def clean_year(ctx: Ctx, year: int, limit_stations: int | None = None) -> dict:
    files = sorted(glob.glob(str(ctx.raw("isd", str(year), "*.csv"))))
    if limit_stations:
        files = files[:limit_stations]
    frames = []
    for f in files:
        try:
            frames.append(parse_raw_file(f))
        except Exception as e:  # noqa: BLE001
            logger.warning(f"解析失败 {f}: {e}")
    if not frames:
        raise RuntimeError(f"{year} 年没有可解析的原始文件")
    df = pl.concat(frames, how="vertical_relaxed")
    cleaned, metrics = _clean_year_df(df, ctx.cfg["cleaning"])
    out = ctx.path("dwd", "dwd_obs_hourly", f"year={year}", "part.parquet")
    out.parent.mkdir(parents=True, exist_ok=True)
    cleaned.write_parquet(out, compression="zstd", statistics=True)
    metrics.update({"year": year, "files": len(files), "rows_final": cleaned.height, "path": str(out)})
    logger.info(f"[clean] {year}: files={len(files)} parsed={metrics['rows_parsed']} dedup={metrics['rows_dedup']} "
                f"imputed={metrics['rows_imputed']} out={cleaned.height}")
    return metrics


def run_clean(ctx: Ctx, years: list[int] | None = None, limit_stations: int | None = None) -> dict:
    proj = ctx.cfg["project"]
    years = years or list(range(int(proj["start_year"]), int(proj["end_year"]) + 1))
    all_metrics = []
    for y in years:
        try:
            all_metrics.append(clean_year(ctx, y, limit_stations))
        except Exception as e:  # noqa: BLE001
            logger.error(f"{y} 处理失败: {e}")
    agg = {"generated_at": datetime.now().isoformat(timespec="seconds"), "years": all_metrics}
    if all_metrics:
        keys_sum = ["rows_parsed", "rows_dedup", "duplicates_removed", "rows_final", "rows_imputed", "src_qc_failed"]
        agg["totals"] = {k: sum(m[k] for m in all_metrics) for k in keys_sum}
        for part in ["outlier_rules", "suspect_rules", "imputed_by_field", "pre_null", "post_null"]:
            acc: dict[str, int] = {}
            for m in all_metrics:
                for k, v in m[part].items():
                    acc[k] = acc.get(k, 0) + int(v)
            agg["totals"][part] = acc
        qc_acc: dict[str, int] = {}
        for m in all_metrics:
            for k, v in m["qc_flag_counts"].items():
                qc_acc[k] = qc_acc.get(k, 0) + int(v)
        agg["totals"]["qc_flag_counts"] = qc_acc
    out = ctx.path("reports", "clean_metrics.json")
    out.write_text(json.dumps(agg, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info(f"[clean] 汇总写入 {out}")
    return agg


def main(argv: list[str] | None = None) -> None:
    import argparse
    ap = argparse.ArgumentParser(description="清洗与标准化")
    ap.add_argument("--start", type=int, default=None)
    ap.add_argument("--end", type=int, default=None)
    ap.add_argument("--limit-stations", type=int, default=None)
    args = ap.parse_args(argv)
    ctx = load_config()
    years = None
    if args.start or args.end:
        years = list(range(args.start or int(ctx.cfg["project"]["start_year"]), (args.end or int(ctx.cfg["project"]["end_year"])) + 1))
    run_clean(ctx, years, args.limit_stations)


if __name__ == "__main__":
    main()
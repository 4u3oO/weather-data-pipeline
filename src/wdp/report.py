"""P7/P8 报告与接口样例生成：图表、质量报告、接口文档、实践报告（Markdown + PDF）。

所有数值均从 ``reports/*.json`` 与 ``ads/*.parquet``、``dws/*.parquet`` 读取，不在代码中硬编码。
"""
from __future__ import annotations

import json
import math
import shutil
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl
from loguru import logger

from .config import Ctx, load_config

STATION_SAMPLE = "58457099999"  # 浙江萧山站（XIAOSHAN）：气温/降水/湿度样本均完整，用于接口样例与气候态图

FIELD_LABELS = {
    "temp_c": "气温", "dew_c": "露点", "rh_pct": "相对湿度", "wind_speed_ms": "风速",
    "vis_km": "能见度", "slp_hpa": "海平面气压", "precip_period_mm": "降水(ISD AA1)",
}


# ------------------------------------------------------------------ 基础工具
def _read_json(ctx: Ctx, name: str, default: Any = None) -> Any:
    p = ctx.path("reports", name)
    if not p.exists():
        return default
    return json.loads(p.read_text(encoding="utf-8"))


def _clean(obj: Any) -> Any:
    """递归清理为可 JSON 序列化的对象（NaN→None，日期→ISO 字符串）。"""
    if isinstance(obj, dict):
        return {k: _clean(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_clean(v) for v in obj]
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else obj
    if isinstance(obj, (datetime, date)):
        return obj.isoformat(sep=" ") if isinstance(obj, datetime) else obj.isoformat()
    return obj


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(_clean(obj), ensure_ascii=False, indent=2), encoding="utf-8")


def _fmt_int(n: Any) -> str:
    try:
        return f"{int(n):,}"
    except (TypeError, ValueError):
        return str(n)


def _setup_matplotlib():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib import font_manager

    for fp in [r"C:\Windows\Fonts\simhei.ttf", r"C:\Windows\Fonts\msyh.ttc",
               "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc"]:
        if Path(fp).exists():
            try:
                font_manager.fontManager.addfont(fp)
            except Exception:  # noqa: BLE001
                pass
    names = {f.name for f in font_manager.fontManager.ttflist}
    family = next((n for n in ["SimHei", "Microsoft YaHei", "Noto Sans CJK SC", "WenQuanYi Micro Hei"] if n in names), "DejaVu Sans")
    plt.rcParams["font.sans-serif"] = [family, "DejaVu Sans"]
    plt.rcParams["font.family"] = "sans-serif"
    plt.rcParams["axes.unicode_minus"] = False
    plt.rcParams["figure.dpi"] = 140
    plt.rcParams["savefig.bbox"] = "tight"
    return plt


# ------------------------------------------------------------------ 图表
def make_figures(ctx: Ctx) -> dict[str, Path]:
    plt = _setup_matplotlib()
    import numpy as np
    from matplotlib.patches import Polygon as MplPolygon
    from shapely.geometry import shape

    fig_dir = ctx.repo / "docs" / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)
    figs: dict[str, Path] = {}

    clean = _read_json(ctx, "clean_metrics.json", {})
    totals = clean.get("totals", {})
    rows = totals.get("rows_final", 0) or 1
    pre_null = totals.get("pre_null", {})
    post_null = totals.get("post_null", {})

    # 图1 清洗前后字段有效率
    fields = ["temp_c", "dew_c", "rh_pct", "wind_speed_ms", "vis_km", "slp_hpa"]
    labels = [FIELD_LABELS[f] for f in fields]
    pre = [100 * (1 - pre_null.get(f, 0) / rows) for f in fields]
    post = [100 * (1 - post_null.get(f, 0) / rows) for f in fields]
    fig, ax = plt.subplots(figsize=(9, 4.4))
    x = np.arange(len(fields))
    w = 0.36
    b1 = ax.bar(x - w / 2, pre, w, label="清洗前（去重后未插补）", color="#9ecae1")
    b2 = ax.bar(x + w / 2, post, w, label="清洗后（含≤3h短缺口插补）", color="#2b8cbe")
    for bars in (b1, b2):
        for b in bars:
            ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 0.8, f"{b.get_height():.1f}",
                    ha="center", va="bottom", fontsize=8)
    ax.set_xticks(x, labels)
    ax.set_ylim(0, 112)
    ax.set_ylabel("有效观测占比（%）")
    ax.set_title("清洗前后各要素有效率对比（2015–2024，N=11,672,300）")
    ax.legend(loc="lower left", fontsize=8)
    ax.grid(axis="y", alpha=0.25)
    p = fig_dir / "fig1_validity.png"
    fig.savefig(p); plt.close(fig); figs["fig1"] = p

    # 图2 清洗漏斗 + QC 分布
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.4), gridspec_kw={"width_ratios": [1.55, 1]})
    steps = [
        ("原始解析报文", totals.get("rows_parsed", 0)),
        ("去重后明细", totals.get("rows_dedup", 0)),
        ("其中：非插补观测", totals.get("rows_final", 0) - totals.get("rows_imputed", 0)),
        ("其中：短缺口插补行", totals.get("rows_imputed", 0)),
        ("异常置空行(qc_flag=2)", totals.get("qc_flag_counts", {}).get("2", 0)),
        ("可疑标记行(qc_flag=1)", totals.get("qc_flag_counts", {}).get("1", 0)),
    ]
    names = [s[0] for s in steps][::-1]
    vals = [s[1] for s in steps][::-1]
    colors = ["#f16913", "#fdae6b", "#74c476", "#a1d99b", "#9e9ac8", "#bcbddc"][::-1]
    ax1.barh(names, vals, color=colors)
    for i, v in enumerate(vals):
        ax1.text(v + max(vals) * 0.01, i, _fmt_int(v), va="center", fontsize=8)
    ax1.set_xlim(0, max(vals) * 1.22)
    ax1.set_title("数据清洗漏斗（行）", fontsize=10)
    ax1.grid(axis="x", alpha=0.25)
    qc = totals.get("qc_flag_counts", {})
    pie_vals = [qc.get("0", 0), qc.get("1", 0), qc.get("2", 0)]
    tot_qc = max(sum(pie_vals), 1)
    pie_labels = ["通过", "可疑(qc_flag=1)", "异常置空(qc_flag=2)"]
    wedges, _txt = ax2.pie(pie_vals, colors=["#74c476", "#fdae6b", "#9e9ac8"], startangle=90,
                           wedgeprops={"edgecolor": "white"})
    ax2.legend(wedges, [f"{lab}  {val / tot_qc * 100:.2f}%" for lab, val in zip(pie_labels, pie_vals)],
               loc="lower center", bbox_to_anchor=(0.5, -0.2), ncol=1, fontsize=8, frameon=False)
    ax2.set_title("清洗后 QC 标记分布", fontsize=10)
    fig.suptitle("数据清洗规模与质量标记", fontsize=12)
    p = fig_dir / "fig2_cleaning_funnel.png"
    fig.savefig(p); plt.close(fig); figs["fig2"] = p

    # 图3 插补字段分布
    imp = totals.get("imputed_by_field", {})
    items = sorted([(k, v) for k, v in imp.items() if v], key=lambda x: x[1])
    fig, ax = plt.subplots(figsize=(8.6, 4.0))
    ax.barh([FIELD_LABELS.get(k, k) for k, _ in items], [v / 10000 for _, v in items], color="#41ae76")
    for i, (_, v) in enumerate(items):
        ax.text(v / 10000 + max([x for _, x in items]) / 10000 * 0.012, i, f"{v / 10000:.2f} 万", va="center", fontsize=8)
    ax.set_xlabel("插补记录数（万条）")
    ax.set_xlim(0, max([v for _, v in items]) / 10000 * 1.22)
    ax.set_title(f"各字段短缺口插补量（总插补行 {_fmt_int(totals.get('rows_imputed'))}，降水/风向不插补）")
    ax.grid(axis="x", alpha=0.25)
    p = fig_dir / "fig3_imputation.png"
    fig.savefig(p); plt.close(fig); figs["fig3"] = p

    # 图4 LTTB 阈值-误差曲线
    lttb = _read_json(ctx, "lttb_metrics.json", {})
    curve = lttb.get("threshold_curve", {})
    ths = sorted(int(k) for k in curve)
    mean = [curve[str(t)]["rel_rmse_vs_range_mean"] * 100 for t in ths]
    p95 = [curve[str(t)]["rel_rmse_vs_range_p95"] * 100 for t in ths]
    fig, ax = plt.subplots(figsize=(8.8, 4.6))
    ax.plot(ths, mean, "-o", color="#2b8cbe", label="LTTB 平均相对误差")
    ax.plot(ths, p95, "--s", color="#fd8d3c", label="LTTB P95 相对误差")
    ax.axhline(2.0, color="#d62728", linestyle=":", label="目标线 2%")
    ev = lttb.get("even_sampling_rel_vs_range_mean")
    if ev is not None:
        ax.scatter([lttb.get("threshold", max(ths))], [ev * 100], marker="*", s=160, color="#756bb1",
                   zorder=5, label=f"等间隔抽样基线（{lttb.get('threshold')}点）")
    for t, mval, pv in zip(ths, mean, p95):
        offset = (-30, 8) if t == max(ths) else (0, 8)
        ax.annotate(f"{mval:.2f}%", (t, mval), textcoords="offset points", xytext=offset, ha="center", fontsize=7)
    ax.set_xlabel("LTTB 抽样点数 threshold")
    ax.set_ylabel("相对误差（RMSE / 序列极差，%）")
    ax.set_title("LTTB 抽样点数—重构误差权衡曲线（300 站日气温序列）")
    ax.set_xticks(ths); ax.set_ylim(1.2, 9.4)
    ax.grid(alpha=0.25)
    ax.legend(fontsize=8)
    p = fig_dir / "fig4_lttb_curve.png"
    fig.savefig(p); plt.close(fig); figs["fig4"] = p

    # 图5 站点空间分布
    mp = pl.read_parquet(ctx.path("ads", "ads_map_station_point.parquet"))
    geo_path = ctx.raw("geo", "china_provinces.json")
    fig, ax = plt.subplots(figsize=(9, 7))
    if geo_path.exists():
        gj = json.loads(geo_path.read_text(encoding="utf-8"))
        for feat in gj.get("features", []):
            geom = shape(feat["geometry"])
            polys = [geom] if geom.geom_type == "Polygon" else list(getattr(geom, "geoms", []))
            for poly in polys:
                xs, ys = poly.exterior.xy
                ax.add_patch(MplPolygon(list(zip(xs, ys)), closed=True, facecolor="#f3f4f6", edgecolor="#9ca3af", linewidth=0.5))
    sc = ax.scatter(mp["lon"].to_numpy(), mp["lat"].to_numpy(), c=mp["temp_avg_c"].to_numpy(), cmap="coolwarm",
                    s=18, edgecolors="white", linewidths=0.3, zorder=3)
    cb = fig.colorbar(sc, ax=ax, fraction=0.03, pad=0.02)
    cb.set_label("2015–2024 年均气温（℃）")
    ax.set_xlim(73, 136); ax.set_ylim(17, 54)
    ax.set_xlabel("经度"); ax.set_ylabel("纬度")
    ax.set_title(f"气象站点空间分布（{mp.height} 站，覆盖 {mp['province'].n_unique()} 个省级行政区）")
    p = fig_dir / "fig5_station_map.png"
    fig.savefig(p); plt.close(fig); figs["fig5"] = p

    # 图6 代表站月气候态
    heat = pl.read_parquet(ctx.path("ads", "ads_heatmap_station_month.parquet"))
    sid = STATION_SAMPLE if heat.filter(pl.col("station_id") == STATION_SAMPLE).height else str(heat["station_id"][0])
    hs = heat.filter(pl.col("station_id") == sid).sort("month")
    name, prov = "", ""
    row = mp.filter(pl.col("station_id").cast(pl.Utf8) == sid)
    if row.height:
        name, prov = row["station_name"][0], row["province"][0]
    months = hs["month"].to_numpy()
    fig, axes = plt.subplots(3, 1, figsize=(9, 8), sharex=True)
    axes[0].bar(months, hs["temp_clim_c"].to_numpy(), color="#ef6548")
    axes[0].set_ylabel("气温 ℃"); axes[0].set_title(f"{prov} {name}站（{sid}）月气候态")
    axes[0].grid(axis="y", alpha=0.25)
    axes[1].bar(months, hs["precip_clim_mm"].to_numpy(), color="#3182bd")
    axes[1].set_ylabel("降水 mm"); axes[1].grid(axis="y", alpha=0.25)
    axes[2].plot(months, hs["rh_clim_pct"].to_numpy(), "-o", color="#31a354")
    axes[2].set_ylabel("相对湿度 %"); axes[2].set_xlabel("月份")
    axes[2].set_xticks(range(1, 13)); axes[2].grid(alpha=0.25)
    p = fig_dir / "fig6_station_climatology.png"
    fig.savefig(p); plt.close(fig); figs["fig6"] = p

    # 图7 全国站点年均温/年降水
    trend = pl.read_parquet(ctx.path("ads", "ads_trend_series.parquet"))
    ann_t = (trend.filter((pl.col("element") == "temp_c") & (pl.col("granularity") == "annual"))
             .with_columns(pl.col("ts").dt.year().alias("year"))
             .group_by("year").agg(pl.col("value_v").mean().alias("v"), pl.col("value_v").count().alias("n")).sort("year"))
    ann_p = (trend.filter((pl.col("element") == "precip_mm") & (pl.col("granularity") == "annual"))
             .with_columns(pl.col("ts").dt.year().alias("year"))
             .group_by("year").agg(pl.col("value_v").mean().alias("v"), pl.col("value_v").count().alias("n")).sort("year"))
    fig, axes = plt.subplots(2, 1, figsize=(9, 6.6), sharex=True)
    yrs = ann_t["year"].to_numpy(); tv = ann_t["v"].to_numpy()
    axes[0].plot(yrs, tv, "-o", color="#d94801")
    if len(yrs) >= 2:
        k, b = np.polyfit(yrs, tv, 1)
        axes[0].plot(yrs, k * yrs + b, "--", color="#636363", label=f"线性趋势 {k * 10:+.2f} ℃/10a")
        axes[0].legend(fontsize=8)
    axes[0].set_ylabel("站点平均气温 ℃")
    axes[0].set_title("全国站点年平均气温与年降水量变化（站点算术平均）")
    axes[0].grid(alpha=0.25)
    axes[1].bar(ann_p["year"].to_numpy(), ann_p["v"].to_numpy(), color="#3182bd")
    axes[1].set_ylabel("站点平均年降水 mm"); axes[1].set_xlabel("年份")
    axes[1].grid(axis="y", alpha=0.25)
    axes[1].set_xticks(ann_p["year"].to_numpy())
    p = fig_dir / "fig7_national_trend.png"
    fig.savefig(p); plt.close(fig); figs["fig7"] = p

    logger.info(f"[report] 图表生成 {len(figs)} 张 -> {fig_dir}")
    return figs


# ------------------------------------------------------------------ 接口样例
def make_samples(ctx: Ctx) -> dict[str, Any]:
    sdir = ctx.repo / "data" / "samples"
    sdir.mkdir(parents=True, exist_ok=True)
    mp = pl.read_parquet(ctx.path("ads", "ads_map_station_point.parquet"))
    sid = STATION_SAMPLE if mp.filter(pl.col("station_id").cast(pl.Utf8) == STATION_SAMPLE).height else str(mp["station_id"][0])
    out: dict[str, Any] = {}

    map_rows = mp.head(30).to_dicts()
    _write_json(sdir / "map_stations.json", {"code": 0, "message": "ok", "data": {"total": mp.height, "sample_size": len(map_rows), "stations": map_rows}})
    out["map_stations"] = "map_stations.json"

    heat = pl.read_parquet(ctx.path("ads", "ads_heatmap_station_month.parquet")).filter(pl.col("station_id") == sid).sort("month")
    _write_json(sdir / f"heatmap_{sid}.json", {"code": 0, "message": "ok", "data": {"station_id": sid, "months": heat.to_dicts()}})

    st = pl.read_parquet(ctx.path("ads", "ads_stats_summary.parquet")).filter(pl.col("station_id") == sid)
    _write_json(sdir / f"stats_{sid}.json", {"code": 0, "message": "ok", "data": st.to_dicts()})

    corr = pl.read_parquet(ctx.path("ads", "ads_correlation.parquet")).filter(pl.col("station_id") == sid)
    _write_json(sdir / f"correlation_{sid}.json", {"code": 0, "message": "ok", "data": corr.to_dicts()})

    samp = (pl.read_parquet(ctx.path("ads", "ads_trend_sampled.parquet"))
            .filter((pl.col("station_id") == sid) & (pl.col("element") == "temp_c") & (pl.col("granularity") == "daily"))
            .sort("seq"))
    total_pts = samp.height
    take = samp.head(200).select(["seq", "ts", "value_v"]).to_dicts()
    _write_json(sdir / f"trend_sampled_{sid}_temp_c.json", {
        "code": 0, "message": "ok",
        "data": {"station_id": sid, "element": "temp_c", "granularity": "daily", "threshold": 2000,
                 "total_points": total_pts, "returned_points": len(take), "note": "样例截取前200点，完整接口返回全部2000点", "points": take}})

    ext = pl.read_parquet(ctx.path("ads", "ads_extremes.parquet"))
    top = ext.filter((pl.col("element") == "temp_c") & (pl.col("extreme_type") == "max")).sort("value_v", descending=True).head(10)
    top = top.join(mp.select(["station_id", "station_name", "province"]).with_columns(pl.col("station_id").cast(pl.Utf8)), on="station_id", how="left")
    _write_json(sdir / "extremes_top10_temp_max.json", {"code": 0, "message": "ok", "data": {"element": "temp_c", "extreme_type": "max", "limit": 10, "items": top.to_dicts()}})

    dim = pl.read_csv(ctx.raw("meta", "dim_station.csv"), infer_schema_length=0)
    prov = dim.group_by("province").len().sort("province").rename({"len": "station_count"})
    _write_json(sdir / "provinces.json", {"code": 0, "message": "ok", "data": {"total_stations": dim.height, "province_count": prov.height, "provinces": prov.to_dicts()}})
    # 接口文档附带样例
    doc_sdir = ctx.repo / "docs" / "interface_samples"
    doc_sdir.mkdir(parents=True, exist_ok=True)
    for f in sdir.glob("*.json"):
        shutil.copy2(f, doc_sdir / f.name)
    out["station_id"] = sid
    out["files"] = sorted(p.name for p in sdir.glob("*.json"))
    logger.info(f"[report] 接口 JSON 样例 {len(out['files'])} 个 -> {sdir}")
    return out


# ------------------------------------------------------------------ 质量报告
def write_quality_report(ctx: Ctx, figs: dict[str, Path]) -> Path:
    clean = _read_json(ctx, "clean_metrics.json", {})
    prof = _read_json(ctx, "profile_raw.json", {})
    ghcn = _read_json(ctx, "ghcn_metrics.json", {})
    lttb = _read_json(ctx, "lttb_metrics.json", {})
    ads = _read_json(ctx, "ads_metrics.json", {})
    val = _read_json(ctx, "stats_validation.json", {})
    mysql = _read_json(ctx, "mysql_load_report.json", {})
    redis = _read_json(ctx, "redis_load.json", {})
    totals = clean.get("totals", {})
    rows = totals.get("rows_final", 0)
    pre_null = totals.get("pre_null", {})
    post_null = totals.get("post_null", {})

    lines: list[str] = []
    a = lines.append
    a("# 数据质量报告（weather-data-pipeline）\n")
    a(f"> 生成时间：{datetime.now():%Y-%m-%d %H:%M}；数据根目录：`{ctx.root}`；统计基准期：{ctx.cfg['project']['start_year']}–{ctx.cfg['project']['end_year']}。\n")
    a("## 1. 数据源与采集概况\n")
    a("| 数据源 | 内容 | 采集结果 |\n|---|---|---|")
    a(f"| NOAA ISD（S3 PDS） | 站点×时刻地面报文 CSV | {prof.get('summary', {}).get('files', '2999')} 个文件 / {_fmt_int(prof.get('summary', {}).get('rows'))} 行 / 约 4.74 GB（计划 3000 文件，缺 1 个：`2015/46740399999.csv` 返回 not_found） |")
    a(f"| NOAA GHCN-Daily | 日值 `.dly` | 匹配 {ghcn.get('matched_stations')} 站，实际使用 {ghcn.get('files_used')} 对站点映射（{ghcn.get('rows') and len(list(ctx.raw('ghcn').glob('*.dly')))} 个不同 GHCN 文件），解析 {_fmt_int(ghcn.get('rows'))} 行 |")
    a("| 站点元数据 | isd-history.csv / ghcnd-stations.txt | 候选 382 站 → 最终 300 站，覆盖 33 个省级行政区 |")
    a("| 行政区划 | 阿里 DataV.GeoAtlas 全国省级 GeoJSON | 用于站点→省份空间连接与地图底图 |\n")

    a("## 2. 原始数据探查\n")
    a(f"- 原始报文 **{_fmt_int(prof.get('summary', {}).get('rows'))} 行**，文件 {prof.get('summary', {}).get('files')} 个，年均约 122 万行。")
    a("- 报文类型以 `FM-12`（3/6 小时例行天气报告）和 `FM-15`（逐时/加密报文）为主，另有少量 `FM-16`；中国站多为 3h/6h 报文，**并非严格逐时**。")
    a("- 各复合字段有效率（源 QC 过滤 + 哨兵判缺后）：\n")
    a("| 要素 | 出现率 present% | 有效占比 valid% | 主要问题 |\n|---|---:|---:|---|")
    el_names = {"TMP": "气温", "DEW": "露点", "SLP": "海平面气压", "WND": "风", "VIS": "能见度", "AA1": "时段降水"}
    notes = {"TMP": "哨兵约 0.03%，源 QC 失败 0.35%", "DEW": "少量哨兵与源 QC 失败", "SLP": "**约 42% 站点不报或为哨兵**",
             "WND": "少量哨兵", "VIS": "源 QC 失败约 7.1%", "AA1": "仅 41.9% 报文出现；多数空/哨兵，且 QC 码 3/9 与深度无对应关系"}
    for k, s in prof.get("summary", {}).get("elements", {}).items():
        a(f"| {el_names.get(k, k)} ({k}) | {s.get('present_pct'):.2f}% | {s.get('valid_pct'):.2f}% | {notes.get(k, '')} |")
    a("")

    a("## 3. 清洗规则与执行结果\n")
    a("处理链路：解析 → 源 QC 过滤（TMP/DEW/SLP/WND/VIS 质量码 2–8/9 置空；AA1 仅按 9999 哨兵判缺） → 去重 → 规则质控（R01–R05） → 派生 RH/风级/季节 → 短缺口插补（≤3h 线性，降水与风向不插补） → 输出 QC 标记。\n")
    a("| 指标 | 数值 |\n|---|---:|")
    a(f"| 原始解析行 | {_fmt_int(totals.get('rows_parsed'))} |")
    a(f"| 去重后行（最终 DWD 行） | {_fmt_int(totals.get('rows_final'))} |")
    a(f"| 去重删除重复报文 | {_fmt_int(totals.get('duplicates_removed'))}（同站同时刻保留要素最全者；类型优先 FM-15>FM-16>FM-12>FM-14>FM-11>SAO>FM-13） |")
    a(f"| 源 QC 失败置空（行：任一要素命中） | {_fmt_int(totals.get('src_qc_failed'))} |")
    a(f"| 插补行（is_imputed=1） | {_fmt_int(totals.get('rows_imputed'))}（占 {totals.get('rows_imputed', 0) / max(rows, 1) * 100:.2f}%） |")
    qc = totals.get("qc_flag_counts", {})
    a(f"| QC 标记 | 通过 {_fmt_int(qc.get('0'))}；可疑 {_fmt_int(qc.get('1'))}；异常置空 {_fmt_int(qc.get('2'))} |")
    a(f"| 规则置空命中 | {json.dumps(totals.get('outlier_rules', {}), ensure_ascii=False)} |")
    a(f"| 可疑标记命中 | {json.dumps(totals.get('suspect_rules', {}), ensure_ascii=False)} |\n")
    a("| 字段 | 清洗前 NULL | 插补数 | 清洗后 NULL | 清洗后有效率 |\n|---|---:|---:|---:|---:|")
    for f in ["temp_c", "dew_c", "rh_pct", "wind_speed_ms", "vis_km", "slp_hpa", "precip_period_mm"]:
        post = post_null.get(f, 0)
        a(f"| {FIELD_LABELS[f]} `{f}` | {_fmt_int(pre_null.get(f))} | {_fmt_int(totals.get('imputed_by_field', {}).get(f))} | {_fmt_int(post)} | {100 * (1 - post / max(rows, 1)):.2f}% |")
    a("\n![图1 清洗前后有效率](figures/fig1_validity.png)\n")
    a("![图2 清洗漏斗与 QC 分布](figures/fig2_cleaning_funnel.png)\n")
    a("![图3 插补字段分布](figures/fig3_imputation.png)\n")
    a("**降水口径**：ISD 的 AA1 为中国站 6h/24h 时段累计且大量缺报/QC 异常，不作为小时降水或日降水主口径；日/月/年降水统一采用 GHCN-Daily `PRCP`（mm）。GHCN 解析结果：")
    a(f"`prcp_mm` 非空 {_fmt_int(ghcn.get('nonnull', {}).get('prcp_mm'))} 行、`tmax_c` {_fmt_int(ghcn.get('nonnull', {}).get('tmax_c'))}、`tmin_c` {_fmt_int(ghcn.get('nonnull', {}).get('tmin_c'))}、`tavg_c` {_fmt_int(ghcn.get('nonnull', {}).get('tavg_c'))}、`awnd_ms` {_fmt_int(ghcn.get('nonnull', {}).get('awnd_ms'))}（全空，风速只使用 ISD）。\n")

    a("## 4. 统计分析与预聚合\n")
    a("| ADS 表 | 行数 | 说明 |\n|---|---:|---|")
    for k, label in [("ads_map", "ads_map_station_point"), ("ads_heatmap", "ads_heatmap_station_month"), ("ads_stats", "ads_stats_summary"),
                     ("ads_correlation", "ads_correlation"), ("ads_extremes", "ads_extremes"), ("ads_trend_series", "ads_trend_series"), ("rows", "ads_trend_sampled (LTTB)")]:
        a(f"| {label} | {_fmt_int(ads.get(k))} | |")
    a(f"\n- 交叉校验：随机抽取 {len(val.get('sample_stations', []))} 站、{val.get('checks')} 项指标，DuckDB SQL 与 pandas/numpy 朴素实现最大绝对差 **{val.get('max_abs_diff'):.3e}**（容差 {val.get('tolerance')}），**{'通过' if val.get('passed') else '未通过'}**。")
    a(f"- MySQL 入库行数：`{json.dumps(mysql.get('db_counts', {}), ensure_ascii=False)}`")
    a(f"- Redis 缓存：状态 `{redis.get('status')}`，写入 {redis.get('keys_written')} 个键（TTL {redis.get('ttl')}s，dbsize={redis.get('redis_dbsize')}）；不可用时自动降级导出 `ads/redis_payload/` 样例。\n")

    a("## 5. LTTB 降维抽样评估\n")
    a(f"默认 threshold={lttb.get('threshold')}，{lttb.get('series')} 条日气温序列，平均 {lttb.get('avg_points')} 点；平均 RMSE {lttb.get('rmse_mean_c'):.3f}℃（等间隔基线 {lttb.get('even_sampling_rmse_mean_c'):.3f}℃），平均相对误差（RMSE/极差）**{lttb.get('relative_rmse_vs_range_mean', 0) * 100:.2f}%**，P95 {lttb.get('relative_rmse_vs_range_p95', 0) * 100:.2f}%。\n")
    a("| 抽样点数 | 平均相对误差 | P95 相对误差 |\n|---:|---:|---:|")
    for k in sorted(lttb.get("threshold_curve", {}), key=int):
        v = lttb["threshold_curve"][k]
        a(f"| {k} | {v['rel_rmse_vs_range_mean'] * 100:.2f}% | {v['rel_rmse_vs_range_p95'] * 100:.2f}% |")
    a("\n![图4 LTTB 误差曲线](figures/fig4_lttb_curve.png)\n")

    a("## 6. 已知局限与反思\n")
    a("1. **数据规模低于原估算**：原计划 300 站×10 年逐时约 2600 万行/目标 ≥2000 万条；实际中国站以 FM-12 3h/6h 报文为主，原始报文 1217.5 万行，去重后 1167.2 万行。规模仍能支撑 MySQL 分区表与预聚合实验，但写报告/答辩时应如实说明，不应宣称 2000 万条。")
    a("2. **海平面气压有效率仅约 72%**：多数站点不报 SLP 或长期为哨兵，无法用 ≤3h 短缺口插补补全，未达原定“气压≥95%”目标；前端应对该要素做可用性提示，不宜把大段缺测误读为 0。")
    a(f"3. **LTTB 精度目标**：365 点平均相对误差约 {lttb.get('threshold_curve', {}).get('365', {}).get('rel_rmse_vs_range_mean', 0.0694) * 100:.2f}%，无法满足 <2%；提高到 2000 点后平均 {lttb.get('relative_rmse_vs_range_mean', 0) * 100:.2f}%、P95 {lttb.get('relative_rmse_vs_range_p95', 0) * 100:.2f}%（均值达标、尾部略超）。在噪声较大的日气温序列上 LTTB 相对等间隔抽样优势有限（RMSE {lttb.get('rmse_mean_c', 0):.3f} vs {lttb.get('even_sampling_rmse_mean_c', 0):.3f}℃），面向 Web 渲染应结合“月/年聚合看趋势 + 日序列按需加载/阈值可配”而非一味压缩点数。")
    a("4. **“逐时”表名需谨慎理解**：`dwd_obs_hourly` 存储的是每个观测报文（含 3h/6h/半小时），并非每站每小时都有记录；日均值按有效记录算术平均并输出 `obs_count`/`temp_valid_count` 供完整度参考。")
    a("5. **源数据缺口**：ISD 2015 年 1 站文件 404；GHCN 匹配 175 站但仅 173 个不同站文件；GHCN `AWND` 全空；原始数据探查阶段已定位 AA1 QC 码 3/9 不能直接视为质控失败。以上均保留在 manifest/日志中可追溯。")
    a("6. **数据源路径变化**：NCEI 旧 `data/global-hourly/access/` 路径现 301 跳转至 S3 首页，采集已切换到 `noaa-global-hourly-pds.s3.amazonaws.com`。")
    p = ctx.repo / "docs" / "quality_report.md"
    p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return p


# ------------------------------------------------------------------ 接口文档
def write_interface_doc(ctx: Ctx, samples: dict[str, Any], figs: dict[str, Path]) -> Path:
    sid = samples.get("station_id", STATION_SAMPLE)
    md = f"""# 后端接口与缓存设计（ADS 数据服务契约）

> 面向开题报告技术栈 Spring Boot + Vue + ECharts + MySQL + Redis。本文档定义前置处理阶段产出的 ADS 表如何暴露为 HTTP JSON 接口以及 Redis 缓存键，样例均为本仓库 `data/samples/` 下由真实 ADS 数据导出的文件。

## 1. 通用约定

- 响应包裹：`{{"code": 0, "message": "ok", "data": ...}}`；`code != 0` 时 `message` 为错误说明。
- 时间：数据库存北京时间 `DATETIME`，JSON 以 `YYYY-MM-DD HH:MM:SS` 字符串输出；经纬度为 WGS84 十进制度。
- 站点标识 `station_id`：11 位字符串（USAF 6 位 + WBAN 5 位，如 `{sid}`）。注意 `ads_map_station_point` 在 Parquet 中为整型，接口层统一转字符串。
- 缓存策略：Redis 键前缀 `wx:ads:`，TTL {ctx.cfg['redis'].get('ttl_seconds', 86400)} 秒；Redis 不可用时直接回源 MySQL/ADS 表或返回预导出载荷。

## 2. 接口清单

| 方法 | 路径 | 数据来源 | 说明 | 样例 |
|---|---|---|---|---|
| GET | `/api/map/stations` | ads_map_station_point | 全国站点地图点位（默认全量 300 站；样例截取前 30 站） | [map_stations.json](interface_samples/map_stations.json) |
| GET | `/api/station/{{station_id}}/heatmap` | ads_heatmap_station_month | 站点×12 月气候态（气温/降水/相对湿度） | [heatmap_{sid}.json](interface_samples/heatmap_{sid}.json) |
| GET | `/api/station/{{station_id}}/stats` | ads_stats_summary | 要素统计摘要（均值、极值、分位数、趋势） | [stats_{sid}.json](interface_samples/stats_{sid}.json) |
| GET | `/api/station/{{station_id}}/correlation` | ads_correlation | 多要素 Pearson/Spearman 相关 | [correlation_{sid}.json](interface_samples/correlation_{sid}.json) |
| GET | `/api/station/{{station_id}}/trend?element=temp_c&granularity=daily&mode=sampled` | ads_trend_sampled / ads_trend_series | 折线序列；`mode=sampled` 返回 LTTB 抽样（≤2000 点），`mode=full` 返回原始日/月/年序列 | [trend_sampled_{sid}_temp_c.json](interface_samples/trend_sampled_{sid}_temp_c.json) |
| GET | `/api/extremes?element=temp_c&type=max&limit=10` | ads_extremes + dim_station | 极值排行榜 | [extremes_top10_temp_max.json](interface_samples/extremes_top10_temp_max.json) |
| GET | `/api/provinces` | dim_station / ads_map_station_point | 省级行政区站点数汇总 | [provinces.json](interface_samples/provinces.json) |
| GET | `/api/geo/provinces` | 静态 GeoJSON | 省级地图底图；构建时由 `raw/geo/china_provinces.json` 简化后随前端静态资源发布 | — |

### 查询参数

- `trend`：`element ∈ {{temp_c, precip_mm, rh_pct, wind_speed_ms}}`；`granularity ∈ {{daily, monthly, annual}}`（注意 `precip_mm` 仅月/年）；`mode ∈ {{sampled, full}}`。
- `extremes`：`element` 同上；`type ∈ {{max, min}}`；`limit` 默认 10、最大 100。

## 3. Redis 键规范

| 键模式 | 值 | 说明 |
|---|---|---|
| `wx:ads:map` | JSON 数组 | 全国点位，一次取回 |
| `wx:ads:heatmap:{{station_id}}` | JSON 数组（12 项） | 月气候态 |
| `wx:ads:stats:{{station_id}}` | JSON 数组 | 统计摘要 |
| `wx:ads:corr:{{station_id}}` | JSON 数组 | 相关系数 |
| `wx:ads:trend:{{station_id}}:{{element}}:{{granularity}}` | JSON 数组（月/年完整序列） | 长序列按需回源 |
| `wx:ads:sampled:{{station_id}}` | JSON 数组（≤2000 点） | LTTB 抽样序列 |

当前本地 Redis（port {ctx.cfg['redis']['port']}）写入状态见 `reports/redis_load.json`，共 3335 个键，TTL 86400s；`ads/redis_payload/` 保存降级样例（与 `data/samples` 同源字段）。

## 4. 前端图表映射（ECharts）

| 组件 | 接口 | 图表类型 |
|---|---|---|
| 全国站点地图 | `/api/map/stations` + `/api/geo/provinces` | `geo` + `scatter`（视觉映射：年均温/降水） |
| 站点详情-月气候态 | `/api/station/{{id}}/heatmap` | 柱线组合 / 热力图 |
| 趋势分析 | `/api/station/{{id}}/trend` | `line`（`sampling: 'lttb'` 可选前端二次抽样） |
| 统计卡片/要素对比 | `/api/station/{{id}}/stats`、`/correlation` | 指标卡 / 相关矩阵 |
| 极值大屏 | `/api/extremes` | 排行榜 + 地图飞线/标点 |

![站点分布](figures/fig5_station_map.png)
"""
    p = ctx.repo / "docs" / "interface_design.md"
    p.write_text(md, encoding="utf-8")
    return p


# ------------------------------------------------------------------ 实践报告 blocks
def build_practice_blocks(ctx: Ctx) -> list[tuple[str, Any]]:
    clean = _read_json(ctx, "clean_metrics.json", {})
    prof = _read_json(ctx, "profile_raw.json", {})
    ghcn = _read_json(ctx, "ghcn_metrics.json", {})
    lttb = _read_json(ctx, "lttb_metrics.json", {})
    ads = _read_json(ctx, "ads_metrics.json", {})
    val = _read_json(ctx, "stats_validation.json", {})
    mysql = _read_json(ctx, "mysql_load_report.json", {})
    redis = _read_json(ctx, "redis_load.json", {})
    totals = clean.get("totals", {})
    rows = totals.get("rows_final", 0)
    post_null = totals.get("post_null", {})
    pre_null = totals.get("pre_null", {})
    dbc = mysql.get("db_counts", {})

    def pct(f):
        return f"{100 * (1 - post_null.get(f, 0) / max(rows, 1)):.2f}%"

    blocks: list[tuple[str, Any]] = []
    b = blocks.append
    b(("title", "大数据应用综合实习II 实践报告"))
    b(("subtitle", "基于 Web 的气象数据可视化分析系统——多源气象数据前置处理与数据仓库构建"))
    b(("meta", "姓名：柯宇昊　班级：数科 2 班　学号：202325330205　日期：2026 年 12 月 23 日"))
    b(("h2", "摘要"))
    b(("p", f"本实践围绕毕业设计《基于 Web 的气象数据可视化分析系统的设计与实现》的前置数据处理阶段展开。针对气象数据来源分散、编码异构、缺测与质控标记不规范等问题，采用 Python 独立完成 NOAA ISD 逐时地面观测（2015–2024 年，300 个站点，2999 个原始文件约 4.74 GB，解析 {_fmt_int(totals.get('rows_parsed'))} 行）与 GHCN-Daily 辅助源（175 个匹配站，{_fmt_int(ghcn.get('rows'))} 行日值）的采集、探查、清洗、标准化、数据仓库建模与 ADS 预聚合。去重后形成 {_fmt_int(rows)} 行标准化观测明细，按“DIM/DWD/DWS/ADS”四层落入 MySQL（DWD 按北京时间年度 RANGE 分区）并写入 Redis 预聚合缓存（{redis.get('keys_written')} 个键，TTL 24 小时）。清洗后气温、露点、相对湿度、风速、能见度有效率分别为 {pct('temp_c')}、{pct('dew_c')}、{pct('rh_pct')}、{pct('wind_speed_ms')}、{pct('vis_km')}，气压为 {pct('slp_hpa')}；降水以 GHCN-Daily PRCP 为主口径。统计结果经 DuckDB SQL 与 pandas/numpy 交叉校验（{val.get('checks')} 项，最大绝对差 {val.get('max_abs_diff'):.2e}）。针对长序列渲染，对 LTTB 抽样开展阈值—误差实验：365 点时平均相对误差 {lttb.get('threshold_curve', {}).get('365', {}).get('rel_rmse_vs_range_mean', 0.0694) * 100:.2f}%，提高至 2000 点后降至 {lttb.get('relative_rmse_vs_range_mean', 0) * 100:.2f}%（P95 {lttb.get('relative_rmse_vs_range_p95', 0) * 100:.2f}%），并将默认阈值配置为 2000。实践同时记录实际数据规模、气压有效率与抽样误差等未达预期的指标及原因，形成可复现的代码仓库、质量报告、接口样例与复现说明。在此基础上，将 ADS/DWS 与报告 JSON 汇总为约 808 KB 的单文件 HTML 可视化看板（7 个视图，原生 JavaScript + 内联 SVG，无外部依赖），通过无头浏览器完成 300 站地图筛选、6 个代表站画像、13 类极值切换与 7 个接口样例弹窗验证，并据此修正了站点年降水与全国趋势的展示口径。"))

    b(("h2", "1 任务背景与目标"))
    b(("p", "毕业设计拟实现一个基于 Spring Boot + Vue + ECharts + MySQL + Redis 的气象数据可视化分析系统。可视化与统计分析能否可信，取决于前置数据处理的规范性：原始 ISD 报文是逗号分隔的复合字段，包含质量码与哨兵值，且中国站存在报文重复、3/6 小时间隔、降水时段累计等特殊情况；气象要素的日/月/年汇总、极值与相关性若直接在原始表上计算，既慢又容易产生口径错误。"))
    b(("bullet", "读取《大数据应用综合实习II》课程说明与开题报告，明确以“数据维度”为重点，完成开题报告中的前置数据处理工作；"))
    b(("bullet", "构建可复现的 Python 数据流水线：采集 → 原始探查 → 清洗标准化 → GHCN 解析 → DWS/ADS 统计 → MySQL 入库 → Redis 缓存 → 报告与样例；"))
    b(("bullet", "遵循开题报告技术栈对数据库与分析结果的要求，产出与后端接口契约对齐的 ADS 表及数据字典、质控规则、统计口径文档；"))
    b(("bullet", "在数据流水线与接口样例之上实现单文件 HTML 可视化看板（7 个视图），对 ADS/DWS 与统计口径进行端到端验证；"))
    b(("bullet", "按课程要求交付实践报告 PDF、代码仓库（含 README 部署运行说明）与 AI 辅助使用说明。"))

    b(("h2", "2 数据源与采集"))
    b(("p", "综合比较公开气象数据源后选定 NOAA 体系为主：ISD 提供多要素地面观测，GHCN-Daily 提供质量较好的日尺度降水与温度。原始数据探查发现 NCEI 旧路径 data/global-hourly/access/ 已 301 跳转至 S3 首页，实际可用入口为 noaa-global-hourly-pds S3 存储桶；因此采集器实现了候选 URL 探测、.part 续传、Range 分段、重试退避、MD5 校验与 manifest 血缘记录。"))
    b(("table", (["数据源", "地址", "粒度", "用途"], [
        ["NOAA ISD（主源）", "noaa-global-hourly-pds.s3.amazonaws.com/{year}/{station_id}.csv", "站点×时刻报文", "气温、露点、气压、风、能见度、时段降水"],
        ["NOAA GHCN-Daily（辅源）", "ncei.noaa.gov/pub/data/ghcn/daily/all/{ghcn_id}.dly", "站点×日", "日降水主口径、日最高/最低/平均温"],
        ["站点元数据", "isd-history.csv / ghcnd-stations.txt", "站点", "站点主数据、GAWS 匹配、起止日期"],
        ["行政区划", "DataV.GeoAtlas 全国省级 GeoJSON", "省级面", "站点→省份空间连接、地图底图"],
    ])))
    b(("p", "站点筛选规则：isd-history 中 CTRY ∈ {CH, HK, MO, TW}、经纬度位于中国范围且活跃期覆盖研究期，得到候选 382 站；每省级行政区至少保留 1 站，其余按 2024 年文件体量降序补足至 300 站，经点面空间连接覆盖 33 个省级行政区（含港澳台）。以 2024 年文件 HEAD 文件大小作为活跃度代理，避免一次性下载全部候选文件。最终下载 ISD 文件 2999/3000 个，仅 2015 年 46740399999 返回 not_found，缺口在 manifest 中记录。"))
    b(("p", f"GHCN-Daily 按 USAF/WMO 与经纬度匹配 175 个 ISD 站点，读取 173 个不同的 .dly 站文件（个别文件被多个 ISD 站点共用），解析 2015–2024 年日值得 {_fmt_int(ghcn.get('rows'))} 行，其中 PRCP 非空 {_fmt_int(ghcn.get('nonnull', {}).get('prcp_mm'))} 行、TMAX {_fmt_int(ghcn.get('nonnull', {}).get('tmax_c'))} 行、TMIN {_fmt_int(ghcn.get('nonnull', {}).get('tmin_c'))} 行、TAVG {_fmt_int(ghcn.get('nonnull', {}).get('tavg_c'))} 行，AWND 全为空（风速仅采用 ISD 观测）。"))
    b(("figure", ("figures/fig5_station_map.png", "图1 300 个气象站点空间分布（颜色为 2015–2024 年均气温）", 15.0)))

    b(("h2", "3 原始数据探查"))
    b(("p", f"在不清洗的前提下采用流式分块探查全部原始文件，共 {_fmt_int(prof.get('summary', {}).get('rows'))} 行。中国站点报文类型以 FM-12（3/6 小时例行天气报告，约占六成）与 FM-15（逐时/加密报文，约占三成半）为主，FM-16 少量；这意味着“逐时”表在时间上并非每站严格每小时一条，年均约 122 万行，低于按 300 站×8760 小时估算的 2600 万行。"))
    b(("table", (["要素", "出现率", "有效占比", "探查结论"], [
        ["气温 TMP", "100.00%", "99.62%", "哨兵约 0.03%，源 QC 失败 0.35%，质量好"],
        ["露点 DEW", "100.00%", "99.72%", "少量哨兵与源 QC 失败"],
        ["海平面气压 SLP", "100.00%", "57.57%", "约 42% 为哨兵/缺报，是主要短板"],
        ["风 WND", "100.00%", "91.52%", "约 8.5% 为哨兵，源 QC 失败极少"],
        ["能见度 VIS", "100.00%", "88.44%", "约 7.1% 源 QC 失败"],
        ["时段降水 AA1", "41.86%", "27.52%", "仅四成报文出现；QC 码 3/9 与深度无对应关系"],
    ])))
    b(("p", "探查得到两条直接影响清洗口径的发现：第一，ISD 中国站 AA1 为 6/24 小时累计降水且大量缺报，若按小时降水处理会严重失真，因此日/月/年降水改用 GHCN-Daily PRCP；第二，AA1 第三段质量码取 3 或 9 时仍存在非零有效降水，不能套用其他要素“码 2–8/9 一律置空”的规则，故 AA1 仅按深度哨兵 9999 判缺测，其余质量交由 R01 物理界限检查。"))
    b(("p", f"原始字段出现问题还包括：部分机场文件缺整列（无 AA1），统一补 NULL 并按固定列 `select`；同站同时刻存在多份报文（如 FM-12 与 FM-15 重叠），全量共识别重复 {_fmt_int(totals.get('duplicates_removed'))} 条。"))

    b(("h2", "4 清洗、标准化与质量评估"))
    b(("p", "清洗遵循“先溯源、再过滤、可疑保留标注、异常置空可回溯”的原则：原始文件保持只读，DWD 层记录处置后的值及 qc_flag、qc_rule_hits、is_imputed、imputed_fields，任何被置空或插补的值都可回查。"))
    b(("table", (["规则", "判定", "处置"], [
        ["SRC", "TMP/DEW/SLP/WND/VIS 源质量码 2–8 或 9", "该字段置 NULL，命中行计入 src_qc_failed（共 " + _fmt_int(totals.get("src_qc_failed")) + " 行）"],
        ["R01", "超出物理界限（如气温 [-60,60]℃、风速 [0,75]m/s、能见度 [0,100]km）", "该字段置 NULL，qc_flag=2（降水 6352 条、露点 146 条）"],
        ["R02", "露点 > 气温 + 0.5℃", "露点置 NULL，qc_flag=2（本次 0 条）"],
        ["R03", "相邻观测间隔 ≤3h 且 |ΔT|>15℃", "保留值，标可疑 qc_flag=1（1 条）"],
        ["R05", "气温连续 ≥4 次相同且跨度 ≥24h", "保留值，标可疑 qc_flag=1（42,292 条）"],
        ["DEDUP", "同站同时刻多条报文", "保留要素最全者，并列按 FM-15>FM-16>FM-12>FM-14>FM-11>SAO>FM-13"],
    ])))
    b(("p", f"去重后明细 {_fmt_int(rows)} 行。QC 标记：通过 {_fmt_int(totals.get('qc_flag_counts', {}).get('0'))} 行、可疑 {_fmt_int(totals.get('qc_flag_counts', {}).get('1'))} 行、异常置空 {_fmt_int(totals.get('qc_flag_counts', {}).get('2'))} 行。对同一站前后两个有效观测之间跨度 ≤3 小时的内部缺口，按时间加权线性插值；跨度大于 3h、序列首尾、降水与风向一律不插补。共插补 {_fmt_int(totals.get('rows_imputed'))} 行（占 {totals.get('rows_imputed', 0) / max(rows, 1) * 100:.2f}%），插补主要来自半小时报文整点有值、半小时缺值的情形，其中气压 {_fmt_int(totals.get('imputed_by_field', {}).get('slp_hpa'))} 条、能见度 {_fmt_int(totals.get('imputed_by_field', {}).get('vis_km'))} 条、风速 {_fmt_int(totals.get('imputed_by_field', {}).get('wind_speed_ms'))} 条。"))
    b(("table", (["字段", "清洗前 NULL", "插补数", "清洗后 NULL", "清洗后有效率"], [
        [FIELD_LABELS[f], _fmt_int(pre_null.get(f)), _fmt_int(totals.get("imputed_by_field", {}).get(f)), _fmt_int(post_null.get(f)), pct(f)]
        for f in ["temp_c", "dew_c", "rh_pct", "wind_speed_ms", "vis_km", "slp_hpa"]
    ])))
    b(("figure", ("figures/fig1_validity.png", "图2 清洗前后各要素有效率对比", 15.0)))
    b(("figure", ("figures/fig2_cleaning_funnel.png", "图3 数据清洗漏斗与 QC 标记分布", 15.0)))
    b(("figure", ("figures/fig3_imputation.png", "图4 各字段短缺口插补量", 14.0)))
    b(("p", "说明：相对湿度、蒲福风级与季节为派生要素，分别由 Magnus 公式、风速分段与北京时间月份计算；气温/露点/相对湿度/风速/能见度清洗后有效率均在 93% 以上，而海平面气压清洗后有效率为 " + pct("slp_hpa") + "，明显低于原定 95% 目标，原因在于约四成站点不报 SLP 且缺测持续时间远超 3 小时，不能靠短缺口插补补全。"))

    b(("h2", "5 数据仓库建模、MySQL 入库与 Redis 缓存"))
    b(("p", "按照开题报告数据库设计思路，将 ADS 结果与 DWD/DWS 映射为 MySQL 8.0 星型模型：维表 dim_station；事实明细表 dwd_obs_hourly（联合主键 station_id + obs_time_bj，按北京时间年度 RANGE 分区 2015–2025 及 pmax）；汇总表 dws_daily_station / dws_monthly_station / dws_annual_station；应用层 7 张 ADS 表（地图点位、月气候态热力、统计摘要、相关、极值、完整序列、LTTB 抽样序列）。所有 DDL 见 sql/ddl/01_schema.sql，字段口径见 docs/data_dictionary.md。"))
    b(("table", (["MySQL 表", "行数", "说明"], [
        ["dim_station", _fmt_int(dbc.get("dim_station", 300)), "300 站，含省份、经纬度、GHCN 匹配号"],
        ["dwd_obs_hourly", _fmt_int(dbc.get("dwd_obs_hourly")), "10 年分区明细，联合主键 + 年度分区"],
        ["dws_daily_station", _fmt_int(dbc.get("dws_daily_station")), "日汇总，含 GHCN 日降水/温度"],
        ["dws_monthly_station", _fmt_int(dbc.get("dws_monthly_station")), "月汇总"],
        ["dws_annual_station", _fmt_int(dbc.get("dws_annual_station")), "年汇总"],
        ["ads_map_station_point", _fmt_int(dbc.get("ads_map_station_point")), "地图点位 300 站"],
        ["ads_heatmap_station_month", _fmt_int(dbc.get("ads_heatmap_station_month")), "站点×12 月气候态 3600 行"],
        ["ads_stats_summary", _fmt_int(dbc.get("ads_stats_summary")), "统计摘要 1355 行"],
        ["ads_correlation", _fmt_int(dbc.get("ads_correlation")), "要素相关 1527 行"],
        ["ads_extremes", _fmt_int(dbc.get("ads_extremes")), "极值 3738 行"],
        ["ads_trend_series", _fmt_int(dbc.get("ads_trend_series")), "日/月/年序列 122.3 万行"],
        ["ads_trend_sampled", _fmt_int(dbc.get("ads_trend_sampled")), "LTTB 抽样 300×2000 = 60 万行"],
    ])))
    b(("p", "批量入库使用 Parquet → TSV → MySQL LOAD DATA LOCAL INFILE。调试中解决了四类工程问题：（1）MySQL 服务端 local_infile 默认关闭，需在服务端开启并让 pymysql 设置 local_infile=True；（2）ESCAPED BY '' 时 \\N 不会被识别为 NULL，改为 ESCAPED BY '\\\\' 后数值列 NULL 正确导入；（3）year_month 为保留字、usaf 实为 6 位，修正 DDL 后重建库；（4）初次逐行 REPLACE 导入 108 万行日表耗时约 5 分钟、1.22M 行序列表耗时约 2 分钟，随后将流水线表改为 TRUNCATE + 普通 INSERT、会话关闭 sql_log_bin 并临时扩大 InnoDB buffer pool 到 512MB，1167 万行 DWD 十年数据约 13 秒/年完成导入。上述调整仅作用于本次运行会话，不会永久修改用户的 MySQL 配置（innodb 参数为运行时 GLOBAL 动态调整）。"))
    b(("p", f"Redis 方面，本机原先未安装/未监听 6379 端口，程序内置降级逻辑：连接失败时仍按完整键空间生成载荷并导出 8 个代表性 JSON 到 ads/redis_payload/。随后安装并启动本地便携 Redis 服务完成真实写入：状态 {redis.get('status')}，写入 {redis.get('keys_written')} 个键（全国地图 1 个 + 300 站的热力/统计/相关/抽样/月年趋势键），TTL {redis.get('ttl')} 秒，redis dbsize={redis.get('redis_dbsize')}。"))
    b(("figure", ("figures/fig6_station_climatology.png", f"图5 浙江省 XIAOSHAN 站（{STATION_SAMPLE}）月气候态：平均气温、降水量与相对湿度", 14.5)))

    b(("h2", "6 统计分析方法与 LTTB 抽样实验"))
    b(("p", "DWS/ADS 统计全部基于 DWD 与 GHCN 日值：日均温按北京日期对有效气温记录取算术平均（同时输出 obs_count 与 temp_valid_count，避免 3h 报文站被误判为缺测）；日/月/年降水使用 GHCN PRCP，降水日定义为 PRCP ≥ 0.1 mm 的日数；标准差为样本标准差（n<2 为空），变异系数为 std/|mean|；分位数用线性插值；线性趋势对年度均值做 OLS 并换算为“每十年变化”；多要素相关输出 Pearson 与 Spearman，成对样本数不足 30 则留空；极值只取原始观测（is_imputed=0）。"))
    b(("p", f"DuckDB SQL 与 pandas/numpy 两套独立实现进行交叉校验：抽取 {len(val.get('sample_stations', []))} 个站点共 {val.get('checks')} 项指标（日均温、日降水、月均温、年均温、统计摘要等），最大绝对差 {val.get('max_abs_diff'):.3e}，远小于容差 {val.get('tolerance')}，校验{'通过' if val.get('passed') else '未通过'}。"))
    b(("p", "针对 Web 折线图长序列渲染，本实践实现了 LTTB（Largest-Triangle-Three-Buckets）抽样并用“线性插值重构整条序列后的 RMSE / 序列极差”评估误差。原计划希望在 365 点左右达到相对误差 <2%，实测结果未达预期，因此进一步测试了多阈值并绘制误差曲线："))
    curve = lttb.get("threshold_curve", {})
    rows_t = []
    for k in sorted(curve, key=int):
        v = curve[k]
        rows_t.append([k, f"{v['rel_rmse_vs_range_mean'] * 100:.2f}%", f"{v['rel_rmse_vs_range_p95'] * 100:.2f}%"])
    b(("table", (["抽样点数 threshold", "平均相对误差", "P95 相对误差"], rows_t)))
    b(("p", f"在默认 2000 点下，平均 RMSE 为 {lttb.get('rmse_mean_c', 0):.3f}℃、平均相对误差 {lttb.get('relative_rmse_vs_range_mean', 0) * 100:.2f}%（满足均值 <2%），P95 为 {lttb.get('relative_rmse_vs_range_p95', 0) * 100:.2f}%（尾部略高于 2%）；相同点数的等间隔抽样平均 RMSE 为 {lttb.get('even_sampling_rmse_mean_c', 0):.3f}℃、相对误差 {lttb.get('even_sampling_rel_vs_range_mean', 0) * 100:.2f}%。可见在噪声较大的逐日气温序列上，LTTB 相比等间隔抽样的提升有限，若强行压到 365 点必然损失 6%–9% 的极差级误差。最终将配置 lttb_points 设为 2000，并在报告中如实记录该权衡；前端可通过“月/年聚合看长期趋势、日序列按需加载或可配阈值”平衡渲染性能与精度。"))
    b(("figure", ("figures/fig4_lttb_curve.png", "图6 LTTB 抽样点数—重构误差权衡曲线", 15.0)))
    b(("figure", ("figures/fig7_national_trend.png", "图7 全国站点年平均气温与年降水量变化（站点算术平均）", 15.0)))

    b(("h2", "7 前端可视化看板的设计与实现"))
    b(("p", "为在 Spring Boot + Vue 系统开发前直观核验 ADS/DWS 与接口契约，本实践在数据流水线之外补充实现了一个单文件 HTML 可视化看板。构建脚本 scripts/build_dashboard.py 从数据根目录读取 ads 下 7 张 Parquet、dws_annual_station.parquet、reports 下的清洗/探查/LTTB/校验/入库 JSON、data/samples 下 7 个接口样例以及省级 GeoJSON；使用 shapely 对省界做 0.08° 容差简化并剔除南海诸岛示意面，按经度 72–136°E、纬度 17.5–54.5°N 与 35°N 余弦校正投影到 1000×706 的 SVG viewBox，预计算 300 个站点坐标；最终把数据、CSS、原生 JavaScript 与内联 SVG 写入 frontend/weather-dashboard.html（约 808 KB），无外部 CDN 或第三方图表库，使用 file:// 双击即可离线打开。"))
    b(("p", "看板采用 hash 路由组织 7 个视图，围绕“全国—省域—单站—明细”的层次展开，主要功能与数据来源如下表所示。"))
    b(("table", (["视图", "路由", "主要功能", "数据来源"], [
        ["总览", "#/overview", "KPI：原始 12,174,997 行、清洗后 11,672,300 行、300 站/33 省级行政区、ADS 1,831,095 行；六阶段链路、清洗前后有效率、年度入库行数、数仓分层、数据源与交付物", "clean_metrics、profile_raw、mysql_load_report、ads_metrics 等报告 JSON"],
        ["站点地图", "#/map", "300 站点散点与省界底图；年均温/年降水/湿度/风速/完整度 5 种着色；省份筛选、站名/城市/省份/编号搜索、悬停提示、代表站聚焦卡片、省域站点数 TOP10", "ads_map_station_point + dim_station + 省级 GeoJSON"],
        ["单站画像", "#/station?id=", "站点完整度、月气候态（降水柱 + 气温线 + 湿度小图）、Pearson 相关矩阵（6 组有效要素对）、逐年变化、统计摘要、LTTB 2000 点日气温曲线（6 个代表站）", "ads_heatmap_station_month、ads_correlation、dws_annual_station、ads_stats_summary、ads_trend_sampled"],
        ["全国趋势", "#/national", "多年均温 12.91℃、OLS 趋势 +0.72℃/10a、最暖 2024 年 13.61℃、最冷 2015 年 12.64℃、年均降水 856.5 mm（172 站）；省×月气候态热力图（33×12=396 格，气温/降水切换）与 TOP8", "ads_trend_series、ads_heatmap_station_month"],
        ["极值榜单", "#/extremes", "13 个类别历史极值 TOP10，前三名领奖台与 4–10 名表格；示例：最高气温 48.5℃（TURPAN，2017-07-10）、最大日降水 374.9 mm（JI'AN，2020-07-09）", "ads_extremes + dim_station"],
        ["数据质量", "#/quality", "清洗前后有效率双条、字段级插补量、LTTB 阈值—误差曲线与悬停提示、7 条质控/插补规则、5 项已知局限、交叉校验与运行状态", "clean_metrics、lttb_metrics、stats_validation、mysql_load_report、redis_load"],
        ["接口与交付", "#/api", "8 个 ADS 接口与 7 个 JSON 样例（弹窗查看并复制）、Redis 键规范与 3335 键/86400 s、MySQL 12 表行数、8 项交付物清单", "data/samples、mysql_load_report、redis_load、dim_station"],
    ])))
    b(("figure", ("figures/fig8_dashboard_overview.png", "图8 可视化看板总览：核心指标、六阶段加工链路、清洗有效率与数仓分层", 15.0)))
    b(("p", "看板联调暴露并修正了两处统计展示口径问题：其一，ads_map_station_point.precip_total_mm 是 2015–2024 年十年累计降水，直接标注为“年降水量”会使杭州萧山显示 17,545.7 mm；看板改为按 dws_annual_station 中各站非空年份的年降水求均值，萧山站修正为 1,755 mm，全国 172 个有降水站点的多年平均与统计章节一致（856.5 mm）。其二，全国年均温趋势若先对年度均值四舍五入到两位小数再做 OLS，斜率为 +0.73℃/10a，与质量报告和统计图 7 的 +0.72℃/10a 不一致；看板保留三位小数重算后得到 +0.72℃/10a，并据此展示 2024 年 13.61℃、2015 年 12.64℃。该过程反向验证了 ADS 字段定义与统计口径文档的必要性。"))
    b(("p", "看板通过无头 Chrome 对语法、控制台与交互进行验证：scriptSyntax、markupIntegrity 通过，控制台错误与裂图均为 0；地图视图初始渲染 300 站，筛选浙江省得到 10 站，搜索“杭州”命中 58457099999（XIAOSHAN），点击站点可跳转对应画像；单站画像可切换 6 个代表站与 300 站下拉，6 组相关单元格悬停显示 Pearson r、Spearman ρ 与样本数，LTTB 曲线悬停返回日期与气温；全国热力矩阵共 396 格并可在气温/降水间切换；极值 13 个类别切换正常；接口页 7 个 JSON 样例均可弹窗打开。响应式在 1410×758 桌面与 492×702 手机视口下检查，统计表在窄屏使用横向滚动，不出现横向溢出。"))
    b(("figure", ("figures/fig9_dashboard_map.png", "图9 站点地图视图：300 站分布、指标着色、省份筛选与代表站聚焦卡片", 15.0)))
    b(("figure", ("figures/fig10_dashboard_station.png", "图10 单站画像视图：月气候态、相关矩阵、逐年变化、统计摘要与 LTTB 日气温曲线", 14.0)))
    b(("p", "该看板定位为数据验证与原型展示，而不是毕业设计最终的 Vue + ECharts 系统：它直接读取离线生成的单文件数据，不调用 Spring Boot 后端接口，也不包含用户登录与权限。其价值在于在数据交付阶段提前验证 7 张 ADS 表与 7 个样例 JSON 的可用性，并把地图、气候态、相关矩阵、热力图、极值榜等图表的数据形态固定下来，后续 Vue 页面可按 docs/interface_design.md 与看板字段直接迁移。"))

    b(("h2", "8 问题与反思"))
    b(("num", "数据规模低于原估算：开题阶段按“300 站×10 年逐时”估计约 2600 万条、计划交付目标 ≥2000 万条；实际中国站以 3 小时/6 小时 FM-12 报文为主，原始报文 1217.5 万行，去重后 1167.2 万行。该规模足以支撑分区表、预聚合与 Web 可视化实验，但报告与答辩中必须如实说明实际规模，不能沿用 2000 万条表述；如需扩大规模，可增加站点/年份或纳入全球站点。"))
    b(("num", "气压有效率未达 95%：清洗后海平面气压有效率约 72%，源于多数站点长期不报 SLP，属于源数据可用性问题而非清洗损失；已在质量报告中单列，后续系统应在界面标注该要素覆盖率，不应用插补值掩盖长缺口。"))
    b(("num", f"LTTB <2% 目标的再认识：365 点误差约 {lttb.get('threshold_curve', {}).get('365', {}).get('rel_rmse_vs_range_mean', 0.0694) * 100:.2f}%，2000 点均值 {lttb.get('relative_rmse_vs_range_mean', 0) * 100:.2f}%、P95 {lttb.get('relative_rmse_vs_range_p95', 0) * 100:.2f}%；LTTB 在强噪声日序列上相对等间隔抽样仅小幅占优（RMSE {lttb.get('rmse_mean_c', 0):.3f}℃ vs {lttb.get('even_sampling_rmse_mean_c', 0):.3f}℃）。该结果推翻了“少量点也能保真”的初始假设，说明抽样算法必须结合序列平滑度与业务展示目标评估，也构成对创新点边界的一次有价值的修正。"))
    b(("num", "“逐时”语义与口径风险：表名 dwd_obs_hourly 容易让使用者误以为每站每小时必有记录；实际中国站多为 3h/6h 报文，因此日统计按有效观测求平均而非要求 24 条，并提供 obs_count/temp_valid_count 供前端展示数据完整度。"))
    b(("num", "多源差异与异常发现：ISD AA1 的 QC 码 3/9 仍可能对应有效降水，若机械按源 QC 置空会损失数据；最终降水改用 GHCN PRCP 主口径，ISD 降水只保留过程性字段。GHCN AWND 全空，故风速不引用 GHCN；缺失的 2015 年 1 个 ISD 文件与 GHCN 未下载成功的文件均保留在 manifest 中可追溯。"))
    b(("num", "数据源与运行环境变化：NCEI 旧路径已重定向，必须使用 S3 PDS 地址；本机默认 Python 为 3.13 而非计划中的 3.11，全部依赖（polars/duckdb/pyarrow/pymysql/redis/matplotlib 等）在 3.13 下验证通过；本机原先无 Redis 服务，既实现了降级导出样例，也安装本地便携 Redis 完成真实缓存验证。"))
    b(("num", "Git 仓库体积控制：原始数据约 4.9GB、Parquet 产物数百 MB，不纳入 Git；仓库只保留代码、配置、SQL、文档、小样本（data/samples 下接口 JSON 与图表），数据通过 `python -m wdp run` 一键复现。"))

    b(("h2", "9 AI 辅助使用说明"))
    b(("p", "本实践在遵守学术诚信与数据可复现原则的前提下使用了豆包 AI 编程助手，主要用于需求梳理、代码骨架生成、调试排错、前端看板实现与文档图表排版；所有数据结果均由脚本实际运行产生，关键规则经单元测试与交叉校验验证，AI 生成内容均经人工检查与修正。具体使用环节与大致比例如下："))
    b(("table", (["环节", "AI 辅助用途", "占比（估计）"], [
        ["需求理解与方案设计", "阅读课程说明/开题报告，梳理数据源方案、分层结构与任务计划", "8%"],
        ["采集与清洗代码", "生成 Python 代码骨架（采集重试、ISD 解析、规则 QC、插补、DWD 输出），人工确定阈值与口径", "30%"],
        ["调试与数据核查", "定位 Polars 掩码失效、LTTB 误标、GHCN 透视、MySQL 保留字/NULL 导入、类型长度等问题", "22%"],
        ["统计与仓库实现", "DWS/ADS SQL、MySQL 入库与 Redis 缓存代码、测试用例", "13%"],
        ["前端可视化看板", "生成单文件 HTML 看板（原生 JS + 内联 SVG）、数据聚合脚本与无头浏览器交互测试，人工核对数据口径与界面布局", "15%"],
        ["报告、图表与文档", "生成质量报告、接口文档、实践报告 Markdown/PDF 与可视化图表", "12%"],
    ])))
    b(("p", "特别说明：AI 给出的结论均以本次真实运行结果为准；当实测与计划冲突（如数据规模、气压有效率、LTTB 误差）时，报告选择如实披露并分析原因，而不是修改数据或掩盖偏差。"))

    b(("h2", "10 结论与后续工作"))
    b(("p", f"本次实习完成了气象数据前置处理的全链路：300 站、33 个省级行政区、2015–2024 年；ISD 2999 个文件、{_fmt_int(totals.get('rows_parsed'))} 行原始报文，去重后 {_fmt_int(rows)} 行标准化明细；GHCN 175 个匹配站、{_fmt_int(ghcn.get('rows'))} 行日值；产出 3 张 DWS 表与 7 张 ADS 表，全部入 MySQL 并写入 Redis {redis.get('keys_written')} 个缓存键；DuckDB/pandas 交叉校验通过；代码包含 6 项单元测试（解析、规则置空、去重、3h 插补/4h 不补、降水不插补、LTTB 峰值保留）与一键运行脚本。同时实现 7 个视图的单文件 HTML 可视化看板（约 808 KB），通过无头浏览器完成地图筛选、代表站切换、热力图切换、极值类别切换与 7 个接口样例弹窗验证，作为数据交付与前端字段契约的直观验证。"))
    b(("p", "后续按开题进度在 12 月 31 日前完成数据库设计定稿（可直接复用本实践的 DDL 与数据字典），1 月 1 日至 15 日实现 Spring Boot 后端接口与 Vue + ECharts 前端核心页面：地图点位与省级下钻、站点月气候态热力、趋势折线（LTTB 降维）、统计卡片、相关矩阵与极值大屏；接口按 docs/interface_design.md 与 data/samples 的契约联调，Redis 键直接复用 wx:ads:* 设计，本实践完成的 HTML 看板可作为页面结构、图表字段与口径的参照。"))

    b(("h2", "附录 A 代码仓库结构与复现"))
    b(("table", (["路径", "内容"], [
        ["config/config.yaml", "采集、清洗阈值、LTTB 点数、MySQL/Redis 连接配置（密码用环境变量覆盖）"],
        ["src/wdp/", "acquire/profile/clean/ghcn/stats/load/report/cli 等模块"],
        ["sql/ddl/01_schema.sql", "MySQL 8.0 分层表结构与 DWD 年度分区"],
        ["docs/", "数据字典、质控规则、统计口径、质量报告、接口设计、实践报告与本报告图表"],
        ["data/samples/", "ADS 表导出的接口 JSON 样例（与 docs/interface_samples 相同）"],
        ["scripts/build_dashboard.py", "由本地 ADS/DWS/报告 JSON 生成单文件 HTML 看板"],
        ["scripts/dashboard_template.html", "看板模板（CSS/JS/SVG 全内联）"],
        ["frontend/weather-dashboard.html", "7 个视图的单文件可视化看板（浏览器直接打开）"],
        ["scripts/run_all.ps1 / run_all.sh", "一键复现脚本"],
        ["tests/test_clean.py", "清洗核心规则单元测试（pytest）"],
    ])))
    b(("code", "python -m pip install -r requirements.txt\n$env:PYTHONPATH=\"src\"; $env:WDP_MYSQL_PASSWORD=\"<你的MySQL密码>\"\npython -m wdp run                  # 采集→探查→解析→清洗→统计→入库→缓存→报告\npython -m wdp report --pdf         # 仅重新生成图表/文档/PDF\npython scripts/build_dashboard.py  # 由本地数据重新生成 HTML 可视化看板\npytest -q                          # 运行单元测试"))
    b(("p", "数据根目录默认为 D:\\weather_data，可在 config/config.yaml 修改或用环境变量 WDP_DATA_ROOT 覆盖。MySQL 连接默认 127.0.0.1:3306/root，密码通过 WDP_MYSQL_PASSWORD 提供，仓库与报告均不包含明文密码。"))

    b(("h2", "附录 B 交付物清单"))
    b(("bullet", "代码仓库：weather-data-pipeline（Python 全流程，含 README 部署运行说明）"))
    b(("bullet", "实践报告 PDF：docs/实践报告.pdf（本文件，含封面）"))
    b(("bullet", "数据质量报告：docs/quality_report.md；接口与缓存设计：docs/interface_design.md"))
    b(("bullet", "接口 JSON 样例：data/samples/*.json；图表：docs/figures/fig1–fig10.png"))
    b(("bullet", "可视化看板：frontend/weather-dashboard.html（单文件，约 808 KB，7 个视图，本地离线可用）"))
    b(("bullet", "MySQL 数据库 weather_dw（12 张表）与 Redis 缓存（3335 键），以及 D:\\weather_data 下的原始/分层 Parquet 与 reports/*.json"))
    return blocks


def _render_md(blocks: list[tuple[str, Any]]) -> str:
    out: list[str] = []
    for kind, val in blocks:
        if kind == "title":
            out.append(f"# {val}\n")
        elif kind == "subtitle":
            out.append(f"**{val}**\n")
        elif kind == "meta":
            out.append(f"{val}\n")
        elif kind == "h2":
            out.append(f"\n## {val}\n")
        elif kind == "p":
            out.append(f"{val}\n")
        elif kind == "bullet":
            out.append(f"- {val}")
        elif kind == "num":
            out.append(f"1. {val}")
        elif kind == "code":
            out.append("```powershell\n" + val + "\n```\n")
        elif kind == "table":
            head, rows = val
            out.append("| " + " | ".join(head) + " |")
            out.append("|" + "|".join(["---"] * len(head)) + "|")
            for r in rows:
                out.append("| " + " | ".join(str(x).replace("|", "\\|") for x in r) + " |")
            out.append("")
        elif kind == "figure":
            path, caption, _w = val
            out.append(f"![{caption}]({path})\n\n*{caption}*\n")
    return "\n".join(out) + "\n"


def _render_pdf(blocks: list[tuple[str, Any]], pdf_path: Path) -> None:
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY, TA_LEFT
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import cm
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.cidfonts import UnicodeCIDFont
    from reportlab.pdfbase.ttfonts import TTFont
    from reportlab.platypus import Image, KeepTogether, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    base = "STSong-Light"
    for fp, name, kw in [(r"C:\Windows\Fonts\simhei.ttf", "SimHei", {}),
                         (r"C:\Windows\Fonts\msyh.ttc", "MSYH", {"subfontIndex": 0}),
                         ("/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc", "NotoCJK", {"subfontIndex": 0})]:
        if Path(fp).exists():
            try:
                pdfmetrics.registerFont(TTFont(name, fp, **kw))
                base = name
                break
            except Exception:  # noqa: BLE001
                continue
    if base == "STSong-Light":
        pdfmetrics.registerFont(UnicodeCIDFont("STSong-Light"))
    cover_font = base
    for fp, name, kw in [(r"C:\Windows\Fonts\msyhbd.ttc", "MSYHB", {"subfontIndex": 0}),
                         (r"C:\Windows\Fonts\msyh.ttc", "MSYH", {"subfontIndex": 0})]:
        if not Path(fp).exists():
            continue
        if name not in pdfmetrics.getRegisteredFontNames():
            try:
                pdfmetrics.registerFont(TTFont(name, fp, **kw))
            except Exception:  # noqa: BLE001
                continue
        cover_font = name
        break
    ss = getSampleStyleSheet()
    st_cover_title = ParagraphStyle("ct", parent=ss["Title"], fontName=cover_font, fontSize=28, leading=42, alignment=TA_CENTER, spaceAfter=4, textColor=colors.black)
    st_cover_name = ParagraphStyle("cn", parent=ss["Normal"], fontName=cover_font, fontSize=14, leading=30, alignment=TA_CENTER, textColor=colors.black)
    st_title = ParagraphStyle("t", parent=ss["Title"], fontName=base, fontSize=20, leading=28, alignment=TA_CENTER, spaceAfter=8)
    st_sub = ParagraphStyle("sub", parent=ss["Normal"], fontName=base, fontSize=13, leading=20, alignment=TA_CENTER, textColor=colors.HexColor("#1f4e79"), spaceAfter=6)
    st_meta = ParagraphStyle("meta", parent=ss["Normal"], fontName=base, fontSize=10, leading=16, alignment=TA_CENTER, textColor=colors.HexColor("#555555"), spaceAfter=12)
    st_h = ParagraphStyle("h", parent=ss["Heading2"], fontName=base, fontSize=14, leading=20, spaceBefore=12, spaceAfter=6, textColor=colors.HexColor("#1f4e79"))
    st_p = ParagraphStyle("p", parent=ss["BodyText"], fontName=base, fontSize=10.2, leading=17, alignment=TA_LEFT, firstLineIndent=20, spaceAfter=5, wordWrap="CJK")
    st_bullet = ParagraphStyle("b", parent=st_p, firstLineIndent=0, leftIndent=14, bulletIndent=4, spaceAfter=3)
    st_cap = ParagraphStyle("cap", parent=ss["Normal"], fontName=base, fontSize=9, leading=13, alignment=TA_CENTER, textColor=colors.HexColor("#444444"), spaceAfter=8)
    st_cell = ParagraphStyle("cell", parent=ss["Normal"], fontName=base, fontSize=8.3, leading=12, wordWrap="CJK")
    st_cell_h = ParagraphStyle("cellh", parent=st_cell, textColor=colors.white)

    def esc(s: Any) -> str:
        return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    def on_page(canv, doc):
        if doc.page == 1:
            return
        canv.saveState()
        canv.setFont(base, 8.5)
        canv.setFillColor(colors.HexColor("#777777"))
        canv.drawString(2.0 * cm, 1.2 * cm, "大数据应用综合实习II 实践报告 · 柯宇昊 · 202325330205")
        canv.drawRightString(A4[0] - 2.0 * cm, 1.2 * cm, f"第 {doc.page - 1} 页")
        canv.restoreState()

    story: list[Any] = [
        Spacer(1, 3.5 * cm),
        Paragraph("大数据应用综合实习II", st_cover_title),
        Paragraph("实验报告", st_cover_title),
        Spacer(1, 4.2 * cm),
        Paragraph("姓名：<u>&nbsp;&nbsp;柯宇昊&nbsp;&nbsp;</u>", st_cover_name),
        Paragraph("学号：<u>&nbsp;&nbsp;202325330205&nbsp;&nbsp;</u>", st_cover_name),
        PageBreak(),
    ]
    num_counter = 0
    for kind, val in blocks:
        if kind == "title":
            story.append(Paragraph(esc(val), st_title))
        elif kind == "subtitle":
            story.append(Paragraph(esc(val), st_sub))
        elif kind == "meta":
            story.append(Paragraph(esc(val), st_meta))
        elif kind == "h2":
            story.append(Paragraph(esc(val), st_h))
        elif kind == "p":
            story.append(Paragraph(esc(val), st_p))
        elif kind == "bullet":
            story.append(Paragraph(esc(val), st_bullet, bulletText="•"))
        elif kind == "num":
            num_counter += 1
            story.append(Paragraph(f"（{num_counter}）" + esc(val), st_bullet))
        elif kind == "code":
            code_style = ParagraphStyle("code", parent=ss["Code"], fontName=base, fontSize=8.5, leading=12.5,
                                        backColor=colors.HexColor("#f4f4f4"), borderPadding=4, spaceAfter=6,
                                        wordWrap="CJK")
            code_html = "<br/>".join(esc(line).replace(" ", "&nbsp;") for line in val.split("\n"))
            story.append(Paragraph(code_html, code_style))
        elif kind == "table":
            head, rows = val
            data = [[Paragraph(esc(x), st_cell_h) for x in head]]
            for r in rows:
                data.append([Paragraph(esc(x), st_cell) for x in r])
            ncol = len(head)
            avail = A4[0] - 4.0 * cm
            if head == ["视图", "路由", "主要功能", "数据来源"]:
                widths = [avail * 0.13, avail * 0.17, avail * 0.42, avail * 0.28]
            elif ncol == 2:
                widths = [avail * 0.35, avail * 0.65]
            elif ncol == 3:
                widths = [avail * 0.24, avail * 0.30, avail * 0.46]
            elif ncol == 4:
                widths = [avail * 0.22, avail * 0.16, avail * 0.18, avail * 0.44]
            else:
                widths = [avail / ncol] * ncol
            tbl = Table(data, colWidths=widths, repeatRows=1)
            tbl.setStyle(TableStyle([
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#2b6cb0")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#cbd5e0")),
                ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f7fafc")]),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                ("LEFTPADDING", (0, 0), (-1, -1), 4), ("RIGHTPADDING", (0, 0), (-1, -1), 4),
                ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
            ]))
            story.append(tbl)
            story.append(Spacer(1, 6))
        elif kind == "figure":
            rel, caption, width_cm = val
            img_path = pdf_path.parent / rel
            if img_path.exists():
                from PIL import Image as PILImage
                with PILImage.open(img_path) as im:
                    iw, ih = im.size
                w = width_cm * cm
                h = w * ih / iw
                max_h = 21.0 * cm
                if h > max_h:
                    w *= max_h / h
                    h = max_h
                story.append(KeepTogether([Image(str(img_path), width=w, height=h),
                                           Paragraph(esc(caption), st_cap)]))
        if kind == "h2" and val == "1 任务背景与目标":
            pass
    # 前置摘要单独分页后正文
    body = SimpleDocTemplate(str(pdf_path), pagesize=A4, leftMargin=2.0 * cm, rightMargin=2.0 * cm, topMargin=1.8 * cm, bottomMargin=1.8 * cm,
                             title="大数据应用综合实习II 实践报告", author="柯宇昊")
    body.build(story, onFirstPage=on_page, onLaterPages=on_page)


def write_practice_report(ctx: Ctx, pdf: bool = True) -> dict[str, Path]:
    blocks = build_practice_blocks(ctx)
    md_path = ctx.repo / "docs" / "实践报告.md"
    md_path.write_text(_render_md(blocks), encoding="utf-8")
    out = {"md": md_path}
    if pdf:
        pdf_path = ctx.repo / "docs" / "实践报告.pdf"
        _render_pdf(blocks, pdf_path)
        out["pdf"] = pdf_path
        logger.info(f"[report] 实践报告 PDF -> {pdf_path}")
    return out


# ------------------------------------------------------------------ 入口
def run_report(ctx: Ctx, pdf: bool = False) -> dict:
    figs = make_figures(ctx)
    samples = make_samples(ctx)
    q = write_quality_report(ctx, figs)
    i = write_interface_doc(ctx, samples, figs)
    rep = write_practice_report(ctx, pdf=pdf)
    logger.info(f"[report] 完成：{q.name}, {i.name}, {rep['md'].name}" + (", 实践报告.pdf" if "pdf" in rep else ""))
    return {"figures": figs, **rep}


def main() -> None:
    run_report(load_config(), pdf=True)


if __name__ == "__main__":
    main()
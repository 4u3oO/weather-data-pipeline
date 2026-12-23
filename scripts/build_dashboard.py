#!/usr/bin/env python3
"""构建单文件气象数据可视化看板。

输入：
  - D:\\weather_data\\ads\\*.parquet, dws\\dws_annual_station.parquet
  - D:\\weather_data\\reports\\*.json
  - D:\\weather_data\\raw\\geo\\china_provinces.json
  - weather-data-pipeline\\data\\samples\\*.json
  - scripts\\dashboard_template.html

输出：
  - frontend\\weather-dashboard.html（单文件自包含，无外部依赖，可直接双击打开）

运行：
  python scripts\\build_dashboard.py
"""
from __future__ import annotations

import json
import math
import os
from datetime import datetime
from pathlib import Path

import polars as pl
from shapely.geometry import mapping, shape

REPO = Path(__file__).resolve().parents[1]
DATA_ROOT = Path(os.environ.get("WDP_DATA_ROOT", r"D:\weather_data"))
TEMPLATE = Path(__file__).resolve().parent / "dashboard_template.html"
OUT = REPO / "frontend" / "weather-dashboard.html"

FEATURED = ["58457099999", "54511099999", "50953099999", "51463099999", "59287099999", "56294099999"]
YEARS = list(range(2015, 2025))

# 地图投影参数（等距圆柱 + 35°N 余弦校正），与前端无关，直接产出 SVG path
MAP_LON0, MAP_LON1 = 72.0, 136.0
MAP_LAT0, MAP_LAT1 = 17.5, 54.5
MAP_W = 1000.0
MAP_COS = math.cos(math.radians(35.0))
MAP_SCALE = MAP_W / ((MAP_LON1 - MAP_LON0) * MAP_COS)
MAP_H = round((MAP_LAT1 - MAP_LAT0) * MAP_SCALE)


def rnd(v, nd=2):
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if math.isnan(f) or math.isinf(f):
        return None
    return round(f, nd)


def project(lon: float, lat: float) -> tuple[float, float]:
    return ((lon - MAP_LON0) * MAP_COS * MAP_SCALE, (MAP_LAT1 - lat) * MAP_SCALE)


def _ring_to_path(ring) -> str:
    pts = []
    for lon, lat in ring:
        x, y = project(float(lon), float(lat))
        pts.append(f"{x:.1f},{y:.1f}")
    if not pts:
        return ""
    return "M" + "L".join(pts) + "Z"


def _polygon_to_path(poly) -> str:
    return "".join(_ring_to_path(r) for r in poly)


def build_geo() -> dict:
    raw = json.loads((DATA_ROOT / "raw" / "geo" / "china_provinces.json").read_text(encoding="utf-8"))
    paths = []
    for feat in raw["features"]:
        name = (feat.get("properties") or {}).get("name") or ""
        if not name:  # 南海诸岛示意要素（纬度至 3.4°N），放入主图会压缩大陆比例，单独略去
            continue
        geom = shape(feat["geometry"]).simplify(0.08, preserve_topology=True)
        if geom.is_empty:
            continue
        gj = mapping(geom)
        if gj["type"] == "Polygon":
            d = _polygon_to_path(gj["coordinates"])
        elif gj["type"] == "MultiPolygon":
            d = "".join(_polygon_to_path(poly) for poly in gj["coordinates"])
        else:
            continue
        if d:
            paths.append([name, d])
    return {"w": round(MAP_W), "h": MAP_H, "paths": paths}


def build_stations() -> tuple[list[dict], dict]:
    df = pl.read_parquet(DATA_ROOT / "ads" / "ads_map_station_point.parquet")
    cols = df.columns
    stations = []
    for r in df.iter_rows(named=True):
        sid = str(int(r["station_id"]))
        lon, lat = float(r["lon"]), float(r["lat"])
        x, y = project(lon, lat)
        latest = r.get("latest_obs_time")
        stations.append(
            {
                "id": sid,
                "name": str(r["station_name"]).strip(),
                "prov": str(r["province"]),
                "lat": round(lat, 3),
                "lon": round(lon, 3),
                "elev": rnd(r.get("elev_m"), 0),
                "t": rnd(r.get("temp_avg_c"), 2),
                "p": rnd(r.get("precip_total_mm"), 1),
                "w": rnd(r.get("wind_avg_ms"), 2),
                "h": rnd(r.get("rh_avg_pct"), 1),
                "latest": latest.strftime("%Y-%m-%d %H:%M") if latest else None,
                "comp": rnd(r.get("complete_pct"), 2),
                "x": round(x, 1),
                "y": round(y, 1),
            }
        )
    stations.sort(key=lambda s: (s["prov"], s["name"]))
    info = {s["id"]: s for s in stations}
    return stations, info


def build_heat() -> dict:
    df = pl.read_parquet(DATA_ROOT / "ads" / "ads_heatmap_station_month.parquet")
    out: dict = {}
    for r in df.iter_rows(named=True):
        sid = str(r["station_id"])
        m = int(r["month"]) - 1
        rec = out.setdefault(sid, {"t": [None] * 12, "p": [None] * 12, "h": [None] * 12})
        rec["t"][m] = rnd(r.get("temp_clim_c"), 1)
        rec["p"][m] = rnd(r.get("precip_clim_mm"), 1)
        rec["h"][m] = rnd(r.get("rh_clim_pct"), 1)
    return out


def build_stats() -> dict:
    df = pl.read_parquet(DATA_ROOT / "ads" / "ads_stats_summary.parquet")
    keys = ["mean", "max", "min", "std", "cv", "p05", "p50", "p95", "trend", "n"]
    out: dict = {}
    for r in df.iter_rows(named=True):
        sid = str(r["station_id"])
        arr = [
            rnd(r.get("mean_v"), 2),
            rnd(r.get("max_v"), 2),
            rnd(r.get("min_v"), 2),
            rnd(r.get("std_v"), 2),
            rnd(r.get("cv"), 2),
            rnd(r.get("p05"), 2),
            rnd(r.get("p50"), 2),
            rnd(r.get("p95"), 2),
            rnd(r.get("trend_per_decade"), 3),
            int(r["n"]) if r.get("n") is not None else None,
        ]
        out.setdefault(sid, {})[r["element"]] = arr
    return out


def build_corr() -> dict:
    df = pl.read_parquet(DATA_ROOT / "ads" / "ads_correlation.parquet")
    out: dict = {}
    for r in df.iter_rows(named=True):
        sid = str(r["station_id"])
        out.setdefault(sid, []).append(
            [r["element_x"], r["element_y"], rnd(r.get("pearson_r"), 3), rnd(r.get("spearman_r"), 3), int(r["n"]) if r.get("n") is not None else None]
        )
    return out


def build_annual():
    df = pl.read_parquet(DATA_ROOT / "dws" / "dws_annual_station.parquet")
    year_idx = {y: i for i, y in enumerate(YEARS)}
    per: dict = {}
    # 分年汇总用的累计器
    agg = {y: {"t": [], "p": [], "h": [], "w": []} for y in YEARS}
    for r in df.iter_rows(named=True):
        sid = str(r["station_id"])
        y = int(r["year"])
        if y not in year_idx:
            continue
        rec = per.setdefault(sid, {"t": [None] * 10, "p": [None] * 10, "h": [None] * 10, "w": [None] * 10, "n": [0] * 10})
        i = year_idx[y]
        rec["t"][i] = rnd(r.get("temp_avg_c"), 2)
        rec["p"][i] = rnd(r.get("precip_total_mm"), 1)
        rec["h"][i] = rnd(r.get("rh_avg_pct"), 1)
        rec["w"][i] = rnd(r.get("wind_speed_avg_ms"), 2)
        rec["n"][i] = int(r.get("obs_count") or 0)
        for key, col in (("t", "temp_avg_c"), ("p", "precip_total_mm"), ("h", "rh_avg_pct"), ("w", "wind_speed_avg_ms")):
            if r.get(col) is not None:
                agg[y][key].append(float(r[col]))

    def mean(xs):
        return sum(xs) / len(xs) if xs else None

    # 全国年度序列与报告图 7 一致：取 ads_trend_series(annual) 的站点算术平均
    ts_df = pl.read_parquet(
        DATA_ROOT / "ads" / "ads_trend_series.parquet",
        columns=["element", "granularity", "ts", "value_v"],
    ).filter(pl.col("granularity") == "annual")

    def year_series(element: str):
        sub = (
            ts_df.filter(pl.col("element") == element)
            .with_columns(pl.col("ts").dt.year().alias("year"))
            .group_by("year")
            .agg(pl.col("value_v").mean().alias("v"), pl.col("value_v").count().alias("n"))
            .sort("year")
        )
        vals = {int(y): v for y, v in zip(sub["year"].to_list(), sub["v"].to_list())}
        cnts = {int(y): n for y, n in zip(sub["year"].to_list(), sub["n"].to_list())}
        # 保留 3 位小数，避免四舍五入后改变 OLS 斜率（报告图 7 为 +0.72 ℃/10a）
        return [rnd(vals.get(y), 3) for y in YEARS], [int(cnts.get(y, 0)) for y in YEARS]

    nat = {"years": YEARS}
    nat["temp"], nat["counts"] = year_series("temp_c")
    nat["precip"], nat["precip_n"] = year_series("precip_mm")
    nat["rh"], _ = year_series("rh_pct")
    nat["wind"], _ = year_series("wind_speed_ms")
    nat["precip"] = [rnd(v, 1) if v is not None else None for v in nat["precip"]]
    ts = [v for v in nat["temp"]]
    n = len(ts)
    xs = list(range(n))
    sx, sy = sum(xs), sum(ts)
    sxx = sum(x * x for x in xs)
    sxy = sum(x * y for x, y in zip(xs, ts))
    slope = (n * sxy - sx * sy) / (n * sxx - sx * sx)
    intercept = (sy - slope * sx) / n
    nat["trend_per_decade"] = round(slope * 10, 2)
    nat["trend_line"] = [round(intercept + slope * x, 2) for x in xs]
    base = sum(ts) / n
    nat["mean_temp"] = round(base, 2)
    nat["anom"] = [round(v - base, 2) for v in ts]
    hi = max(range(n), key=lambda i: ts[i])
    lo = min(range(n), key=lambda i: ts[i])
    nat["warmest"] = {"year": YEARS[hi], "val": ts[hi]}
    nat["coolest"] = {"year": YEARS[lo], "val": ts[lo]}
    nat["mean_precip"] = round(sum(nat["precip"]) / n, 1)
    return per, nat


def build_prov_heat(heat: dict, info: dict) -> list[dict]:
    groups: dict = {}
    for sid, rec in heat.items():
        st = info.get(sid)
        if not st:
            continue
        g = groups.setdefault(st["prov"], {"name": st["prov"], "n": 0, "t": [[] for _ in range(12)], "p": [[] for _ in range(12)]})
        g["n"] += 1
        for m in range(12):
            if rec["t"][m] is not None:
                g["t"][m].append(rec["t"][m])
            if rec["p"][m] is not None:
                g["p"][m].append(rec["p"][m])
    out = []
    for g in groups.values():
        temp = [rnd(sum(v) / len(v), 1) if v else None for v in g["t"]]
        precip = [rnd(sum(v) / len(v), 1) if v else None for v in g["p"]]
        tvals = [v for v in temp if v is not None]
        pvals = [v for v in precip if v is not None]
        out.append(
            {
                "name": g["name"],
                "n": g["n"],
                "temp": temp,
                "precip": precip,
                "ta": rnd(sum(tvals) / len(tvals), 1) if tvals else None,
                "pa": rnd(sum(pvals), 1) if pvals else None,
            }
        )
    out.sort(key=lambda x: (x["ta"] if x["ta"] is not None else -999), reverse=True)
    return out


EXT_META = {
    ("temp_c", "max"): ("最高气温", "℃", 1),
    ("temp_c", "min"): ("最低气温", "℃", 1),
    ("precip_mm", "max"): ("最大日降水", "mm", 1),
    ("wind_speed_ms", "max"): ("最大风速", "m/s", 1),
    ("slp_hpa", "max"): ("最高气压", "hPa", 1),
    ("slp_hpa", "min"): ("最低气压", "hPa", 1),
    ("rh_pct", "max"): ("最高相对湿度", "%", 0),
    ("rh_pct", "min"): ("最低相对湿度", "%", 0),
    ("dew_c", "max"): ("最高露点", "℃", 1),
    ("dew_c", "min"): ("最低露点", "℃", 1),
    ("vis_km", "min"): ("最低能见度", "km", 1),
    ("vis_km", "max"): ("最高能见度", "km", 1),
    ("wind_speed_ms", "min"): ("最小风速", "m/s", 1),
}
EXT_ORDER = [
    ("temp_c", "max"), ("temp_c", "min"), ("precip_mm", "max"), ("wind_speed_ms", "max"),
    ("slp_hpa", "max"), ("slp_hpa", "min"), ("rh_pct", "max"), ("rh_pct", "min"),
    ("dew_c", "max"), ("dew_c", "min"), ("vis_km", "min"), ("vis_km", "max"), ("wind_speed_ms", "min"),
]


def build_extremes(info: dict) -> list[dict]:
    df = pl.read_parquet(DATA_ROOT / "ads" / "ads_extremes.parquet")
    out = []
    for el, typ in EXT_ORDER:
        label, unit, dec = EXT_META[(el, typ)]
        sub = df.filter((pl.col("element") == el) & (pl.col("extreme_type") == typ))
        if sub.is_empty():
            continue
        sub = sub.sort("value_v", descending=(typ == "max")).head(10)
        items = []
        for i, r in enumerate(sub.iter_rows(named=True), 1):
            sid = str(r["station_id"])
            st = info.get(sid, {})
            ts = r.get("obs_time_bj")
            items.append(
                {
                    "rank": i,
                    "id": sid,
                    "name": st.get("name", sid),
                    "prov": st.get("prov", "—"),
                    "val": rnd(r.get("value_v"), 2),
                    "time": ts.strftime("%Y-%m-%d") if ts else "—",
                }
            )
        out.append({"key": f"{el}:{typ}", "label": label, "element": el, "type": typ, "unit": unit, "dec": dec, "items": items})
    return out


def build_sampled() -> dict:
    df = pl.read_parquet(
        DATA_ROOT / "ads" / "ads_trend_sampled.parquet",
        columns=["station_id", "element", "granularity", "seq", "ts", "value_v", "n_raw"],
    )
    df = df.filter(
        pl.col("station_id").cast(pl.Utf8).is_in(FEATURED)
        & (pl.col("element") == "temp_c")
        & (pl.col("granularity") == "daily")
    ).sort(["station_id", "seq"])
    out = {}
    for sid, g in df.group_by("station_id", maintain_order=True):
        out[str(sid[0])] = {
            "ts": [t.strftime("%Y-%m-%d") for t in g["ts"].to_list()],
            "v": [rnd(v, 2) for v in g["value_v"].to_list()],
            "nraw": int(g["n_raw"][0]) if len(g) else None,
        }
    return out


def load_json(name: str):
    return json.loads((DATA_ROOT / "reports" / name).read_text(encoding="utf-8"))


def build_payload() -> dict:
    stations, info = build_stations()
    heat = build_heat()
    stats = build_stats()
    corr = build_corr()
    annual, national = build_annual()
    # 站点年降水：ads_map_station_point.precip_total_mm 为 2015–2024 十年累计值，
    # 看板展示“年均降水量”，改为按 dws_annual_station 的逐年降水取非空年份均值。
    precip_by_station = {
        sid: round(sum(v for v in rec["p"] if v is not None) / len([v for v in rec["p"] if v is not None]), 1)
        for sid, rec in annual.items()
        if any(v is not None for v in rec["p"])
    }
    for s in stations:
        s["p"] = precip_by_station.get(s["id"], s["p"])
    prov_heat = build_prov_heat(heat, info)
    extremes = build_extremes(info)
    sampled = build_sampled()

    clean_raw = load_json("clean_metrics.json")
    c = clean_raw["totals"]
    rows_final = int(c["rows_final"])
    after_map = {
        "temp_c": rnd((rows_final - c["post_null"]["temp_c"]) / rows_final * 100, 2),
        "dew_c": rnd((rows_final - c["post_null"]["dew_c"]) / rows_final * 100, 2),
        "rh_pct": rnd((rows_final - c["post_null"]["rh_pct"]) / rows_final * 100, 2),
        "wind_speed_ms": rnd((rows_final - c["post_null"]["wind_speed_ms"]) / rows_final * 100, 2),
        "vis_km": rnd((rows_final - c["post_null"]["vis_km"]) / rows_final * 100, 2),
        "slp_hpa": rnd((rows_final - c["post_null"]["slp_hpa"]) / rows_final * 100, 2),
    }
    clean = {
        "generated_at": clean_raw.get("generated_at"),
        "rows_parsed": int(c["rows_parsed"]),
        "rows_dedup": int(c["rows_dedup"]),
        "duplicates_removed": int(c["duplicates_removed"]),
        "rows_final": rows_final,
        "rows_imputed": int(c["rows_imputed"]),
        "imputed_pct": rnd(c["rows_imputed"] / rows_final * 100, 2),
        "src_qc_failed": int(c["src_qc_failed"]),
        "outlier_rules": c["outlier_rules"],
        "suspect_rules": c["suspect_rules"],
        "imputed_by_field": c["imputed_by_field"],
        "pre_null": c["pre_null"],
        "post_null": c["post_null"],
        "qc_flag_counts": c["qc_flag_counts"],
        "valid_after": after_map,
    }
    profile = load_json("profile_raw.json")
    ghcn = load_json("ghcn_metrics.json")
    lttb = load_json("lttb_metrics.json")
    validation = load_json("stats_validation.json")
    mysql = load_json("mysql_load_report.json")
    redis = load_json("redis_load.json")

    samples = {}
    sdir = REPO / "data" / "samples"
    for f in sorted(sdir.glob("*.json")):
        try:
            samples[f.name] = json.loads(f.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] sample {f.name} 读取失败: {exc}")

    payload = {
        "meta": {
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
            "years": YEARS,
            "station_count": len(stations),
            "province_count": len({s["prov"] for s in stations}),
            "repo": "https://github.com/4u3oO/weather-data-pipeline",
        },
        "geo": build_geo(),
        "stations": stations,
        "featured": [
            {"id": "58457099999", "alias": "杭州萧山"},
            {"id": "54511099999", "alias": "北京首都"},
            {"id": "50953099999", "alias": "哈尔滨"},
            {"id": "51463099999", "alias": "乌鲁木齐"},
            {"id": "59287099999", "alias": "广州白云"},
            {"id": "56294099999", "alias": "成都双流"},
        ],
        "heat": heat,
        "stats": stats,
        "corr": corr,
        "annual": annual,
        "national": national,
        "provHeat": prov_heat,
        "extremes": extremes,
        "sampled": sampled,
        "clean": clean,
        "profile": profile.get("summary", {}),
        "ghcn": ghcn,
        "lttb": lttb,
        "ads": {k: lttb[k] for k in ("series", "threshold", "avg_points", "rmse_mean_c", "relative_rmse_vs_range_mean", "relative_rmse_vs_range_p95", "even_sampling_rmse_mean_c", "even_sampling_rel_vs_range_mean", "threshold_curve") if k in lttb},
        "validation": validation,
        "mysql": {"db_counts": mysql.get("db_counts", {}), "dwd_years": mysql.get("dwd_years", {})},
        "redis": redis,
        "samples": samples,
    }
    return payload


def main() -> None:
    payload = build_payload()
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    template = TEMPLATE.read_text(encoding="utf-8")
    if "__DASH_DATA__" not in template:
        raise SystemExit("模板缺少 __DASH_DATA__ 占位符")
    html = template.replace("__DASH_DATA__", raw)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(html, encoding="utf-8")
    print(f"[ok] 已生成 {OUT} ({OUT.stat().st_size / 1024:.1f} KB)")
    print(f"     stations={len(payload['stations'])}, geo={len(payload['geo']['paths'])}, extremes={len(payload['extremes'])}, sampled={list(payload['sampled'].keys())}")
    print(f"     national trend={payload['national']['trend_per_decade']} ℃/10a, warmest={payload['national']['warmest']}, coolest={payload['national']['coolest']}")
    print(f"     clean valid_after={payload['clean']['valid_after']}")


if __name__ == "__main__":
    main()
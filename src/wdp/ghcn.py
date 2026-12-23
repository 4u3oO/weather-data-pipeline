"""GHCN-Daily 辅助源解析：定宽 .dly -> 标准日值 Parquet（降水主口径）。"""
from __future__ import annotations

import json
from datetime import date, datetime

import polars as pl
from loguru import logger

from .config import Ctx, load_config

ELEMENT_MAP = {
    "PRCP": ("prcp_mm", 10.0),   # tenths of mm -> mm
    "TMAX": ("tmax_c", 10.0),    # tenths of degC -> degC
    "TMIN": ("tmin_c", 10.0),
    "TAVG": ("tavg_c", 10.0),
    "AWND": ("awnd_ms", 10.0),   # tenths of m/s -> m/s
}
MISSING = -9999


def parse_dly(path: str, station_id: str, ghcn_id: str, years: set[int]) -> list[dict]:
    rows: list[dict] = []
    with open(path, "r", encoding="ascii", errors="ignore") as f:
        for line in f:
            if len(line) < 21:
                continue
            try:
                year = int(line[11:15])
            except ValueError:
                continue
            if year not in years:
                continue
            month = int(line[15:17])
            element = line[17:21].strip()
            if element not in ELEMENT_MAP:
                continue
            col, scale = ELEMENT_MAP[element]
            for day in range(1, 32):
                seg = line[21 + (day - 1) * 8: 21 + day * 8]
                if len(seg) < 8:
                    continue
                v = seg[0:5].strip()
                if not v or v == str(MISSING):
                    continue
                try:
                    val = int(v)
                    d = date(year, month, day)
                except ValueError:
                    continue
                qflag = seg[6:7].strip()
                if qflag:  # GHCN 质控未通过
                    continue
                rows.append({"station_id": station_id, "ghcn_id": ghcn_id, "date": d, "element": element,
                             "value": val / scale})
    return rows


def run_ghcn(ctx: Ctx) -> dict:
    proj = ctx.cfg["project"]
    years = set(range(int(proj["start_year"]), int(proj["end_year"]) + 1))
    sel = pl.read_csv(ctx.raw("meta", "selected_stations.csv"), infer_schema_length=0)
    pairs = [(r["station_id"], r["ghcn_id"]) for r in sel.iter_rows(named=True) if r.get("ghcn_id")]
    raw_rows = []
    files_used = 0
    for sid, gid in pairs:
        p = ctx.raw("ghcn", f"{gid}.dly")
        if not p.exists():
            continue
        files_used += 1
        raw_rows.extend(parse_dly(str(p), sid, gid, years))
    if not raw_rows:
        raise RuntimeError("没有可用的 GHCN .dly 文件，请先运行 acquire ghcn")
    df = pl.DataFrame(raw_rows)
    present_elems = set(df["element"].unique().to_list())
    wide = (
        df.pivot(values="value", index=["station_id", "ghcn_id", "date"], on="element", aggregate_function="first")
        .rename({k: v[0] for k, v in ELEMENT_MAP.items() if k in present_elems})
    )
    for name in ["prcp_mm", "tmax_c", "tmin_c", "tavg_c", "awnd_ms"]:
        if name not in wide.columns:
            wide = wide.with_columns(pl.lit(None).cast(pl.Float32).alias(name))
    wide = wide.with_columns([pl.col(c).cast(pl.Float32) for c in ["prcp_mm", "tmax_c", "tmin_c", "tavg_c", "awnd_ms"]])
    wide = wide.with_columns(pl.col("date").cast(pl.Date)).sort(["station_id", "date"])
    out = ctx.path("staging", "ghcn_daily.parquet")
    wide.write_parquet(out, compression="zstd")
    metrics = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "files_used": files_used, "matched_stations": len(pairs), "rows": wide.height,
        "stations_with_data": int(wide["station_id"].n_unique()),
        "date_min": str(wide["date"].min()), "date_max": str(wide["date"].max()),
        "nonnull": {c: int(wide[c].is_not_null().sum()) for c in ["prcp_mm", "tmax_c", "tmin_c", "tavg_c", "awnd_ms"]},
    }
    ctx.path("reports", "ghcn_metrics.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info(f"[ghcn] 写入 {out}: rows={wide.height} stations={metrics['stations_with_data']} nonnull={metrics['nonnull']}")
    return metrics


def main() -> None:
    run_ghcn(load_config())


if __name__ == "__main__":
    main()
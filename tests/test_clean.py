"""单元测试：解析、质控规则、插补边界、LTTB 抽样。"""
from __future__ import annotations

from datetime import datetime

import numpy as np
import polars as pl

from wdp.clean import _clean_year_df, parse_raw_file
from wdp.config import load_config
from wdp.stats import lttb

CFG = load_config().cfg["cleaning"]


def test_parse_isd_fields(tmp_path):
    header = '"STATION","DATE","REPORT_TYPE","WND","VIS","TMP","DEW","SLP","AA1"\n'
    rows = [
        '"54511099999","2024-01-01T00:00:00","FM-12","170,1,N,0015,1","030000,1,9,9","-0072,1","-0087,1","10299,1","06,0012,3,1"',
        '"54511099999","2024-01-01T03:00:00","FM-12","999,9,N,9999,9","999999,9,9,9","+9999,9","+9999,9","99999,9","06,0000,9,1"',
    ]
    p = tmp_path / "x.csv"
    p.write_text(header + "\n".join(rows) + "\n", encoding="utf-8")
    df = parse_raw_file(p).sort("obs_time_utc")
    r0 = df.row(0, named=True)
    assert abs(r0["temp_c"] - (-7.2)) < 1e-4
    assert abs(r0["dew_c"] - (-8.7)) < 1e-4
    assert abs(r0["slp_hpa"] - 1029.9) < 1e-3
    assert r0["wind_dir_deg"] == 170 and abs(r0["wind_speed_ms"] - 1.5) < 1e-4
    assert abs(r0["vis_km"] - 30.0) < 1e-4
    assert abs(r0["precip_period_mm"] - 12.0) < 1e-4 and r0["precip_period_h"] == 6
    assert r0["obs_time_bj"].hour == 8  # UTC+8
    r1 = df.row(1, named=True)
    for c in ["temp_c", "dew_c", "slp_hpa", "wind_speed_ms", "wind_dir_deg", "vis_km"]:
        assert r1[c] is None, c


def _frame(rows: list[dict]) -> pl.DataFrame:
    df = pl.DataFrame(rows)
    return df.with_columns([
        pl.col("obs_time_utc").cast(pl.Datetime("us")),
        pl.col("temp_c").cast(pl.Float32), pl.col("dew_c").cast(pl.Float32), pl.col("slp_hpa").cast(pl.Float32),
        pl.col("wind_dir_deg").cast(pl.Int16), pl.col("wind_speed_ms").cast(pl.Float32),
        pl.col("precip_period_mm").cast(pl.Float32), pl.col("precip_period_h").cast(pl.Int8),
        pl.col("vis_km").cast(pl.Float32), pl.col("_src_qc_bad").cast(pl.Boolean),
        pl.col("obs_time_bj").cast(pl.Datetime("us")), pl.col("year").cast(pl.Int16),
    ])


def _row(hour, temp, dew=None, slp=1013.0, wdir=180, wspd=2.0, vis=10.0, precip=None, ph=6, rt="FM-12"):
    t = datetime(2024, 1, 1, hour)
    return dict(station_id="54511099999", obs_time_utc=t, obs_time_bj=t, year=2024, report_type=rt,
                temp_c=temp, dew_c=dew if dew is not None else (temp - 5.0 if temp is not None else None), slp_hpa=slp,
                wind_dir_deg=wdir, wind_speed_ms=wspd, precip_period_mm=precip, precip_period_h=ph,
                vis_km=vis, _src_qc_bad=False)


def test_bounds_and_dew_rule():
    df = _frame([_row(0, 99.0), _row(1, 20.0, dew=25.0)])
    c, m = _clean_year_df(df, CFG)
    c = c.sort("obs_time_utc")
    assert c["temp_c"][0] is None and c["qc_flag"][0] == 2
    assert "R01:temp_c" in c["qc_rule_hits"][0]
    assert c["dew_c"][1] is None and "R02:dew_c>temp_c" in c["qc_rule_hits"][1]
    assert m["outlier_rules"]["R01:temp_c"] == 1


def test_dedup_keeps_most_complete():
    a = _row(0, 10.0, slp=None); a["report_type"] = "FM-15"
    b = _row(0, 10.0, slp=1010.0); b["report_type"] = "FM-12"
    c, m = _clean_year_df(_frame([a, b]), CFG)
    assert c.height == 1 and m["duplicates_removed"] == 1
    assert c["slp_hpa"][0] is not None  # 保留要素更完整的 FM-12


def test_impute_only_short_internal_gap():
    rows = [_row(0, 10.0), _row(1, None), _row(2, None), _row(3, 13.0),
            _row(6, None), _row(7, None), _row(8, None), _row(9, None), _row(10, 20.0)]
    for i, r in enumerate(rows):
        if r["temp_c"] is None:
            r["dew_c"] = None; r["slp_hpa"] = None; r["wind_speed_ms"] = None; r["vis_km"] = None
    c, m = _clean_year_df(_frame(rows), CFG)
    c = c.sort("obs_time_utc")
    temps = [x for x in c["temp_c"].to_list()]
    assert abs(temps[1] - 11.0) < 1e-4 and abs(temps[2] - 12.0) < 1e-4  # 3h span -> linear
    assert temps[4] is None and temps[5] is None and temps[6] is None  # 4h gap -> not imputed
    assert c["is_imputed"][1] == 1 and "temp_c" in c["imputed_fields"][1]


def test_precip_never_imputed():
    rows = [_row(0, 10.0, precip=0.0), _row(1, 10.0, precip=None), _row(2, 10.0, precip=5.0)]
    c, m = _clean_year_df(_frame(rows), CFG)
    c = c.sort("obs_time_utc")
    assert c["precip_period_mm"][1] is None
    assert m["imputed_by_field"]["precip_period_mm"] == 0


def test_lttb_basic_and_peak():
    n = 1000
    x = np.arange(n, dtype=float)
    y = np.sin(x / 50.0)
    y[432] = 50.0  # 注入尖峰
    idx = lttb(x, y, 100)
    assert len(idx) == 100 and idx[0] == 0 and idx[-1] == n - 1
    assert 432 in idx.tolist()
    full = lttb(x, y[:20], 50)
    assert len(full) == 20

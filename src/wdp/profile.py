"""P2 数据探查（Profiling）：扫描 ISD 原始 CSV，输出各要素的原始缺失率、哨兵值率、源 QC 失败率。"""
from __future__ import annotations

import glob
import json
from datetime import datetime
from pathlib import Path

import polars as pl
from loguru import logger

from .config import Ctx, load_config


def _cnt(df: pl.DataFrame, cond: pl.Expr) -> int:
    return int(df.select(cond.fill_null(False).sum()).item())


def profile_year(ctx: Ctx, year: int) -> dict:
    files = sorted(glob.glob(str(ctx.raw("isd", str(year), "*.csv"))))
    acc = {"year": year, "files": len(files), "rows": 0,
           "present": {k: 0 for k in ["TMP", "DEW", "SLP", "WND", "VIS", "AA1"]},
           "sentinel": {k: 0 for k in ["TMP", "DEW", "SLP", "WND", "VIS", "AA1"]},
           "qc_bad": {k: 0 for k in ["TMP", "DEW", "SLP", "WND", "VIS"]},
           "valid": {k: 0 for k in ["TMP", "DEW", "SLP", "WND", "VIS", "AA1"]}}
    report_types: dict[str, int] = {}
    for f in files:
        try:
            df = pl.read_csv(f, infer_schema_length=0, null_values=[""], ignore_errors=True)
        except Exception as e:  # noqa: BLE001
            logger.warning(f"profile 读取失败 {f}: {e}")
            continue
        for c in ["TMP", "DEW", "SLP", "WND", "VIS", "AA1"]:
            if c not in df.columns:
                df = df.with_columns(pl.lit(None, dtype=pl.Utf8).alias(c))
        acc["rows"] += df.height
        if "REPORT_TYPE" in df.columns:
            for k, v in df["REPORT_TYPE"].value_counts().iter_rows():
                report_types[str(k)] = report_types.get(str(k), 0) + int(v)

        def parts(col):
            return pl.col(col).str.split(",")

        # 标量三要素
        for c in ["TMP", "DEW", "SLP"]:
            p = parts(c)
            raw = p.list.get(0).str.strip_chars("+").cast(pl.Int64, strict=False)
            qc = p.list.get(1).str.strip_chars().cast(pl.Int8, strict=False)
            sent = raw.is_in([9999, -9999, 99999, -99999])
            present = raw.is_not_null()
            bad = present & (qc.is_between(2, 8) | (qc == 9) | qc.is_null())
            acc["present"][c] += _cnt(df, present)
            acc["sentinel"][c] += _cnt(df, sent)
            acc["qc_bad"][c] += _cnt(df, bad & ~sent)
            acc["valid"][c] += _cnt(df, present & ~sent & ~bad)

        # 风
        w = parts("WND")
        wdir = w.list.get(0).str.strip_chars("+").cast(pl.Int64, strict=False)
        wspd = w.list.get(3).str.strip_chars("+").cast(pl.Int64, strict=False)
        wqc = w.list.get(1).str.strip_chars().cast(pl.Int8, strict=False)
        wp = wspd.is_not_null()
        wsent = (wdir == 999) | (wspd == 9999)
        wbad = wp & (wqc.is_between(2, 8) | (wqc == 9) | wqc.is_null())
        acc["present"]["WND"] += _cnt(df, wp)
        acc["sentinel"]["WND"] += _cnt(df, wsent)
        acc["qc_bad"]["WND"] += _cnt(df, wbad & ~wsent)
        acc["valid"]["WND"] += _cnt(df, wp & ~wsent & ~wbad)

        # 能见度
        v = parts("VIS")
        vraw = v.list.get(0).str.strip_chars("+").cast(pl.Int64, strict=False)
        vqc = v.list.get(1).str.strip_chars().cast(pl.Int8, strict=False)
        vp = vraw.is_not_null()
        vsent = vraw == 999999
        vbad = vp & (vqc.is_between(2, 8) | (vqc == 9) | vqc.is_null())
        acc["present"]["VIS"] += _cnt(df, vp)
        acc["sentinel"]["VIS"] += _cnt(df, vsent)
        acc["qc_bad"]["VIS"] += _cnt(df, vbad & ~vsent)
        acc["valid"]["VIS"] += _cnt(df, vp & ~vsent & ~vbad)

        # 降水（周期累计）
        a = parts("AA1")
        d = a.list.get(1).str.strip_chars("+").cast(pl.Int64, strict=False)
        ap = d.is_not_null()
        asent = d.is_in([9999, 99999])
        acc["present"]["AA1"] += _cnt(df, ap)
        acc["sentinel"]["AA1"] += _cnt(df, asent)
        acc["valid"]["AA1"] += _cnt(df, ap & ~asent)

    acc["report_types"] = report_types
    return acc


def run_profile(ctx: Ctx, years: list[int] | None = None, sample_stations: int | None = None) -> dict:
    proj = ctx.cfg["project"]
    years = years or list(range(int(proj["start_year"]), int(proj["end_year"]) + 1))
    per_year = [profile_year(ctx, y) for y in years]
    out = {"generated_at": datetime.now().isoformat(timespec="seconds"), "years": per_year}
    tot_rows = sum(y["rows"] for y in per_year)
    summary = {"rows": tot_rows, "files": sum(y["files"] for y in per_year), "elements": {}}
    for c in ["TMP", "DEW", "SLP", "WND", "VIS", "AA1"]:
        pres = sum(y["present"][c] for y in per_year)
        sent = sum(y["sentinel"][c] for y in per_year)
        bad = sum(y["qc_bad"].get(c, 0) for y in per_year)
        val = sum(y["valid"][c] for y in per_year)
        summary["elements"][c] = {"present": pres, "sentinel": sent, "qc_bad": bad, "valid": val,
                                  "present_pct": round(pres / tot_rows * 100, 2) if tot_rows else 0,
                                  "valid_pct": round(val / tot_rows * 100, 2) if tot_rows else 0}
    out["summary"] = summary
    p = ctx.path("reports", "profile_raw.json")
    p.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info(f"[profile] 写入 {p}，总行数 {tot_rows:,}")
    return out


def main(argv: list[str] | None = None) -> None:
    import argparse
    ap = argparse.ArgumentParser(description="原始数据探查")
    ap.add_argument("--start", type=int, default=None)
    ap.add_argument("--end", type=int, default=None)
    args = ap.parse_args(argv)
    ctx = load_config()
    years = None
    if args.start or args.end:
        years = list(range(args.start or int(ctx.cfg["project"]["start_year"]), (args.end or int(ctx.cfg["project"]["end_year"])) + 1))
    run_profile(ctx, years)


if __name__ == "__main__":
    main()
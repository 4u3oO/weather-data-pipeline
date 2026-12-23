"""P1 数据采集：站点元数据、中国省界 GeoJSON、NOAA ISD 逐时 CSV、GHCN-Daily ``.dly``。

特性：断点续传（.part + Range）、指数退避重试、并发下载、manifest 数据血缘（URL/大小/MD5/时间）。
用法：
    python -m wdp acquire meta|stations|isd|ghcn|geo|all
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import csv
import hashlib
import json
import time
from datetime import datetime
from pathlib import Path

import requests
from loguru import logger

from .config import Ctx, load_config

MANIFEST_COLS = ["dataset", "item", "url", "local_path", "status", "bytes", "md5", "fetched_at", "note"]


# ---------------------------------------------------------------- manifest
class Manifest:
    def __init__(self, path: Path):
        self.path = path
        self.rows: dict[str, dict] = {}
        if path.exists():
            with open(path, "r", encoding="utf-8-sig", newline="") as f:
                for r in csv.DictReader(f):
                    key = r.get("local_path") or r.get("url", "")
                    if key:
                        self.rows[key] = r

    def put(self, row: dict) -> None:
        key = row.get("local_path") or row.get("url", "")
        self.rows[key] = row

    def save(self) -> None:
        with open(self.path, "w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=MANIFEST_COLS)
            w.writeheader()
            for r in sorted(self.rows.values(), key=lambda x: (x["dataset"], x["item"])):
                w.writerow({k: r.get(k, "") for k in MANIFEST_COLS})


def _md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def download(session: requests.Session, url: str, dest: Path, timeout: int = 60, retries: int = 4,
             chunk: int = 1 << 20, expected_min_bytes: int = 1) -> tuple[str, int, str]:
    """下载到 dest（.part 断点续传），返回 (status, bytes, md5)。"""
    if dest.exists() and dest.stat().st_size >= expected_min_bytes:
        return "cached", dest.stat().st_size, ""
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_suffix(dest.suffix + ".part")
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            headers = {}
            mode = "wb"
            if part.exists() and part.stat().st_size > 0:
                headers["Range"] = f"bytes={part.stat().st_size}-"
                mode = "ab"
            with session.get(url, stream=True, timeout=timeout, headers=headers) as r:
                if r.status_code == 404:
                    return "not_found", 0, ""
                if r.status_code == 416:  # 已完整
                    pass
                elif r.status_code not in (200, 206):
                    raise requests.HTTPError(f"HTTP {r.status_code}")
                elif r.status_code == 200 and mode == "ab":
                    mode = "wb"  # 服务端不支持续传，重写
                if r.status_code != 416:
                    with open(part, mode) as f:
                        for block in r.iter_content(chunk_size=chunk):
                            if block:
                                f.write(block)
            if part.stat().st_size < expected_min_bytes:
                raise IOError(f"文件过小: {part.stat().st_size}")
            if dest.exists():
                dest.unlink()
            part.replace(dest)
            return "ok", dest.stat().st_size, _md5(dest)
        except Exception as e:  # noqa: BLE001
            last_err = e
            time.sleep(min(2 ** attempt, 20))
    logger.warning(f"下载失败 {url}: {last_err}")
    return "failed", part.stat().st_size if part.exists() else 0, ""


# ---------------------------------------------------------------- meta
def fetch_meta(ctx: Ctx, sess: requests.Session, man: Manifest) -> None:
    src = ctx.cfg["sources"]
    http = ctx.cfg["http"]
    targets = [
        ("isd_history", src["isd_history"], ctx.raw("meta", "isd-history.csv")),
        ("ghcn_stations", src["ghcn_stations"], ctx.raw("meta", "ghcnd-stations.txt")),
    ]
    for item, url, dest in targets:
        st, n, md5 = download(sess, url, dest, http["timeout"], http["retries"], http["chunk_size"])
        man.put(dict(dataset="meta", item=item, url=url, local_path=str(dest), status=st, bytes=n, md5=md5,
                      fetched_at=datetime.now().isoformat(timespec="seconds"), note=""))
        logger.info(f"[meta] {item}: {st} {n/1e6:.2f}MB")
    man.save()


def fetch_geo(ctx: Ctx, sess: requests.Session, man: Manifest) -> None:
    src = ctx.cfg["sources"]
    http = ctx.cfg["http"]
    dest = ctx.raw("geo", "china_provinces.json")
    st, n, md5 = download(sess, src["geo_provinces"], dest, http["timeout"], http["retries"], http["chunk_size"])
    man.put(dict(dataset="geo", item="china_provinces", url=src["geo_provinces"], local_path=str(dest), status=st,
                  bytes=n, md5=md5, fetched_at=datetime.now().isoformat(timespec="seconds"), note="DataV GeoAtlas"))
    logger.info(f"[geo] china_provinces: {st} {n/1e3:.0f}KB")
    man.save()


# ---------------------------------------------------------------- stations
def probe_candidates(ctx: Ctx, sess_factory) -> Path:
    """从 isd-history 初筛中国境内候选站，并 HEAD 探测 2024 年文件体量（兼容性/活跃度代理指标）。"""
    import polars as pl
    h = pl.read_csv(ctx.raw("meta", "isd-history.csv"), infer_schema_length=0)
    h = h.with_columns(pl.col("USAF").str.zfill(5), pl.col("WBAN").str.zfill(5)).with_columns(
        (pl.col("USAF") + pl.col("WBAN")).alias("station_id"),
        pl.col("LAT").cast(pl.Float64, strict=False), pl.col("LON").cast(pl.Float64, strict=False),
        pl.col("ELEV(M)").cast(pl.Float64, strict=False),
    )
    act = h.filter(
        pl.col("CTRY").is_in(["CH", "HK", "MO", "TW"]) & (pl.col("END") >= "20241231")
        & (pl.col("BEGIN") <= "20150101") & pl.col("LAT").is_between(18, 54) & pl.col("LON").is_between(73, 136)
    )
    base = ctx.cfg["sources"]["isd_base"]

    def head(sid: str):
        s = sess_factory()
        try:
            r = s.head(f"{base}/2024/{sid}.csv", timeout=20)
            return int(r.headers.get("Content-Length", 0)) if r.status_code == 200 else 0
        except Exception:  # noqa: BLE001
            return 0

    with cf.ThreadPoolExecutor(max_workers=16) as ex:
        sizes = list(ex.map(head, act["station_id"].to_list()))
    out = ctx.raw("meta", "china_candidates.csv")
    act.with_columns(pl.Series("size2024", sizes, dtype=pl.Int64)).write_csv(out)
    logger.info(f"候选站 {act.height} 个，2024 可下载 {sum(1 for s in sizes if s > 0)} 个，写入 {out}")
    return out


def build_stations(ctx: Ctx, sess_factory=None) -> Path:
    """从 isd-history 筛选中国站点，空间连接省界，按 2024 文件体量为代理择优选出目标站点。"""
    import polars as pl
    from shapely.geometry import Point, shape

    candidates_path = ctx.raw("meta", "china_candidates.csv")
    if not candidates_path.exists():
        if sess_factory is None:
            sess_factory = lambda: requests.Session()  # noqa: E731
        probe_candidates(ctx, sess_factory)
    cand = pl.read_csv(candidates_path, infer_schema_length=0).with_columns(
        pl.col("LAT").cast(pl.Float64, strict=False), pl.col("LON").cast(pl.Float64, strict=False),
        pl.col("ELEV(M)").cast(pl.Float64, strict=False), pl.col("size2024").cast(pl.Int64, strict=False),
    )

    gj = json.loads(ctx.raw("geo", "china_provinces.json").read_text(encoding="utf-8"))
    provs = []
    for feat in gj["features"]:
        props = feat["properties"]
        provs.append((props.get("name", ""), str(props.get("adcode", "")), shape(feat["geometry"])))

    def locate(lon: float, lat: float):
        p = Point(lon, lat)
        for name, adcode, geom in provs:
            if geom.contains(p) or geom.touches(p):
                return name, adcode
        # 容差 5° 取最近省份（边界/海岛站点，如东沙岛归最近陆地省份）
        best = min(provs, key=lambda x: x[2].distance(p))
        if best[2].distance(p) <= 5.0:
            return best[0], best[1]
        return "未知", ""

    prov_names, prov_codes = [], []
    for lon, lat in zip(cand["LON"].to_list(), cand["LAT"].to_list()):
        n, c = locate(lon, lat)
        prov_names.append(n)
        prov_codes.append(c)
    cand = cand.with_columns(pl.Series("province", prov_names), pl.Series("adcode", prov_codes))

    # 过滤明显过小/缺失文件站点
    cand = cand.filter(pl.col("size2024") >= 200_000)
    target = int(ctx.cfg["project"]["target_stations"])
    # 每省至少保留体量最大的 1 个，其余按体量全局排序
    chosen_ids: list[str] = []
    for (_,), grp in cand.partition_by(["province"], as_dict=True).items():
        top = grp.sort("size2024", descending=True).head(1)["station_id"][0]
        chosen_ids.append(top)
    rest = cand.filter(~pl.col("station_id").is_in(chosen_ids)).sort("size2024", descending=True)
    for sid in rest["station_id"].to_list():
        if len(chosen_ids) >= target:
            break
        chosen_ids.append(sid)
    selected = cand.filter(pl.col("station_id").is_in(chosen_ids)).sort(["province", "station_id"])

    # 匹配 GHCN-Daily 站点：取同 USAF 后缀且经纬度最近的 GHCN 站点
    gh_path = ctx.raw("meta", "ghcnd-stations.txt")
    gh_rows = []
    if gh_path.exists():
        for line in gh_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not line.strip():
                continue
            gid = line[0:11].strip()
            try:
                glat = float(line[12:20]); glon = float(line[21:30]); gelev = float(line[31:37])
            except ValueError:
                glat = glon = gelev = None
            gname = line[41:68].strip()
            wmo = line[75:79].strip() if len(line) > 75 else ""
            gh_rows.append((gid, glat, glon, gelev, gname, wmo))
    gh = pl.DataFrame(gh_rows, schema=["ghcn_id", "glat", "glon", "gelev", "gname", "gwmo"], orient="row")
    gh = gh.with_columns(pl.col("ghcn_id").str.slice(-5).alias("usaf_suffix"), pl.col("gwmo").str.zfill(5).alias("gwmo5"))

    ids, ghids = [], []
    for row in selected.iter_rows(named=True):
        usaf = row["station_id"][:5]
        cand_g = gh.filter((pl.col("usaf_suffix") == usaf) | (pl.col("gwmo5") == usaf))
        if cand_g.height == 0:
            ids.append(row["station_id"]); ghids.append(""); continue
        cand_g = cand_g.with_columns(
            ((pl.col("glat") - row["LAT"]).abs() + (pl.col("glon") - row["LON"]).abs()).alias("d")
        ).sort("d")
        if cand_g["d"][0] <= 0.5:
            ids.append(row["station_id"]); ghids.append(cand_g["ghcn_id"][0])
        else:
            ids.append(row["station_id"]); ghids.append("")
    selected = selected.with_columns(pl.Series("ghcn_id", ghids))

    out = ctx.raw("meta", "selected_stations.csv")
    selected.write_csv(out)

    dim = selected.select(
        pl.col("station_id"),
        pl.col("USAF").alias("usaf"), pl.col("WBAN").alias("wban"),
        pl.col("STATION NAME").str.strip_chars().alias("station_name"),
        pl.col("province"), pl.col("adcode"), pl.col("CTRY").alias("country"),
        pl.col("LAT").alias("lat"), pl.col("LON").alias("lon"), pl.col("ELEV(M)").alias("elev_m"),
        pl.col("BEGIN").alias("begin_date"), pl.col("END").alias("end_date"),
        pl.col("ghcn_id"),
    )
    dim.write_csv(ctx.raw("meta", "dim_station.csv"))
    logger.info(f"选站 {selected.height} 个，覆盖省级行政区 {selected['province'].n_unique()} 个，匹配 GHCN {sum(1 for g in ghids if g)} 个")
    logger.info(str(selected.group_by("province").len().sort("len", descending=True).head(8)))
    return out


# ---------------------------------------------------------------- bulk
def _get_selected(ctx: Ctx):
    import polars as pl
    p = ctx.raw("meta", "selected_stations.csv")
    if not p.exists():
        build_stations(ctx)
    return pl.read_csv(p, infer_schema_length=0)


def fetch_isd(ctx: Ctx, sess_factory, man: Manifest, workers: int | None = None, limit: int | None = None) -> None:
    src, http, proj = ctx.cfg["sources"], ctx.cfg["http"], ctx.cfg["project"]
    sel = _get_selected(ctx)
    years = list(range(int(proj["start_year"]), int(proj["end_year"]) + 1))
    tasks = [(sid, y) for sid in sel["station_id"].to_list() for y in years]
    if limit:
        tasks = tasks[:limit]
    existing = sum(1 for sid, y in tasks if ctx.raw("isd", str(y), f"{sid}.csv").exists())
    logger.info(f"[isd] 任务 {len(tasks)} 个文件（已存在 {existing}），并发 {workers or http['workers_isd']}")

    def one(task):
        sid, y = task
        url = f"{src['isd_base']}/{y}/{sid}.csv"
        dest = ctx.raw("isd", str(y), f"{sid}.csv")
        s = sess_factory()
        st, n, md5 = download(s, url, dest, http["timeout"], http["retries"], http["chunk_size"])
        return dict(dataset="isd", item=f"{y}/{sid}", url=url, local_path=str(dest), status=st, bytes=n, md5=md5,
                    fetched_at=datetime.now().isoformat(timespec="seconds"), note="")

    n_ok = n_cached = n_fail = 0
    with cf.ThreadPoolExecutor(max_workers=workers or http["workers_isd"]) as ex:
        futs = [ex.submit(one, t) for t in tasks]
        for i, fut in enumerate(cf.as_completed(futs), 1):
            r = fut.result()
            man.put(r)
            if r["status"] == "ok": n_ok += 1
            elif r["status"] == "cached": n_cached += 1
            else: n_fail += 1
            if i % 200 == 0 or i == len(tasks):
                man.save()
                logger.info(f"[isd] 进度 {i}/{len(tasks)} ok={n_ok} cached={n_cached} fail={n_fail}")
    man.save()


def fetch_ghcn(ctx: Ctx, sess_factory, man: Manifest, workers: int | None = None) -> None:
    src, http = ctx.cfg["sources"], ctx.cfg["http"]
    sel = _get_selected(ctx)
    gids = [g for g in sel["ghcn_id"].to_list() if g]
    logger.info(f"[ghcn] 任务 {len(gids)} 个站点 .dly 文件")

    def one(gid):
        url = f"{src['ghcn_base']}/all/{gid}.dly"
        dest = ctx.raw("ghcn", f"{gid}.dly")
        s = sess_factory()
        st, n, md5 = download(s, url, dest, http["timeout"], http["retries"], http["chunk_size"])
        return dict(dataset="ghcn", item=gid, url=url, local_path=str(dest), status=st, bytes=n, md5=md5,
                    fetched_at=datetime.now().isoformat(timespec="seconds"), note="")

    with cf.ThreadPoolExecutor(max_workers=workers or http["workers_ghcn"]) as ex:
        for i, r in enumerate(ex.map(one, gids), 1):
            man.put(r)
            if i % 50 == 0 or i == len(gids):
                man.save()
                logger.info(f"[ghcn] 进度 {i}/{len(gids)}")
    man.save()


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="数据采集")
    ap.add_argument("what", choices=["meta", "geo", "stations", "isd", "ghcn", "all"])
    ap.add_argument("--workers", type=int, default=None)
    ap.add_argument("--limit", type=int, default=None)
    args = ap.parse_args(argv)
    ctx = load_config()
    man = Manifest(ctx.manifest)

    def factory():
        s = requests.Session()
        s.headers["User-Agent"] = "weather-data-pipeline/1.0 (student coursework)"
        return s

    sess = factory()
    if args.what in ("meta", "all"):
        fetch_meta(ctx, sess, man)
    if args.what in ("geo", "all"):
        fetch_geo(ctx, sess, man)
    if args.what in ("stations", "all"):
        build_stations(ctx, factory)
    if args.what in ("isd", "all"):
        fetch_isd(ctx, factory, man, args.workers, args.limit)
    if args.what in ("ghcn", "all"):
        fetch_ghcn(ctx, factory, man, args.workers)


if __name__ == "__main__":
    main()
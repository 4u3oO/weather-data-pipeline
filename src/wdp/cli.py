"""统一命令行入口：python -m wdp <step> [options]

步骤：meta/geo/stations/isd/ghcn -> profile -> clean -> ghcn-parse -> stats -> load -> redis -> report
"""
from __future__ import annotations

import argparse
import sys

from loguru import logger

from .config import load_config


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="wdp", description="气象数据前置处理流水线（Python）")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_acq = sub.add_parser("acquire", help="数据采集（meta/geo/stations/isd/ghcn）")
    p_acq.add_argument("what", choices=["meta", "geo", "stations", "isd", "ghcn", "all"])
    p_acq.add_argument("--workers", type=int, default=None)
    p_acq.add_argument("--limit", type=int, default=None)

    p_prof = sub.add_parser("profile", help="原始数据探查")
    p_prof.add_argument("--start", type=int, default=None)
    p_prof.add_argument("--end", type=int, default=None)

    p_clean = sub.add_parser("clean", help="清洗与标准化 -> DWD")
    p_clean.add_argument("--start", type=int, default=None)
    p_clean.add_argument("--end", type=int, default=None)
    p_clean.add_argument("--limit-stations", type=int, default=None)

    sub.add_parser("ghcn-parse", help="解析 GHCN-Daily .dly -> 日值 Parquet")

    p_stats = sub.add_parser("stats", help="DWS/ADS 统计与预聚合 + 交叉校验")
    p_stats.add_argument("--skip-validation", action="store_true")

    p_load = sub.add_parser("load", help="MySQL 建模与入库")
    p_load.add_argument("--skip-dwd", action="store_true")

    p_redis = sub.add_parser("redis", help="ADS 预聚合写入 Redis（不可用时导出载荷样例）")
    p_redis.add_argument("--limit-stations", type=int, default=None)

    p_rep = sub.add_parser("report", help="生成图表与实践报告")
    p_rep.add_argument("--pdf", action="store_true", help="同时导出 PDF")

    sub.add_parser("run", help="一键运行全流程（采集->探查->清洗->GHCN->统计->入库->缓存->报告）")
    sub.add_parser("doctor", help="检查运行环境与依赖")

    args = ap.parse_args(argv)

    if args.cmd == "acquire":
        from .acquire import main as f
        f([args.what] + (["--workers", str(args.workers)] if args.workers else []) + (["--limit", str(args.limit)] if args.limit else []))
    elif args.cmd == "profile":
        from .profile import main as f
        f((["--start", str(args.start)] if args.start else []) + (["--end", str(args.end)] if args.end else []))
    elif args.cmd == "clean":
        from .clean import main as f
        f((["--start", str(args.start)] if args.start else []) + (["--end", str(args.end)] if args.end else [])
          + (["--limit-stations", str(args.limit_stations)] if args.limit_stations else []))
    elif args.cmd == "ghcn-parse":
        from .ghcn import run_ghcn
        run_ghcn(load_config())
    elif args.cmd == "stats":
        from .stats import run_stats
        run_stats(load_config())
    elif args.cmd == "load":
        from .load import run_load
        run_load(load_config(), with_dwd=not args.skip_dwd)
    elif args.cmd == "redis":
        from .load import run_redis
        run_redis(load_config(), args.limit_stations)
    elif args.cmd == "report":
        from .report import run_report
        run_report(load_config(), pdf=args.pdf)
    elif args.cmd == "doctor":
        doctor()
    elif args.cmd == "run":
        from .acquire import main as acq
        from .profile import run_profile
        from .clean import run_clean
        from .ghcn import run_ghcn
        from .stats import run_stats
        from .load import run_load, run_redis
        ctx = load_config()
        acq(["all"])
        run_profile(ctx)
        run_ghcn(ctx)
        run_clean(ctx)
        run_stats(ctx)
        run_load(ctx)
        run_redis(ctx)
        try:
            from .report import run_report
            run_report(ctx)
        except Exception as e:  # noqa: BLE001
            logger.warning(f"报告生成失败: {e}")


def doctor() -> None:
    import importlib
    deps = ["polars", "duckdb", "pyarrow", "pandas", "numpy", "pymysql", "redis", "requests", "tenacity",
            "yaml", "loguru", "pydantic", "pytest", "matplotlib", "shapely"]
    ok = True
    for d in deps:
        try:
            m = importlib.import_module(d)
            print(f"[OK] {d} {getattr(m, '__version__', '')}")
        except Exception as e:  # noqa: BLE001
            ok = False
            print(f"[MISS] {d}: {e}")
    ctx = load_config()
    print(f"Python: {sys.version.split()[0]}; data_root={ctx.root}")
    print("environment:", "OK" if ok else "MISSING DEPENDENCIES")


if __name__ == "__main__":
    main()
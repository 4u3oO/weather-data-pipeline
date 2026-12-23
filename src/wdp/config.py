"""配置加载与路径管理。"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = REPO_ROOT / "config" / "config.yaml"


@dataclass
class Ctx:
    cfg: dict[str, Any]
    repo: Path
    root: Path

    @property
    def manifest(self) -> Path:
        return self.root / "manifest.csv"

    def raw(self, *parts: str) -> Path:
        return self.root.joinpath("raw", *parts)

    def path(self, *parts: str) -> Path:
        return self.root.joinpath(*parts)


def load_config(config_path: str | os.PathLike | None = None) -> Ctx:
    p = Path(config_path) if config_path else DEFAULT_CONFIG
    with open(p, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    root = Path(os.environ.get("WDP_DATA_ROOT", cfg["data_root"]))
    ctx = Ctx(cfg=cfg, repo=REPO_ROOT, root=root)
    for sub in ["raw/isd", "raw/ghcn", "raw/meta", "raw/geo", "staging", "dwd", "dws", "ads", "reports", "logs"]:
        (root / sub).mkdir(parents=True, exist_ok=True)
    return ctx


def mysql_params(cfg: dict[str, Any]) -> dict[str, Any]:
    m = dict(cfg["mysql"])
    m["password"] = os.environ.get("WDP_MYSQL_PASSWORD", m.get("password") or "")
    return m
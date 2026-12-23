#!/usr/bin/env bash
# 一键复现脚本（Linux / macOS / WSL）
# 用法：
#   export WDP_MYSQL_PASSWORD="你的MySQL密码"
#   bash scripts/run_all.sh              # 全流程
#   SKIP_ACQUIRE=1 bash scripts/run_all.sh   # 已有原始数据
#   REPORT_ONLY=1 bash scripts/run_all.sh    # 只重新生成报告/PDF
set -euo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO"
export PYTHONPATH="$REPO/src"
: "${WDP_DATA_ROOT:=}"

python -m wdp doctor

if [[ "${REPORT_ONLY:-0}" == "1" ]]; then
  python -m wdp report --pdf
  exit 0
fi

if [[ "${SKIP_ACQUIRE:-0}" != "1" ]]; then
  python -m wdp acquire all --workers "${WORKERS:-32}"
fi
python -m wdp profile
python -m wdp ghcn-parse
python -m wdp clean
python -m wdp stats
if [[ -n "${WDP_MYSQL_PASSWORD:-}" ]]; then
  python -m wdp load
else
  echo "[跳过] MySQL 入库（未设置 WDP_MYSQL_PASSWORD）"
fi
python -m wdp redis
python -m wdp report --pdf
pytest -q
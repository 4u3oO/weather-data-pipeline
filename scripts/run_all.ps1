# 一键复现脚本（Windows PowerShell 7+）
# 用法示例：
#   $env:WDP_MYSQL_PASSWORD = "你的MySQL密码"
#   .\scripts\run_all.ps1                 # 全流程（采集可能耗时较长，依赖外网）
#   .\scripts\run_all.ps1 -SkipAcquire    # 已有原始数据，只重跑探查→清洗→统计→入库→缓存→报告
#   .\scripts\run_all.ps1 -ReportOnly     # 只重新生成图表/文档/PDF
param(
  [switch]$SkipAcquire,
  [switch]$ReportOnly,
  [int]$Workers = 32,
  [string]$DataRoot = ""
)
$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
$env:PYTHONPATH = Join-Path $repo "src"
if ($DataRoot) { $env:WDP_DATA_ROOT = $DataRoot }
if (-not $env:WDP_MYSQL_PASSWORD) {
  Write-Host "[提示] 未设置 WDP_MYSQL_PASSWORD；如需 MySQL 入库，请先执行: `$env:WDP_MYSQL_PASSWORD='你的密码'"
}

python -m wdp doctor

if ($ReportOnly) {
  python -m wdp report --pdf
  exit $LASTEXITCODE
}

if (-not $SkipAcquire) {
  python -m wdp acquire all --workers $Workers
}
python -m wdp profile
python -m wdp ghcn-parse
python -m wdp clean
python -m wdp stats
if ($env:WDP_MYSQL_PASSWORD) {
  python -m wdp load
} else {
  Write-Host "[跳过] MySQL 入库（未提供 WDP_MYSQL_PASSWORD）"
}
python -m wdp redis
python -m wdp report --pdf
pytest -q
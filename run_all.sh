#!/usr/bin/env bash
# One-command reproduction of the 周转箱清点站 verification + performance evidence.
# Usage: bash run_all.sh
set -euo pipefail

cd "$(dirname "$0")"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1

mkdir -p artifacts

echo "==================================================================="
echo "[1/5] 生成合成消息夹具（短套件双编码 + 24k 规模）"
echo "==================================================================="
python3 -m station.scenarios artifacts/fixtures

echo "==================================================================="
echo "[2/5] 切分矩阵：整块 / 全部单一切点 / 逐字节 / 插入空块 × 双编码"
echo "==================================================================="
python3 -m station.matrix

echo "==================================================================="
echo "[3/5] 真实 TCP+HTTP 端到端核对（含在线可见性探针）"
echo "==================================================================="
python3 -m station.verify_e2e

echo "==================================================================="
echo "[4/5] 24,000 箱基准：字节 / 16KiB 突发，预热 1 + 五次中位 + RSS"
echo "==================================================================="
python3 -m station.bench --modes byte,burst \
  --core-runs 5 --warmup 1 \
  --tcp-burst-runs 5 --tcp-byte-runs 1

echo "==================================================================="
echo "[5/5] 汇总生成 交付报告.md"
echo "==================================================================="
python3 -m station.report

echo "DONE. 见 /workspace/交付报告.md 与 artifacts/*.json"

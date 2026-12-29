#!/usr/bin/env bash
set -euo pipefail

# Runs Exp1 (Hadoop MapReduce), Exp2 (Hadoop Bakery), and Exp3 (Apache Spark 3.4.1)
# cleanly for live lab review, keeping Hadoop UIs (:9870, :8088) and Spark UI (:4040) available.
# Usage: bash demo_all_exps.sh

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SPARK_HOLD="${SPARK_UI_HOLD_SECONDS:-180}"

echo "============================================================"
echo "  ICS1612 Big Data Management Lab — Full Review Runner"
echo "============================================================"

echo ""
echo "[1/3] Running Experiment 1 (Hadoop MapReduce)..."
bash "$ROOT_DIR/exp1/run_exp1_ubuntu.sh"

echo ""
echo "[2/3] Running Experiment 2 (Hadoop Bakery MapReduce)..."
bash "$ROOT_DIR/exp2/run_exp2_ubuntu.sh"

echo ""
echo "------------------------------------------------------------"
echo "Hadoop Web UIs (open now in browser):"
echo "  HDFS NameNode / Explorer : http://localhost:9870"
echo "  YARN All Applications    : http://localhost:8088/cluster/apps"
echo "------------------------------------------------------------"

echo ""
echo "[3/3] Running Experiment 3 (Apache Spark 3.4.1)..."
echo "      Spark Web UI will stay open at http://localhost:4040 for ${SPARK_HOLD}s."
SPARK_UI_HOLD_SECONDS="$SPARK_HOLD" bash "$ROOT_DIR/exp3/run_exp3_ubuntu.sh"

echo ""
echo "All 3 experiments finished cleanly!"

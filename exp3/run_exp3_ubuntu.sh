#!/usr/bin/env bash
set -euo pipefail

# Portable runner for ICS1612 Exp 3 (Apache Spark 3.4.1 / PySpark) on Ubuntu or Fedora lab systems.
# Usage: bash run_exp3_ubuntu.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# 1. Detect Java 11
if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/java" ]; then
  echo "Using existing JAVA_HOME=$JAVA_HOME"
elif [ -d /usr/lib/jvm/java-11-openjdk-amd64 ]; then
  export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
elif [ -d /usr/lib/jvm/java-11-openjdk-arm64 ]; then
  export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-arm64
elif [ -d /opt/jdk11 ]; then
  export JAVA_HOME=/opt/jdk11
elif [ -d "$HOME/java" ]; then
  export JAVA_HOME="$HOME/java"
else
  echo "WARNING: Java 11 not found in standard paths; relying on system java."
fi

# 2. Detect Spark & Python venv
if [ -f "$HOME/spark-env.sh" ]; then
  # shellcheck source=/dev/null
  source "$HOME/spark-env.sh"
else
  if [ -d /opt/spark ]; then
    export SPARK_HOME=/opt/spark
  elif [ -d "$HOME/spark" ]; then
    export SPARK_HOME="$HOME/spark"
  fi
  if [ -n "${SPARK_HOME:-}" ]; then
    export PATH="$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH"
  fi
  export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
  export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-$PYSPARK_PYTHON}"
fi

if [ -n "${JAVA_HOME:-}" ]; then
  export PATH="$JAVA_HOME/bin:$PATH"
fi

echo "Java   : $(java -version 2>&1 | head -n 1)"
echo "Python : $("$PYSPARK_PYTHON" --version 2>&1)"
echo "PySpark: $("$PYSPARK_PYTHON" -c 'import pyspark; print(pyspark.__version__)' 2>&1)"

# 3. Run analysis script
"$PYSPARK_PYTHON" "$SCRIPT_DIR/exp3_spark_analysis.py"

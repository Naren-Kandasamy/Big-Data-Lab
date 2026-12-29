#!/usr/bin/env bash
set -euo pipefail

# Portable runner for ICS1612 Exp 2 (Hadoop Bakery Task) on Ubuntu lab machines (Java 11 + existing Hadoop).
# Usage: bash run_exp2_ubuntu.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# 1. Detect Java 11
if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/javac" ]; then
  echo "Using existing JAVA_HOME=$JAVA_HOME"
elif [ -d /usr/lib/jvm/java-11-openjdk-amd64 ]; then
  export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
elif [ -d /usr/lib/jvm/java-11-openjdk-arm64 ]; then
  export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-arm64
elif [ -d /opt/jdk11 ]; then
  export JAVA_HOME=/opt/jdk11
else
  echo "ERROR: Java 11 not found. Set JAVA_HOME=/path/to/jdk11 and re-run." >&2
  exit 1
fi

# 2. Detect Hadoop
if [ -n "${HADOOP_HOME:-}" ] && [ -x "$HADOOP_HOME/bin/hadoop" ]; then
  echo "Using existing HADOOP_HOME=$HADOOP_HOME"
elif [ -x /usr/local/hadoop/bin/hadoop ]; then
  export HADOOP_HOME=/usr/local/hadoop
elif [ -x "$HOME/hadoop/bin/hadoop" ]; then
  export HADOOP_HOME="$HOME/hadoop"
elif command -v hadoop >/dev/null 2>&1; then
  export HADOOP_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v hadoop)")")")"
else
  echo "ERROR: Hadoop not found. Install Hadoop or set HADOOP_HOME and re-run." >&2
  exit 1
fi

export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"
echo "Java:   $("$JAVA_HOME/bin/javac" -version 2>&1)"
echo "Hadoop: $(hadoop version | head -n 1)"

# 3. Verify daemons (start if not running)
JPS_OUT="$("$JAVA_HOME/bin/jps")"
if ! echo "$JPS_OUT" | grep -q ' NameNode$'; then
  echo "Starting HDFS..."
  start-dfs.sh
fi
if ! echo "$JPS_OUT" | grep -q ' ResourceManager$'; then
  echo "Starting YARN..."
  start-yarn.sh
fi
hdfs dfsadmin -safemode wait
"$JAVA_HOME/bin/jps"

# 4. Stage files in /tmp to avoid space-in-path URI issues in Hadoop
STAGE="/tmp/bigdata_exp2_${USER}"
rm -rf "$STAGE"
mkdir -p "$STAGE/classes"
cp "$SCRIPT_DIR/CustomerSpending.java" \
   "$SCRIPT_DIR/FrequentPurchase.java" \
   "$SCRIPT_DIR/ProductPerformance.java" \
   "$SCRIPT_DIR/customers.csv" \
   "$SCRIPT_DIR/goods.csv" \
   "$SCRIPT_DIR/items.csv" \
   "$SCRIPT_DIR/receipts.csv" "$STAGE/"

# 5. Upload CSVs to HDFS
hdfs dfs -mkdir -p "/user/$USER/exp2"
hdfs dfs -put -f "$STAGE/customers.csv" "$STAGE/goods.csv" "$STAGE/items.csv" "$STAGE/receipts.csv" "/user/$USER/exp2/"

# 6. Compile & package JAR with Java 11
cd "$STAGE"
CP="$(hadoop classpath)"
"$JAVA_HOME/bin/javac" -classpath "$CP" -d classes CustomerSpending.java FrequentPurchase.java ProductPerformance.java
"$JAVA_HOME/bin/jar" -cvf bakery.jar -C classes/ . >/dev/null

# 7. Clean previous outputs and run all 3 jobs
hdfs dfs -rm -r -f "/user/$USER/exp2/spending_output" "/user/$USER/exp2/purchase_output" "/user/$USER/exp2/product_output" >/dev/null 2>&1 || true

echo ""
echo "========== CustomerSpending =========="
hadoop jar bakery.jar CustomerSpending "/user/$USER/exp2/customers.csv" "/user/$USER/exp2/receipts.csv" "/user/$USER/exp2/spending_output"
echo "--- /user/$USER/exp2/spending_output/part-r-00000 ---"
hdfs dfs -cat "/user/$USER/exp2/spending_output/part-r-00000"

echo ""
echo "========== FrequentPurchase =========="
hadoop jar bakery.jar FrequentPurchase "/user/$USER/exp2/receipts.csv" "/user/$USER/exp2/purchase_output"
echo "--- /user/$USER/exp2/purchase_output/part-r-00000 ---"
hdfs dfs -cat "/user/$USER/exp2/purchase_output/part-r-00000"

echo ""
echo "========== ProductPerformance =========="
hadoop jar bakery.jar ProductPerformance "/user/$USER/exp2/goods.csv" "/user/$USER/exp2/items.csv" "/user/$USER/exp2/product_output"
echo "--- /user/$USER/exp2/product_output/part-r-00000 ---"
hdfs dfs -cat "/user/$USER/exp2/product_output/part-r-00000"

echo ""
echo "Done! Check Web UIs: http://localhost:9870 (HDFS) and http://localhost:8088 (YARN)"

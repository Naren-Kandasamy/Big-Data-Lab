#!/usr/bin/env bash
set -euo pipefail

# Portable runner for ICS1612 Exp 1 on Ubuntu lab machines (Java 11 + existing Hadoop).
# Usage: bash run_exp1_ubuntu.sh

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
sleep 3
"$JAVA_HOME/bin/jps"

# 4. Stage files in /tmp to avoid space-in-path URI issues in Hadoop
STAGE="/tmp/bigdata_exp1_${USER}"
rm -rf "$STAGE"
mkdir -p "$STAGE/inputs"
cp "$SCRIPT_DIR/task1/input.txt" "$STAGE/inputs/input.txt"
cp "$SCRIPT_DIR/doc1.txt" "$SCRIPT_DIR/doc2.txt" "$SCRIPT_DIR/access.log" "$STAGE/inputs/"
cp "$SCRIPT_DIR/WordCount.java" "$SCRIPT_DIR/FirstCharCount.java" \
   "$SCRIPT_DIR/InvertedIndex.java" "$SCRIPT_DIR/LogParser.java" "$STAGE/"

# 5. Upload inputs to HDFS
hdfs dfs -mkdir -p "/user/$USER" "/user/$USER/inverted_input"
hdfs dfs -put -f "$STAGE/inputs/input.txt" "/user/$USER/input.txt"
hdfs dfs -put -f "$STAGE/inputs/doc1.txt" "$STAGE/inputs/doc2.txt" "/user/$USER/inverted_input/"
hdfs dfs -put -f "$STAGE/inputs/access.log" "/user/$USER/access.log"

cd "$STAGE"
CP="$(hadoop classpath)"

run_job() {
  local CLS="$1" JAR="$2" IN="$3" OUT="$4"
  shift 4
  echo ""
  echo "========== $CLS =========="
  rm -rf "${CLS}_classes" "$JAR"
  mkdir -p "${CLS}_classes"
  "$JAVA_HOME/bin/javac" -classpath "$CP" -d "${CLS}_classes" "$STAGE/${CLS}.java"
  "$JAVA_HOME/bin/jar" -cvf "$JAR" -C "${CLS}_classes/" . >/dev/null
  hdfs dfs -rm -r -f "$OUT" >/dev/null 2>&1 || true
  hadoop jar "$JAR" "$CLS" "$IN" "$OUT"
  for f in "$@"; do
    echo "--- $OUT/$f ---"
    hdfs dfs -cat "$OUT/$f"
  done
}

run_job "WordCount"      "wordcount.jar" "/user/$USER/input.txt"      "/user/$USER/wordcount_output" "part-r-00000"
run_job "FirstCharCount" "firstchar.jar" "/user/$USER/input.txt"      "/user/$USER/firstchar_output" "part-r-00000"
run_job "InvertedIndex"  "inverted.jar"  "/user/$USER/inverted_input" "/user/$USER/inverted_output"  "part-r-00000"
run_job "LogParser"      "logparser.jar" "/user/$USER/access.log"     "/user/$USER/log_output"       "filtered-m-00000" "url-r-00000" "month-r-00000" "hour-r-00000"

echo ""
echo "Done! Check Web UIs: http://localhost:9870 (HDFS) and http://localhost:8088 (YARN)"

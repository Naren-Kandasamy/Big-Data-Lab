#!/usr/bin/env bash
set -euo pipefail

# One-time user-space installer for Apache Spark 3.4.1 (isolated Python 3.10 venv).
# Mirrors the exact setup used on the dev machine; does NOT touch system Python or require sudo.
# Usage: bash setup_spark_lab.sh

# 1. Detect Java 11 (required for Spark 3.4.1)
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
  echo "ERROR: Java 11 not found. On Ubuntu run: sudo apt install openjdk-11-jdk -y" >&2
  exit 1
fi
echo "Java: $("$JAVA_HOME/bin/java" -version 2>&1 | head -n 1)"

# 2. Ensure uv is installed (for isolated Python 3.10 + fast PySpark install)
if ! command -v uv >/dev/null 2>&1; then
  if [ -x "$HOME/.local/bin/uv" ]; then
    export PATH="$HOME/.local/bin:$PATH"
  else
    echo "Installing uv (user-space)..."
    curl -LsSf https://astral.sh/uv/install.sh | sh
    export PATH="$HOME/.local/bin:$PATH"
  fi
fi

# 3. Install isolated Python 3.10 & create $HOME/spark-venv with pyspark==3.4.1
echo "Installing Python 3.10 via uv (does not modify system Python)..."
uv python install 3.10

if [ ! -d "$HOME/spark-venv" ]; then
  echo "Creating virtualenv at $HOME/spark-venv..."
  uv venv --python 3.10 "$HOME/spark-venv"
fi

echo "Installing pyspark==3.4.1 into $HOME/spark-venv..."
uv pip install --python "$HOME/spark-venv/bin/python" "pyspark==3.4.1"

# 4. Symlink $HOME/spark to the bundled Spark 3.4.1 runtime inside pyspark (no duplicate download)
PYSPARK_DIR="$("$HOME/spark-venv/bin/python" -c 'import pyspark, pathlib; print(pathlib.Path(pyspark.__file__).parent)')"
if [ ! -e "$HOME/spark" ] || [ -L "$HOME/spark" ]; then
  ln -sfn "$PYSPARK_DIR" "$HOME/spark"
  echo "Linked $HOME/spark -> $PYSPARK_DIR"
else
  echo "Keeping existing non-symlink directory $HOME/spark"
fi

# 5. Write reusable activation script ($HOME/spark-env.sh)
cat > "$HOME/spark-env.sh" <<EOF
# Isolated Apache Spark 3.4.1 + Python 3.10 environment
export JAVA_HOME="$JAVA_HOME"
export SPARK_HOME="\$HOME/spark"
export PYSPARK_PYTHON="\$HOME/spark-venv/bin/python"
export PYSPARK_DRIVER_PYTHON="\$HOME/spark-venv/bin/python"
if [ -f "\$HOME/spark-venv/bin/activate" ]; then
  # shellcheck source=/dev/null
  source "\$HOME/spark-venv/bin/activate"
fi
export PATH="\$JAVA_HOME/bin:\$SPARK_HOME/bin:\$SPARK_HOME/sbin:\$PATH"
EOF

# 6. Verify installation
# shellcheck source=/dev/null
source "$HOME/spark-env.sh"
echo ""
echo "=== Verification ==="
echo "Python  : $(python --version 2>&1)"
echo "Spark   : $(spark-submit --version 2>&1 | grep -m1 'version ' || true)"
python -c "from pyspark.sql import SparkSession; s = SparkSession.builder.master('local[*]').appName('Verify').getOrCreate(); print('PySpark OK:', s.version); s.stop()"

echo ""
echo "Done! To activate in any new terminal, run:"
echo "  source \"\$HOME/spark-env.sh\""

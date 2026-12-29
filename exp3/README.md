# Experiment 3 — Analyzing Data with Apache Spark 3.4.1 (ICS1612)

## Quick Run on Ubuntu Lab System
```bash
git pull
cd exp3
bash run_exp3_ubuntu.sh
```
The script auto-detects Java 11 (`/usr/lib/jvm/java-11-openjdk-amd64`, `/opt/jdk11`, or `$HOME/java`) and Spark (`~/spark-env.sh`, `/opt/spark`, or `$HOME/spark`), then runs all tasks in `exp3_spark_analysis.py`.

To keep the Spark Web UI open at `http://localhost:4040` after completion:
```bash
SPARK_UI_HOLD_SECONDS=60 bash run_exp3_ubuntu.sh
```

## Files
- `exp3_spark_analysis.py` — Data loading, NULL cleaning, SparkSQL views & queries, DataFrame API aggregations, and Window Functions (`rank`, `row_number`)
- `students.csv`, `employees.csv` — Datasets used in the experiment
- `Exp3_Apache_Spark_Report.pdf` & `Exp3_Apache_Spark_Report.tex` — Complete lab report (Times New Roman, black & grayscale)
- `screenshots/` — Terminal captures (`freeze`) and Spark Web UI (`localhost:4040`) screenshots
- `run_exp3_ubuntu.sh` — Portable runner script

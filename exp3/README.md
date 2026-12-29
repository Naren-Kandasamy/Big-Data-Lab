# Experiment 3 — Apache Spark 3.4.1 Complete Lab (ICS1612)

## Quick Run on Ubuntu Lab System
```bash
git pull
cd exp3
bash run_exp3_ubuntu.sh

# Keep Spark Web UI open at http://localhost:4040 for review:
SPARK_UI_HOLD_SECONDS=120 bash run_exp3_ubuntu.sh
```

## Tasks Covered (`exp3_spark_analysis.py`)
- **Task 1 (RDDs):** `parallelize`, `map`, `filter`, `distinct`, `collect`, `count`, `first`, `take`, `reduce`, `takeOrdered`
- **Task 2 (RDD Word Count):** `textFile`, `flatMap`, `map`, `reduceByKey`, `sortBy`, `count`, `first`, `take`, `collect`
- **Task 3 (DataFrames API):** `toDF`, `read.csv`, `printSchema`, `dropna`, `withColumn`, `when`, `select`, `filter`, `orderBy`, `groupBy`/`agg`, `Window` (`rank`, `dense_rank`, `row_number`)
- **Task 4 (SparkSQL):** `createOrReplaceTempView`, `SELECT *`, `COUNT/SUM/AVG/MIN/MAX`, `GROUP BY`, `HAVING`, `ROW_NUMBER()`
- **Task 5 (Multi-Format Export):** Saves outputs to `output/` in **JSON, Parquet, CSV, ORC, and plain Text** and verifies read-back.

## Files
- `exp3_spark_analysis.py` — Fully annotated script printing each question, method(s), and clean answer
- `words.txt`, `students.csv`, `employees.csv` — Input datasets
- `Exp3_Apache_Spark_Report.pdf` & `.tex` — Times New Roman black-and-white lab report
- `screenshots/` — Per-task terminal screenshots (`freeze`) and Spark `4040` Web UI captures
- `run_exp3_ubuntu.sh` — Portable Ubuntu/Fedora runner script

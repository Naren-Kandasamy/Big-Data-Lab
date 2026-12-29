# ICS1612 — Big Data Management Laboratory

All three experiments (`exp1/`, `exp2/`, `exp3/`) include code, sample datasets, real terminal & Web UI screenshots, compiled black-and-white Times New Roman PDF reports, and portable Ubuntu runner scripts.

## Quick Setup & Live Review (Ubuntu Lab System)

```bash
git pull

# 1. One-time: install Apache Spark 3.4.1 in an isolated Python 3.10 venv (no sudo)
bash setup_spark_lab.sh

# 2. Run ALL 3 experiments for live review (keeps Spark UI open for 3 min)
bash demo_all_exps.sh
```

## Individual Experiment Commands
- **Exp 1 (Hadoop MapReduce):** `bash exp1/run_exp1_ubuntu.sh`
- **Exp 2 (Hadoop Bakery):** `bash exp2/run_exp2_ubuntu.sh`
- **Exp 3 (Apache Spark 3.4.1):** `SPARK_UI_HOLD_SECONDS=120 bash exp3/run_exp3_ubuntu.sh`

## Web UIs for Review
- **HDFS NameNode / Explorer:** `http://localhost:9870`
- **YARN Jobs (Exp 1 & Exp 2):** `http://localhost:8088/cluster/apps`
- **Spark Web UI (Exp 3, while running/held open):** `http://localhost:4040`

## Reports (PDF)
- `exp1/Exp1_Hadoop_MapReduce_Report.pdf`
- `exp2/Exp2_Hadoop_Bakery_Report.pdf`
- `exp3/Exp3_Apache_Spark_Report.pdf`

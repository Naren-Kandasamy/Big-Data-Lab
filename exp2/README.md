# Experiment 2 — Hadoop Bakery Sales Analytics (ICS1612)

## Quick Run on Ubuntu Lab System (Java 11)
```bash
git pull
cd exp2
bash run_exp2_ubuntu.sh
```
The script auto-detects `JAVA_HOME` (Java 11 at `/usr/lib/jvm/java-11-openjdk-amd64` or `/opt/jdk11`) and `HADOOP_HOME` (`/usr/local/hadoop`, `$HOME/hadoop`, or `PATH`), starts HDFS/YARN if stopped, waits for safe mode to exit, stages files in `/tmp/bigdata_exp2_$USER`, compiles all 3 Java 11 programs into `bakery.jar`, runs them on YARN, and prints every output.

## Files
- `CustomerSpending.java` — Reduce-side inner join (`MultipleInputs`) summing receipt totals per valid customer
- `FrequentPurchase.java` — Composite key (`customer_id,date`) detecting customers with `> 1` purchase on the same day
- `ProductPerformance.java` — Map-side join via Distributed Cache (`goods.csv`) + Combiner summing units sold per product
- Inputs: `customers.csv`, `goods.csv`, `items.csv`, `receipts.csv`
- Report: `Exp2_Hadoop_Bakery_Report.pdf` (and `.tex` source)
- Screenshots: `screenshots/` (terminal outputs rendered with `freeze`, HDFS & YARN Web UI captures)

## Web UIs
- HDFS NameNode / Explorer: `http://localhost:9870/explorer.html#/user/$USER/exp2`
- YARN ResourceManager: `http://localhost:8088/cluster/apps`

# Experiment 1 — Hadoop MapReduce Jobs (ICS1612)

## Quick Run on Ubuntu Lab System (Java 11)
```bash
git pull
cd exp1
bash run_exp1_ubuntu.sh
```
The script auto-detects `JAVA_HOME` (Java 11 at `/usr/lib/jvm/java-11-openjdk-amd64` or `/opt/jdk11`) and `HADOOP_HOME` (`/usr/local/hadoop`, `$HOME/hadoop`, or `PATH`), starts HDFS/YARN if stopped, stages files in `/tmp/bigdata_exp1_$USER`, compiles all 4 Java 11 programs, runs them on YARN, and prints every output.

## Files
- `WordCount.java`, `FirstCharCount.java`, `InvertedIndex.java`, `LogParser.java`
- Inputs: `task1/input.txt`, `doc1.txt`, `doc2.txt`, `access.log`
- Report: `Exp1_Hadoop_MapReduce_Report.pdf` (and `.tex` source)
- Screenshots: `screenshots/` (terminal outputs rendered with `freeze`, HDFS & YARN Web UI captures)

## Web UIs
- HDFS NameNode / Explorer: `http://localhost:9870`
- YARN ResourceManager: `http://localhost:8088`

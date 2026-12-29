#!/usr/bin/env python3
"""
ICS1612 Big Data Management Laboratory - Experiment 3
Apache Spark 3.4.1: Complete Annotated Solution

Covers:
  - Task 1 : RDDs (Transformations & Actions on numeric and student data)
  - Task 2 : RDD Word Count (textFile, flatMap, map, reduceByKey, sortBy, actions)
  - Task 3 : Spark DataFrames API (schema, cleaning, select, filter, withColumn,
             groupBy/agg, and Window functions)
  - Task 4 : SparkSQL (temp views, SELECT/WHERE, statistics, GROUP BY, HAVING,
             and SQL Window ranking query)
  - Task 5 : Saving results in multiple file formats (JSON, Parquet, CSV, ORC, Text)
"""

import os
import pathlib
import shutil
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, dense_rank, max as spark_max, min as spark_min, rank, round as spark_round, row_number, sum as spark_sum, when
from pyspark.sql.window import Window


def banner(tag: str, question: str, methods: str) -> None:
    """Prints a clean, screenshot-friendly header for each task and sub-question."""
    print("\n" + "=" * 80)
    print(f"{tag} | QUESTION: {question}")
    print(f"METHOD(S): {methods}")
    print("-" * 80)


def main() -> None:
    base_dir = pathlib.Path(__file__).resolve().parent
    words_txt = base_dir / "words.txt"
    students_csv = base_dir / "students.csv"
    employees_csv = base_dir / "employees.csv"
    output_dir = base_dir / "output"

    # Clean previous multi-format outputs so reruns always succeed
    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Create SparkSession (local[*] uses all CPU cores; Web UI runs on port 4040)
    spark = (
        SparkSession.builder
        .appName("ICS1612_Exp3_ApacheSpark_Complete")
        .master("local[*]")
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    print("=" * 80)
    print("ICS1612 BIG DATA MANAGEMENT LAB - EXPERIMENT 3 (APACHE SPARK 3.4.1)")
    print(f"Spark Version : {spark.version} | Master: {sc.master} | Web UI: {sc.uiWebUrl}")
    print("=" * 80)

    # =========================================================================
    # TASK 1: RDDs - TRANSFORMATIONS & ACTIONS (NUMERIC DATA)
    # =========================================================================
    banner(
        "TASK 1.1",
        "Create a distributed RDD of integers [1..10] with 4 partitions and apply basic transformations.",
        "parallelize() [creation], map(), filter(), distinct() [transformations - lazy]",
    )
    # Creation: distribute Python list into 4 partitions across local executor threads
    numbers_rdd = sc.parallelize([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 4)
    # Transformation 1 (map): multiply each element by 2 (lazy, builds DAG only)
    doubled_rdd = numbers_rdd.map(lambda x: x * 2)
    # Transformation 2 (filter): retain only even numbers (lazy)
    even_rdd = numbers_rdd.filter(lambda x: x % 2 == 0)
    # Transformation 3 (distinct): deduplicate values after modulo operation (lazy)
    mod_distinct_rdd = numbers_rdd.map(lambda x: x % 3).distinct()

    print(f"RDD Type        : {type(numbers_rdd)}")
    print(f"Partition Count : {numbers_rdd.getNumPartitions()}")
    print("Original RDD    :", numbers_rdd.collect())          # Action: collect()
    print("Doubled (map)   :", doubled_rdd.collect())          # Action: collect()
    print("Even (filter)   :", even_rdd.collect())             # Action: collect()
    print("Unique x%3      :", sorted(mod_distinct_rdd.collect()))

    banner(
        "TASK 1.2",
        "Trigger computation on the even numbers RDD using core Spark Actions.",
        "collect(), count(), first(), take(n), reduce(), takeOrdered(n) [actions]",
    )
    # Actions force Spark to execute the lazy DAG and return results to the driver
    print("count()         :", even_rdd.count())               # Total elements
    print("first()         :", even_rdd.first())               # First element
    print("take(3)         :", even_rdd.take(3))               # First 3 elements
    print("reduce(sum)     :", even_rdd.reduce(lambda a, b: a + b))  # Sum of evens
    print("takeOrdered(3)  :", even_rdd.takeOrdered(3, key=lambda x: -x))  # Top 3 desc

    # =========================================================================
    # TASK 2: RDDs - WORD COUNT (TEXT PROCESSING WITH KEY-VALUE PAIR RDD)
    # =========================================================================
    banner(
        "TASK 2",
        "Read words.txt as an RDD and count the frequency of each word (case-sensitive).",
        "textFile() [creation], flatMap(), map(), reduceByKey(), sortBy() [transformations], collect()/count()/first()/take() [actions]",
    )
    # Step 1: Load text file line-by-line into an RDD
    lines_rdd = sc.textFile(str(words_txt))
    # Step 2 (flatMap): split each line into words and flatten into one word RDD
    words_rdd = lines_rdd.flatMap(lambda line: line.strip().split())
    # Step 3 (map): emit (word, 1) key-value pairs
    pairs_rdd = words_rdd.map(lambda w: (w, 1))
    # Step 4 (reduceByKey): aggregate counts per word across partitions
    counts_rdd = pairs_rdd.reduceByKey(lambda a, b: a + b)
    # Step 5 (sortBy): order descending by count, then alphabetically
    sorted_counts_rdd = counts_rdd.sortBy(lambda kv: (-kv[1], kv[0]))

    print("Input Lines       :", lines_rdd.count())
    print("Total Tokens      :", words_rdd.count())
    print("Unique Words      :", counts_rdd.count())
    print("Most Frequent     :", sorted_counts_rdd.first())
    print("Top 3 Words       :", sorted_counts_rdd.take(3))
    print("All Word Counts   :", sorted_counts_rdd.collect())

    # =========================================================================
    # TASK 3: SPARK DATAFRAMES API (LOAD, CLEAN, TRANSFORM, AGGREGATE, WINDOW)
    # =========================================================================
    banner(
        "TASK 3.1",
        "Convert the word-count RDD into a DataFrame and inspect its schema.",
        "toDF(), printSchema(), show()",
    )
    # Convert pair RDD directly into a structured DataFrame with named columns
    counts_df = sorted_counts_rdd.toDF(["word", "count"])
    counts_df.printSchema()
    counts_df.show()

    banner(
        "TASK 3.2",
        "Load students.csv with inferred schema and remove rows with NULL marks.",
        "spark.read.csv(header=True, inferSchema=True), printSchema(), dropna(), show()",
    )
    # Load CSV and let Spark infer column data types automatically
    students_df = spark.read.csv(str(students_csv), header=True, inferSchema=True)
    print("Raw Dataset (note NULL marks for id=5, Esha):")
    students_df.printSchema()
    students_df.show()

    # Data Cleaning: remove rows where 'marks' is NULL
    clean_df = students_df.dropna(subset=["marks"])
    print("Cleaned Dataset after dropna(subset=['marks']):")
    clean_df.show()

    banner(
        "TASK 3.3",
        "Select columns, filter high scorers (>=80), and add a computed Grade column.",
        "select(), filter()/where(), withColumn(), orderBy()",
    )
    # Add derived 'grade' column using vectorized when/otherwise expressions
    graded_df = (
        clean_df.withColumn(
            "grade",
            when(col("marks") >= 90, "A+")
            .when(col("marks") >= 80, "A")
            .when(col("marks") >= 70, "B")
            .otherwise("C"),
        )
        .select("id", "name", "department", "marks", "grade")
        .orderBy(col("marks").desc())
    )
    print("All Students with Derived Grade (sorted by marks DESC):")
    graded_df.show()

    print("High Scorers (marks >= 80) via filter():")
    graded_df.filter(col("marks") >= 80).show()

    banner(
        "TASK 3.4",
        "Compute department-wise count, sum, average, min, and max marks using DataFrame API.",
        "groupBy(), agg(count, sum, avg, min, max), round(), orderBy()",
    )
    # Explicit pyspark.sql.functions expressions avoid the duplicate-dict-key bug in naive examples
    dept_summary_df = (
        clean_df.groupBy("department")
        .agg(
            count("marks").alias("student_count"),
            spark_sum("marks").alias("total_marks"),
            spark_round(avg("marks"), 2).alias("avg_marks"),
            spark_min("marks").alias("min_marks"),
            spark_max("marks").alias("max_marks"),
        )
        .orderBy("department")
    )
    dept_summary_df.show()

    banner(
        "TASK 3.5",
        "Rank employees within each department by salary descending using Window Functions.",
        "Window.partitionBy().orderBy(), rank(), dense_rank(), row_number()",
    )
    emp_df = spark.read.csv(str(employees_csv), header=True, inferSchema=True)
    # Window spec partitions rows by department and orders highest salary first
    win_spec = Window.partitionBy("department").orderBy(col("salary").desc())
    ranked_emp_df = (
        emp_df.withColumn("rank_in_dept", rank().over(win_spec))
        .withColumn("dense_rank_in_dept", dense_rank().over(win_spec))
        .withColumn("row_num_in_dept", row_number().over(win_spec))
        .orderBy("department", "rank_in_dept")
    )
    ranked_emp_df.show()

    # =========================================================================
    # TASK 4: SPARKSQL (TEMP VIEWS & SQL QUERIES)
    # =========================================================================
    banner(
        "TASK 4.1",
        "Register cleaned students DataFrame as a temporary SQL view and query all records.",
        "createOrReplaceTempView(), spark.sql('SELECT * FROM students')",
    )
    clean_df.createOrReplaceTempView("students")
    emp_df.createOrReplaceTempView("employees")
    spark.sql("SELECT * FROM students ORDER BY id").show()

    banner(
        "TASK 4.2",
        "Calculate overall count, total, average, min, and max marks using SparkSQL.",
        "spark.sql() with COUNT, SUM, AVG, MIN, MAX",
    )
    spark.sql("""
        SELECT
            COUNT(marks)          AS total_students,
            SUM(marks)            AS total_marks,
            ROUND(AVG(marks), 2)  AS average_marks,
            MIN(marks)            AS min_marks,
            MAX(marks)            AS max_marks
        FROM students
    """).show()

    banner(
        "TASK 4.3",
        "Compute department-wise average marks and filter departments with avg >= 75.",
        "spark.sql() with GROUP BY, HAVING, ORDER BY",
    )
    print("All Departments:")
    spark.sql("""
        SELECT department, COUNT(marks) AS student_count, ROUND(AVG(marks), 2) AS avg_marks
        FROM students
        GROUP BY department
        ORDER BY avg_marks DESC
    """).show()

    print("Filtered Departments (HAVING AVG(marks) >= 75):")
    spark.sql("""
        SELECT department, ROUND(AVG(marks), 2) AS avg_marks
        FROM students
        GROUP BY department
        HAVING AVG(marks) >= 75
        ORDER BY avg_marks DESC
    """).show()

    banner(
        "TASK 4.4",
        "Find the top-paid employee in each department using a SparkSQL Window query.",
        "spark.sql() with ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC)",
    )
    spark.sql("""
        SELECT id, name, department, salary, country
        FROM (
            SELECT
                id, name, department, salary, country,
                ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC) AS rn
            FROM employees
        ) ranked
        WHERE rn = 1
        ORDER BY department
    """).show()

    # =========================================================================
    # TASK 5 (ADDITIONAL): SAVE RESULTS IN MULTIPLE FILE FORMATS
    # =========================================================================
    banner(
        "TASK 5",
        "Save experiment results into multiple file formats: JSON, Parquet, CSV, ORC, and Text.",
        "df.write.mode('overwrite').json()/parquet()/csv()/orc(), rdd.saveAsTextFile()",
    )
    json_path = str(output_dir / "dept_summary_json")
    parquet_path = str(output_dir / "dept_summary_parquet")
    csv_path = str(output_dir / "dept_summary_csv")
    orc_path = str(output_dir / "dept_summary_orc")
    text_path = str(output_dir / "wordcount_text")

    # 1. JSON (human-readable, semi-structured)
    dept_summary_df.coalesce(1).write.mode("overwrite").json(json_path)
    # 2. Parquet (columnar, compressed, default analytical format in Spark)
    dept_summary_df.coalesce(1).write.mode("overwrite").parquet(parquet_path)
    # 3. CSV with header (spreadsheet-compatible)
    dept_summary_df.coalesce(1).write.mode("overwrite").option("header", True).csv(csv_path)
    # 4. ORC (columnar format optimized for Hive/Spark)
    dept_summary_df.coalesce(1).write.mode("overwrite").orc(orc_path)
    # 5. Plain Text (via RDD saveAsTextFile)
    sorted_counts_rdd.map(lambda kv: f"{kv[0]}\t{kv[1]}").coalesce(1).saveAsTextFile(text_path)

    print("Saved Output Directories:")
    for name, path in [
        ("JSON", json_path),
        ("Parquet", parquet_path),
        ("CSV", csv_path),
        ("ORC", orc_path),
        ("Text", text_path),
    ]:
        data_files = [p for p in pathlib.Path(path).iterdir() if p.name.startswith("part-")]
        size_b = sum(p.stat().st_size for p in data_files)
        print(f"  - {name:<8}: output/{pathlib.Path(path).name}/ ({len(data_files)} part file, {size_b} bytes)")

    print("\nRead-back Verification (Parquet):")
    spark.read.parquet(parquet_path).show()

    print("Read-back Verification (JSON):")
    for p in sorted(pathlib.Path(json_path).glob("part-*.json")):
        print(p.read_text().strip())

    hold_seconds = int(os.environ.get("SPARK_UI_HOLD_SECONDS", "0"))
    if hold_seconds > 0:
        print(f"\nHolding Spark Web UI open at {sc.uiWebUrl} for {hold_seconds}s...")
        sys.stdout.flush()
        time.sleep(hold_seconds)

    spark.stop()
    print("\n=== ALL EXP 3 TASKS (1-5) COMPLETED SUCCESSFULLY ===")


if __name__ == "__main__":
    main()

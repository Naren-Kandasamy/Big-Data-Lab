#!/usr/bin/env python3
"""
ICS1612 Big Data Management Laboratory - Experiment 3
Apache Spark 3.4.1: DataFrames, Data Cleaning, SparkSQL, Aggregation, and Window Functions
"""

import os
import pathlib
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, rank, row_number
from pyspark.sql.window import Window


def main() -> None:
    base_dir = pathlib.Path(__file__).resolve().parent
    students_csv = base_dir / "students.csv"
    employees_csv = base_dir / "employees.csv"

    spark = (
        SparkSession.builder
        .appName("ICS1612_Exp3_ApacheSpark")
        .master("local[*]")
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    print(f"Spark Version : {spark.version}")
    print(f"Master        : {spark.sparkContext.master}")
    print(f"Web UI        : {spark.sparkContext.uiWebUrl}")

    # Task 1: Import and view dataset
    print("\n=== Task 1: Importing and Viewing Dataset (students.csv) ===")
    df = spark.read.csv(str(students_csv), header=True, inferSchema=True)
    df.printSchema()
    df.show()

    # Task 2: Data cleaning - drop rows with NULL marks
    print("=== Task 2: Data Cleaning (Remove NULL marks) ===")
    clean_df = df.dropna(subset=["marks"])
    clean_df.show()

    # Task 3: Create temporary view in SparkSQL
    print("=== Task 3: Create Temporary View ('students') ===")
    clean_df.createOrReplaceTempView("students")
    print("Temporary view 'students' registered successfully.")

    # Task 4: SparkSQL Query 1 - View all records
    print("\n=== Task 4: SparkSQL - SELECT * FROM students ===")
    spark.sql("SELECT * FROM students").show()

    # Task 5: SparkSQL Statistics (COUNT, SUM, AVG)
    print("=== Task 5: SparkSQL - Overall Statistics ===")
    spark.sql("""
        SELECT
            COUNT(marks) AS total_students,
            SUM(marks)   AS total_marks,
            AVG(marks)   AS average_marks
        FROM students
    """).show()

    # Task 6: Grouping and Aggregating (SparkSQL)
    print("=== Task 6: SparkSQL - Department-wise Average Marks ===")
    spark.sql("""
        SELECT
            department,
            ROUND(AVG(marks), 2) AS avg_marks,
            COUNT(marks)         AS student_count
        FROM students
        GROUP BY department
        ORDER BY department
    """).show()

    # Task 7: DataFrame API alternatives
    print("=== Task 7a: DataFrame API - Department-wise Average Marks ===")
    (
        clean_df.groupBy("department")
        .agg(avg("marks").alias("avg_marks"))
        .orderBy("department")
        .show()
    )

    print("=== Task 7b: DataFrame API - Department-wise Count & Average ===")
    (
        clean_df.groupBy("department")
        .agg(
            count("marks").alias("count_marks"),
            avg("marks").alias("avg_marks"),
        )
        .orderBy("department")
        .show()
    )

    # Task 8: Window Functions (rank & row_number within department)
    print("=== Task 8: Window Function - Rank Employees by Salary in Department ===")
    emp_df = spark.read.csv(str(employees_csv), header=True, inferSchema=True)
    window_spec = Window.partitionBy("department").orderBy(col("salary").desc())
    (
        emp_df.withColumn("rank_in_dept", rank().over(window_spec))
        .withColumn("row_num_in_dept", row_number().over(window_spec))
        .orderBy("department", "rank_in_dept")
        .show()
    )

    hold_seconds = int(os.environ.get("SPARK_UI_HOLD_SECONDS", "0"))
    if hold_seconds > 0:
        print(f"Holding Spark UI open at {spark.sparkContext.uiWebUrl} for {hold_seconds}s...")
        sys.stdout.flush()
        time.sleep(hold_seconds)

    spark.stop()
    print("=== All Experiment 3 tasks completed successfully ===")


if __name__ == "__main__":
    main()

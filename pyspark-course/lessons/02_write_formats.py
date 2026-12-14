"""Lesson 2: write a DataFrame as CSV, JSON (NDJSON), Parquet and partitioned Parquet, then read it back."""
import os
from common import glue_context, banner, read_csv, LANDING, OUTPUT, hold_ui

glue, spark = glue_context("02-write-formats")
out = os.path.join(OUTPUT, "02_formats")
patients = read_csv(spark, LANDING, "patients")


def list_files(folder):
    for root, _, files in sorted(os.walk(folder)):
        for f in sorted(files):
            if not f.startswith("."):                       # hide Spark's .crc checksum files
                path = os.path.join(root, f)
                print(f"  {os.path.relpath(path, out):60s} {os.path.getsize(path):>6} bytes")


banner("1. Write the same 5 rows in four formats (mode overwrite = safe to rerun)")
patients.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out}/csv")
patients.coalesce(1).write.mode("overwrite").option("compression", "gzip").option("header", True).csv(f"{out}/csv_gz")
patients.coalesce(1).write.mode("overwrite").json(f"{out}/json")          # Spark writes NDJSON: one object per line
patients.coalesce(1).write.mode("overwrite").parquet(f"{out}/parquet")    # snappy compression by default
patients.write.mode("overwrite").partitionBy("Region").parquet(f"{out}/parquet_by_region")
list_files(out)

banner("2. What NDJSON looks like inside")
json_file = next(f for f in os.listdir(f"{out}/json") if f.endswith(".json"))
print(open(os.path.join(out, "json", json_file)).read())

banner("3. Read them back")
print("CSV     :", spark.read.option("header", True).csv(f"{out}/csv").count(), "rows")
print("CSV gz  :", spark.read.option("header", True).csv(f"{out}/csv_gz").count(), "rows (gzip is detected from .gz)")
print("JSON    :", spark.read.json(f"{out}/json").count(), "rows")
print("Parquet :", spark.read.parquet(f"{out}/parquet").count(), "rows")
by_region = spark.read.parquet(f"{out}/parquet_by_region")
print("Parquet partitioned: the Region folder name comes back as a column")
by_region.printSchema()
by_region.orderBy("PatientID").show()

hold_ui()

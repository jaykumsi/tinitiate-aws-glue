"""Lesson 18: in-memory partitions (repartition / coalesce) and folder partitions on disk (partitionBy, pruning)."""
import os
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, OUTPUT, hold_ui

glue, spark = glue_context("18-partitioning")
enc = read_csv(spark, LANDING, "encounters").select(
    F.col("EncounterID").cast("int").alias("encounter_id"),
    F.col("Charge").cast("decimal(12,2)").alias("charge"),
    F.date_format(F.to_date("EncounterDate", "yyyyMMdd"), "yyyy-MM").alias("encounter_month"))


def show_partitions(df, label):
    sizes = df.rdd.glom().map(len).collect()       # rows in each in-memory partition
    print(f"{label:40s} partitions={len(sizes):<3} rows per partition={sizes}")


banner("1. In-memory partitions: the unit of parallel work (one task each)")
show_partitions(enc, "As read from one small CSV")
show_partitions(enc.repartition(4), "repartition(4)  (full shuffle, even)")
show_partitions(enc.repartition(4, "encounter_month"), "repartition(4, encounter_month)")
show_partitions(enc.repartition(4).coalesce(2), "coalesce(2)     (merge, no shuffle)")

banner("2. partitionBy on write: one folder per value")
out = os.path.join(OUTPUT, "18_encounters_by_month")
enc.write.mode("overwrite").partitionBy("encounter_month").parquet(out)
for d in sorted(os.listdir(out)):
    if d.startswith("encounter_month="):
        files = [f for f in os.listdir(os.path.join(out, d)) if f.endswith(".parquet")]
        print(f"  {d}/  {len(files)} file(s)")

banner("3. Partition pruning: a filter on the partition column reads only matching folders")
pruned = spark.read.parquet(out).filter(F.col("encounter_month") == "2024-02")
pruned.show()
plan = pruned._jdf.queryExecution().executedPlan().toString()
print("PartitionFilters:", plan.split("PartitionFilters: ")[1].split("]")[0] + "]")
print("Files actually read:", pruned.select(F.input_file_name()).distinct().count(), "of",
      spark.read.parquet(out).select(F.input_file_name()).distinct().count())

banner("4. Too many small files: repartition by the partition column before writing")
enc.repartition(8).write.mode("overwrite").partitionBy("encounter_month").parquet(out + "_many")
enc.repartition("encounter_month").write.mode("overwrite").partitionBy("encounter_month").parquet(out + "_one")
count = lambda p: sum(len([f for f in fs if f.endswith(".parquet")]) for _, _, fs in os.walk(p))  # noqa: E731
print("repartition(8) then partitionBy        :", count(out + "_many"), "files")
print("repartition('encounter_month') first   :", count(out + "_one"), "files (one per month)")

hold_ui()

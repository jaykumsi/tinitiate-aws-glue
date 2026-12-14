"""Lesson 7: orderBy, distinct and dropDuplicates."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("07-sort-distinct")
enc = read_csv(spark, LANDING, "encounters").select(
    F.col("EncounterID").cast("int").alias("encounter_id"),
    F.col("PatientID").cast("int").alias("patient_id"),
    F.col("Charge").cast("int").alias("charge"),
    F.to_date("EncounterDate", "yyyyMMdd").alias("encounter_date"))

banner("1. orderBy: highest charge first, NULLs last, ties broken by id")
enc.orderBy(F.col("charge").desc_nulls_last(), "encounter_id").show()

banner("2. Sorting text that is really a number: cast first!")
raw = read_csv(spark, LANDING, "encounters").select("EncounterID")
print("As text  :", [r.EncounterID for r in raw.orderBy("EncounterID").collect()])
print("As number:", [r.EncounterID for r in raw.orderBy(F.col("EncounterID").cast("int")).collect()])

banner("3. distinct: unique values")
types = read_csv(spark, LANDING, "encounter_types")
print("Raw distinct types    :", sorted(r[0] for r in types.select("encounter_type").distinct().collect()))
print("Cleaned distinct types:",
      sorted(r[0] for r in types.select(F.upper(F.trim("encounter_type"))).distinct().collect()))

banner("4. dropDuplicates on a key: keep one row per cleaned type")
(types.withColumn("code", F.upper(F.trim("encounter_type")))
      .dropDuplicates(["code"])
      .orderBy("code").show())

banner("5. countDistinct")
enc.agg(F.countDistinct("patient_id").alias("patients_seen"),
        F.countDistinct(F.date_format("encounter_date", "yyyy-MM")).alias("months_with_visits")).show()

hold_ui()

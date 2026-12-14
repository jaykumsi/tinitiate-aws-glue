"""Lesson 11: window (analytical) functions: row_number, rank, lag/lead, running totals."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("11-window-functions")
enc = read_csv(spark, LANDING, "encounters").select(
    F.col("EncounterID").cast("int").alias("encounter_id"),
    F.col("PatientID").cast("int").alias("patient_id"),
    F.to_date("EncounterDate", "yyyyMMdd").alias("encounter_date"),
    F.col("Charge").cast("int").alias("charge"))

by_patient_date = Window.partitionBy("patient_id").orderBy("encounter_date", "encounter_id")

banner("1. row_number: number each patient's visits in date order")
enc.withColumn("visit_no", F.row_number().over(by_patient_date)) \
   .orderBy("patient_id", "visit_no").show()

banner("2. rank vs dense_rank vs row_number on ties (charge 200 and 300 appear twice)")
by_charge = Window.orderBy(F.col("charge").desc_nulls_last())
enc.select("encounter_id", "charge",
           F.row_number().over(by_charge).alias("row_number"),
           F.rank().over(by_charge).alias("rank"),
           F.dense_rank().over(by_charge).alias("dense_rank")).show()

banner("3. lag / lead: previous and next visit date, days between visits")
(enc.withColumn("prev_visit", F.lag("encounter_date").over(by_patient_date))
    .withColumn("next_visit", F.lead("encounter_date").over(by_patient_date))
    .withColumn("days_since_prev", F.datediff("encounter_date", "prev_visit"))
    .orderBy("patient_id", "encounter_date").show())

banner("4. Running total and the patient total on every row")
running = by_patient_date.rowsBetween(Window.unboundedPreceding, Window.currentRow)
(enc.withColumn("running_total", F.sum("charge").over(running))
    .withColumn("patient_total", F.sum("charge").over(Window.partitionBy("patient_id")))
    .withColumn("pct_of_patient", F.round(100 * F.col("charge") / F.col("patient_total"), 1))
    .orderBy("patient_id", "encounter_date").show())

banner("5. Top-N per group: each patient's most expensive visit")
top = Window.partitionBy("patient_id").orderBy(F.col("charge").desc_nulls_last())
enc.withColumn("rn", F.row_number().over(top)).filter("rn = 1").drop("rn").orderBy("patient_id").show()

hold_ui()

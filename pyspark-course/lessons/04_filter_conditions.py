"""Lesson 4: filter rows and build conditional columns with when / otherwise."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("04-filter-conditions")
enc = (read_csv(spark, LANDING, "encounters")
       .select(F.col("EncounterID").cast("int").alias("encounter_id"),
               F.col("PatientID").cast("int").alias("patient_id"),
               F.upper(F.trim("EncounterType")).alias("encounter_type"),
               F.initcap(F.lower("Status")).alias("status"),
               F.col("Charge").cast("decimal(12,2)").alias("charge")))

banner("1. filter with one condition (where is the same as filter)")
enc.filter(F.col("status") == "Open").show()

banner("2. AND (&), OR (|): wrap each condition in brackets")
enc.where((F.col("encounter_type") == "C") & (F.col("charge") >= 250)).show()
enc.where((F.col("status") == "Pending") | (F.col("charge") == 0)).show()

banner("3. isin, between, like")
enc.filter(F.col("patient_id").isin(1, 3)).show()
enc.filter(F.col("charge").between(100, 200)).show()
read_csv(spark, LANDING, "encounters").filter(F.lower("EncounterReference").like("%alpha%")) \
    .select("EncounterID", "EncounterReference").show()

banner("4. SQL string filter")
enc.filter("status = 'Closed' AND charge > 100").show()

banner("5. when / otherwise: a charge band column")
enc.withColumn(
    "charge_band",
    F.when(F.col("charge").isNull(), "unknown")
     .when(F.col("charge") == 0, "free")
     .when(F.col("charge") < 150, "low")
     .otherwise("high"),
).orderBy("encounter_id").show()

hold_ui()

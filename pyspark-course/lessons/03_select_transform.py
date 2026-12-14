"""Lesson 3: select, alias, new columns, casts and string clean-up."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("03-select-transform")
enc = read_csv(spark, LANDING, "encounters")

banner("1. select + alias: pick columns and rename them to snake_case")
enc.select(
    F.col("EncounterID").alias("encounter_id"),
    F.col("EncounterReference").alias("encounter_reference"),
    F.col("Status").alias("status"),
).show(5)

banner("2. withColumn: clean the text (trim spaces, fix case)")
clean = (enc
         .withColumn("reference_clean", F.initcap(F.trim("EncounterReference")))
         .withColumn("type_clean", F.upper(F.trim("EncounterType")))
         .withColumn("status_clean", F.initcap(F.lower("Status"))))
clean.select(
    F.concat(F.lit("["), "EncounterReference", F.lit("]")).alias("raw_reference"),
    "reference_clean", "type_clean", "status_clean",
).show(truncate=False)

banner("3. cast: strings to numbers, and a calculated column")
typed = (enc
         .withColumn("charge", F.col("Charge").cast("decimal(12,2)"))
         .withColumn("service_units", F.col("ServiceUnits").cast("int"))
         .withColumn("charge_per_unit", F.round(F.col("charge") / F.col("service_units"), 2)))
typed.select("EncounterID", "charge", "service_units", "charge_per_unit").show()

banner("4. selectExpr: the same thing written as SQL expressions")
enc.selectExpr(
    "CAST(EncounterID AS INT) AS encounter_id",
    "regexp_replace(trim(EncounterReference), '-', ' ') AS reference_words",
    "length(EncounterReference) AS raw_length",
).show(5)

banner("5. drop and withColumnRenamed")
enc.drop("Note", "BackupNote", "RecordedAt").withColumnRenamed("EncounterID", "encounter_id").printSchema()

hold_ui()

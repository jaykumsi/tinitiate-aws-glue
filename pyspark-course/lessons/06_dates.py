"""Lesson 6: parse and format dates and timestamps."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("06-dates")
enc = read_csv(spark, LANDING, "encounters")

banner("1. Parse text into DATE and TIMESTAMP")
dated = enc.select(
    "EncounterID", "EncounterDate", "StartedAt", "RecordedAt",
    F.to_date("EncounterDate", "yyyyMMdd").alias("encounter_date"),
    F.to_timestamp("StartedAt").alias("started_at"),          # ISO format: no pattern needed
    F.to_timestamp("RecordedAt").alias("recorded_at_utc"),     # +00:00 offset is understood
)
dated.printSchema()
dated.select("EncounterID", "EncounterDate", "encounter_date", "started_at").show(5, truncate=False)

banner("2. Pieces of a date, and formatting back to text")
d = dated.select("EncounterID", "encounter_date")
d.select("EncounterID", "encounter_date",
         F.year("encounter_date").alias("year"),
         F.month("encounter_date").alias("month"),
         F.dayofweek("encounter_date").alias("dow_1_is_sunday"),
         F.date_format("encounter_date", "yyyy-MM").alias("encounter_month"),
         F.date_format("encounter_date", "EEE dd MMM yyyy").alias("pretty")).show(truncate=False)

banner("3. Date arithmetic")
d.select("EncounterID", "encounter_date",
         F.date_add("encounter_date", 30).alias("plus_30_days"),
         F.add_months("encounter_date", 1).alias("plus_1_month"),
         F.last_day("encounter_date").alias("month_end"),
         F.trunc("encounter_date", "month").alias("month_start"),
         F.datediff(F.lit("2025-01-15").cast("date"), "encounter_date").alias("days_before_cdc")) \
 .filter(F.col("EncounterID").isin("1", "7", "11")).show()

banner("4. Leap day and a bad value: an invalid date becomes NULL")
spark.createDataFrame([("20240229",), ("20230229",), ("2024-02-29",)], ["raw"]) \
     .select("raw", F.expr("try_to_timestamp(raw, 'yyyyMMdd')").cast("date").alias("parsed")).show()

hold_ui()

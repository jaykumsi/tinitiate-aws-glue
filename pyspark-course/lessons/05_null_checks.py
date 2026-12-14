"""Lesson 5: find, count and replace NULL values."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("05-null-checks")
enc = read_csv(spark, LANDING, "encounters")   # an empty CSV field is read as NULL

banner("1. isNull / isNotNull")
enc.filter(F.col("Charge").isNull()).select("EncounterID", "Charge", "Note").show()
print("Encounters with a parent:", enc.filter(F.col("ParentEncounterID").isNotNull()).count())

banner("2. Count NULLs in every column")
enc.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in enc.columns]) \
   .select("Charge", "Note", "BackupNote", "ParentEncounterID").show()

banner("3. coalesce: first non-NULL value (Note, else BackupNote, else a default)")
enc.select("EncounterID", "Note", "BackupNote",
           F.coalesce("Note", "BackupNote", F.lit("(no note)")).alias("any_note")).show()

banner("4. fillna and dropna")
enc.fillna({"Charge": "0", "Note": "n/a"}).select("EncounterID", "Charge", "Note").show(4)
print("Rows before dropna:", enc.count(), "| after dropna(subset=['Charge']):", enc.dropna(subset=["Charge"]).count())

banner("5. NULL in comparisons: = NULL is never true, use eqNullSafe (<=>)")
enc.select("EncounterID", "Note",
           (F.col("Note") == F.lit(None)).alias("note_eq_null"),
           F.col("Note").eqNullSafe(F.lit(None)).alias("note_null_safe")).show(4)

banner("6. NULLs in sorting and aggregates")
enc.select("EncounterID", F.col("Charge").cast("int").alias("charge")) \
   .orderBy(F.col("charge").asc_nulls_first()).show(3)
enc.agg(F.count("*").alias("all_rows"), F.count("Charge").alias("rows_with_charge"),
        F.sum(F.col("Charge").cast("int")).alias("sum_ignores_nulls")).show()

hold_ui()

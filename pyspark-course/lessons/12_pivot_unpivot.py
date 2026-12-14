"""Lesson 12: pivot (rows to columns) and unpivot (columns to rows)."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("12-pivot-unpivot")
patients = read_csv(spark, LANDING, "patients").select(F.col("PatientID").alias("patient_id"),
                                                      F.col("Region").alias("region"))
enc = read_csv(spark, LANDING, "encounters").select(
    F.col("PatientID").alias("patient_id"),
    F.upper(F.trim("EncounterType")).alias("encounter_type"),
    F.col("Charge").cast("int").alias("charge"))
data = enc.join(patients, "patient_id")

banner("1. Long format: one row per region and encounter type")
data.groupBy("region", "encounter_type").agg(F.sum("charge").alias("charges")) \
    .orderBy("region", "encounter_type").show()

banner("2. pivot: one column per encounter type")
wide = (data.groupBy("region")
            .pivot("encounter_type", ["A", "B", "C"])      # listing the values saves Spark a pass over the data
            .agg(F.sum("charge"))
            .orderBy("region"))
wide.show()

banner("3. pivot with a count and NULL -> 0")
data.groupBy("region").pivot("encounter_type", ["A", "B", "C"]).count().fillna(0).orderBy("region").show()

banner("4. unpivot: back from wide to long (Spark 3.4+)")
wide.unpivot(ids=["region"], values=["A", "B", "C"],
             variableColumnName="encounter_type", valueColumnName="charges") \
    .orderBy("region", "encounter_type").show()

banner("5. unpivot the classic way: stack() in SQL")
wide.selectExpr("region", "stack(3, 'A', A, 'B', B, 'C', C) AS (encounter_type, charges)") \
    .where("charges IS NOT NULL").orderBy("region", "encounter_type").show()

hold_ui()

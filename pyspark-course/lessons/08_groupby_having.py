"""Lesson 8: groupBy, aggregate functions and HAVING."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("08-groupby-having")
enc = read_csv(spark, LANDING, "encounters").select(
    F.col("DoctorID").cast("int").alias("doctor_id"),
    F.initcap(F.lower("Status")).alias("status"),
    F.col("Charge").cast("decimal(12,2)").alias("charge"),
    F.date_format(F.to_date("EncounterDate", "yyyyMMdd"), "yyyy-MM").alias("encounter_month"))

banner("1. One number for the whole table")
enc.agg(F.count("*").alias("encounters"), F.sum("charge").alias("total_charges")).show()

banner("2. groupBy one column, several aggregates")
(enc.groupBy("doctor_id")
    .agg(F.count("*").alias("encounters"),
         F.sum("charge").alias("total"),
         F.round(F.avg("charge"), 2).alias("average"),
         F.min("charge").alias("min"),
         F.max("charge").alias("max"))
    .orderBy("doctor_id").show())

banner("3. groupBy two columns")
enc.groupBy("encounter_month", "status").count().orderBy("encounter_month", "status").show()

banner("4. HAVING = filter after the groupBy: doctors with total charges above 400")
(enc.groupBy("doctor_id").agg(F.sum("charge").alias("total"))
    .filter(F.col("total") > 400)
    .orderBy(F.col("total").desc()).show())

banner("5. collect_list / collect_set: the values inside each group")
enc.groupBy("status").agg(F.collect_set("doctor_id").alias("doctors"),
                          F.collect_list("charge").alias("charges")).show(truncate=False)

banner("6. The same in Spark SQL")
enc.createOrReplaceTempView("encounters")
spark.sql("""
    SELECT status, COUNT(*) AS encounters, SUM(charge) AS total
    FROM encounters
    GROUP BY status
    HAVING COUNT(*) >= 4
    ORDER BY total DESC
""").show()

hold_ui()

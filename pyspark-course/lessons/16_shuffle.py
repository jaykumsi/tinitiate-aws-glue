"""Lesson 16: what a shuffle is, how to spot it in a plan, and how to measure it."""
import time
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, stage_report, hold_ui

# AQE (adaptive query execution) is switched off first so you see Spark's plain plan; part 5 turns it on.
glue, spark = glue_context("16-shuffle", spark_sql_adaptive_enabled="false")
sc = spark.sparkContext

enc = read_csv(spark, LANDING, "encounters")

banner("1. NARROW transformations: no shuffle (each partition is processed on its own)")
narrow = enc.filter(F.col("Status") == "Open").select("EncounterID", F.upper("EncounterType").alias("t"))
narrow.explain()

banner("2. WIDE transformation: groupBy needs all rows of a key together -> Exchange = shuffle")
wide = enc.groupBy("DoctorID").agg(F.count("*").alias("n"))
wide.explain()
print("Partitions before the shuffle:", enc.rdd.getNumPartitions(),
      "| after the shuffle (spark.sql.shuffle.partitions):", wide.rdd.getNumPartitions())

# A bigger synthetic table so the numbers are visible: 4 million encounters over 1,000 doctors.
big = (spark.range(0, 4_000_000, numPartitions=8)
       .select(F.col("id").alias("encounter_id"),
               (F.col("id") % 1000).alias("doctor_id"),
               (F.rand(seed=42) * 300).cast("decimal(12,2)").alias("charge")))

banner("3. Measure it: groupBy (partial aggregation) vs repartition (full shuffle)")
sc.setJobGroup("groupby", "groupBy doctor_id")
t = time.time(); big.groupBy("doctor_id").agg(F.sum("charge")).count()
print(f"groupBy took {time.time() - t:.1f}s")
stage_report(spark, "groupby")
print("\nOnly ~1,000 partial sums per input partition are shuffled: Spark aggregates BEFORE the shuffle.\n")

sc.setJobGroup("repartition", "repartition by doctor_id")
t = time.time(); big.repartition("doctor_id").write.mode("overwrite").format("noop").save()
print(f"repartition took {time.time() - t:.1f}s")
stage_report(spark, "repartition")
print("\nEvery one of the 4,000,000 rows crosses the shuffle: far more bytes written and read.")

banner("4. spark.sql.shuffle.partitions decides how many tasks read the shuffle")
for n in [4, 50]:
    spark.conf.set("spark.sql.shuffle.partitions", n)
    sc.setJobGroup(f"parts{n}", f"shuffle.partitions={n}")
    big.groupBy("doctor_id").agg(F.sum("charge")).write.mode("overwrite").format("noop").save()
    print(f"\nspark.sql.shuffle.partitions = {n}")
    stage_report(spark, f"parts{n}")

banner("5. AQE on: Spark merges small shuffle partitions after seeing their real sizes")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", 50)
sc.setJobGroup("aqe", "AQE coalesce")
big.groupBy("doctor_id").agg(F.sum("charge")).write.mode("overwrite").format("noop").save()
stage_report(spark, "aqe")
print("\nWith AQE the reduce stage runs far fewer than 50 tasks: tiny partitions were coalesced.")

hold_ui()

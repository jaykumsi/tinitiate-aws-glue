"""Lesson 17: data skew: one hot key makes one task do most of the work. Then three fixes."""
import time
from pyspark.sql import functions as F
from common import glue_context, banner, stage_report, hold_ui

# Start with AQE and broadcast joins OFF so the skew shows up plainly.
glue, spark = glue_context("17-skew",
                           spark_sql_adaptive_enabled="false",
                           spark_sql_autoBroadcastJoinThreshold="-1",
                           spark_sql_shuffle_partitions="8")
sc = spark.sparkContext

# 8 million encounters. Doctor 1 is a busy clinic: 90% of all encounters. 1,000 doctors in total.
encounters = (spark.range(0, 8_000_000, numPartitions=8)
              .select(F.col("id").alias("encounter_id"),
                      F.when(F.rand(seed=7) < 0.9, F.lit(1))
                       .otherwise((F.rand(seed=11) * 999).cast("int") + 2).alias("doctor_id"),
                      (F.rand(seed=3) * 300).alias("charge")))
doctors = (spark.range(1, 1001).select(F.col("id").alias("doctor_id"),
                                       F.concat(F.lit("Doctor "), F.col("id")).alias("doctor_name"),
                                       F.when(F.col("id") % 3 == 0, "General").otherwise("Specialist").alias("specialty")))


def rows_per_partition(df, label):
    counts = (df.groupBy(F.spark_partition_id().alias("partition")).count()
                .orderBy("partition").collect())
    total = sum(r["count"] for r in counts)
    print(f"{label}: rows in each shuffle partition")
    for r in counts:
        print(f"  partition {r['partition']:>2} {r['count']:>9,}  {'#' * round(60 * r['count'] / total)}")


def run(group, df):
    sc.setJobGroup(group, group)
    t = time.time()
    df.write.mode("overwrite").format("noop").save()   # 'noop' runs the whole job but writes nothing
    secs = time.time() - t
    stage_report(spark, group)
    print(f"Total time: {secs:.1f}s")
    return secs


banner("1. See the skew: rows per partition after hashing doctor_id into 8 partitions")
rows_per_partition(encounters.repartition(8, "doctor_id"), "Hash partitioning")

banner("2. A sort-merge join on the skewed key: one task does almost everything")
skewed = run("skewed join", encounters.join(doctors, "doctor_id"))
print("Look at 'slowest task' vs 'median task' in the join stage: that gap IS the skew.")

banner("3. Fix 1 - salting: split the hot key into N sub-keys")
SALT = 32   # with too few salts (try 8) the sub-keys can still hash into the same few partitions
salted_enc = encounters.withColumn("salt", (F.rand(seed=5) * SALT).cast("int"))
salted_doc = doctors.crossJoin(spark.range(SALT).select(F.col("id").cast("int").alias("salt")))
rows_per_partition(salted_enc.repartition(8, "doctor_id", "salt"), "Hash partitioning on (doctor_id, salt)")
salted = run("salted join", salted_enc.join(salted_doc, ["doctor_id", "salt"]).drop("salt"))
print(f"The doctors table was copied {SALT} times (one per salt) so every sub-key still finds its doctor.")

banner("4. Fix 2 - AQE skew join: Spark splits the big partition for you at run time")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")      # keep the 8 partitions visible
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "4MB")  # defaults are for big data
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "4MB")
aqe = run("aqe skew join", encounters.join(doctors, "doctor_id"))
print("The join stage now has more tasks than 8: AQE cut the hot partition into pieces.")

banner("5. Fix 3 - broadcast join: send the small table to every task, no shuffle of the big table")
broadcast = run("broadcast join", encounters.join(F.broadcast(doctors), "doctor_id"))
print("Only one stage: the 8 million encounters never cross the network.")

banner("Summary")
for name, secs in [("skewed sort-merge join", skewed), ("salted join", salted),
                   ("AQE skew join", aqe), ("broadcast join", broadcast)]:
    print(f"  {name:24s} {secs:5.1f}s")

hold_ui()

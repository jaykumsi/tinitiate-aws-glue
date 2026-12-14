"""Lesson 14: hierarchical queries: walk the ParentEncounterID tree (like CONNECT BY / a recursive CTE)."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("14-hierarchy")
enc = read_csv(spark, LANDING, "encounters").select(
    F.col("EncounterID").cast("int").alias("id"),
    F.col("ParentEncounterID").cast("int").alias("parent_id"),
    F.trim("EncounterReference").alias("ref"))

banner("1. The parent links (each follow-up encounter points to an earlier one)")
enc.orderBy("id").show()

banner("2. Top-down: start at the root and add one level per pass")
level = (enc.filter(F.col("parent_id").isNull())
            .select("id", "parent_id", F.lit(1).alias("level"), F.col("id").alias("root_id"),
                    F.col("ref").alias("path")))
result, passes = level, 0
while True:
    passes += 1
    children = (enc.alias("c").join(level.alias("p"), F.col("c.parent_id") == F.col("p.id"))
                .select(F.col("c.id"), F.col("c.parent_id"), (F.col("p.level") + 1).alias("level"),
                        F.col("p.root_id"), F.concat_ws(" > ", "p.path", "c.ref").alias("path")))
    if children.isEmpty():
        break
    result, level = result.unionByName(children), children.localCheckpoint()  # checkpoint keeps the plan short
print(f"Finished after {passes} passes")
result.orderBy("level", "id").show(truncate=False)

banner("3. How many encounters at each level")
result.groupBy("level").count().orderBy("level").show()

banner("4. Bottom-up: the chain of parents for encounter 12")
chain, current = [], 12
lookup = {r.id: (r.parent_id, r.ref) for r in enc.collect()}   # fine for small data; use joins for big data
while current is not None:
    parent, ref = lookup[current]
    chain.append(f"{current} ({ref})")
    current = parent
print(" -> ".join(chain))

banner("5. Children per encounter (direct follow-ups)")
enc.groupBy("parent_id").agg(F.sort_array(F.collect_list("id")).alias("children")) \
   .filter(F.col("parent_id").isNotNull()).orderBy("parent_id").show()

hold_ui()

"""Lesson 19: the Lab 10 CDC logic in PySpark: apply the change set to the landing snapshot.

Rule: for every key keep the LATEST row (by ChangeTs), then drop keys whose latest operation is a delete (D).
Expected after the change set (same numbers as the data lake course): 5 / 6 / 5 / 13 / 5 rows,
total charges 1965, medication cost 102.50.
"""
import os
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common import glue_context, banner, read_csv, LANDING, CDC, OUTPUT, hold_ui

glue, spark = glue_context("19-cdc-end-to-end")

TABLES = {  # table -> (primary key, cdc file)
    "patients": ("PatientID", "patients_cdc_20250115"),
    "doctors": ("DoctorID", "doctors_cdc_20250115"),
    "medications": ("MedicationID", "medications_cdc_20250115"),
    "encounters": ("EncounterID", "encounters_cdc_20250115"),
    "prescriptions": ("PrescriptionID", "prescriptions_cdc_20250115"),
}


def apply_cdc(table, key, cdc_file):
    # The landing snapshot is the starting point: treat every row as an insert at the beginning of time.
    snapshot = (read_csv(spark, LANDING, table)
                .withColumn("Op", F.lit("I"))
                .withColumn("ChangeTs", F.lit("1900-01-01 00:00:00.000")))
    changes = read_csv(spark, CDC, cdc_file)
    history = snapshot.unionByName(changes)                                   # every version of every row

    latest = Window.partitionBy(F.col(key).cast("int")).orderBy(F.col("ChangeTs").cast("timestamp").desc())
    current = (history.withColumn("rn", F.row_number().over(latest))
                      .filter("rn = 1")                                          # newest version per key
                      .filter(F.col("Op") != "D")                                # deleted keys disappear
                      .drop("rn", "Op", "ChangeTs"))
    return history, current


current = {}
banner("1. History of one key: encounter 4 changed twice")
history, current["encounters"] = apply_cdc("encounters", *TABLES["encounters"])
history.filter("EncounterID = '4'").select("Op", "ChangeTs", "EncounterID", "Status", "Charge", "Note") \
       .orderBy("ChangeTs").show(truncate=False)
current["encounters"].filter("EncounterID = '4'").select("EncounterID", "Status", "Charge", "Note").show()

banner("2. Apply the change set to all five tables")
for table, (key, cdc_file) in TABLES.items():
    if table not in current:
        _, current[table] = apply_cdc(table, key, cdc_file)
    before = read_csv(spark, LANDING, table).count()
    print(f"  {table:14s} before {before:>3}   after {current[table].count():>3}")

banner("3. What changed")
print("Doctors (6 added, 3 is now Family Medicine):")
current["doctors"].orderBy(F.col("DoctorID").cast("int")).show()
print("Medications (6 added, 2 now costs 12.50, 5 deleted):")
current["medications"].orderBy(F.col("MedicationID").cast("int")).show()

banner("4. Check the totals against the data lake course")
charges = current["encounters"].agg(F.sum(F.col("Charge").cast("decimal(12,2)"))).first()[0]
med_cost = (current["prescriptions"].join(current["medications"], "MedicationID")
            .agg(F.sum(F.col("Quantity").cast("int") * F.col("UnitCost").cast("decimal(12,2)"))).first()[0])
counts = "/".join(str(current[t].count()) for t in TABLES)
print(f"Row counts      : {counts}       (expected 5/6/5/13/5)")
print(f"Total charges   : {charges}   (expected 1965.00)")
print(f"Medication cost : {med_cost}    (expected 102.50)")

banner("5. Write the current state (this is what Silver holds in the data lake course)")
for table, df in current.items():
    df.coalesce(1).write.mode("overwrite").parquet(os.path.join(OUTPUT, "19_current", table))
print("Written to output/19_current/<table>/")

hold_ui()

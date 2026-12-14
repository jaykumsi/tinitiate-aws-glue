"""Lesson 10: union, unionByName, intersect, subtract/exceptAll, using the landing and CDC doctor files."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, CDC, hold_ui

glue, spark = glue_context("10-set-operations")

landing = read_csv(spark, LANDING, "doctors").select("DoctorID", "DoctorName", "Specialty")
cdc_raw = read_csv(spark, CDC, "doctors_cdc_20250115")
cdc = cdc_raw.select("DoctorID", "DoctorName", "Specialty")

banner("The two inputs")
print("Landing doctors:"); landing.show()
print("CDC doctors (I = insert, U = update):"); cdc_raw.show()

banner("1. union (UNION ALL): stack rows by POSITION, duplicates kept")
print("rows:", landing.union(cdc).count())

banner("2. union + distinct (UNION): duplicates removed across ALL columns")
landing.union(cdc).distinct().orderBy(F.col("DoctorID").cast("int"), "Specialty").show()

banner("3. unionByName: match columns by NAME (safe when the order differs)")
reordered = cdc.select("Specialty", "DoctorID", "DoctorName")
print("union by position mixes up the columns:")
landing.union(reordered).filter("DoctorID = 'Pediatrics'").show()
print("unionByName gets it right:")
landing.unionByName(reordered).filter("DoctorID = '6'").show()

banner("4. unionByName(allowMissingColumns=True): add a column that only one side has")
landing.withColumn("Op", F.lit("L")).unionByName(cdc_raw.drop("ChangeTs"), allowMissingColumns=True) \
    .orderBy(F.col("DoctorID").cast("int"), "Op").show()

banner("5. intersect: doctor ids in BOTH files")
landing.select("DoctorID").intersect(cdc.select("DoctorID")).show()

banner("6. subtract / exceptAll: rows in landing that the CDC file does not have exactly")
landing.subtract(cdc).orderBy("DoctorID").show()
print("Doctors the CDC file adds:")
cdc.select("DoctorID").exceptAll(landing.select("DoctorID")).show()

hold_ui()

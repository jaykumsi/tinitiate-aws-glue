"""Lesson 9: inner, left, anti and semi joins, then a five-table join."""
from pyspark.sql import functions as F
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("09-joins")

patients = read_csv(spark, LANDING, "patients").select(
    F.col("PatientID").cast("int").alias("patient_id"), F.col("PatientName").alias("patient_name"),
    F.col("Region").alias("region"))
doctors = read_csv(spark, LANDING, "doctors").select(
    F.col("DoctorID").cast("int").alias("doctor_id"), F.col("DoctorName").alias("doctor_name"),
    F.col("Specialty").alias("specialty"))
medications = read_csv(spark, LANDING, "medications").select(
    F.col("MedicationID").cast("int").alias("medication_id"),
    F.col("UnitCost").cast("decimal(12,2)").alias("unit_cost"))
encounters = read_csv(spark, LANDING, "encounters").select(
    F.col("EncounterID").cast("int").alias("encounter_id"), F.col("PatientID").cast("int").alias("patient_id"),
    F.col("DoctorID").cast("int").alias("doctor_id"), F.col("Charge").cast("decimal(12,2)").alias("charge"))
prescriptions = read_csv(spark, LANDING, "prescriptions").select(
    F.col("PrescriptionID").cast("int").alias("prescription_id"),
    F.col("EncounterID").cast("int").alias("encounter_id"),
    F.col("MedicationID").cast("int").alias("medication_id"), F.col("Quantity").cast("int").alias("quantity"))

banner("1. INNER join: encounters with their patient (12 rows)")
inner = encounters.join(patients, on="patient_id", how="inner")
inner.select("encounter_id", "patient_id", "patient_name", "region", "charge").orderBy("encounter_id").show()

banner("2. LEFT join: every patient, even with no encounters (patient 5 gets NULLs)")
patients.join(encounters, "patient_id", "left") \
    .groupBy("patient_id", "patient_name").agg(F.count("encounter_id").alias("encounters")) \
    .orderBy("patient_id").show()

banner("3. LEFT ANTI: patients with NO encounters")
patients.join(encounters, "patient_id", "left_anti").show()

banner("4. LEFT SEMI: encounters that have at least one prescription (no columns added)")
encounters.join(prescriptions, "encounter_id", "left_semi").orderBy("encounter_id").show()

banner("5. Join on columns with different names")
e, d = encounters.alias("e"), doctors.alias("d")
e.join(d, F.col("e.doctor_id") == F.col("d.doctor_id")) \
 .select("e.encounter_id", "d.doctor_name", "d.specialty").orderBy("encounter_id").show(5)

banner("6. Five tables: medication cost per patient")
cost = (prescriptions
        .join(medications, "medication_id")
        .join(encounters, "encounter_id")
        .join(patients, "patient_id")
        .withColumn("line_cost", F.col("quantity") * F.col("unit_cost")))
cost.select("prescription_id", "encounter_id", "patient_name", "medication_id", "quantity", "unit_cost",
            "line_cost").orderBy("prescription_id").show()
cost.groupBy("patient_name").agg(F.sum("line_cost").alias("medication_cost")).orderBy("patient_name").show()
print("Total medication cost:", cost.agg(F.sum("line_cost")).first()[0])

hold_ui()

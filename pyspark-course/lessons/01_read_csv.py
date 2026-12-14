"""Lesson 1: read CSV files into a DataFrame (raw strings, inferred types, an explicit schema) and a DynamicFrame."""
import os
from pyspark.sql.types import (StructType, StructField, IntegerType, StringType, DecimalType)
from common import glue_context, banner, read_csv, LANDING, hold_ui

glue, spark = glue_context("01-read-csv")

banner("1. Raw read: header row, every column is a string")
patients = read_csv(spark, LANDING, "patients")
patients.printSchema()
patients.show()
print("Rows:", patients.count())

banner("2. inferSchema=True: Spark scans the file and guesses the types")
enc_inferred = (spark.read.option("header", True).option("inferSchema", True)
                .csv(os.path.join(LANDING, "encounters.csv")))
enc_inferred.printSchema()

banner("3. Explicit schema: you decide the types (faster, and no surprises)")
encounter_schema = StructType([
    StructField("EncounterID", IntegerType()),
    StructField("PatientID", IntegerType()),
    StructField("EncounterReference", StringType()),
    StructField("EncounterType", StringType()),
    StructField("Status", StringType()),
    StructField("Charge", DecimalType(12, 2)),
    StructField("ServiceUnits", IntegerType()),
    StructField("EncounterDate", StringType()),      # yyyyMMdd: converted in lesson 6
    StructField("StartedAt", StringType()),
    StructField("RecordedAt", StringType()),
    StructField("Note", StringType()),
    StructField("BackupNote", StringType()),
    StructField("ParentEncounterID", IntegerType()),
    StructField("DoctorID", IntegerType()),
])
encounters = (spark.read.option("header", True).schema(encounter_schema)
              .csv(os.path.join(LANDING, "encounters.csv")))
encounters.printSchema()
encounters.select("EncounterID", "PatientID", "EncounterReference", "EncounterType",
                  "Status", "Charge", "DoctorID").show()

banner("4. Messy values are kept as they are: spaces and mixed case")
read_csv(spark, LANDING, "encounter_types").selectExpr(
    "concat('[', encounter_type, ']') AS encounter_type_with_brackets", "description").show()

banner("5. The Glue way: a DynamicFrame from files")
dyf = glue.create_dynamic_frame.from_options(
    connection_type="s3",                          # also reads local paths: Glue uses the Hadoop file system
    connection_options={"paths": [os.path.join(LANDING, "doctors.csv")]},
    format="csv",
    format_options={"withHeader": True},
)
dyf.printSchema()
dyf.toDF().show()

hold_ui()

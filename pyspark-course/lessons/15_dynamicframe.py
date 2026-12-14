"""Lesson 15: Glue DynamicFrames: choice types, ResolveChoice, ApplyMapping, Filter, and converting to/from DataFrames."""
import os
from pyspark.sql import functions as F
from awsglue.dynamicframe import DynamicFrame
from awsglue.transforms import ApplyMapping, Filter, ResolveChoice, DropNullFields
from common import glue_context, banner, LANDING, OUTPUT, hold_ui

glue, spark = glue_context("15-dynamicframe")

banner("1. Read a CSV as a DynamicFrame (Glue's own frame type)")
dyf = glue.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [os.path.join(LANDING, "encounters.csv")]},
    format="csv", format_options={"withHeader": True})
print("Rows:", dyf.count())
dyf.printSchema()

banner("2. ApplyMapping: rename, choose and type columns in one step")
mapped = ApplyMapping.apply(frame=dyf, mappings=[
    ("EncounterID", "string", "encounter_id", "int"),
    ("PatientID", "string", "patient_id", "int"),
    ("Status", "string", "status", "string"),
    ("Charge", "string", "charge", "decimal(12,2)"),
    ("EncounterDate", "string", "encounter_date_raw", "string"),
])
mapped.printSchema()
mapped.toDF().show()

banner("3. Filter: keep rows with a Python function")
Filter.apply(frame=mapped, f=lambda row: row["status"] == "Pending").toDF().show()

banner("4. Choice types: the same field arrives as a number in one record and text in another")
mixed = os.path.join(OUTPUT, "15_mixed_json")
os.makedirs(mixed, exist_ok=True)
with open(os.path.join(mixed, "charges.json"), "w") as f:
    f.write('{"encounter_id": 1, "charge": 100}\n'
            '{"encounter_id": 2, "charge": "200.50"}\n'
            '{"encounter_id": 3, "charge": null}\n')
choice = glue.create_dynamic_frame.from_options(
    connection_type="s3", connection_options={"paths": [mixed]}, format="json")
choice.printSchema()          # charge: choice (int | string): a DataFrame would have to pick one type up front

banner("5. ResolveChoice: decide what to do with the choice")
print("cast:double  -> one numeric column")
ResolveChoice.apply(frame=choice, specs=[("charge", "cast:double")]).toDF().show()
print("make_cols    -> one column per type")
ResolveChoice.apply(frame=choice, specs=[("charge", "make_cols")]).toDF().show()

banner("6. DropNullFields + toDF / fromDF: move between DynamicFrame and DataFrame")
df = (mapped.toDF().where("charge IS NOT NULL")         # DataFrame: use any Spark function
      .withColumn("unused", F.lit(None)))                  # NullType: no value in any row
back = DynamicFrame.fromDF(df, glue, "back")           # DynamicFrame: use Glue transforms and writers
print("Fields before:", back.toDF().columns)
print("Fields after DropNullFields:", DropNullFields.apply(frame=back).toDF().columns)

banner("7. Write with the Glue writer")
glue.write_dynamic_frame.from_options(
    frame=back, connection_type="s3",
    connection_options={"path": os.path.join(OUTPUT, "15_encounters_parquet")},
    format="parquet")
print("Parquet files:", sorted(f for f in os.listdir(os.path.join(OUTPUT, "15_encounters_parquet"))
                               if f.endswith(".parquet")))

hold_ui()

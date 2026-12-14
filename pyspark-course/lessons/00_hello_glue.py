"""Lesson 0: check that Glue and Spark run inside Docker."""
from common import glue_context, banner, hold_ui

glue, spark = glue_context("00-hello-glue")

banner("Versions")
print("Spark version :", spark.version)
print("Master        :", spark.sparkContext.master)
print("Cores (slots) :", spark.sparkContext.defaultParallelism)

banner("A first DataFrame")
df = spark.createDataFrame([(1, "Patients Alpha", "North"), (2, "Patients Beta", "South")],
                           ["patient_id", "patient_name", "region"])
df.show()

banner("The same data as a Glue DynamicFrame")
from awsglue.dynamicframe import DynamicFrame
dyf = DynamicFrame.fromDF(df, glue, "patients")
dyf.printSchema()
print("DynamicFrame rows:", dyf.count())

hold_ui()

"""Lesson 13: Spark SQL on temporary views, CTEs (WITH) and CTAS (CREATE TABLE AS SELECT)."""
import os
import shutil
from common import glue_context, banner, read_csv, LANDING, OUTPUT, hold_ui

glue, spark = glue_context("13-spark-sql-cte")

for name in ["patients", "doctors", "encounters", "prescriptions", "medications"]:
    read_csv(spark, LANDING, name).createOrReplaceTempView(name)   # a name SQL can use, for this session only
print("Views:", [t.name for t in spark.catalog.listTables()])

banner("1. Plain SQL over a view")
spark.sql("SELECT Region, COUNT(*) AS patients FROM patients GROUP BY Region ORDER BY Region").show()

banner("2. CTE: name intermediate results with WITH, then use them")
spark.sql("""
    WITH clean_encounters AS (
        SELECT CAST(EncounterID AS INT)           AS encounter_id,
               CAST(PatientID AS INT)             AS patient_id,
               CAST(Charge AS DECIMAL(12,2))      AS charge
        FROM encounters
    ),
    patient_totals AS (
        SELECT patient_id, COUNT(*) AS visits, SUM(charge) AS total_charges
        FROM clean_encounters
        GROUP BY patient_id
    )
    SELECT p.PatientName, t.visits, t.total_charges
    FROM patient_totals t
    JOIN patients p ON CAST(p.PatientID AS INT) = t.patient_id
    ORDER BY t.total_charges DESC
""").show()

banner("3. CTAS: CREATE TABLE ... AS SELECT writes Parquet files and registers a table")
folder = os.path.join(OUTPUT, "warehouse", "doctor_summary")
# The in-memory catalog forgets the table when the lesson ends, but its folder stays on disk, and CTAS
# refuses to write into an existing location. Remove it so the lesson can be rerun.
# (In Glue, the Data Catalog remembers the table, so DROP TABLE IF EXISTS alone is enough.)
shutil.rmtree(folder, ignore_errors=True)
spark.sql("DROP TABLE IF EXISTS doctor_summary")
spark.sql("""
    CREATE TABLE doctor_summary USING PARQUET AS
    SELECT d.DoctorName, d.Specialty, COUNT(e.EncounterID) AS encounters,
           SUM(CAST(e.Charge AS DECIMAL(12,2))) AS total_charges
    FROM doctors d LEFT JOIN encounters e ON e.DoctorID = d.DoctorID
    GROUP BY d.DoctorName, d.Specialty
""")
spark.table("doctor_summary").orderBy("DoctorName").show()
print("Files written:", sorted(f for f in os.listdir(folder) if f.endswith(".parquet")))
print("In AWS Glue the same CTAS registers the table in the Glue Data Catalog, so Athena can query it.")

banner("4. Mix SQL and the DataFrame API: spark.sql returns a DataFrame")
df = spark.sql("SELECT * FROM doctor_summary")
df.filter(df.encounters >= 3).select("DoctorName", "encounters").show()

hold_ui()

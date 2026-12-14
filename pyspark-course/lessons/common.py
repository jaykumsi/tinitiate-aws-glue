"""Shared setup for every lesson: one GlueContext, the data folders, and a helper to keep the Spark UI open."""
import os
import time
import warnings

from pyspark import SparkConf
from pyspark.context import SparkContext
from awsglue.context import GlueContext

HERE = os.path.dirname(os.path.abspath(__file__))
WORKSPACE = os.path.dirname(HERE)
LANDING = os.path.join(WORKSPACE, "data", "amerimed", "landing")   # the five AmeriMed tables + encounter_types
CDC = os.path.join(WORKSPACE, "data", "amerimed", "cdc")           # the Lab 10 change set
OUTPUT = os.path.join(WORKSPACE, "output")                         # everything the lessons write goes here

# Glue's toDF() triggers a harmless PySpark warning; hide it so the lesson output stays readable
warnings.filterwarnings("ignore", message="DataFrame constructor is internal")


def glue_context(app_name, **conf):
    """Create (or reuse) the SparkContext and wrap it in a GlueContext, as a Glue job does."""
    spark_conf = (SparkConf().setAppName(app_name)
                  .setMaster("local[4]")                    # 4 cores, so every laptop shows the same tasks/partitions
                  .set("spark.ui.enabled", "true")          # the Glue image switches the UI off; we want it
                  # Local tables live in memory + output/warehouse. The image is wired to the AWS Glue Data
                  # Catalog, which needs AWS credentials; a real Glue job uses that catalog instead.
                  .set("spark.sql.catalogImplementation", "in-memory")
                  .set("spark.sql.warehouse.dir", os.path.join(OUTPUT, "warehouse"))
                  .set("spark.sql.shuffle.partitions", "4")  # small data: 4 instead of 200 shuffle partitions
                  .set("spark.sql.session.timeZone", "UTC"))
    for key, value in conf.items():
        spark_conf.set(key.replace("_", "."), str(value))
    sc = SparkContext.getOrCreate(spark_conf)
    sc.setLogLevel("ERROR")  # hide INFO/WARN chatter so the lesson output is easy to read
    glue = GlueContext(sc)
    return glue, glue.spark_session


def read_csv(spark, folder, name):
    """Read one AmeriMed CSV with a header row, every column as a string (the raw landing view)."""
    return spark.read.option("header", True).csv(os.path.join(folder, f"{name}.csv"))


def banner(text):
    print("\n" + "=" * 72 + f"\n{text}\n" + "=" * 72)


def _get(url):
    import json
    import urllib.request
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.load(r)


def _size(n):
    for unit in ["B", "KB", "MB", "GB"]:
        if n < 1024:
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def stage_report(spark, group):
    """Print what the Spark UI shows for every stage of the jobs in a job group (sc.setJobGroup)."""
    sc = spark.sparkContext
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    jobs = [j for j in _get(f"{base}/jobs") if j.get("jobGroup") == group]
    print(f"{'stage':>5} {'tasks':>5} {'shuffle write':>13} {'shuffle read':>12} "
          f"{'median task':>11} {'slowest task':>12}  what")
    for sid in sorted({s for j in jobs for s in j["stageIds"]}):
        try:
            st = _get(f"{base}/stages/{sid}")[0]
        except Exception:
            continue
        if st["status"] != "COMPLETE":            # skipped stages reuse earlier shuffle output
            continue
        q = _get(f"{base}/stages/{sid}/{st['attemptId']}/taskSummary?quantiles=0.5,1.0")
        median_ms, max_ms = q["executorRunTime"]
        name = st["name"].split(" at ")[0]
        if name.startswith("$"):                  # internal jobs Spark starts itself
            name = "internal job (broadcast / planning)"
        print(f"{sid:>5} {st['numTasks']:>5} {_size(st['shuffleWriteBytes']):>13} "
              f"{_size(st['shuffleReadBytes']):>12} {median_ms/1000:>10.2f}s {max_ms/1000:>11.2f}s  {name}")


def hold_ui():
    """If HOLD_UI=<seconds> is set, keep the job (and its Spark UI on http://localhost:4040) alive."""
    seconds = int(os.environ.get("HOLD_UI", "0"))
    if seconds:
        print(f"\nSpark UI is open on http://localhost:4040 for {seconds} seconds (Ctrl+C to stop).")
        time.sleep(seconds)

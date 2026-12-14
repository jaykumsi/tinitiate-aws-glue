from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql import Row
from awsglue.job import Job

# Amazon Ion is not a built-in write format in AWS Glue (Glue can READ Ion, but not WRITE it).
# This script uses the amazon.ion Python library to convert each row to Ion text.
# Add this job parameter so Glue installs the library:
#   --additional-python-modules  amazon.ion
from amazon.ion import simpleion

# Initialize Spark and Glue contexts
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# Sample data creation
data = [
    Row(name="John Doe", age=30, city="New York"),
    Row(name="Jane Smith", age=25, city="Los Angeles"),
    Row(name="Mike Johnson", age=35, city="Chicago")
]
df = spark.createDataFrame(data)

# Specify the S3 path for the Ion output
output_dir_ion = "s3://ti-author-scripts/ti-author-glue-scripts/ti-glue-pyspark-scripts-outputs/ti-pyspark-write-to-awsion-outputs/ion/"


def rows_to_ion(rows):
    # Convert every Spark Row into one Ion text value (one value per line)
    for row in rows:
        yield simpleion.dumps(row.asDict(), binary=False, omit_version_marker=True)


# Coalesce to one partition for a single output file, convert rows to Ion text and save
ion_rdd = df.coalesce(1).rdd.mapPartitions(rows_to_ion)
ion_rdd.saveAsTextFile(output_dir_ion)

print("Successfully written Ion data to S3:", output_dir_ion)

job.commit()

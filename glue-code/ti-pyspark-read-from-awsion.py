from awsglue.context import GlueContext
from pyspark.context import SparkContext
from awsglue.job import Job

# Initialize Spark and Glue contexts
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
job = Job(glueContext)

# Specify the S3 path to the Ion files.
# Run ti-pyspark-write-to-awsion.py first: it writes sample Ion data to this folder.
ion_path = "s3://ti-author-scripts/ti-author-glue-scripts/ti-glue-pyspark-scripts-outputs/ti-pyspark-write-to-awsion-outputs/ion/"

# Read the Ion files using a DynamicFrame (Ion is supported natively by Glue for reads)
dynamic_frame_ion = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [ion_path]},
    format="ion"
)

# Inspect the schema Glue inferred from the Ion data
print("Ion schema:")
dynamic_frame_ion.printSchema()

# Convert DynamicFrame to DataFrame to use Spark SQL functionalities
df_ion = dynamic_frame_ion.toDF()

print("Ion file preview:")
df_ion.show(5)
print("Row count:", df_ion.count())

job.commit()

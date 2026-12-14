from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Initialize Spark and Glue contexts
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# Athena tables are Glue Data Catalog tables: Athena and Glue share the same catalog.
# Any table you can query in Athena (database glue_db) can be read in a Glue job.

# ---------------------------------------------------------------
# Method 1: Read the table as a DynamicFrame from the Data Catalog
# ---------------------------------------------------------------
products_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="glue_db",
    table_name="products_csv"
)

print("Method 1 - Schema from the Data Catalog:")
products_dyf.printSchema()

products_df = products_dyf.toDF()
print("Method 1 - Preview:")
products_df.show(5)

# ---------------------------------------------------------------
# Method 2: Query the table with Spark SQL
# Requires the job parameter:  --enable-glue-datacatalog  true
# (In Glue Studio: Job details > "Use Glue Data Catalog as the Hive metastore")
# ---------------------------------------------------------------
sql_df = spark.sql("SELECT * FROM glue_db.products_csv LIMIT 5")
print("Method 2 - Spark SQL preview:")
sql_df.show()

# ---------------------------------------------------------------
# Method 3: Read only some partitions with a push-down predicate
# Only works on partitioned tables; Glue then lists just the matching S3 folders.
# Example (uncomment and change the table and partition column to match yours):
# ---------------------------------------------------------------
# partitioned_dyf = glueContext.create_dynamic_frame.from_catalog(
#     database="glue_db",
#     table_name="your_partitioned_table",
#     push_down_predicate="year == '2024'"
# )

job.commit()

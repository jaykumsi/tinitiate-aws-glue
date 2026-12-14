from pyspark.context import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
from awsglue.context import GlueContext
from awsglue.job import Job

# Initialize Spark and Glue contexts
sc = SparkContext.getOrCreate()
sc.setLogLevel("INFO")  # Set log level to INFO to monitor execution
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# ---------------------------------------------------------------
# Sample data: employees with a manager_id pointing to another row
# Alice is the top of the hierarchy (no manager)
# ---------------------------------------------------------------
data = [
    ("1", "Alice", None),
    ("2", "Bob", "1"),
    ("3", "Charlie", "2"),
    ("4", "David", "2"),
    ("5", "Eve", "3")
]
columns = ["employee_id", "name", "manager_id"]
employees = spark.createDataFrame(data, schema=columns)
employees.createOrReplaceTempView("employees")

print("Input Employees:")
employees.show(truncate=False)

# ---------------------------------------------------------------
# Method 1: Recursive (iterative) self joins
# Walk up the hierarchy one level per join: employee -> manager -> manager's manager ...
# ---------------------------------------------------------------
MAX_DEPTH = 3  # assuming a maximum hierarchy depth of 3

df = employees.select(
    col("employee_id"),
    col("name"),
    col("manager_id").alias("next_manager_id")
)

for i in range(1, MAX_DEPTH + 1):
    managers = employees.select(
        col("employee_id").alias(f"lvl{i}_id"),
        col("name").alias(f"manager_lvl_{i}"),
        col("manager_id").alias(f"lvl{i}_next")
    )
    df = (df.join(managers, col("next_manager_id") == col(f"lvl{i}_id"), "left_outer")
            .drop("next_manager_id", f"lvl{i}_id")
            .withColumnRenamed(f"lvl{i}_next", "next_manager_id"))

df = df.drop("next_manager_id").orderBy("employee_id")

print("Method 1 Output - Management chain using recursive joins:")
df.show(truncate=False)

# ---------------------------------------------------------------
# Method 1b: Level of each employee using an iterative loop
# Start at the root (no manager) and add one level per pass, like SQL's CONNECT BY / recursive CTE
# ---------------------------------------------------------------
level_df = employees.filter(col("manager_id").isNull()) \
    .select("employee_id", "name", "manager_id", lit(1).alias("level"))
current = level_df

while True:
    children = (employees.alias("e")
                .join(current.alias("c"), col("e.manager_id") == col("c.employee_id"), "inner")
                .select(col("e.employee_id"), col("e.name"), col("e.manager_id"),
                        (col("c.level") + 1).alias("level")))
    if children.rdd.isEmpty():
        break
    level_df = level_df.union(children)
    current = children

print("Method 1b Output - Level of each employee in the hierarchy:")
level_df.orderBy("level", "employee_id").show(truncate=False)

# ---------------------------------------------------------------
# Method 2: GraphFrames (BFS from the top manager to an employee)
# GraphFrames is NOT included in AWS Glue. To run this part, add to the job:
#   --extra-jars      s3://<your-bucket>/jars/graphframes-<version>.jar
#   --extra-py-files  s3://<your-bucket>/jars/graphframes-<version>.jar
# If the library is missing, this section is skipped.
# ---------------------------------------------------------------
try:
    from graphframes import GraphFrame

    vertices = employees.withColumnRenamed("employee_id", "id")
    # Edge direction: manager -> employee, so BFS can walk down from the top
    edges = employees.filter(col("manager_id").isNotNull()) \
        .selectExpr("manager_id as src", "employee_id as dst")

    g = GraphFrame(vertices, edges)
    results = g.bfs(fromExpr="id = '1'", toExpr="id = '5'")

    print("Method 2 Output - Path from Alice (1) to Eve (5) using GraphFrames BFS:")
    results.show(truncate=False)
except ImportError:
    print("GraphFrames library not found - skipping Method 2. See comments in the script for setup.")

job.commit()

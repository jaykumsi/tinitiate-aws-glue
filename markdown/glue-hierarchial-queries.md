# Hierarchical Queries with PySpark in AWS Glue

This document details a PySpark script designed to handle hierarchical data structures within AWS Glue, ideal for scenarios like organizational charts or nested relationships. The script demonstrates two distinct methods for constructing and exploring hierarchical relationships: recursive joins and graph processing using GraphFrames.


## Hierarchical queries Overview:
Hierarchical queries are used to handle data where rows have a parent-child relationship within the same table. These queries are common in SQL, particularly with the use of constructs like "CONNECT BY" in Oracle. In PySpark, however, there isn’t a built-in equivalent function, so these relationships must be handled programmatically.

Implementing hierarchical queries in PySpark usually involves using recursive joins or using graph theory libraries like GraphFrames

### Method 1: Recursive Joins
This method involves manually coding the logic to perform recursive joins to resolve parent-child relationships. This approach can be resource-intensive and tricky to manage for very deep or very large hierarchies.
### Method 2: Using GraphFrames
GraphFrames is a Spark package that extends DataFrames to support graph processing. With GraphFrames, you can manage complex relationships and perform recursive queries much more naturally.

## Prerequisites
Ensure proper configuration of IAM roles and S3 buckets and run necessary crawleras outlined here:
* [IAM Prerequisites](IAM-prerequisites.md)
* [S3 Data Generation](s3-data-generation.md)
* [Crawler Setup Instructions](set-up-instructions.md)
  
##  PySpark Script - [pyspark-hierarchical](../glue-code/ti-pyspark-hierarchical.py)
* Input Table: Sample data in dataframe
* Output Formats: Displays the result in cloudwatch logs

## Main Operations
### 1. Initializing Spark and Glue Contexts:
  * Objective: Configures the Spark and Glue contexts to ensure proper execution of operations with informative logging.
  * Implementation:
    ```python
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    sc = SparkContext.getOrCreate()
    sc.setLogLevel("INFO")
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    ```
### 2. Data Generation and Loading:
* Objective: Generate and load sample data into a DataFrame for processing.
* Implementation:
  ```python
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
  ```
### 3. Hierarchical Data Processing:
#### Method 1: Recursive Joins
* Objective: Utilize recursive self joins to simulate a hierarchical tree structure.
* Implementation:
  ```python
  MAX_DEPTH = 3  # assuming a maximum hierarchy depth of 3

  df = employees.select(col("employee_id"), col("name"),
                        col("manager_id").alias("next_manager_id"))

  # Each pass joins to the manager one level up and keeps that manager's manager_id for the next pass
  for i in range(1, MAX_DEPTH + 1):
      managers = employees.select(
          col("employee_id").alias(f"lvl{i}_id"),
          col("name").alias(f"manager_lvl_{i}"),
          col("manager_id").alias(f"lvl{i}_next"))
      df = (df.join(managers, col("next_manager_id") == col(f"lvl{i}_id"), "left_outer")
              .drop("next_manager_id", f"lvl{i}_id")
              .withColumnRenamed(f"lvl{i}_next", "next_manager_id"))

  df = df.drop("next_manager_id").orderBy("employee_id")
  ```
* Expected output:
  ```
  +-----------+-------+-------------+-------------+-------------+
  |employee_id|name   |manager_lvl_1|manager_lvl_2|manager_lvl_3|
  +-----------+-------+-------------+-------------+-------------+
  |1          |Alice  |null         |null         |null         |
  |2          |Bob    |Alice        |null         |null         |
  |3          |Charlie|Bob          |Alice        |null         |
  |4          |David  |Bob          |Alice        |null         |
  |5          |Eve    |Charlie      |Bob          |Alice        |
  +-----------+-------+-------------+-------------+-------------+
  ```
#### Method 1b: Hierarchy Level (like a recursive CTE / CONNECT BY LEVEL)
* Objective: Start from the root (employee with no manager) and add one level per pass until no more children are found.
* Implementation:
  ```python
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
  ```
* Expected output: Alice = 1, Bob = 2, Charlie and David = 3, Eve = 4.
#### Method 2: GraphFrames
* Objective: Leverage GraphFrames to analyze hierarchical structures using graph algorithms that uses "BFS Approach" from vertices and edges.
* Setup: GraphFrames is **not** included in AWS Glue. Download the GraphFrames jar that matches your Glue job's Spark version, upload it to S3, and add these job parameters:
  * `--extra-jars` = `s3://<your-bucket>/jars/graphframes-<version>.jar`
  * `--extra-py-files` = `s3://<your-bucket>/jars/graphframes-<version>.jar`
  
  If the library is missing, the script prints a message and skips Method 2.
* Implementation:
  ```python
  from graphframes import GraphFrame
  vertices = employees.withColumnRenamed("employee_id", "id")
  # Edge direction: manager -> employee, so BFS can walk down from the top
  edges = employees.filter(col("manager_id").isNotNull()) \
      .selectExpr("manager_id as src", "employee_id as dst")
  g = GraphFrame(vertices, edges)
  results = g.bfs(fromExpr="id = '1'", toExpr="id = '5'")
  results.show(truncate=False)
  ```
* Expected output: one row showing the path Alice → Bob → Charlie → Eve.
### 4. Output Display and Validation:
* Objective: Display and validate the results of the hierarchical queries directly in the console.
* Implemnetation:
  ```python
  print("Displaying results for Method 1:")
  df.show(truncate=False)
  print("Displaying results for Method 1b:")
  level_df.orderBy("level", "employee_id").show(truncate=False)
  print("Displaying results for Method 2:")
  results.show(truncate=False)
  ```

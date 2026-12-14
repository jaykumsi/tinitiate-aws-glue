# Reading Data from an Athena Table into a DataFrame
This guide shows how to read a table you can query in Amazon Athena from an AWS Glue PySpark job.

## How Athena and Glue share tables
Athena does not store tables itself. Every Athena table is a table in the **AWS Glue Data Catalog**: metadata (columns, types, S3 location, format) that points to files in S3. When a crawler creates `glue_db.products_csv`, both Athena and Glue jobs can use it.

A Glue job therefore does not go through Athena to read the table. It reads the catalog entry, then reads the S3 files directly.

## Objective:
- Read a catalog table as a DynamicFrame.
- Query the same table with Spark SQL.
- Read only selected partitions of a partitioned table.

## Prerequisites
* [IAM Prerequisites](IAM-prerequisites.md)
* [S3 Data Generation](s3-data-generation.md)
* [Crawler Setup Instructions](set-up-instructions.md)
- Input: Data Catalog table `glue_db.products_csv`. Check that it exists by running `SELECT * FROM glue_db.products_csv LIMIT 10` in Athena.
- Job parameter for Method 2: `--enable-glue-datacatalog` = `true`. In Glue Studio, open Job details and select "Use Glue Data Catalog as the Hive metastore".
- Output: Results in the CloudWatch logs.

## PySpark Script - [pyspark-read-from-athena-table](../glue-code/ti-pyspark-read-from-athena-table.py)

## Main Operations
### 1. Initializing Spark and Glue Contexts:
* Implementation:
  ```python
  from pyspark.context import SparkContext
  from awsglue.context import GlueContext
  from awsglue.job import Job

  sc = SparkContext.getOrCreate()
  glueContext = GlueContext(sc)
  spark = glueContext.spark_session
  job = Job(glueContext)
  ```

### 2. Method 1: Read from the Data Catalog as a DynamicFrame
* Objective: Use the table definition in the catalog. No S3 path or format is needed in the code.
* Implementation:
  ```python
  products_dyf = glueContext.create_dynamic_frame.from_catalog(
      database="glue_db",
      table_name="products_csv"
  )
  products_dyf.printSchema()
  products_df = products_dyf.toDF()
  products_df.show(5)
  ```

### 3. Method 2: Query with Spark SQL
* Objective: Write the same SQL you would write in Athena.
* Implementation:
  ```python
  sql_df = spark.sql("SELECT * FROM glue_db.products_csv LIMIT 5")
  sql_df.show()
  ```
* Note: Without `--enable-glue-datacatalog`, this fails with `Table or view not found`.

### 4. Method 3: Read Selected Partitions (push-down predicate)
* Objective: On a partitioned table, read only the S3 folders that match a filter instead of scanning the whole table.
* Implementation:
  ```python
  partitioned_dyf = glueContext.create_dynamic_frame.from_catalog(
      database="glue_db",
      table_name="your_partitioned_table",
      push_down_predicate="year == '2024'"
  )
  ```
* See [Data Partitioning](glue-s3-data-partitioning.md) for how partitioned tables are created.

### 5. Job Completion:
* Implementation:
  ```python
  job.commit()
  ```

## Athena vs Glue job: when to use which
| | Athena | Glue job |
|---|---|---|
| Best for | Ad hoc SQL queries and checking results | Repeatable ETL: transform and write data |
| Engine | Trino/Presto | Apache Spark |
| Billing | Per TB of data scanned | Per DPU-hour while the job runs |
| Writes data | CTAS / INSERT INTO only | Any format, any S3 location |

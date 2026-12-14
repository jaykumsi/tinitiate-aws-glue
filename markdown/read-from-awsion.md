# Reading Data from Amazon Ion files into a DataFrame
This guide shows how to read Amazon Ion files from S3 into an AWS Glue DynamicFrame and convert them to a Spark DataFrame.

Amazon Ion is a superset of JSON with richer types (timestamps, decimals, symbols) and both text and binary encodings. See [Writing AWS ION to S3](write-to-awsion.md) for an overview of the format.

## Objective:
- Format Handling: Read Ion data natively with AWS Glue (`format="ion"`).
- Data Transformation: Convert the DynamicFrame to a DataFrame for Spark processing.

## Prerequisites:
- Input Source: Ion files in S3. Run the [write to Ion](write-to-awsion.md) job first. It creates sample data in:
  * s3://ti-author-scripts/ti-author-glue-scripts/ti-glue-pyspark-scripts-outputs/ti-pyspark-write-to-awsion-outputs/ion/
- Output: DataFrame preview in the CloudWatch logs.
- No extra libraries are needed: Glue reads Ion natively.

## PySpark Script - [pyspark-read-from-awsion](../glue-code/ti-pyspark-read-from-awsion.py)

## Main Operations
### 1. Initializing Spark and Glue Contexts:
* Objective: Set up the Spark and AWS Glue contexts.
* Implementation:
  ```python
  from awsglue.context import GlueContext
  from pyspark.context import SparkContext
  from awsglue.job import Job

  sc = SparkContext.getOrCreate()
  glueContext = GlueContext(sc)
  job = Job(glueContext)
  ```

### 2. Reading Ion Data from S3:
* Objective: Load the Ion files into a DynamicFrame. Glue reads both text and binary Ion.
* Implementation:
  ```python
  ion_path = "s3://ti-author-scripts/ti-author-glue-scripts/ti-glue-pyspark-scripts-outputs/ti-pyspark-write-to-awsion-outputs/ion/"

  dynamic_frame_ion = glueContext.create_dynamic_frame.from_options(
      connection_type="s3",
      connection_options={"paths": [ion_path]},
      format="ion"
  )
  ```

### 3. Inspecting the Schema:
* Objective: Check the schema Glue inferred from the Ion records.
* Implementation:
  ```python
  dynamic_frame_ion.printSchema()
  ```

### 4. Converting to a DataFrame:
* Objective: Convert the DynamicFrame to a Spark DataFrame to use Spark SQL functions.
* Implementation:
  ```python
  df_ion = dynamic_frame_ion.toDF()
  df_ion.show(5)
  print("Row count:", df_ion.count())
  ```

### 5. Job Completion:
* Implementation:
  ```python
  job.commit()
  ```

## Expected Output
```
+---+-----------+------------+
|age|       city|        name|
+---+-----------+------------+
| 30|   New York|    John Doe|
| 25|Los Angeles|  Jane Smith|
| 35|    Chicago|Mike Johnson|
+---+-----------+------------+
```
Column order may differ.

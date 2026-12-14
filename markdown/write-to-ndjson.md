# Writing Data into NDJSON
This guide shows how to create sample data in AWS Glue and write it to S3 as NDJSON (Newline Delimited JSON), both uncompressed and gzip-compressed.

NDJSON stores **one JSON object per line**, with no surrounding array and no commas between records:
```json
{"name":"John Doe","age":30,"city":"New York"}
{"name":"Jane Smith","age":25,"city":"Los Angeles"}
{"name":"Mike Johnson","age":35,"city":"Chicago"}
```
This is the format Spark writes by default for JSON, which makes it easy to split, stream and process in parallel.

## Objective:
- Data Creation: Generate sample data using PySpark Row objects.
- Data Output: Write the data to S3 as standard NDJSON and gzip-compressed NDJSON.

## Prerequisites:
- Input Sources: Sample data in a Spark DataFrame (created inside the script).
- Output: S3 folders:
  * s3://ti-author-scripts/ti-author-glue-scripts/ti-glue-pyspark-scripts-outputs/ti-pyspark-write-to-ndjson-outputs/ndjson/
  * s3://ti-author-scripts/ti-author-glue-scripts/ti-glue-pyspark-scripts-outputs/ti-pyspark-write-to-ndjson-outputs/ndjson-gz/
- Replace the bucket name with your own bucket before running the job.

## PySpark Script - [Write to NDJSON](../glue-code/ti-pyspark-write-to-ndjson.py)

## Main Operations
### 1. Initializing Spark and Glue Contexts:
* Objective: Set up the Spark and AWS Glue contexts and the Glue job object.
* Implementation:
  ```python
  from awsglue.context import GlueContext
  from pyspark.context import SparkContext
  from awsglue.job import Job

  sc = SparkContext.getOrCreate()
  glueContext = GlueContext(sc)
  job = Job(glueContext)
  ```

### 2. Sample Data Creation:
* Objective: Create sample records with Row objects and convert them into a DataFrame.
* Implementation:
  ```python
  from pyspark.sql import Row
  data = [
      Row(name="John Doe", age=30, city="New York"),
      Row(name="Jane Smith", age=25, city="Los Angeles"),
      Row(name="Mike Johnson", age=35, city="Chicago")
  ]
  df = sc.parallelize(data).toDF()
  ```

### 3. DataFrame Coalescing:
* Objective: Reduce the DataFrame to a single partition so Spark writes a single output file instead of one file per partition.
* Implementation:
  ```python
  df_single = df.coalesce(1)
  ```
* Note: Use `coalesce(1)` only for small data. For large data it forces all rows through one executor.

### 4. Writing NDJSON to S3:
* Objective: Write the data as NDJSON, uncompressed and gzip-compressed.
* Implementation:
  ```python
  # Uncompressed NDJSON
  df_single.write.format("json").option("lineSep", "\n").save(output_dir_ndjson)

  # Gzip-compressed NDJSON (files end with .json.gz)
  df_single.write.format("json") \
      .option("compression", "gzip") \
      .option("lineSep", "\n") \
      .save(output_dir_ndjson_gz)
  ```
* Note: Spark's JSON writer already produces one record per line. `lineSep` makes the line separator explicit.
* Note: `save()` fails if the folder already exists. Use `.mode("overwrite")` to rerun the job on the same path.

### 5. Job Completion and Logging:
* Objective: Log the result and mark the job as complete.
* Implementation:
  ```python
  print("Successfully written NDJSON and gzip-compressed NDJSON to S3")
  job.commit()
  ```

## Verifying the Output
- Open the output folders in the S3 console. You should see a `part-00000-...json` file (and `.json.gz` in the gzip folder).
- Download the uncompressed file: each line is one complete JSON record.
- To read the data back, see [Reading from NDJSON](read-from-ndjson.md).

# Writing Data into Amazon Ion
This guide shows how to write a Spark DataFrame to S3 in the Amazon Ion format.

## What is Amazon Ion?
Amazon Ion is a data format developed by Amazon. It is a superset of JSON with:
- **Richer types**: timestamps, decimals, symbols, blobs and annotations, which plain JSON lacks.
- **Two encodings**: human-readable text and compact binary. Both hold the same data.
- **Self-describing records**: like JSON, each record carries its own field names.

Example Ion text:
```
{name: "John Doe", age: 30, city: "New York"}
```

## Important: Glue can read Ion, but cannot write it
AWS Glue supports `format="ion"` for **reading** only. There is no built-in Ion writer in Glue or Spark. To write Ion, this script uses the `amazon.ion` Python library and converts each row to Ion text itself.

## Objective:
- Data Creation: Generate sample data in a Spark DataFrame.
- Data Output: Convert each row to Ion text and write it to S3.

## Prerequisites:
- Job parameter so Glue installs the Ion library:
  * Key: `--additional-python-modules`
  * Value: `amazon.ion`
- Output: S3 folder:
  * s3://ti-author-scripts/ti-author-glue-scripts/ti-glue-pyspark-scripts-outputs/ti-pyspark-write-to-awsion-outputs/ion/
- Replace the bucket name with your own bucket before running the job.

## PySpark Script - [pyspark-write-to-awsion](../glue-code/ti-pyspark-write-to-awsion.py)

## Main Operations
### 1. Initializing Spark and Glue Contexts:
* Objective: Set up the Spark and AWS Glue contexts and import the Ion library.
* Implementation:
  ```python
  from awsglue.context import GlueContext
  from pyspark.context import SparkContext
  from awsglue.job import Job
  from amazon.ion import simpleion

  sc = SparkContext.getOrCreate()
  glueContext = GlueContext(sc)
  spark = glueContext.spark_session
  job = Job(glueContext)
  ```

### 2. Sample Data Creation:
* Objective: Create a small DataFrame to write.
* Implementation:
  ```python
  from pyspark.sql import Row
  data = [
      Row(name="John Doe", age=30, city="New York"),
      Row(name="Jane Smith", age=25, city="Los Angeles"),
      Row(name="Mike Johnson", age=35, city="Chicago")
  ]
  df = spark.createDataFrame(data)
  ```

### 3. Converting Rows to Ion Text:
* Objective: Turn each Spark Row into one Ion text value. `mapPartitions` runs the function once per partition on the executors.
* Implementation:
  ```python
  def rows_to_ion(rows):
      for row in rows:
          yield simpleion.dumps(row.asDict(), binary=False, omit_version_marker=True)
  ```
* Note: `omit_version_marker=True` stops the library from adding the `$ion_1_0` marker to every line.

### 4. Writing Ion to S3:
* Objective: Save the Ion text lines to S3 as a single file.
* Implementation:
  ```python
  ion_rdd = df.coalesce(1).rdd.mapPartitions(rows_to_ion)
  ion_rdd.saveAsTextFile(output_dir_ion)
  ```
* Note: `saveAsTextFile` fails if the folder already exists. Delete the folder in S3 before rerunning the job.

### 5. Job Completion:
* Implementation:
  ```python
  print("Successfully written Ion data to S3:", output_dir_ion)
  job.commit()
  ```

## Verifying the Output
- Open the output folder in S3 and download `part-00000`. Each line is one Ion record, such as `{name:"John Doe",age:30,city:"New York"}`.
- To read the data back into Glue, see [Reading from AWS ION](read-from-awsion.md).

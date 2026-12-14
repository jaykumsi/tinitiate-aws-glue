# S3 Data Generation
Most PySpark lessons in this course read their input from tables in the AWS Glue Data Catalog database **`glue_db`**. Each table points to files in an S3 folder. This page explains which tables you need, how to lay out your S3 bucket, and how to create the tables.

Complete [IAM Prerequisites](IAM-prerequisites.md) before you start.

## Step 1: Create a Bucket
Create an S3 bucket in **us-east-1** (see [S3](aws-s3.md)). Bucket names are global, so pick your own, for example `<your-name>-glue-data`.

In the steps below, replace `<your-bucket>` with your bucket name.

## Step 2: Upload the Source Files
A crawler names each table after the **folder** that holds the files. To get the table names the scripts expect, create one folder per table and upload that table's file(s) into it:

| S3 folder | Table created in `glue_db` | Used by |
|---|---|---|
| `s3://<your-bucket>/retail/products_csv/` | `products_csv` | Select, Joins, Multiple Joins, Set Operations, Repartition, Bucketing, Read from Athena |
| `s3://<your-bucket>/retail/categories_csv/` | `categories_csv` | Joins, Multiple Joins |
| `s3://<your-bucket>/retail/product_un_in/` | `product_un_in` | Set Operations |
| `s3://<your-bucket>/retail/purchase/` | `purchase` | Filtering, Distinct, Analytical, CTE, CTAS |
| `s3://<your-bucket>/retail/dispatch/` | `dispatch` | Date Formats, Multiple Joins |
| `s3://<your-bucket>/electric-vehicles/electric_vehicle_population_data_csv/` | `electric_vehicle_population_data_csv` | Order By, Group By, Having |
| `s3://<your-bucket>/electric-vehicles/electric_vehicles/` | `electric_vehicles` | Data Partitioning |

Rules for the folders:
- Put **only one table's files** in each folder. All files in a folder must have the same columns.
- CSV files must have a header row.
- Don't put files directly in `retail/` itself. They must go in a table subfolder.

The reading lessons ([CSV](read-from-csv.md), [JSON](read-from-json.md), [NDJSON](read-from-ndjson.md), [Parquet](read-from-parquet.md)) read S3 folders directly. They expect the customer billing data in these formats:
```
s3://<your-bucket>/customer-billing/csv/
s3://<your-bucket>/customer-billing/csv-gz/
s3://<your-bucket>/customer-billing/json/
s3://<your-bucket>/customer-billing/json-gz/
s3://<your-bucket>/customer-billing/ndjson/
s3://<your-bucket>/customer-billing/ndjson-gz/
s3://<your-bucket>/customer-billing/parquet/
s3://<your-bucket>/customer-billing/snappy-parquet/
```
> Your instructor will share the source data files for these folders.

You can upload files in the S3 console or with the AWS CLI:
```bash
aws s3 cp products.csv s3://<your-bucket>/retail/products_csv/products.csv
aws s3 cp ./retail/ s3://<your-bucket>/retail/ --recursive
```

## Step 3: Create the Glue Database
In the AWS Glue console, open **Data Catalog > Databases > Add database** and create a database named `glue_db`.

## Step 4: Create the Tables with Crawlers
You can do this in either of two ways.

**Option A – Console (recommended for first-time users).**
Follow [Crawler Setup Instructions](set-up-instructions.md). Point one crawler at `s3://<your-bucket>/retail/`, set the target database to `glue_db`, and run it. The crawler creates one table per subfolder.

**Option B – Python scripts.**
The [crawler-code](../crawler-code/) folder has one boto3 script per dataset (for example `product.py`, `purchase.py`, `dispatch_transactions.py`). Each script creates a crawler and starts it. Before you run a script, edit these values at the top of the file:
- `AWS_PROFILE` / `aws_profile` – your own AWS CLI profile name
- `role_name` – the ARN of **your** Glue IAM role
- `s3_input_path` – your bucket and folder from Step 2

## Step 5: Verify in Athena
Open Athena, select database `glue_db`, and run:
```sql
SHOW TABLES IN glue_db;
SELECT * FROM glue_db.products_csv LIMIT 10;
```
If the table shows rows, the PySpark scripts can read it. If the columns are named `col0, col1, ...`, the CSV file has no header row. Fix the file and run the crawler again.

## Output Locations
Scripts that write data (CTAS, partitioning, the write-to-* lessons) write to `s3://ti-author-scripts/...`. Change these paths to a folder in your own bucket, for example `s3://<your-bucket>/outputs/`, before you run them.

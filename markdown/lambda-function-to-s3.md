# Lambda Function to S3 Bucket
This lab builds a Lambda function that writes data to an S3 bucket. A second example reacts to files uploaded to S3.

## Prerequisites
- An S3 bucket, for example `my-lambda-bucket`. See [S3](aws-s3.md).
- Familiarity with [Lambda Functions Overview](lambda-function.md).

## Step 1: Create the Execution Role
Create an IAM role for Lambda (trusted entity: **Lambda**) with:
- The managed policy **AWSLambdaBasicExecutionRole** (for CloudWatch Logs)
- An inline policy that allows writing to your bucket only:
```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:PutObject", "s3:GetObject"],
    "Resource": "arn:aws:s3:::my-lambda-bucket/*"
  }]
}
```
See [IAM Best Practices for Lambda](iam-best-practices-lambda.md) for why the policy is this narrow.

## Step 2: Create the Function
Create a Python function, attach the role from Step 1, and add an **environment variable** `BUCKET_NAME` = `my-lambda-bucket`.

## Example 1: Write a CSV File to S3
```python
import os
import csv
import io
from datetime import datetime, timezone

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ["BUCKET_NAME"]


def lambda_handler(event, context):
    rows = event.get("rows", [
        {"emp_id": 1, "ename": "Alice", "salary": 60000},
        {"emp_id": 2, "ename": "Bob", "salary": 50000},
    ])

    # Build the CSV in memory (no need to write to /tmp)
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)

    # Use a timestamp in the key so each run creates a new file
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    key = f"lambda-output/employees_{ts}.csv"

    s3.put_object(Bucket=BUCKET, Key=key, Body=buffer.getvalue().encode("utf-8"),
                  ContentType="text/csv")

    print(f"Wrote {len(rows)} rows to s3://{BUCKET}/{key}")
    return {"statusCode": 200, "s3_path": f"s3://{BUCKET}/{key}"}
```
Test it with the console **Test** button and an empty event `{}`. Then open the bucket: the file is in `lambda-output/`.

## Example 2: Process Files When They Are Uploaded (S3 Trigger)
This function runs whenever a file lands in `incoming/`, and writes an uppercase copy to `processed/`.
```python
import urllib.parse
import boto3

s3 = boto3.client("s3")


def lambda_handler(event, context):
    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        # Keys in S3 events are URL-encoded (spaces arrive as '+')
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])

        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")

        out_key = key.replace("incoming/", "processed/", 1)
        s3.put_object(Bucket=bucket, Key=out_key, Body=body.upper().encode("utf-8"))
        print(f"Processed s3://{bucket}/{key} -> s3://{bucket}/{out_key}")
```
Add the trigger: open the function, choose **Add trigger > S3**, pick the bucket, and set:
- Event types: **All object create events**
- Prefix: `incoming/`

> **Warning – avoid infinite loops.** If a function writes back to the same prefix that triggers it, every output file triggers the function again, and you will be billed for each run. Always use a trigger **prefix** (`incoming/`) that differs from the output prefix (`processed/`), or write to a different bucket.

Test it by uploading a text file to `incoming/`. Check `processed/` and the function's CloudWatch logs.

## Connecting to Glue
The same S3-trigger pattern starts ETL pipelines: a Lambda function can call `boto3.client("glue").start_job_run(JobName="my-glue-job")` or `start_crawler(Name="my-crawler")` when new data arrives. For an example, see the partition handler in [crawler_create_partition_hr_emp_data.py](../crawler-code/crawler_create_partition_hr_emp_data.py).

## Troubleshooting
| Error | Fix |
|---|---|
| `AccessDenied` on `PutObject` | Check the execution role's policy and resource ARN (it must end in `/*`) |
| `NoSuchKey` in the trigger function | The key wasn't URL-decoded. Use `unquote_plus`. |
| `Task timed out after 3.00 seconds` | Increase the timeout under Configuration > General |
| `KeyError: 'BUCKET_NAME'` | The environment variable isn't set |

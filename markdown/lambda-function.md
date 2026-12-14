# Lambda Functions Overview

## What is a Lambda Function?
A Lambda function is a piece of code that AWS runs for you when an **event** happens. You don't manage servers: you upload code, pick a runtime (such as Python), and AWS runs it on demand, scaling from zero to thousands of copies.

## Anatomy of a Python Lambda Function
```python
import json

def lambda_handler(event, context):
    # event   : the input data (a dict). Its shape depends on what triggered the function.
    # context : runtime information (request id, remaining time, memory limit, ...)
    name = event.get("name", "World")
    print(f"Request id: {context.aws_request_id}")   # print() output goes to CloudWatch Logs
    return {
        "statusCode": 200,
        "body": json.dumps({"message": f"Hello, {name}!"})
    }
```
- **Handler**: The function Lambda calls. The default is `lambda_function.lambda_handler`, meaning file `lambda_function.py`, function `lambda_handler`.
- **event**: The input. A test event in the console, an S3 notification or an API Gateway request all arrive here.
- **context**: Information about the current invocation. `context.get_remaining_time_in_millis()` tells you how long until the timeout.
- **Return value**: Sent back to the caller for synchronous calls, such as API Gateway or a direct invoke.

## Configuration
| Setting | What it controls | Default |
|---|---|---|
| Runtime | Language and version (for example Python 3.x) | – |
| Memory | 128 MB – 10,240 MB. CPU scales with memory. | 128 MB |
| Timeout | Maximum run time per invocation, up to 15 minutes | 3 seconds |
| Execution role | IAM role the function uses to call other AWS services | – |
| Environment variables | Key/value settings read with `os.environ` | – |
| Ephemeral storage (`/tmp`) | Scratch disk, 512 MB – 10,240 MB | 512 MB |
| Layers | Shared libraries attached to the function. See [Lambda Layers](lambda-layers.md). | – |

## Creating and Deploying a Function (Console)
1. Open **Lambda > Functions > Create function**.
2. Choose **Author from scratch**, enter a name, and select a Python runtime.
3. Under **Permissions**, create a new role with basic Lambda permissions, or pick an existing role.
4. Click **Create function**, paste your code in the editor, and click **Deploy**.
5. Open the **Test** tab, create a test event (for example `{"name": "Student"}`), and click **Test**.
6. Open **Monitor > View CloudWatch logs** to see the `print()` output.

## Deploying from the CLI
```bash
zip function.zip lambda_function.py
aws lambda update-function-code --function-name my-function --zip-file fileb://function.zip
aws lambda invoke --function-name my-function --payload '{"name":"Student"}' \
    --cli-binary-format raw-in-base64-out response.json
cat response.json
```

## Event Sources and Invocation Types
| Invocation type | Examples | Behaviour |
|---|---|---|
| Synchronous | API Gateway, direct `invoke`, console Test | Caller waits for the result |
| Asynchronous | S3 events, SNS, EventBridge schedules | Lambda queues the event and retries on error (2 retries by default) |
| Polling (event source mapping) | SQS, Kinesis, DynamoDB Streams | Lambda reads batches of records from the source |

## Cold Starts
The first call to a new copy of the function must start a fresh environment (a **cold start**), which adds latency. Later calls reuse the warm environment. Put setup code such as creating boto3 clients **outside** the handler so it runs once per environment:
```python
import boto3
s3 = boto3.client("s3")          # runs once per cold start

def lambda_handler(event, context):
    return s3.list_buckets()["Buckets"][0]["Name"]   # runs on every call
```

## Next Steps
- Secure your function: [IAM Best Practices for Lambda](iam-best-practices-lambda.md)
- Write data to S3: [Lambda Function to S3 Bucket](lambda-function-to-s3.md)

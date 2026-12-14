# IAM Best Practices for Lambda
Two kinds of permissions apply to every Lambda function:

| | Execution role | Resource-based policy |
|---|---|---|
| Answers | What can **the function** do? | Who can **invoke** the function? |
| Example | Read from S3, write logs to CloudWatch | Allow S3 or API Gateway to call the function |
| Where | IAM role attached to the function | Lambda > Configuration > Permissions |

See [Identity Access Management](aws-iam.md) for IAM basics.

## 1. Give Each Function Its Own Execution Role
Don't share one powerful role across many functions. One role per function keeps permissions small and makes CloudTrail logs easy to follow.

The role's **trust policy** must allow Lambda to assume it:
```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": { "Service": "lambda.amazonaws.com" },
    "Action": "sts:AssumeRole"
  }]
}
```

## 2. Grant Least Privilege
Allow only the actions and resources the function needs.

**Avoid:**
```json
{ "Effect": "Allow", "Action": "s3:*", "Resource": "*" }
```

**Prefer:**
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject"],
      "Resource": "arn:aws:s3:::my-bucket/lambda-output/*"
    },
    {
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "arn:aws:logs:*:*:*"
    }
  ]
}
```
The managed policy **AWSLambdaBasicExecutionRole** covers the CloudWatch Logs permissions.

## 3. Restrict Who Can Invoke the Function
When you add a trigger, Lambda adds a resource-based policy. Include `SourceArn` and `SourceAccount` so that only **your** bucket can trigger the function:
```bash
aws lambda add-permission \
  --function-name my-function \
  --statement-id s3-invoke \
  --action lambda:InvokeFunction \
  --principal s3.amazonaws.com \
  --source-arn arn:aws:s3:::my-bucket \
  --source-account 123456789012
```

## 4. Never Put Credentials in Code
- **Don't** hard-code access keys or call `boto3.Session(profile_name=...)` in a Lambda function. The function receives temporary credentials from its execution role automatically.
- Store secrets such as database passwords in **AWS Secrets Manager** or **SSM Parameter Store** and read them at runtime:
  ```python
  import boto3
  secret = boto3.client("secretsmanager").get_secret_value(SecretId="my-db-secret")["SecretString"]
  ```
- Environment variables are fine for non-secret settings like bucket names. They are encrypted at rest, but anyone with `lambda:GetFunctionConfiguration` permission can read them.

## 5. Use Permission Boundaries for Teams
A **permissions boundary** sets the maximum permissions a role can ever have. If students or developers can create their own Lambda roles, attach a boundary so that no role they create can exceed it.

## 6. Review and Monitor
- **IAM Access Analyzer** can generate a least-privilege policy from a function's real activity in CloudTrail.
- In the IAM console, the **Last accessed** tab shows unused permissions you can remove.
- Turn on **CloudTrail** to audit who changed or invoked functions.

## Checklist
- [ ] One execution role per function
- [ ] No `*` actions or resources unless unavoidable
- [ ] Invoke permissions limited with `SourceArn` / `SourceAccount`
- [ ] No access keys in code or environment variables
- [ ] Secrets in Secrets Manager or Parameter Store

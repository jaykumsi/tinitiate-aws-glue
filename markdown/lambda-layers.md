# Lambda Layers

## What is a Layer?
A **layer** is a .zip archive of libraries, custom code or data that you attach to Lambda functions. Lambda extracts it into `/opt` when the function starts.

Why use layers:
- **Reuse**: Share one copy of a library (for example `pandas` or `requests`) across many functions.
- **Smaller deployments**: Your function zip contains only your code, so you can still edit it in the console.
- **Separation**: Update shared code once by publishing a new layer version.

Limits: up to **5 layers** per function, and the function plus all its layers must be at most **250 MB unzipped**.

## Folder Structure for Python
Python layers must put packages under a `python/` folder. Lambda adds `/opt/python` to the import path:
```
my-layer.zip
└── python/
    ├── requests/
    ├── urllib3/
    └── ...
```

## Creating a Layer
### 1. Install the packages into a `python/` folder
Packages with compiled code (pandas, numpy) must be built for Linux. Use the `--platform` options so pip downloads Linux wheels even on Windows or Mac:
```bash
mkdir python
pip install requests -t python/ \
    --platform manylinux2014_x86_64 --only-binary=:all: --python-version 3.12
```
Set `--python-version` to match your function's runtime.

### 2. Zip it
```bash
zip -r my-layer.zip python
```
On Windows you can use **Send to > Compressed (zipped) folder** on the `python` folder.

### 3. Publish the layer
```bash
aws lambda publish-layer-version \
    --layer-name requests-layer \
    --zip-file fileb://my-layer.zip \
    --compatible-runtimes python3.12 \
    --compatible-architectures x86_64
```
You can also use the console: **Lambda > Layers > Create layer**, then upload the zip. Each publish creates a new, numbered **version**. Versions cannot be changed after publishing.

### 4. Attach it to a function
Console: open the function, scroll to **Layers**, and click **Add a layer > Custom layers**. Choose the layer and version.

CLI:
```bash
aws lambda update-function-configuration \
    --function-name my-function \
    --layers arn:aws:lambda:us-east-1:123456789012:layer:requests-layer:1
```
Note: `--layers` replaces the whole list, so include every layer the function needs.

### 5. Use it in your code
```python
import requests   # found in /opt/python, from the layer

def lambda_handler(event, context):
    return requests.get("https://checkip.amazonaws.com").text
```

## AWS-Provided Layers
- **AWS SDK for pandas (awswrangler)**: AWS publishes a public layer with pandas, numpy, pyarrow and awswrangler. In the console, choose **Add a layer > AWS layers**.
- **boto3** is already included in the Python runtime, so you don't need a layer for it. You only need one if you require a newer version than the runtime ships.

## Common Errors
| Error | Cause |
|---|---|
| `No module named 'xyz'` | Packages are not under `python/` in the zip, or the layer isn't attached |
| `invalid ELF header` / `cannot open shared object file` | Packages were built on Windows or Mac. Rebuild with `--platform manylinux2014_x86_64`. |
| `Unzipped size must be smaller than 262144000 bytes` | The 250 MB limit was exceeded. Use a container image instead. |

import boto3
import zipfile
import os
import sys
import subprocess
import logging
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()  # Load variables from .env into environment

# Setup logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filename="log_trigger.log",  # Log to a file
    filemode="a"
)
logger = logging.getLogger(__name__)

# Read command-line arguments
if len(sys.argv) < 3:
    print("Usage: python DBT_execution_pipeline.py <PROJECT_NAME> <BUCKET_NAME>")
    sys.exit(1)

project_name = sys.argv[2] 
BUCKET_NAME =  sys.argv[1] 
commands = sys.argv[3:] if len(sys.argv) > 3 else ["run"]  # Commands are optional, default to "run"

zip_filename = f"{project_name}.zip"

# Config
S3_KEY = f"dbtproject/{zip_filename}"  # or make dynamic
LOCAL_ZIP_PATH = zip_filename          
EXTRACT_PATH = f"./{project_name}"

# AWS Setup
session = boto3.Session(
    aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
    aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'],
    region_name='ap-south-1'
)
s3 = session.client('s3')

# Step 1: Download ZIP from S3
print("Downloading to:", os.path.abspath(LOCAL_ZIP_PATH))
try:
    with open(LOCAL_ZIP_PATH, 'wb') as f:
        s3.download_fileobj(BUCKET_NAME, S3_KEY, f)
    if os.path.getsize(LOCAL_ZIP_PATH) == 0:
        raise ValueError("Downloaded file is empty.")
#  print(f"✅ Download complete. File size: {os.path.getsize(LOCAL_ZIP_PATH)} bytes")
    print(f" Download complete. File size: {os.path.getsize(LOCAL_ZIP_PATH)} bytes")

except Exception as e:
    print(f" Error downloading from S3: {e}")

# Step 2: Unzip
print("Extracting DBT project...")
with zipfile.ZipFile(LOCAL_ZIP_PATH, 'r') as zip_ref:
    zip_ref.extractall(EXTRACT_PATH)


# Step 3: Run DBT commands
print("Running DBT project...")
os.chdir(EXTRACT_PATH)

# Optional: Show dbt version
subprocess.run(["dbt", "--version"])

# Run the DBT project
for command in commands:
    print(f"Running dbt command: {command}")
    result = subprocess.run(["dbt", command], capture_output=True, text=True)

    print("DBT Output:")
    print(result.stdout)

if result.returncode != 0:
    print(f"DBT command '{command}' failed:")
    print(result.stderr)
else:
    print("DBT run '{command}' completed successfully!")
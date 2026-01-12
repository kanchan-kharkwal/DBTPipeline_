import boto3
import zipfile
import os
import sys
import subprocess
import logging
import asyncio
import websockets
import json
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()  # Load variables from .env into environment

# # Read command-line arguments
# if len(sys.argv) < 3:
#     print("Usage: python DBT_execution_pipeline.py <PROJECT_NAME> <BUCKET_NAME>")
#     sys.exit(1)

# AWS Setup
session = boto3.Session(
    aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
    aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'],
    region_name='ap-south-1'
)
s3 = session.client('s3')

async def receiver():
    async with websockets.connect("ws://localhost:8760") as websocket:
        await websocket.send("receiver")  
        print("Connected and waiting for triggers...")

        async def handle_incoming():
        
            while True:
                try:
                    message = await websocket.recv()
                    print(f"Receiver activated by trigger: {message}")
                    
                    data = json.loads(message)
                    BUCKET_NAME = data["bucket_name"]
                    project_name = data["project_name"]
                    commands = data.get("commands", ["run"])  # Defaults to ["run"]
                    job_id = data["job_id"]

                    zip_filename = f"{project_name}.zip"
                    S3_KEY = f"dbtproject/{zip_filename}" 
                    LOCAL_ZIP_PATH = zip_filename          
                    EXTRACT_PATH = f"./{project_name}"
                    
                    # Step 1: Download ZIP from S3
                    print("Downloading to:", os.path.abspath(LOCAL_ZIP_PATH))
                    try:
                        with open(LOCAL_ZIP_PATH, 'wb') as f:
                            s3.download_fileobj(BUCKET_NAME, S3_KEY, f)
                        if os.path.getsize(LOCAL_ZIP_PATH) == 0:
                            raise ValueError("Downloaded file is empty.")
                        print(f" Download complete. File size: {os.path.getsize(LOCAL_ZIP_PATH)} bytes")

                    except Exception as e:
                        print(f" Error downloading from S3: {e}")
                        continue

                    # Step 2: Unzip
                    print("Extracting DBT project...")
                    with zipfile.ZipFile(LOCAL_ZIP_PATH, 'r') as zip_ref:
                        zip_ref.extractall(EXTRACT_PATH)


                    # Step 3: Run DBT commands
                    print("Running DBT project...")
                    # os.chdir(EXTRACT_PATH) #working directory is changed for future use as well can cause error

                    # Optional: Show dbt version
                    subprocess.run(["dbt", "--version"])

                    # Run the DBT project
                    for command in commands:
                        print(f"Running dbt command: {command}")
                        result = subprocess.run(["dbt", command], capture_output=True, text=True, cwd=EXTRACT_PATH)
                        print("DBT Output:")
                        print(result.stdout)

                    if result.returncode != 0:
                        print(f"DBT command '{command}' failed:")
                        print(result.stderr)
                    else:
                        print("DBT run '{command}' completed successfully!")
                        response = {
                                    "status": "completed"  if result and result.returncode == 0 else "failed",
                                    "job_id": data["job_id"]
                                }
                        await websocket.send(json.dumps(response))
                        print(f"Sent task completion for job {data['job_id']}")
                
                except Exception as e:
                    print(f"Receiver error: {e}")
                    break

        await handle_incoming()

asyncio.run(receiver())
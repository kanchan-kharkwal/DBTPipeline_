from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import subprocess, asyncio
import logging
from typing import List
import shutil
import websockets
import json

# Setup logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filename="log_trigger.log",  # Log to a file
    filemode="a"
)
logger = logging.getLogger(__name__)
app = FastAPI()

class DBTRequest(BaseModel):
    bucket_name: str
    project_name: str
    commands: list[str] | None = None  # Optional, e.g., "run" or "run test"

# # 
# @app.get("/debug-dbt-path")
# def debug_dbt_path():
#     import shutil
#     dbt_path = shutil.which("dbt")
#     return {"dbt_path": dbt_path, "env_path": os.environ.get("PATH")}

@app.get("/")
def root():
    logger.info("Health check called.")
    return {"message": "DBT Trigger API is running!"}

# Send a message to WebSocket server
async def send_message_to_ws(message: dict, timeout: int =120):
    uri = "ws://localhost:8765"  # WebSocket server address
    try:
        async with websockets.connect(uri) as websocket:
            await websocket.send(json.dumps(message))
            
            logger.info(f"Message sent to WebSocket server: {message}")
            while True:
                try:
                    response = await asyncio.wait_for(websocket.recv(), timeout=timeout)
                    response_data = json.loads(response)
                    logger.info(f"Received from WebSocket server: {response}")
                    
                    # Check if the job is completed
                    if response_data.get("status") == "completed":
                        logger.info(f"Job {response_data['job_id']} completed successfully")
                        return response_data  # Job completed, exit loop

                    # Optionally log queued/failed states for debugging
                    logger.info(f"Job {response_data['job_id']} status: {response_data['status']}")
                    # return {"status": "in_progress", "job_id": response_data['job_id']}

                except asyncio.TimeoutError:
                    logger.error(f"Timed out waiting for response from WebSocket server")
                    # return {"status": "timeout", "message": "WebSocket server took too long to respond."}
    
    except Exception as e:
        logger.error(f"Error connecting to WebSocket server: {e}")
        return {"status": "error", "message": str(e)}
 

@app.post("/trigger-dbt")
async def trigger_dbt(req: DBTRequest):
    logger.info(f"Triggering DBT for project: {req.project_name}, bucket: {req.bucket_name}")
    logger.info(f"Commands to execute: {req.commands}")

    try:
    # Prepare the full message
        message_data = {
            "project_name": req.project_name,
            "bucket_name": req.bucket_name,
            "commands": req.commands or ["run"]  # Default to "dbt run" if not provided
        }
         # Wait for DBT job to complete
        dbt_response = await send_message_to_ws(message_data)

        if dbt_response.get("status") == "completed":
            return {"status": "success", "message": f"Triggered DBT for project {req.project_name}"}
        raise HTTPException(status_code=500, detail="DBT job did not complete successfully.")

    except Exception as e:
        logger.exception(f"Exception occurred while executing ")
        raise HTTPException(status_code=500, detail=str(e))
        
    # return {
    #     "status": "success",
    #     "results": results
    # }

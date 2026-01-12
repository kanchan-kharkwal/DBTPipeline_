from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import subprocess, asyncio, logging, uuid
from typing import List
import shutil
import websockets
import json

# Setup logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filename="fastapi_trigger.log",
    filemode="a"
)
logger = logging.getLogger(__name__)
app = FastAPI()

class DBTRequest(BaseModel):
    bucket_name: str
    project_name: str
    commands: List[str] | None = None  # Optional DBT commands

@app.get("/")
def root():
    logger.info("Health check called.")
    return {"message": "DBT Trigger API is running!"}

# Function to send message and wait for completion
async def send_to_ws(message: dict, timeout: int = 120):
    try:
        async with websockets.connect("ws://localhost:8760") as websocket:
            await websocket.send("sender")
            await websocket.send(json.dumps(message))
            logger.info(f"Message sent to WebSocket server: {message}")

            while True:
                try:
                    response = await asyncio.wait_for(websocket.recv(), timeout=timeout)
                    response_data = json.loads(response)
                    logger.info(f"Received from WebSocket server: {response}")

                    if response_data.get("status") == "completed" and response_data.get("job_id") == message["job_id"]:
                        logger.info(f"Job {response_data['job_id']} completed successfully")
                        return response_data

                except asyncio.TimeoutError:
                    logger.error("Timed out waiting for response from WebSocket server")
                    return {"status": "timeout", "message": "No response from WebSocket server in time."}

    except Exception as e:
        logger.error(f"Error connecting to WebSocket server: {e}")
        return {"status": "error", "message": str(e)}

@app.post("/trigger-dbt")
async def trigger_dbt(req: DBTRequest):
    logger.info(f"Triggering DBT for project: {req.project_name}, bucket: {req.bucket_name}")
    logger.info(f"Commands to execute: {req.commands}")

    try:
        job_id = f"job_{uuid.uuid4().hex[:8]}"  # Unique job ID
        message_data = {
            "job_id": job_id,
            "bucket_name": req.bucket_name,
            "project_name": req.project_name,
            "commands": req.commands or ["run"]
        }

        dbt_response = await send_to_ws(message_data)  #message is dictionary 
        # dbt_response = await send_to_ws(json.dumps(message_data)) here string 

        if dbt_response.get("status") == "completed":
            return {
                "status": "success",
                "message": f"Triggered DBT and completed for project {req.project_name}",
                "job_id": job_id
            }

        raise HTTPException(status_code=500, detail="DBT job did not complete successfully.")

    except Exception as e:
        logger.exception("Exception occurred while triggering DBT")
        raise HTTPException(status_code=500, detail=str(e))
 
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel
import subprocess
import logging
import shutil
import asyncio

# Setup logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filename="dbt_trigger.log",  # Log to a file
    filemode="a"
)
logger = logging.getLogger(__name__)

app = FastAPI()

# WebSocket manager to handle connections
class WebSocketManager:
    def __init__(self):
        self.active_connections = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def send_personal_message(self, message: str, websocket: WebSocket):
        await websocket.send_text(message)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            await connection.send_text(message)

manager = WebSocketManager()

class DBTRequest(BaseModel):
    bucket_name: str
    project_name: str
    commands: list[str] | None = None  # Optional, e.g., "run" or "run test"


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            # Keep WebSocket open to receive messages
            data = await websocket.receive_text()
            logger.info(f"Message from client: {data}")
            await manager.send_message("Message received", websocket)
            
    except WebSocketDisconnect:
        manager.disconnect(websocket)
        logger.info("Client disconnected")

# # full path to the dbt executable (if found).
# @app.get("/debug-dbt-path")
# def debug_dbt_path():
#     import shutil
#     dbt_path = shutil.which("dbt")
#     return {"dbt_path": dbt_path, "env_path": os.environ.get("PATH")}

@app.get("/")
def root():
    logger.info("Health check called.")
    return {"message": "DBT Trigger API is running!"}

@app.post("/trigger-dbt")
async def trigger_dbt(req: DBTRequest):
    logger.info(f"Triggering DBT for project: {req.project_name}, bucket: {req.bucket_name}")
    logger.info(f"Commands to execute: {req.commands}")

    results = []

    # command = ["python", "DBT_execution_pipeline.py", req.bucket_name, req.project_name]
    # if req.commands:
    #     command.extend(req.commands.split())

    for cmd in req.commands or []:
        dbt_path = shutil.which("dbt")
        if not dbt_path:
            raise HTTPException(status_code=500, detail="DBT executable not found in PATH.")
        full_command = ["dbt"] + cmd.split()[1:] 

        logger.info(f"Executing command: {' '.join(full_command)}")

        try:
            # result = subprocess.run(full_command, capture_output=True, text=True)
            # manager.broadcast(f"Command succeeded: {' '.join(full_command)}\nOutput: {result.stdout}")

            process = await asyncio.create_subprocess_exec( *full_command, stdout=asyncio.subprocess.PIPE,  stderr=asyncio.subprocess.PIPE)

           # Stream stdout
            while True:
                line = await process.stdout.readline()
                if not line:
                    break
                decoded_line = line.decode().strip()
                await manager.broadcast(f"STDOUT: {decoded_line}")

            # Capture any remaining stderr
            stderr = await process.stderr.read()
            if stderr:
                decoded_err = stderr.decode().strip()
                await manager.broadcast(f"STDERR: {decoded_err}")
                logger.error(f"DBT command error: {decoded_err}")

            await process.wait()

            logger.info(f"Command succeeded: {' '.join(full_command)}")

            results.append( {
                "status": "success",
                "output": "Command completed"
            })

        except subprocess.CalledProcessError as e:
            await manager.broadcast(f"Exception: {str(e)}")
            logger.exception("Command execution failed")
            raise HTTPException(status_code=500, detail=f"Command failed: {str(e)}")

     
    return {
        "status": "success",
        "results": results
    }

# server.py
# curl -X POST http://localhost:8090/trigger_dbt -H "Content-Type: application/json" -d "{ \"bucket_name\": \"dbtglue\", \"project_name\": \"dbt_core_1\", \"commands\": [\"run\"] }"

import asyncio
import websockets
import json
from collections import deque

connected_senders = set()
available_receivers = set()
job_to_sender = {}  
pending_jobs = deque()
busy_receivers = {}

async def handler(websocket):
    print(f"New connection: {websocket.remote_address}")
    
    # Receive initial role
    try:
        role = await websocket.recv()
        print(f"Client {websocket.remote_address} identified as {role}")
        
        if role == "sender":
            connected_senders.add(websocket)
        elif role == "receiver":
            available_receivers.add(websocket)
        else:
            print("Invalid role, closing connection.")
            await websocket.close()
            return

    
        async for message in websocket:
            print(f"Received message from {role}: {message}")
            data = json.loads(message)

            if role == "sender":
                # Save sender for this job
                job_id = data.get("job_id")
                if not job_id:
                    print("Sender must include job_id.")
                    continue
                job_to_sender[job_id] = websocket

                # Send to all receivers
                if available_receivers:
                    receiver = available_receivers.pop()
                    busy_receivers[receiver] = job_id
                    try:
                        await receiver.send(json.dumps(data))
                        print(f"Assigned job {job_id} to receiver {receiver.remote_address}")

                        print(f"Waiting for receiver to process job {job_id}")

                        # while True:
                        #     receiver_response = await receiver.recv()
                        #     receiver_data = json.loads(receiver_response)
                        #     if receiver_data.get("job_id") == job_id:
                        #         await websocket.send(receiver_response)
                        #         print(f"Sent job {job_id} result to sender")
                        #         break
                    except Exception as e:
                        print(f"Failed to send to receiver: {e}")
                        # Receiver failed; retry assignment
                        busy_receivers.pop(receiver, None)
                        available_receivers.add(receiver)  # try again later

                else:
                    print(f"No receivers available. Queuing job {job_id}")
                    pending_jobs.append((job_id, data))

            elif role == "receiver":
                # Send result back to the corresponding sender
                job_id = data.get("job_id")
                if not job_id:
                    print("Receiver message missing job_id.")
                    continue
                sender_ws = job_to_sender[job_id]

                if sender_ws:
                    try:
                        await sender_ws.send(json.dumps(data))
                        print(f"Sent job {job_id} completion to sender")
                    except Exception as e:
                        print(f"Error sending to sender: {e}")
                        connected_senders.discard(sender_ws)  
                else:
                    print(f"No sender found for job {job_id}") 
                 # Mark receiver as available again

                if websocket in busy_receivers:
                    busy_receivers.pop(websocket, None)
                    # available_receivers.add(websocket)
                
                if pending_jobs:
                    next_job_id, next_job_data = pending_jobs.popleft()
                    job_to_sender[next_job_id] = job_to_sender.get(next_job_id)  # Ensure sender mapping exists
                    busy_receivers[websocket] = next_job_id
                    try:
                        await websocket.send(json.dumps(next_job_data))
                        print(f"Assigned queued job {next_job_id} to receiver {websocket.remote_address}")
                    except Exception as e:
                        print(f"Failed to send queued job to receiver: {e}")
                        pending_jobs.appendleft((next_job_id, next_job_data))  # requeue
                        available_receivers.add(websocket)
                else:
                    available_receivers.add(websocket)
 
 

    except Exception as e:
        print(f"Connection error: {e}")
    finally:
        print(f"Connection closed: {websocket.remote_address}")
        connected_senders.discard(websocket)
        if websocket in available_receivers:
            available_receivers.discard(websocket)
        if websocket in busy_receivers:
            busy_receivers.pop(websocket, None)
        # if role == "sender":
        #     connected_senders.discard(websocket)
        # elif role == "receiver":
        #     available_receivers.discard(websocket)
        # print(f"Connection closed: {websocket.remote_address}")

async def start_server():
    server = await websockets.serve(handler, "localhost", 8760)
    print("WebSocket server started on ws://localhost:8760")
    await server.wait_closed()

asyncio.run(start_server())
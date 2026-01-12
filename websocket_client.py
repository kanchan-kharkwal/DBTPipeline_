# simple_websocket_client.py

import asyncio
import websockets

async def hello():
    uri = "ws://localhost:8765"
    async with websockets.connect(uri) as websocket:
        while True:
            message = input("You: ")
            await websocket.send(message)

            response = await websocket.recv()
            print(f"Server: {response}")

if __name__ == "__main__":
    asyncio.run(hello())

import websocket
import threading
import time

def on_message(ws, message):
    print(f"→ {message}")

def on_error(ws, error):
    print(f"Error: {error}")

def on_close(ws, close_status_code, close_msg):
    print("WebSocket closed")

def on_open(ws):
    print("✅ WebSocket connection opened")

# Start listener thread
ws = websocket.WebSocketApp(
    "ws://127.0.0.1:8080/ws",
    on_message=on_message,
    on_error=on_error,
    on_close=on_close,
    on_open=on_open
)

thread = threading.Thread(target=ws.run_forever)
thread.start()

# You can then trigger the pipeline via Swagger or `curl`:
# curl -X POST "http://127.0.0.1:8000/trigger-dbt" -H "Content-Type: application/json" -d "{\"bucket_name\": \"bucket1\", \"project_name\": \"proj1\", \"commands\": [\"dbt run\"]}"

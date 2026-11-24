
import websocket
import json
import time
import uuid

URL = "wss://lbkperpws.lbank.com/ws"

print("LBANK FUTURES WS HEARTBEAT TEST", flush=True)

ws = None

try:
    ws = websocket.create_connection(URL, timeout=10)

    print("CONNECTED:", ws.connected, flush=True)

    ping_id = str(uuid.uuid4())

    payload = {
        "action": "ping",
        "ping": ping_id
    }

    print("SENDING:", json.dumps(payload), flush=True)
    ws.send(json.dumps(payload))

    ws.settimeout(8)

    try:
        response = ws.recv()
        print("SERVER RESPONSE:", response, flush=True)

        try:
            data = json.loads(response)

            if data.get("pong") == ping_id:
                print("PING PONG: SUCCESS", flush=True)
            else:
                print("PING PONG: RESPONSE RECEIVED", flush=True)

        except Exception:
            print("RESPONSE IS NOT JSON", flush=True)

    except websocket.WebSocketTimeoutException:
        print("NO PONG RESPONSE", flush=True)

except Exception as e:
    print("ERROR:", type(e).__name__, str(e), flush=True)

finally:
    if ws:
        ws.close()
        print("CONNECTION CLOSED", flush=True)

print("TEST FINISHED", flush=True)

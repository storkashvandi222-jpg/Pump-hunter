
import websocket

URL = "wss://lbkperpws.lbank.com/ws"

print("LBANK FUTURES WEBSOCKET DIAGNOSTIC", flush=True)
print("Connecting...", flush=True)

ws = None

try:
    ws = websocket.create_connection(
        URL,
        timeout=10,
        enable_multithread=True
    )

    print("CONNECTION: SUCCESS", flush=True)
    print("CONNECTED:", ws.connected, flush=True)

    print("\nWaiting for server response...", flush=True)

    ws.settimeout(5)

    try:
        message = ws.recv()
        print("SERVER MESSAGE:", flush=True)
        print(message[:3000], flush=True)

    except websocket.WebSocketTimeoutException:
        print("NO AUTOMATIC MESSAGE", flush=True)
        print("CONNECTION IS STILL OPEN:", ws.connected, flush=True)

except Exception as e:
    print("CONNECTION FAILED:", flush=True)
    print(type(e).__name__, str(e), flush=True)

finally:
    if ws:
        ws.close()
        print("\nCONNECTION CLOSED", flush=True)

print("\nTEST COMPLETED", flush=True)

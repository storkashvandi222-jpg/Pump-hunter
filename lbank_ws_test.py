
import websocket
import json
import time

URL = "wss://lbkperpws.lbank.com/ws"

print("LBANK FUTURES KLINE PROBE", flush=True)

ws = None

try:
    ws = websocket.create_connection(URL, timeout=10)
    print("CONNECTED:", ws.connected, flush=True)

    request = {
        "action": "subscribe",
        "subscribe": "kbar",
        "kbar": "1hr",
        "pair": "BTCUSDT",
        "productGroup": "SwapU"
    }

    print("REQUEST:", json.dumps(request), flush=True)
    ws.send(json.dumps(request))

    ws.settimeout(5)

    for i in range(5):
        try:
            response = ws.recv()
            print("RESPONSE:", response[:3000], flush=True)

        except websocket.WebSocketTimeoutException:
            print("NO RESPONSE AFTER 5 SECONDS", flush=True)
            break

except Exception as e:
    print("ERROR:", type(e).__name__, str(e), flush=True)

finally:
    if ws:
        ws.close()
        print("CONNECTION CLOSED", flush=True)

print("TEST FINISHED", flush=True)

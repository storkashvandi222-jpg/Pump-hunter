
import json
import time
import websocket

URL = "wss://lbkperpws.lbank.com/ws"

messages = []

def on_open(ws):
    print("WEBSOCKET CONNECTED")
    print("Waiting for server messages...")

def on_message(ws, message):
    print("MESSAGE:", message[:1500])
    messages.append(message)

def on_error(ws, error):
    print("ERROR:", repr(error))

def on_close(ws, code, reason):
    print("CLOSED:", code, reason)

print("LBANK FUTURES WEBSOCKET TEST")

try:
    ws = websocket.WebSocketApp(
        URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close
    )

    ws.run_forever(
        ping_interval=20,
        ping_timeout=10
    )

except Exception as e:
    print("FAILED:", repr(e))

print("\nRESULT")
print("Messages received:", len(messages))

print("TEST FINISHED")

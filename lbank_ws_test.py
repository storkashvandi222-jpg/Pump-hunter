
import websocket
import time

URL = "wss://lbkperpws.lbank.com/ws"

messages = []

def on_open(ws):
    print("CONNECTED TO LBANK FUTURES")
    print("Waiting for messages...")

def on_message(ws, message):
    print("MESSAGE:", message[:2000])
    messages.append(message)

def on_error(ws, error):
    print("WEBSOCKET ERROR:", error)

def on_close(ws, code, reason):
    print("CLOSED:", code, reason)

print("LBANK FUTURES WEBSOCKET TEST")

ws = websocket.WebSocketApp(
    URL,
    on_open=on_open,
    on_message=on_message,
    on_error=on_error,
    on_close=on_close
)

ws.run_forever(
    ping_interval=10,
    ping_timeout=5
)

print("TOTAL MESSAGES:", len(messages))

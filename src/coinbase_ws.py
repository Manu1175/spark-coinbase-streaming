# src/coinbase_ws.py
import json
import websocket
import threading
import socket
import time
import queue

HOST = "0.0.0.0"
PORT = 9999
BUFFER_SIZE = 10000

subscribe_msg = {
    "type": "subscribe",
    "product_ids": ["ETH-USD", "ETH-EUR"],
    "channels": [
        "level2",
        "heartbeat",
        {"name": "ticker", "product_ids": ["ETH-BTC", "ETH-USD"]}
    ]
}

message_queue = queue.Queue(maxsize=BUFFER_SIZE)

def start_coinbase_stream():
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind((HOST, PORT))
    server_socket.listen(1)
    print(f"✅ Waiting for Spark to connect on {HOST}:{PORT}...")
    conn, addr = server_socket.accept()
    print(f"🔌 Spark connected from {addr}")

    def retry_sending():
        while True:
            try:
                msg = message_queue.get()
                conn.sendall((msg + "\n").encode("utf-8"))
            except (BrokenPipeError, ConnectionResetError):
                # Put back in queue and retry after 1s
                message_queue.put(msg)
                time.sleep(1)
            except Exception as e:
                print("⚠️ Unexpected error sending:", e)
                time.sleep(1)

    threading.Thread(target=retry_sending, daemon=True).start()

    def on_message(ws, message):
        try:
            message_queue.put_nowait(message)
        except queue.Full:
            print("⚠️ Queue full, dropping message")

    def on_error(ws, error):
        print("⚠️ WebSocket error:", error)

    def on_close(ws, close_status_code, close_msg):
        print(f"❌ WebSocket closed: {close_status_code} {close_msg}")

    def on_open(ws):
        print("📡 Connected to Coinbase, sending subscribe message...")
        ws.send(json.dumps(subscribe_msg))

    ws = websocket.WebSocketApp(
        "wss://ws-feed.exchange.coinbase.com",
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
        on_open=on_open
    )

    ws.run_forever(ping_interval=30, ping_timeout=10)

if __name__ == "__main__":
    threading.Thread(target=start_coinbase_stream, daemon=True).start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Exiting WebSocket bridge.")


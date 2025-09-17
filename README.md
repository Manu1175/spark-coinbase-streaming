# Coinbase Market Analytics with PySpark

This project implements a **real-time market analytics pipeline** for Coinbase cryptocurrency data using **PySpark Structured Streaming**. It reads live market data from Coinbase via WebSocket, streams it to a local socket, processes it in PySpark, and computes key metrics like VWAP, volume, and spread per minute.

---

## Features

- Real-time data ingestion from **Coinbase WebSocket feed**.
- Stream processing using **PySpark Structured Streaming**.
- Metrics computed per 1-minute window:
  - Volume-Weighted Average Price (VWAP)
  - Buy/Sell VWAPs
  - Total, Buy, and Sell volumes
  - Average spread between best bid and ask
- Outputs:
  - **Console output** for live monitoring.
  - **JSON files** stored locally for historical analysis.
- Handles safe division and empty windows gracefully.
- Supports multiple trading pairs (configurable).

---

## Project Structure

```
├── data_manual/
| └── part-00000-(generated key).json
├── src/
│ └── coinbase_ws.py # WebSocket to socket bridge
| └── main.py # PySpark streaming job
└── README.md
```

- `main.py`: Connects to a TCP socket, parses Coinbase JSON messages, computes metrics per minute, and writes output to console and JSON.
- `src/coinbase_ws.py`: Connects to Coinbase WebSocket feed, subscribes to tickers, and forwards messages to a local TCP socket for Spark to consume.

---

## Requirements

- Python 3.10+
- PySpark
- websocket-client
- pandas (optional, for debugging)
- A running Java environment (for PySpark)

Install Python dependencies:

```bash
pip install pyspark websocket-client
```

Configuration

Edit the following in main.py:

```python
HOST = "localhost"
PORT = 9999
MARKETS = ["BTC-USD", "ETH-USD"]  # Add or remove trading pairs as needed
```
Edit the following in coinbase_ws.py:

```python
subscribe_msg = {
    "type": "subscribe",
    "product_ids": ["ETH-USD", "ETH-EUR"],  # Change to desired trading pairs
    "channels": ["level2", "heartbeat", {"name": "ticker", "product_ids": ["ETH-BTC", "ETH-USD"]}]
}
```

Running the Project

Start the WebSocket bridge:

```bash
python src/coinbase_ws.py
```
You should see:

```pgsql
✅ Waiting for Spark to connect on 0.0.0.0:9999...
```

Start the PySpark streaming job:

```bash
spark-submit main.py
```

Output will be displayed in the console and also saved as JSON in:

```swift
/home/topmanu_col/spark/data_manual
```

![alt text](<Screenshot 2025-09-17 144633.png>)

import asyncio
import json
import boto3
import os
from datetime import datetime, timezone
from dotenv import load_dotenv
import websockets
from confluent_kafka import Producer

load_dotenv(dotenv_path="../.env")

COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
KAFKA_BROKER    = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "coinbase_ticker")
S3_BUCKET       = os.getenv("S3_BUCKET")
AWS_REGION      = os.getenv("AWS_REGION", "us-east-1")

SUBSCRIBE_MESSAGE = {
    "type": "subscribe",
    "product_ids": ["BTC-USD"],
    "channels": ["ticker"]
}

# S3 client
s3_client = boto3.client("s3", region_name=AWS_REGION)

# Buffer to batch S3 writes — we don't write every single message
# individually to S3 (too many API calls). We buffer 50 messages
# then flush as one file.
s3_buffer = []
S3_FLUSH_SIZE = 50

def delivery_report(err, msg):
    if err:
        print(f"[Kafka] Delivery failed: {err}")

def make_producer():
    return Producer({"bootstrap.servers": KAFKA_BROKER})

def flush_to_s3(buffer):
    if not buffer:
        return
    now = datetime.now(timezone.utc)
    date_str = now.strftime("%Y-%m-%d")
    ts_str   = now.strftime("%H%M%S")

    # One file per flush, partitioned by date
    s3_key = f"bronze/coinbase_ticker/date={date_str}/{ts_str}_{len(buffer)}_events.json"

    # Each line is one JSON event (newline-delimited JSON)
    body = "\n".join(json.dumps(event) for event in buffer)

    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=body.encode("utf-8"),
        ContentType="application/json"
    )
    print(f"[S3] Flushed {len(buffer)} events → s3://{S3_BUCKET}/{s3_key}")

async def stream():
    producer = make_producer()
    global s3_buffer

    print(f"[WS] Connecting to {COINBASE_WS_URL}...")

    async with websockets.connect(COINBASE_WS_URL) as ws:
        print("[WS] Connected. Subscribing to BTC-USD ticker...")
        await ws.send(json.dumps(SUBSCRIBE_MESSAGE))

        async for raw_message in ws:
            data = json.loads(raw_message)

            if data.get("type") != "ticker":
                continue

            # 1. Push to Kafka
            producer.produce(
                KAFKA_TOPIC,
                key="BTC-USD",
                value=json.dumps(data),
                callback=delivery_report
            )
            producer.poll(0)

            # 2. Buffer for S3
            s3_buffer.append(data)
            if len(s3_buffer) >= S3_FLUSH_SIZE:
                flush_to_s3(s3_buffer)
                s3_buffer = []

if __name__ == "__main__":
    try:
        asyncio.run(stream())
    except KeyboardInterrupt:
        # Flush remaining buffer on exit
        if s3_buffer:
            print(f"[S3] Flushing remaining {len(s3_buffer)} events before exit...")
            flush_to_s3(s3_buffer)
        print("\n[WS] Stopped.")
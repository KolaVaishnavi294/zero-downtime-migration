import json
import asyncio
from fastapi import FastAPI
from aiokafka import AIOKafkaConsumer
import asyncpg
from pathlib import Path
import logging

app = FastAPI()

# ============= Global State =================

snapshot_row_count = 0
streaming_row_count = 0
consumer_running = False
consumer_instance = None

output_file = Path("output/cdc_events.jsonl")
output_file.parent.mkdir(parents=True, exist_ok=True)

logger = logging.getLogger("cdc_consumer")
logging.basicConfig(level=logging.INFO)


# ============= Startup / Shutdown =================

@app.on_event("startup")
async def startup():
    asyncio.create_task(consume())


@app.on_event("shutdown")
async def shutdown():
    global consumer_instance, consumer_running
    if consumer_instance:
        await consumer_instance.stop()
    consumer_running = False


# ============== Kafka Consumer ================

async def consume():
    global snapshot_row_count, streaming_row_count
    global consumer_running, consumer_instance

    try:
        consumer = AIOKafkaConsumer(
            "legacyserver.public.orders",
            bootstrap_servers="kafka:9092",
            group_id="cdc-consumer-group",
            enable_auto_commit=True,
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode())
        )

        consumer_instance = consumer
        await consumer.start()

        # IMPORTANT: rewind to start
        await consumer.seek_to_beginning()

        consumer_running = True
        logger.info("CDC Consumer started and rewound to beginning")

        async for msg in consumer:
            value = msg.value

            if not value or "payload" not in value:
                continue

            payload = value["payload"]
            op = payload.get("op")

            if not op:
                continue

            record = {
                "op": op,
                "before": payload.get("before"),
                "after": payload.get("after"),
                "ts_ms": payload.get("ts_ms")
            }

            await asyncio.to_thread(append_to_file, record)

            if op == "r":
                snapshot_row_count += 1
            else:
                streaming_row_count += 1

    except Exception as e:
        logger.error(f"Consumer crashed: {e}")
        consumer_running = False

    finally:
        consumer_running = False


def append_to_file(record):
    with open(output_file, "a") as f:
        f.write(json.dumps(record) + "\n")


# ============= Status Endpoint +================

@app.get("/cdc/status")
async def status():

    # Connect to legacy DB (source of truth)
    conn = await asyncpg.connect(
        host="legacy_db",
        user="postgres",
        password="postgres",
        database="postgres"
    )

    db_count = await conn.fetchval("SELECT COUNT(*) FROM orders")
    await conn.close()

    total_events = snapshot_row_count + streaming_row_count
    discrepancy = db_count - total_events

    snapshot_complete = (
        snapshot_row_count >= db_count
        and discrepancy == 0
    )

    return {
        "consumer_running": consumer_running,
        "snapshot_complete": snapshot_complete,
        "snapshot_row_count": snapshot_row_count,
        "streaming_row_count": streaming_row_count,
        "total_cdc_events": total_events,
        "db_row_count": db_count,
        "discrepancy": discrepancy
    }
import asyncio
import httpx
import time
import json
from fastapi import FastAPI
from collections import deque
from datetime import datetime
from pathlib import Path

app = FastAPI()

micro_pct = 0

legacy_request_count = 0
micro_request_count = 0
legacy_error_count = 0
micro_error_count = 0
consistent_writes = 0
inconsistent_writes = 0

latency_legacy = deque(maxlen=1000)
latency_micro = deque(maxlen=1000)

output_dir = Path("output")

def p99(values):
    if not values:
        return 0
    arr = sorted(values)
    index = max(0, int(len(arr)*0.99) - 1)
    return arr[index]

@app.post("/config")
async def config(data: dict):
    global micro_pct
    micro_pct = data["micro_pct"]
    return {"micro_pct": micro_pct, "updated": True}

# Orders
@app.post("/orders")
async def create_order(order: dict):
    global legacy_request_count, micro_request_count
    global legacy_error_count, micro_error_count
    global consistent_writes, inconsistent_writes

    async with httpx.AsyncClient(timeout=0.5) as client:

        start_legacy = time.time()
        start_micro = time.time()

        task_legacy = client.post("http://legacy_service:8080/legacy/orders", json=order)
        task_micro = client.post("http://micro_service:8080/micro/orders", json=order)

        res_legacy, res_micro = await asyncio.gather(task_legacy, task_micro, return_exceptions=True)

        latency_l = int((time.time() - start_legacy) * 1000)
        latency_m = int((time.time() - start_micro) * 1000)

        latency_legacy.append(latency_l)
        latency_micro.append(latency_m)

        ok_legacy = not isinstance(res_legacy, Exception) and res_legacy.status_code < 300
        ok_micro = not isinstance(res_micro, Exception) and res_micro.status_code < 300

        if not ok_legacy:
            legacy_error_count += 1
        if not ok_micro:
            micro_error_count += 1

        consistent = ok_legacy and ok_micro and latency_l <= 500 and latency_m <= 500

        if consistent:
            consistent_writes += 1
        else:
            inconsistent_writes += 1

        routed_to = "micro" if order["customer_id"] % 100 < micro_pct else "legacy"

        if routed_to == "micro":
            micro_request_count += 1
        else:
            legacy_request_count += 1

        return {
            "routed_to": routed_to,
            "legacy_order_id": res_legacy.json()["order_id"] if ok_legacy else None,
            "micro_order_id": res_micro.json()["order_id"] if ok_micro else None,
            "consistent": consistent,
            "latency_ms": {
                "legacy": latency_l,
                "micro": latency_m
            }
        }

# Metrics
@app.get("/metrics")
async def metrics():
    total = consistent_writes + inconsistent_writes
    consistency_rate = (consistent_writes / total * 100) if total else 0

    response = {
        "micro_pct": micro_pct,
        "legacy_request_count": legacy_request_count,
        "micro_request_count": micro_request_count,
        "legacy_error_count": legacy_error_count,
        "micro_error_count": micro_error_count,
        "consistent_writes": consistent_writes,
        "inconsistent_writes": inconsistent_writes,
        "consistency_rate_pct": consistency_rate,
        "legacy_p99_ms": p99(latency_legacy),
        "micro_p99_ms": p99(latency_micro)
    }

    with open(output_dir/"metrics_snapshot.json","w") as f:
        json.dump(response,f)

    return response

# Rollback
@app.post("/rollback")
async def rollback():
    global micro_pct
    before = micro_pct
    micro_pct = 0

    log = {
        "rollback_triggered_at": datetime.utcnow().isoformat(),
        "micro_pct_before": before
    }

    with open(output_dir/"rollback_log.jsonl","a") as f:
        f.write(json.dumps(log)+"\n")

    return {"rolled_back": True, "micro_pct": 0}
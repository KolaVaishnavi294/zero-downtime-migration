# 📦 Zero Downtime Database Migration with CDC (Kafka + Debezium)

## 🚀 Overview

This project demonstrates **zero-downtime migration** from a legacy monolithic database to a new microservice database using:

* PostgreSQL
* Kafka
* Debezium (CDC)
* Dual-write Gateway
* Traffic shifting
* Consistency validation
* Metrics collection
* Instant rollback

---

## 🏗 Architecture

```
Client
   ↓
Gateway (Traffic Split + Dual Write)
   ↓                    ↓
Legacy Service       Micro Service
   ↓                    ↓
Legacy DB  → Debezium → Kafka → CDC Consumer → Micro DB
```

---

## 🔧 Tech Stack

* Docker & Docker Compose
* PostgreSQL 14
* Apache Kafka
* Debezium Connect
* FastAPI (Python)
* CDC Consumer
* Gateway Service

---

## 📁 Project Structure

```
zero-downtime-migration/
│
├── docker-compose.yml
├── .env.example
├── README.md
├── connector.json
├── legacy_service/
│        ├── Dockerfile
│        ├── app.py
│        └── requirements.txt
├── micro_service/
│        ├── Dockerfile
│        ├── app.py
│        └── requirements.txt
├── gateway/
│        ├── Dockerfile
│        ├── app.py
│        └── requirements.txt
├── cdc_consumer/
│        ├── Dockerfile
│        ├── app.py
│        └── requirements.txt
├── db-init/
│        ├── legacy_init.sql
│        └── micro_init.sql        
└── output/
```

---

## Port Mapping


| Service        | Container Port | Host Port |
| -------------- | -------------- | --------- |
| Gateway        | 8080           | 8090      |
| Legacy Service | 8080           | 8081      |
| Micro Service  | 8080           | 8082      |
| CDC Consumer   | 8080           | 8083      |


---

## ⚙️ 1️⃣ Start the System

### Step 1: Clean Start

```bash
docker-compose down -v
```

### Step 2: Build & Start

```bash
docker-compose up --build -d
```

Wait 60 seconds for all services to become healthy.
```bash
sleep 60
```

---

## 2️⃣ Verify Debezium Connector

```bash
docker exec zero-downtime-migration-debezium-1 \
curl -s http://localhost:8083/connectors
```

Expected output:

```json
["legacy-orders-connector"]
```

---

## 3️⃣ Verify CDC Consumer

### curl

```bash
curl http://localhost:8083/cdc/status
```

### Postman / Thunder Client

* Method: GET
* URL: [http://localhost:8083/cdc/status](http://localhost:8083/cdc/status)

Expected response:

```json
{
  "consumer_running": true,
  "snapshot_complete": true,
  "snapshot_row_count": 5000,
  "streaming_row_count": 0,
  "total_cdc_events": 5000,
  "db_row_count": 5000,
  "discrepancy": 0
}
```

✔ Snapshot loaded
✔ No discrepancy

---

## 4️⃣ Test Legacy Service Directly

### curl

```bash
curl -X POST http://localhost:8081/legacy/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id":101,"amount":100.5,"status":"PENDING"}'
```

### Postman

* Method: POST
* URL: [http://localhost:8081/legacy/orders](http://localhost:8081/legacy/orders)
* Body → JSON:

```json
{
  "customer_id": 101,
  "amount": 100.5,
  "status": "PENDING"
}
```

Expected:

```json
{
  "order_id": 5151,
  "status": "created"
}
```

---

## 5️⃣ Test Micro Service Directly

### curl

```bash
curl -X POST http://localhost:8082/micro/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id":102,"amount":200.75,"status":"PENDING"}'
```

### Postman

* Method: POST
* URL: [http://localhost:8082/micro/orders](http://localhost:8082/micro/orders)
* Body → JSON:

```json
{
  "customer_id": 102,
  "amount": 200.75,
  "status": "PENDING"
}
```

---

## 6️⃣ Set Traffic to 0% Micro (All Legacy)

### curl

```bash
curl -X POST http://localhost:8090/config \
  -H "Content-Type: application/json" \
  -d '{"micro_pct":0}'
```

### Postman

* Method: POST
* URL: [http://localhost:8090/config](http://localhost:8090/config)
* Body:

```json
{
  "micro_pct": 0
}
```

---

## 7️⃣ Send Orders via Gateway

### curl (Bulk)

```bash
for i in $(seq 1 50); do
  curl -s -X POST http://localhost:8090/orders \
    -H "Content-Type: application/json" \
    -d "{\"customer_id\": $i, \"amount\": 19.99, \"status\": \"PENDING\"}"
done
```

### Postman

* Method: POST
* URL: [http://localhost:8090/orders](http://localhost:8090/orders)
* Body:

```json
{
  "customer_id": 25,
  "amount": 300,
  "status": "PENDING"
}
```

Expected response:

```json
{
  "routed_to": "legacy",
  "legacy_order_id": 5050,
  "micro_order_id": 50,
  "consistent": true,
  "latency_ms": {
    "legacy": 15,
    "micro": 15
  }
}
```

✔ Dual write
✔ Consistency validation
✔ Latency measurement

---

## 8️⃣ Check Metrics

### curl

```bash
curl http://localhost:8090/metrics
```

### Postman

* Method: GET
* URL: [http://localhost:8090/metrics](http://localhost:8090/metrics)

Example:

```json
{
  "micro_pct": 0,
  "legacy_request_count": 50,
  "micro_request_count": 0,
  "consistent_writes": 49,
  "inconsistent_writes": 1,
  "consistency_rate_pct": 98.0,
  "legacy_p99_ms": 24,
  "micro_p99_ms": 24
}
```

---

## 9️⃣ Shift Traffic to 50%

```bash
curl -X POST http://localhost:8090/config \
  -H "Content-Type: application/json" \
  -d '{"micro_pct":50}'
```

Now send 100 requests and observe:

* Some routed to legacy
* Some routed to micro
* Consistency still maintained

---

## 🔟 Rollback Test (Zero Downtime)

### curl

```bash
curl -X POST http://localhost:8090/rollback
```

### Postman

* Method: POST
* URL: [http://localhost:8090/rollback](http://localhost:8090/rollback)

Expected:

```json
{
  "rolled_back": true,
  "micro_pct": 0
}
```

✔ Traffic instantly restored to legacy
✔ No restart
✔ No downtime

---

## 11 Output Files

Check:

```bash
ls -l output/
wc -l output/cdc_events.jsonl
```

Files generated:

* `cdc_events.jsonl`
* `metrics_snapshot.json`
* `rollback_log.jsonl`

These provide:

✔ CDC audit trail
✔ Metrics snapshot
✔ Rollback log

---

## Stop System

```bash
docker-compose down
```

---

## Conclusion

This project demonstrates:

* Production-grade zero-downtime migration
* Blue/Green traffic shifting
* Real-time CDC validation
* Observability metrics
* Safe rollback strategy

The system can safely migrate traffic from legacy to microservice with:

* No downtime
* No data loss
* Full monitoring

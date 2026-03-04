from fastapi import FastAPI
import asyncpg

app = FastAPI()

@app.on_event("startup")
async def startup():
    app.state.pool = await asyncpg.create_pool(
        host="legacy_db",
        user="postgres",
        password="postgres",
        database="postgres"
    )

@app.post("/legacy/orders")
async def create_order(order: dict):
    async with app.state.pool.acquire() as conn:
        row = await conn.fetchrow(
            "INSERT INTO orders(customer_id,amount,status) VALUES($1,$2,$3) RETURNING order_id",
            order["customer_id"], order["amount"], order["status"]
        )
    return {"order_id": row["order_id"], "status": "created"}
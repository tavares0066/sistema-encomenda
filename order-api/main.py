import json
import logging
import sqlite3
import uuid
import pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Counter

# Configurar Logs
logging.basicConfig(level=logging.INFO, format="%(asctime)s [ORDER-API] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

app = FastAPI(title="Order API")

# Métricas Prometheus
Instrumentator().instrument(app).expose(app)
ORDERS_CREATED_COUNTER = Counter("orders_created_total", "Total de encomendas criadas")

DB_PATH = "/data/orders.db"

def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS orders (
            id TEXT PRIMARY KEY,
            customer TEXT,
            item TEXT,
            quantity INTEGER,
            amount REAL,
            status TEXT
        )
    ''')
    conn.commit()
    conn.close()

init_db()

class OrderRequest(BaseModel):
    customer: str
    item: str
    quantity: int
    amount: float

def publish_event(event_type: str, payload: dict):
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="rabbitmq"))
    channel = connection.channel()
    channel.exchange_declare(exchange="orders_exchange", exchange_type="topic", durable=True)
    message = json.dumps({"event": event_type, "data": payload})
    channel.basic_publish(
        exchange="orders_exchange",
        routing_key=event_type,
        body=message,
        properties=pika.BasicProperties(delivery_mode=2)
    )
    connection.close()
    logger.info(f"Evento publicado: {event_type} -> {payload}")

@app.post("/orders", status_code=201)
def create_order(order: OrderRequest):
    order_id = str(uuid.uuid4())[:8]
    status = "CREATED"

    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "INSERT INTO orders (id, customer, item, quantity, amount, status) VALUES (?, ?, ?, ?, ?, ?)",
        (order_id, order.customer, order.item, order.quantity, order.amount, status)
    )
    conn.commit()
    conn.close()

    ORDERS_CREATED_COUNTER.inc()
    logger.info(f"Encomenda criada: ID={order_id} | Cliente={order.customer} | Item={order.item}")

    event_data = {
        "order_id": order_id,
        "customer": order.customer,
        "item": order.item,
        "quantity": order.quantity,
        "amount": order.amount
    }
    publish_event("ORDER_CREATED", event_data)

    return {"order_id": order_id, "status": status, "details": event_data}

@app.get("/orders")
def list_orders():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    c = conn.cursor()
    c.execute("SELECT * FROM orders")
    rows = [dict(row) for row in c.fetchall()]
    conn.close()
    return rows

@app.get("/orders/{order_id}")
def get_order(order_id: str):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    c = conn.cursor()
    c.execute("SELECT * FROM orders WHERE id = ?", (order_id,))
    row = c.fetchone()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="Encomenda não encontrada")
    return dict(row)

@app.get("/orders/{order_id}/status")
def get_order_status(order_id: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT status FROM orders WHERE id = ?", (order_id,))
    row = c.fetchone()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="Encomenda não encontrada")
    return {"order_id": order_id, "status": row[0]}
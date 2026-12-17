import json
import logging
import sqlite3
import time
import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s [INVENTORY-SERVICE] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

DB_PATH = "/data/orders.db"

def init_inventory():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS inventory (
            item TEXT PRIMARY KEY,
            stock INTEGER
        )
    ''')
    # Inserir stock inicial se a tabela estiver vazia
    c.execute("SELECT COUNT(*) FROM inventory")
    if c.fetchone()[0] == 0:
        c.executemany(
            "INSERT INTO inventory (item, stock) VALUES (?, ?)",
            [("portatil", 5), ("rato", 10), ("teclado", 2)]
        )
    conn.commit()
    conn.close()

def connect_rabbitmq():
    while True:
        try:
            return pika.BlockingConnection(pika.ConnectionParameters(host="rabbitmq"))
        except pika.exceptions.AMQPConnectionError:
            logger.warning("A aguardar pelo RabbitMQ...")
            time.sleep(3)

def main():
    init_inventory()
    connection = connect_rabbitmq()
    channel = connection.channel()

    channel.exchange_declare(exchange="orders_exchange", exchange_type="topic", durable=True)
    channel.queue_declare(queue="inventory_queue", durable=True)
    channel.queue_bind(exchange="orders_exchange", queue="inventory_queue", routing_key="PAYMENT_APPROVED")

    def callback(ch, method, properties, body):
        message = json.loads(body)
        data = message["data"]
        order_id = data["order_id"]
        item = data["item"].lower()
        quantity = data["quantity"]

        logger.info(f"A verificar stock para encomenda {order_id} (Item: {item}, Qtd: {quantity})...")
        time.sleep(1)

        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("SELECT stock FROM inventory WHERE item = ?", (item,))
        row = c.fetchone()

        if row and row[0] >= quantity:
            new_stock = row[0] - quantity
            c.execute("UPDATE inventory SET stock = ? WHERE item = ?", (new_stock, item))
            conn.commit()
            event_type = "STOCK_RESERVED"
            logger.info(f"Stock RESERVADO para encomenda {order_id}. Stock restante de '{item}': {new_stock}")
        else:
            event_type = "STOCK_UNAVAILABLE"
            logger.warning(f"Stock INDISPONÍVEL para encomenda {order_id} (Item: {item}, Qtd pedida: {quantity})")

        conn.close()

        out_msg = json.dumps({"event": event_type, "data": data})
        channel.basic_publish(
            exchange="orders_exchange",
            routing_key=event_type,
            body=out_msg,
            properties=pika.BasicProperties(delivery_mode=2)
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="inventory_queue", on_message_callback=callback)
    logger.info("Serviço de Inventário à escuta de PAYMENT_APPROVED...")
    channel.start_consuming()

if __name__ == "__main__":
    main()
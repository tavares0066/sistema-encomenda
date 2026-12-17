import json
import logging
import sqlite3
import time
import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s [STATUS-SERVICE] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

DB_PATH = "/data/orders.db"

def connect_rabbitmq():
    while True:
        try:
            return pika.BlockingConnection(pika.ConnectionParameters(host="rabbitmq"))
        except pika.exceptions.AMQPConnectionError:
            logger.warning("A aguardar pelo RabbitMQ...")
            time.sleep(3)

def update_order_status(order_id: str, new_status: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("UPDATE orders SET status = ? WHERE id = ?", (new_status, order_id))
    conn.commit()
    conn.close()
    logger.info(f"Estado da encomenda {order_id} atualizado para: {new_status}")

def main():
    connection = connect_rabbitmq()
    channel = connection.channel()

    channel.exchange_declare(exchange="orders_exchange", exchange_type="topic", durable=True)
    channel.queue_declare(queue="status_queue", durable=True)
    # Escuta todos os eventos (#) publicados no exchange
    channel.queue_bind(exchange="orders_exchange", queue="status_queue", routing_key="#")

    def callback(ch, method, properties, body):
        message = json.loads(body)
        event = message["event"]
        order_id = message["data"]["order_id"]

        if event == "PAYMENT_APPROVED":
            update_order_status(order_id, "PAYMENT_APPROVED")
        elif event == "PAYMENT_REJECTED":
            update_order_status(order_id, "CANCELLED")
        elif event == "STOCK_RESERVED":
            update_order_status(order_id, "CONFIRMED")
        elif event == "STOCK_UNAVAILABLE":
            update_order_status(order_id, "CANCELLED")

        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="status_queue", on_message_callback=callback)
    logger.info("Serviço de Estado de Encomendas à escuta de eventos...")
    channel.start_consuming()

if __name__ == "__main__":
    main()
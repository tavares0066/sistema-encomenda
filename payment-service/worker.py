import json
import logging
import time
import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s [PAYMENT-SERVICE] %(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

def connect_rabbitmq():
    while True:
        try:
            return pika.BlockingConnection(pika.ConnectionParameters(host="rabbitmq"))
        except pika.exceptions.AMQPConnectionError:
            logger.warning("A aguardar pelo RabbitMQ...")
            time.sleep(3)

def main():
    connection = connect_rabbitmq()
    channel = connection.channel()

    channel.exchange_declare(exchange="orders_exchange", exchange_type="topic", durable=True)
    channel.queue_declare(queue="payment_queue", durable=True)
    channel.queue_bind(exchange="orders_exchange", queue="payment_queue", routing_key="ORDER_CREATED")

    def callback(ch, method, properties, body):
        message = json.loads(body)
        data = message["data"]
        order_id = data["order_id"]
        amount = data["amount"]

        logger.info(f"A processar pagamento da encomenda {order_id} (Valor: {amount}€)...")
        time.sleep(2)  # Simula tempo de processamento

        # Regra simples para testar ambos os casos: rejeita se valor > 500
        if amount <= 500:
            event_type = "PAYMENT_APPROVED"
            logger.info(f"Pagamento APROVADO para encomenda {order_id}")
        else:
            event_type = "PAYMENT_REJECTED"
            logger.warning(f"Pagamento REJEITADO (valor excede limite) para encomenda {order_id}")

        out_msg = json.dumps({"event": event_type, "data": data})
        channel.basic_publish(
            exchange="orders_exchange",
            routing_key=event_type,
            body=out_msg,
            properties=pika.BasicProperties(delivery_mode=2)
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="payment_queue", on_message_callback=callback)
    logger.info("Serviço de Pagamentos à escuta de ORDER_CREATED...")
    channel.start_consuming()

if __name__ == "__main__":
    main()
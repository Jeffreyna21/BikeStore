import pika
import json
import uuid
from datetime import datetime

# Conexión a RabbitMQ
connection = pika.BlockingConnection(
    pika.ConnectionParameters(host='localhost')
)
channel = connection.channel()

EXCHANGE_NAME = "orders.exchange"
ROUTING_KEY = "order.created"

def send_order():
    order_id = str(uuid.uuid4())

    message = {
        "orderId": order_id,
        "timestamp": str(datetime.now()),
        "amount": 19.99
    }

    channel.basic_publish(
        exchange=EXCHANGE_NAME,
        routing_key=ROUTING_KEY,
        body=json.dumps(message)
    )

    print(f"[OrderProducer] Enviado pedido {order_id}")

if __name__ == "__main__":
    send_order()
    connection.close()

import pika
import json
import time
import uuid


def process_payment(order):
    print(f"[PaymentWorker] Procesando pago del pedido {order['orderId']}...")
    time.sleep(2)  # Simula proceso lento
    return {
        "paymentId": str(uuid.uuid4()),
        "orderId": order["orderId"],
        "status": "approved",
        "amount": order["amount"]
    }

connection = pika.BlockingConnection(
    pika.ConnectionParameters("localhost")
)
channel = connection.channel()

channel.exchange_declare(
    exchange="orders.exchange",
    exchange_type="direct",
    durable=True
)
channel.queue_declare(queue="payments.queue", durable=True)
channel.queue_bind(queue="payments.queue", exchange="orders.exchange", routing_key="order.created")

def callback(ch, method, properties, body):
    order = json.loads(body)
    print(f"[PaymentWorker] Pedido recibido: {order}")

    payment = process_payment(order)

    # Publicar pago completado
    channel.basic_publish(
        exchange="orders.exchange",
        routing_key="payment.approved",
        body=json.dumps(payment)
    )

    print(f"[PaymentWorker] Pago aprobado y enviado: {payment}")
    ch.basic_ack(delivery_tag=method.delivery_tag)


channel.basic_consume(queue="payments.queue", on_message_callback=callback)
print("[PaymentWorker] Esperando pedidos...")
channel.start_consuming()

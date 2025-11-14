import pika
import json

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost")
)
channel = connection.channel()

# Debe ser EXACTAMENTE igual al exchange ya creado
channel.exchange_declare(exchange="orders.exchange", exchange_type="direct", durable=True)

# Declaramos cola propia del email worker
channel.queue_declare(queue="email.queue", durable=True)

# Nos suscribimos a los pagos aprobados
channel.queue_bind(
    exchange="orders.exchange",
    queue="email.queue",
    routing_key="payment.approved"
)

def callback(ch, method, properties, body):
    data = json.loads(body)
    print("[EmailWorker] Enviando email para el pago:", data)
    ch.basic_ack(delivery_tag=method.delivery_tag)

print("[EmailWorker] Esperando mensajes...")
channel.basic_consume(queue="email.queue", on_message_callback=callback)

channel.start_consuming()

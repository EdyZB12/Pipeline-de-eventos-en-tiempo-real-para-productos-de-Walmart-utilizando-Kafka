from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'walmart_products_events',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='walmart_consumer_group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Consumer conectado. Esperando eventos...\n")

for message in consumer:
    event = message.value

    print("Evento recibido")
    print(f"  Tipo evento       : {event.get('event_type')}")
    print(f"  Event time        : {event.get('event_time')}")
    print(f"  Product ID        : {event.get('product_id')}")
    print(f"  Product name      : {event.get('product_name')}")
    print(f"  Final price       : {event.get('final_price')}")
    print(f"  Availability type : {event.get('availability_type')}")
    print("-" * 60)

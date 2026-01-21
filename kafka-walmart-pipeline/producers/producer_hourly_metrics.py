from kafka import KafkaConsumer, KafkaProducer
import json 
from collections import defaultdict
from datetime import datetime
import time

consumer = KafkaConsumer(
    "walmart_product_events",
    bootstrap_servers = "localhost:9092",
    auto_offset_reset ="earliest",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

window = defaultdict(list)
WINDOW_SECOND = 60

start_time = time.time()

for msg in consumer: 
    event = msg.value
    hour = event["event_time"][:13]

    window[hour].append(event)

    if time.time() - start_time >= WINDOW_SECOND: 
        for hour, events in window.items():
            metric = {
                "event_type": "hourly_metrics",
                "hour": hour, 
                "event_count": len(events),
                "avg_discount": sum(e["discount_pct"] for e in events if e["discount_pct"] is not None) / len(events),
                "avg_price": sum(e["final_price"] for e in events) / len(events)
            }

            producer.sen("walmart_hourly_metrics", metric)

        producer.flush()
        window.clear()
        start_time = time.time()

import json
import logging
from datetime import datetime, timezone
from collections import defaultdict

from kafka import KafkaConsumer, KafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

INPUT_TOPIC = "walmart_products_events"
OUTPUT_TOPIC = "walmart_hourly_metrics"

consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Buffer por hora
hourly_buffer = defaultdict(list)

logging.info("Consumer agregador iniciado")

def get_event_hour(event_time_str):
    dt = datetime.fromisoformat(event_time_str)
    dt = dt.astimezone(timezone.utc)
    return dt.replace(minute=0, second=0, microsecond=0).isoformat()

for msg in consumer:
    event = msg.value

    try:
        hour = get_event_hour(event["event_time"])

        hourly_buffer[hour].append(event)

        # Cuando acumulamos suficientes eventos por hora
        if len(hourly_buffer[hour]) >= 20:
            events = hourly_buffer.pop(hour)

            prices = [
                e["final_price"]
                for e in events
                if e.get("final_price") is not None
            ]

            discounts = [
                e["discount_pct"]
                for e in events
                if e.get("discount_pct") is not None
            ]

            metric_event = {
                "event_type": "hourly_metrics",
                "hour": hour,
                "event_count": len(events),
                "avg_price": round(sum(prices) / len(prices), 2) if prices else None,
                "avg_discount": round(sum(discounts) / len(discounts), 4) if discounts else None
            }

            producer.send(OUTPUT_TOPIC, value=metric_event)
            producer.flush()

            logging.info(
                f"Métrica enviada | hour={hour} | count={metric_event['event_count']}"
            )

    except Exception as e:
        logging.error(f"Error procesando evento: {e}")
        logging.error(event)

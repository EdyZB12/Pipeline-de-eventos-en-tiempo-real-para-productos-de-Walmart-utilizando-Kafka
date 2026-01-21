import json
import psycopg2
from kafka import KafkaConsumer
from datetime import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "user": "postgres",
    "password": "TMHzabusito88",
    "dbname": "walmart_hourly_metrics"
}

TOPIC = "walmart_hourly_metrics"

def load_hourly_metrics():
    logging.info("Iniciando loader Kafka → PostgreSQL")

    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode("utf-8"))
    )

    INSERT_SQL = """
        INSERT INTO hourly_event (
            event_type,
            hour,
            event_count,
            avg_discount,
            avg_price,
            created_at
        )
        VALUES (%s, %s, %s, %s, %s, %s)
    """

    for msg in consumer:
        event = msg.value

        try:
            data = (
                event.get("event_type"),
                event.get("hour"),
                event.get("event_count"),
                event.get("avg_discount"),
                event.get("avg_price"),
                datetime.utcnow()
            )

            cursor.execute(INSERT_SQL, data)
            conn.commit()

            logging.info(
                f"Insert OK | hour={event.get('hour')} | count={event.get('event_count')}"
            )

        except Exception as e:
            conn.rollback()
            logging.error(f"Error insertando métrica: {e}")
            logging.error(f"Evento problemático: {event}")

if __name__ == "__main__":
    load_hourly_metrics()


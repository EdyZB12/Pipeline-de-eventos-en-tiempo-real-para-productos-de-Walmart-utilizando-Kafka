import json
import psycopg2
from kafka import KafkaConsumer
from datetime import datetime
import logging
import math

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "user": "postgres",
    "password": "TMHzabusito88",
    "dbname": "walmart_data"
}

def load_walmart():

    logging.info("Iniciando consumer Kafka → PostgreSQL")

    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()

    consumer = KafkaConsumer(
        "walmart_products_events",
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    INSERT_SQL = """
    INSERT INTO product_events (
        event_type,
        event_time,
        product_id,
        product_name,
        final_price,
        discount_pct,
        availability_type,
        is_free_return,
        review_score,
        created_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """

    for msg in consumer:

        event = msg.value

        try:
            review_score = event.get("review_score")
            if isinstance(review_score, float) and math.isnan(review_score):
                review_score = None

            event_type = event.get("event_type") or "product_snapshot"

            data = (
                event_type,                         
                event.get("event_time"),
                int(event.get("product_id")) if event.get("product_id") else None,
                event.get("product_name"),
                event.get("final_price"),
                event.get("discount_pct"),
                event.get("availability_type"),
                event.get("is_free_return"),
                review_score,
                datetime.utcnow()
            )

            cursor.execute(INSERT_SQL, data)
            conn.commit()

            logging.info(
                f"Evento cargado | product_id={event.get('product_id')} | price={event.get('final_price')}"
            )

        except Exception as e:
            conn.rollback()
            logging.error(f"Error insertando evento: {e}")
            logging.error(f"Evento problemático: {event}")

if __name__ == "__main__":
    load_walmart()


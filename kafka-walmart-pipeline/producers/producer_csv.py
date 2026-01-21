from kafka import KafkaProducer
import pandas as pd
import json
from datetime import datetime, timezone
import time


producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

df = pd.read_csv("walmart-limpios.csv")

for _, row in df.iterrows():
    event = {
        "event_type": "product_snapshot",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "product_id": row.get("upc"),
        "product_name": row.get("product_name_clean"),
        "product_type": row.get("product_type_of_product_name"),
        "material": row.get("material_of_product_name"),
        "color": row.get("color_of_product_name"),
        "final_price": row.get("final_price"),
        "initial_price": row.get("initial_price"),
        "discount_pct": row.get("discount_pct"),
        "availability_type": row.get("availability_type"),
        "is_free_return": row.get("is_free_return"),
        "review_score": row.get("review_score")
    }

    producer.send(
        topic="walmart_products_events",
        value=event
    )

    time.sleep(1)

producer.flush()
print("Eventos enviados a Kafka")

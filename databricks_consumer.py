import json
import pandas as pd
from kafka import KafkaConsumer
from databricks import sql

BOOTSTRAP_SERVERS = "host.docker.internal:29092"
TOPIC_NAME = "clean_events"
GROUP_ID = "databricks-loader"

DATABRICKS_CONFIG = {
    "server_hostname": "dbc-b05d9baf-7c05.cloud.databricks.com",   # e.g. adb-1234567890.1.azuredatabricks.net
    "http_path":       "/sql/1.0/warehouses/ff5d1c941d5af37d",   # e.g. /sql/1.0/warehouses/abcdef1234567890
    "access_token":    "",   # personal access token or service principal token
}

TABLE_NAME = "catalog_kafka.schema_kafka.kafka_events_silver"
BATCH_SIZE = 10


consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,
)

db_conn = sql.connect(**DATABRICKS_CONFIG)

print("Databricks Connected!")
print("Starting Databricks Loader...")

buffer = []


def flush_to_databricks(records):
    df = pd.DataFrame(records)
    rows = [tuple(r) for r in df.itertuples(index=False, name=None)]
    placeholders = ", ".join(["(?, ?, ?, ?, ?, ?)"] * len(rows))
    flat_values = [v for row in rows for v in row]

    with db_conn.cursor() as cursor:
        cursor.execute(
            f"INSERT INTO {TABLE_NAME} "
            "(event_id, customer_id, event_type, amount, currency, event_timestamp) "
            f"VALUES {placeholders}",
            flat_values,
        )

    print(f"Inserted {len(records)} rows into Databricks")


for message in consumer:
    event = message.value
    buffer.append(
        {
            "event_id":        event["event_id"],
            "customer_id":     event["customer_id"],
            "event_type":      event["event_type"],
            "amount":          event["amount"],
            "currency":        event["currency"],
            "event_timestamp": event["event_timestamp"],
        }
    )

    if len(buffer) >= BATCH_SIZE:
        try:
            flush_to_databricks(buffer)
            consumer.commit()
            buffer.clear()
        except Exception as e:
            print(f"Error inserting to Databricks: {str(e)}")

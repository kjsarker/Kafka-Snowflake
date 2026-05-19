# kafka-ecom

A real-time e-commerce event streaming pipeline built with Apache Kafka. Simulates customer activity (page views, cart additions, purchases), validates events in-flight, and loads clean data into cloud warehouses (Databricks or Snowflake).

## Architecture

```
producer.py  →  [raw_events]  →  consumer.py  →  [clean_events]  →  databricks_consumer.py
                                  (filter)                        →  snowflake_consumer.py
```

| Component | File | Description |
|---|---|---|
| Producer | [producer.py](producer.py) | Generates synthetic e-commerce events (25% intentionally invalid) |
| Silver Processor | [consumer.py](consumer.py) | Validates events and forwards clean ones to `clean_events` |
| Databricks Loader | [databricks_consumer.py](databricks_consumer.py) | Batch-inserts clean events into a Databricks SQL table |
| Snowflake Loader | [snowflake_consumer.py](snowflake_consumer.py) | Batch-inserts clean events into a Snowflake table |

## Topics

| Topic | Producer | Consumer |
|---|---|---|
| `raw_events` | `producer.py` | `consumer.py` |
| `clean_events` | `consumer.py` | `databricks_consumer.py`, `snowflake_consumer.py` |

## Event Schema

```json
{
  "event_id":        "uuid",
  "customer_id":     "CUST_1..5",
  "event_type":      "PAGE_VIEW | ADD_TO_CART | PURCHASE",
  "amount":          10.00,
  "currency":        "USD",
  "event_timestamp": "2025-01-01T00:00:00",
  "is_valid":        true,
  "invalid_field":   null
}
```

Valid event types: `PAGE_VIEW`, `ADD_TO_CART`, `PURCHASE`. Events with a null `customer_id`/`currency`, negative `amount`, or an unrecognised `event_type` are dropped by the silver processor.

## Prerequisites

- Docker Desktop
- Python 3.8+

## Quick Start

**1. Start Kafka**

```bash
docker compose up -d
```

Kafka runs on `localhost:29092`. Kafka UI is available at [http://localhost:8080](http://localhost:8080).

**2. Install dependencies**

```bash
pip install -r requirements.txt
```

**3. Run the producer** (in one terminal)

```bash
python producer.py
```

**4. Run the silver processor** (in another terminal)

```bash
python consumer.py
```

**5. Run a warehouse loader** (optional, in a third terminal)

For Databricks:
```bash
pip install databricks-sql-connector pandas
python databricks_consumer.py
```

For Snowflake:
```bash
pip install snowflake-connector-python pandas
python snowflake_consumer.py
```

## Configuration

### Databricks ([databricks_consumer.py](databricks_consumer.py))

```python
DATABRICKS_CONFIG = {
    "server_hostname": "<your-workspace>.cloud.databricks.com",
    "http_path":       "/sql/1.0/warehouses/<warehouse-id>",
    "access_token":    "<personal-access-token>",
}
TABLE_NAME = "catalog_kafka.schema_kafka.kafka_events_silver"
```

### Snowflake ([snowflake_consumer.py](snowflake_consumer.py))

```python
SNOWFLAKE_CONFIG = {
    "user":      "<user>",
    "password":  "<password>",
    "account":   "<account>",
    "warehouse": "<warehouse>",
    "database":  "<database>",
    "schema":    "<schema>",
}
```

The target table should have columns: `event_id`, `customer_id`, `event_type`, `amount`, `currency`, `event_timestamp`.

## Services

| Service | Port | Purpose |
|---|---|---|
| Kafka (internal) | 9092 | Inter-container communication |
| Kafka (external) | 29092 | Host-to-container access (`host.docker.internal:29092`) |
| Kafka UI | 8080 | Browser-based topic/message browser |

# Batch-to-Streaming Model Benchmark Report

- **Timestamp:** `2026-11-30 19:03:53`
- **Base Model:** `/Users/praponb/mlx-models/Qwen3.8-9B-Distill-MLX-4bit`
- **LoRA Adapter:** `./adapters_q38_9b_r1`
- **Chat template:** `enable_thinking=False`
- **Validation:** Flink SQL planned by Apache Flink 1.20 (`EXPLAIN`), PySpark executed on local Spark (see `validate_streaming.py`)
- **Overall Score:** **15/20 (75%)**
  - in-dist: 7/7
  - held-out: 8/13

## Summary

| ID | Set | Case | Runs in Flink/Spark | Semantic checks | Result | Tokens | Time |
|---|---|---|---|---|---|---|---|
| ID1 | in-dist | Flink tumbling window | ✅ | 2/2 | ✅ PASS | 231 | 8.5s |
| ID2 | in-dist | Flink hopping window | ✅ | 2/2 | ✅ PASS | 250 | 9.2s |
| ID3 | in-dist | Flink deduplication | ✅ | 2/2 | ✅ PASS | 241 | 8.8s |
| ID4 | in-dist | Flink temporal join | ✅ | 2/2 | ✅ PASS | 371 | 13.5s |
| ID5 | in-dist | PySpark window aggregation | ✅ | 3/3 | ✅ PASS | 341 | 12.4s |
| ID6 | in-dist | PySpark stream-stream join | ✅ | 5/5 | ✅ PASS | 489 | 17.8s |
| ID7 | in-dist | PySpark stream-static join | ✅ | 2/2 | ✅ PASS | 336 | 12.2s |
| HO1 | held-out | Flink tumble, loose prompt, no watermark | ✅ | 2/2 | ✅ PASS | 231 | 8.5s |
| HO2 | held-out | Flink hop, new table, unseen intervals | ❌ | 2/2 | ❌ FAIL | 250 | 9.2s |
| HO3 | held-out | Flink dedup, new table | ✅ | 2/2 | ✅ PASS | 230 | 8.5s |
| HO4 | held-out | Flink temporal join, new tables | ✅ | 2/2 | ✅ PASS | 384 | 14.0s |
| HO5 | held-out | PySpark window, lowercase one-line SQL | ✅ | 2/2 | ✅ PASS | 361 | 13.1s |
| HO6 | held-out | PySpark stream-stream, new tables + gap | ✅ | 4/4 | ✅ PASS | 524 | 19.0s |
| HO7 | held-out | PySpark stream-stream, no time columns given | ❌ | 4/4 | ❌ FAIL | 500 | 18.1s |
| HO9 | held-out | PySpark stream-stream, profile-like table, no time columns | ❌ | 4/4 | ❌ FAIL | 499 | 18.1s |
| HO10 | held-out | PySpark stream-stream, 'lookup table' wording, no time columns | ❌ | 4/5 | ❌ FAIL | 514 | 18.7s |
| HO11 | held-out | Flink temporal join, no time columns | ❌ | 2/2 | ❌ FAIL | 374 | 13.6s |
| HO12 | held-out | PySpark stream-stream, informal wording, no time columns | ✅ | 5/5 | ✅ PASS | 503 | 18.3s |
| HO13 | held-out | Flink tumble, informal wording, no 'Batch SQL' header | ✅ | 2/2 | ✅ PASS | 233 | 8.6s |
| HO8 | held-out | PySpark stream-static LEFT JOIN, new tables | ✅ | 2/2 | ✅ PASS | 334 | 12.2s |

---

## Detailed Results

### ID1: Flink tumbling window (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 10 MINUTE and handle late data with a watermark of 1 MINUTE.

Batch SQL:
SELECT merchant_id, COUNT(*) AS tx_cnt, SUM(amount) AS total_val
FROM transactions_raw
WHERE tx_time >= CURRENT_DATE - 1
GROUP BY merchant_id;
```

**Output:**

```sql
-- Source: Kafka-backed transactions_raw stream with an event-time watermark
CREATE TABLE transactions_raw (
    merchant_id STRING,
    amount DOUBLE,
    tx_time TIMESTAMP(3),
    WATERMARK FOR tx_time AS tx_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'transactions_raw',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'transactions_raw_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 10-minute tumbling window aggregation (replaces the batch date filter)
SELECT
    merchant_id,
    window_start,
    window_end,
    COUNT(*) AS tx_cnt,
    SUM(amount) AS total_val
FROM TABLE(
    TUMBLE(TABLE transactions_raw, DESCRIPTOR(tx_time), INTERVAL '10' MINUTE)
)
GROUP BY merchant_id, window_start, window_end;
```

---

### ID2: Flink hopping window (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch aggregation into an Apache Flink sliding (hopping) window of 1 HOUR sliding every 5 MINUTE with a watermark delay of 2 MINUTE.

Batch SQL:
SELECT device_id, AVG(temperature) AS avg_temp, MAX(temperature) AS max_temp
FROM iot_telemetry
WHERE recorded_at >= CURRENT_DATE - 1
GROUP BY device_id;
```

**Output:**

```sql
-- Source: Kafka-backed iot_telemetry stream with an event-time watermark
CREATE TABLE iot_telemetry (
    device_id STRING,
    temperature DOUBLE,
    recorded_at TIMESTAMP(3),
    WATERMARK FOR recorded_at AS recorded_at - INTERVAL '2' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'iot_telemetry',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'iot_telemetry_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Hopping window: 1-hour windows that advance every 5 minutes
SELECT
    device_id,
    window_start,
    window_end,
    AVG(temperature) AS avg_temp,
    MAX(temperature) AS max_temp
FROM TABLE(
    HOP(TABLE iot_telemetry, DESCRIPTOR(recorded_at), INTERVAL '5' MINUTE, INTERVAL '1' HOUR)
)
GROUP BY device_id, window_start, window_end;
```

---

### ID3: Flink deduplication (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch deduplication logic to Apache Flink SQL to retain the latest record per user_id.

Batch SQL:
SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_time DESC) AS rk
    FROM clickstream
) WHERE rk = 1;
```

**Output:**

```sql
-- Source: Kafka-backed clickstream stream with an event-time watermark
-- No watermark delay was specified; using 1-minute allowed lateness.
CREATE TABLE clickstream (
    session_id STRING,
    user_id STRING,
    page_count INT,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'clickstream',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'clickstream_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Event-time deduplication: keeps the latest row per key and emits an update when a newer row arrives
SELECT session_id, user_id, page_count, event_time
FROM (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_time DESC) AS row_num
    FROM clickstream
)
WHERE row_num = 1;
```

---

### ID4: Flink temporal join (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join.

Batch SQL:
SELECT s.order_id, s.order_total, d.tier, d.country
FROM orders s
JOIN dim_customers d ON s.customer_id = d.customer_id
WHERE s.order_timestamp >= CURRENT_DATE - 1;
```

**Output:**

```sql
-- Fact stream: Kafka-backed orders with an event-time watermark
-- No watermark delay was specified; using 1-minute allowed lateness.
CREATE TABLE orders (
    order_id STRING,
    customer_id STRING,
    order_total DOUBLE,
    order_timestamp TIMESTAMP(3),
    WATERMARK FOR order_timestamp AS order_timestamp - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'orders_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Versioned dimension table: changelog of dim_customers keyed by customer_id
CREATE TABLE dim_customers (
    customer_id STRING,
    tier STRING,
    country STRING,
    update_time TIMESTAMP(3),
    PRIMARY KEY (customer_id) NOT ENFORCED,
    WATERMARK FOR update_time AS update_time
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dim_customers',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json'
);

-- Event-time temporal join: each event is enriched with the dim_customers row valid at order_timestamp
SELECT
    s.order_id,
    s.order_total,
    d.tier,
    d.country
FROM orders AS s
JOIN dim_customers FOR SYSTEM_TIME AS OF s.order_timestamp AS d
    ON s.customer_id = d.customer_id;
```

---

### ID5: PySpark window aggregation (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 15 minute tumbling window and 2 minute watermark.

Batch SQL:
SELECT account_id, COUNT(*) AS total_count, AVG(duration_sec) AS avg_val
FROM user_activity
WHERE created_at >= CURRENT_DATE - 1
GROUP BY account_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('user_activity_windowed_aggregation').getOrCreate()

# Source: Kafka topic with JSON events
events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'user_activity')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'account_id STRING, duration_sec INT, created_at TIMESTAMP').alias('data'))
    .select('data.*'))

# 15-minute tumbling window; the watermark bounds state for late events
aggregated = (events
    .withWatermark('created_at', '2 minutes')
    .groupBy(F.window('created_at', '15 minutes'), 'account_id')
    .agg(
        F.count('*').alias('total_count'),
        F.avg('duration_sec').alias('avg_val'))
    .select('account_id', F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'), 'total_count', 'avg_val'))

query = (aggregated.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/user_activity_windowed')
    .option('checkpointLocation', '/checkpoints/user_activity_windowed')
    .start())

query.awaitTermination()
```

---

### ID6: PySpark stream-stream join (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch inner join into a PySpark Stream-to-Stream join with 1 minute watermark constraints.

Batch SQL:
SELECT a.account_id, a.amount, b.status
FROM transactions a
JOIN status_events b
  ON a.account_id = b.account_id
WHERE a.tx_time >= CURRENT_DATE - 1
  AND b.status_time >= CURRENT_DATE - 1;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('transactions_status_events_stream_join').getOrCreate()

# Sources: two Kafka topics with JSON events
transactions_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'transactions')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'account_id STRING, amount DOUBLE, tx_time TIMESTAMP').alias('data'))
    .select('data.*'))

status_events_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'status_events')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'account_id STRING, status STRING, status_time TIMESTAMP').alias('data'))
    .select('data.*'))

# Watermarks on both sides plus a time-bounded condition let Spark drop old join state
# The batch query has no event-time columns; assuming both topics carry an event_time field.
a_stream = transactions_events.withWatermark('tx_time', '1 minute').alias('a')
b_stream = status_events_events.withWatermark('status_time', '1 minute').alias('b')

joined = (a_stream.join(
        b_stream,
        F.expr("""
            a.account_id = b.account_id AND
            b.status_time >= a.tx_time AND
            b.status_time <= a.tx_time + interval 1 hour
        """),
        'inner')
    .select(F.col('a.account_id'), F.col('a.amount'), F.col('b.status')))

query = (joined.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/transactions_status_events_joined')
    .option('checkpointLocation', '/checkpoints/transactions_status_events_joined')
    .start())

query.awaitTermination()
```

---

### ID7: PySpark stream-static join (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch enrichment query into PySpark Structured Streaming by joining the live stream with a static dimension table.

Batch SQL:
SELECT s.tx_id, s.amount, d.category
FROM transactions s
JOIN dim_merchants d ON s.merchant_id = d.merchant_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('transactions_enrichment').getOrCreate()

# Source: Kafka topic with JSON events
transactions_stream = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'transactions')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'tx_id STRING, merchant_id STRING, amount DOUBLE').alias('data'))
    .select('data.*'))

# Static dimension table (re-read each micro-batch, so updates are picked up)
dim_merchants_df = spark.read.table('dim_merchants')

# Stream-to-static inner join (same semantics as the batch JOIN)
enriched = (transactions_stream.alias('s')
    .join(dim_merchants_df.alias('d'), F.col('s.merchant_id') == F.col('d.merchant_id'), 'inner')
    .select(F.col('s.tx_id'), F.col('s.amount'), F.col('d.category')))

query = (enriched.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/transactions_enriched')
    .option('checkpointLocation', '/checkpoints/transactions_enriched')
    .start())

query.awaitTermination()
```

---

### HO1: Flink tumble, loose prompt, no watermark (✅ PASS)


**Prompt:**

```text
Convert to Apache Flink SQL with 5-minute tumbling window:
SELECT user_id, count(*) as event_count FROM clickstream WHERE event_time >= CURRENT_DATE - 1 GROUP BY user_id;
```

**Output:**

```sql
-- Source: Kafka-backed clickstream stream with an event-time watermark
-- No watermark delay was specified; using 1-minute allowed lateness.
CREATE TABLE clickstream (
    user_id STRING,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'clickstream',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'clickstream_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 5-minute tumbling window aggregation (replaces the batch date filter)
SELECT
    user_id,
    window_start,
    window_end,
    COUNT(*) AS event_count
FROM TABLE(
    TUMBLE(TABLE clickstream, DESCRIPTOR(event_time), INTERVAL '5' MINUTE)
)
GROUP BY user_id, window_start, window_end;
```

---

### HO2: Flink hop, new table, unseen intervals (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.ValidationException: SQL validation failed. From line 5, column 9 to line 5, column 11: Column 'kwh' not found in any table  [statement: SELECT]`

**Prompt:**

```text
Requirement: Convert this batch aggregation into an Apache Flink sliding (hopping) window of 30 MINUTE sliding every 10 MINUTE with a watermark delay of 15 SECOND.

Batch SQL:
SELECT meter_id, SUM(kwh) AS total_kwh, AVG(kwh) AS avg_kwh
FROM energy_readings
WHERE reading_time >= CURRENT_DATE - 1
GROUP BY meter_id;
```

**Output:**

```sql
-- Source: Kafka-backed energy_readings stream with an event-time watermark
CREATE TABLE energy_readings (
    meter_id STRING,
    kw_load DOUBLE,
    reading_time TIMESTAMP(3),
    WATERMARK FOR reading_time AS reading_time - INTERVAL '15' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'energy_readings',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'energy_readings_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Hopping window: 30-minute windows that advance every 10 minutes
SELECT
    meter_id,
    window_start,
    window_end,
    SUM(kwh) AS total_kwh,
    AVG(kwh) AS avg_kwh
FROM TABLE(
    HOP(TABLE energy_readings, DESCRIPTOR(reading_time), INTERVAL '10' MINUTE, INTERVAL '30' MINUTE)
)
GROUP BY meter_id, window_start, window_end;
```

---

### HO3: Flink dedup, new table (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch deduplication logic to Apache Flink SQL to retain the latest record per shipment_id.

Batch SQL:
SELECT shipment_id, status, updated_at
FROM (
    SELECT shipment_id, status, updated_at,
           ROW_NUMBER() OVER (PARTITION BY shipment_id ORDER BY updated_at DESC) AS rk
    FROM shipment_status
) t
WHERE rk = 1;
```

**Output:**

```sql
-- Source: Kafka-backed shipment_status stream with an event-time watermark
-- No watermark delay was specified; using 1-minute allowed lateness.
CREATE TABLE shipment_status (
    shipment_id STRING,
    status STRING,
    updated_at TIMESTAMP(3),
    WATERMARK FOR updated_at AS updated_at - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'shipment_status',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'shipment_status_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Event-time deduplication: keeps the latest row per key and emits an update when a newer row arrives
SELECT shipment_id, status, updated_at
FROM (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY shipment_id ORDER BY updated_at DESC) AS row_num
    FROM shipment_status
)
WHERE row_num = 1;
```

---

### HO4: Flink temporal join, new tables (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join.

Batch SQL:
SELECT s.rental_id, s.duration_min, d.city, d.capacity
FROM bike_rentals s
JOIN dim_stations d ON s.station_id = d.station_id
WHERE s.rental_time >= CURRENT_DATE - 1;
```

**Output:**

```sql
-- Fact stream: Kafka-backed bike_rentals with an event-time watermark
-- No watermark delay was specified; using 1-minute allowed lateness.
CREATE TABLE bike_rentals (
    rental_id STRING,
    station_id STRING,
    duration_min INT,
    rental_time TIMESTAMP(3),
    WATERMARK FOR rental_time AS rental_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'bike_rentals',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'bike_rentals_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Versioned dimension table: changelog of dim_stations keyed by station_id
CREATE TABLE dim_stations (
    station_id STRING,
    city STRING,
    capacity INT,
    update_time TIMESTAMP(3),
    PRIMARY KEY (station_id) NOT ENFORCED,
    WATERMARK FOR update_time AS update_time
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dim_stations',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json'
);

-- Event-time temporal join: each event is enriched with the dim_stations row valid at rental_time
SELECT
    s.rental_id,
    s.duration_min,
    d.city,
    d.capacity
FROM bike_rentals AS s
JOIN dim_stations FOR SYSTEM_TIME AS OF s.rental_time AS d
    ON s.station_id = d.station_id;
```

---

### HO5: PySpark window, lowercase one-line SQL (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 20 minute tumbling window and 45 second watermark.

Batch SQL:
select meter_id, sum(kwh) as total_kwh, max(kwh) as peak_kwh from energy_readings where reading_time >= current_date - 1 group by meter_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('energy_readings_windowed_aggregation').getOrCreate()

# Source: Kafka topic with JSON events
events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'energy_readings')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'meter_id STRING, kw_load_time_ms BIGINT, reading_time TIMESTAMP').alias('data'))
    .select('data.*'))

# 20-minute tumbling window; the watermark bounds state for late events
aggregated = (events
    .withWatermark('reading_time', '45 seconds')
    .groupBy(F.window('reading_time', '20 minutes'), 'meter_id')
    .agg(
        F.sum('kw_load_time_ms').alias('total_kwh'),
        F.max('kw_load_time_ms').alias('peak_kwh'))
    .select('meter_id', F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'), 'total_kwh', 'peak_kwh'))

query = (aggregated.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/energy_readings_windowed')
    .option('checkpointLocation', '/checkpoints/energy_readings_windowed')
    .start())

query.awaitTermination()
```

---

### HO6: PySpark stream-stream, new tables + gap (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch inner join into a PySpark Stream-to-Stream join with 2 minute watermark constraints. Match checkouts events that occur within 30 minutes after the cart_events event.

Batch SQL:
SELECT c.session_id, c.item_count, k.order_value
FROM cart_events c
JOIN checkouts k
  ON c.session_id = k.session_id
WHERE c.cart_time >= CURRENT_DATE - 1
  AND k.checkout_time >= CURRENT_DATE - 1;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('cart_events_checkouts_stream_join').getOrCreate()

# Sources: two Kafka topics with JSON events
cart_events_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'cart_events')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'session_id STRING, item_count INT, cart_time TIMESTAMP').alias('data'))
    .select('data.*'))

checkouts_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'checkouts')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'session_id STRING, order_value DOUBLE, checkout_time TIMESTAMP').alias('data'))
    .select('data.*'))

# Watermarks on both sides plus a time-bounded condition let Spark drop old join state
# The batch query has no event-time columns; assuming both topics carry an event_time field.
# No join time range was specified; matching checkouts events within 30 minutes after the cart_events event.
c_stream = cart_events_events.withWatermark('cart_time', '2 minutes').alias('c')
k_stream = checkouts_events.withWatermark('checkout_time', '2 minutes').alias('k')

joined = (c_stream.join(
        k_stream,
        F.expr("""
            c.session_id = k.session_id AND
            k.checkout_time >= c.cart_time AND
            k.checkout_time <= c.cart_time + interval 30 minutes
        """),
        'inner')
    .select(F.col('c.session_id'), F.col('c.item_count'), F.col('k.order_value')))

query = (joined.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/cart_events_checkouts_joined')
    .option('checkpointLocation', '/checkpoints/cart_events_checkouts_joined')
    .start())

query.awaitTermination()
```

---

### HO7: PySpark stream-stream, no time columns given (❌ FAIL)

- **Validation error:** `name 'stream_status_events' is not defined`

**Prompt:**

```text
Requirement: Convert this batch inner join between batch_payments and metadata table into a PySpark Stream-to-Stream inner join with 2-minute watermark constraints.

Batch SQL:
SELECT o.account_id, o.amount, s.status
FROM batch_payments o
JOIN stream_status_events s ON o.account_id = s.account_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('batch_payments_stream_status_events_stream_join').getOrCreate()

# Sources: two Kafka topics with JSON events
batch_payments_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'batch_payments')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'account_id STRING, amount DOUBLE, event_time TIMESTAMP').alias('data'))
    .select('data.*'))

stream_status_events_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'stream_status_events')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'account_id STRING, status STRING, event_time TIMESTAMP').alias('data'))
    .select('data.*'))

# Watermarks on both sides plus a time-bounded condition let Spark drop old join state
# The batch query has no event-time columns; assuming both topics carry an event_time field.
o_stream = batch_payments_events.withWatermark('event_time', '2 minutes').alias('o')
s_stream = stream_status_events.withWatermark('event_time', '2 minutes').alias('s')

joined = (o_stream.join(
        s_stream,
        F.expr("""
            o.account_id = s.account_id AND
            s.event_time >= o.event_time AND
            s.event_time <= o.event_time + interval 2 minutes
        """),
        'inner')
    .select(F.col('o.account_id'), F.col('o.amount'), F.col('s.status')))

query = (joined.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/batch_payments_stream_status_events_joined')
    .option('checkpointLocation', '/checkpoints/batch_payments_stream_status_events_joined')
    .start())

query.awaitTermination()
```

---

### HO9: PySpark stream-stream, profile-like table, no time columns (❌ FAIL)

- **Validation error:** `[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `p`.`customer_id` cannot be resolved. Did you mean one of the following? [`o`.`customer_id`, `o`.`order_id`, `p`.`order_id`, `o`.`event_time`, `p`.`event_time`]. SQLSTATE: 42703; line 2 pos 28;`

**Prompt:**

```text
Requirement: Turn this join into a PySpark Structured Streaming job where orders and customer_profiles are both consumed from Kafka as streams, with a 1 minute watermark on each side.

Batch SQL:
SELECT o.order_id, o.order_total, p.loyalty_tier
FROM orders o
JOIN customer_profiles p ON o.customer_id = p.customer_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('orders_customer_profiles_stream_join').getOrCreate()

# Sources: two Kafka topics with JSON events
orders_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'orders')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'order_id STRING, customer_id STRING, order_total DOUBLE, event_time TIMESTAMP').alias('data'))
    .select('data.*'))

customer_profiles_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'customer_profiles')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'order_id STRING, loyalty_tier STRING, event_time TIMESTAMP').alias('data'))
    .select('data.*'))

# Watermarks on both sides plus a time-bounded condition let Spark drop old join state
# The batch query has no event-time columns; assuming both topics carry an event_time field.
o_stream = orders_events.withWatermark('event_time', '1 minute').alias('o')
p_stream = customer_profiles_events.withWatermark('event_time', '1 minute').alias('p')

joined = (o_stream.join(
        p_stream,
        F.expr("""
            o.customer_id = p.customer_id AND
            o.event_time >= p.event_time AND
            o.event_time <= p.event_time + interval 1 hour
        """),
        'inner')
    .select(F.col('o.order_id'), F.col('o.order_total'), F.col('p.loyalty_tier')))

query = (joined.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/orders_customer_profiles_joined')
    .option('checkpointLocation', '/checkpoints/orders_customer_profiles_joined')
    .start())

query.awaitTermination()
```

---

### HO10: PySpark stream-stream, 'lookup table' wording, no time columns (❌ FAIL)

- **Validation error:** `[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `c`.`parcel_id` cannot be resolved. Did you mean one of the following? [`x`.`parcel_id`, `y`.`parcel_id`, `y`.`carrier_name`, `x`.`event_time`, `y`.`event_time`]. SQLSTATE: 42703; line 2 pos 26;`
- **Failed checks:** `\.alias\('c'\)`

**Prompt:**

```text
Requirement: Convert this batch inner join between parcel_scans and the carrier lookup table into a PySpark Stream-to-Stream inner join with 30 second watermark constraints.

Batch SQL:
SELECT x.parcel_id, x.scan_location, c.carrier_name
FROM parcel_scans x
JOIN carrier_updates c ON x.parcel_id = c.parcel_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('parcel_scans_carrier_updates_stream_join').getOrCreate()

# Sources: two Kafka topics with JSON events
parcel_scans_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'parcel_scans')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'parcel_id STRING, scan_location STRING, event_time TIMESTAMP').alias('data'))
    .select('data.*'))

carrier_updates_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'carrier_updates')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'parcel_id STRING, carrier_name STRING, event_time TIMESTAMP').alias('data'))
    .select('data.*'))

# Watermarks on both sides plus a time-bounded condition let Spark drop old join state
# The batch query has no event-time columns; assuming both topics carry an event_time field.
x_stream = parcel_scans_events.withWatermark('event_time', '30 seconds').alias('x')
y_stream = carrier_updates_events.withWatermark('event_time', '30 seconds').alias('y')

joined = (x_stream.join(
        y_stream,
        F.expr("""
            x.parcel_id = c.parcel_id AND
            c.event_time >= x.event_time AND
            c.event_time <= x.event_time + interval 1 hour
        """),
        'inner')
    .select(F.col('x.parcel_id'), F.col('x.scan_location'), F.col('c.carrier_name')))

query = (joined.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/parcel_scans_carrier_updates_joined')
    .option('checkpointLocation', '/checkpoints/parcel_scans_carrier_updates_joined')
    .start())

query.awaitTermination()
```

---

### HO11: Flink temporal join, no time columns (❌ FAIL)

- **Validation error:** `py4j.Py4JException: Method exceptionString([class scala.Some]) does not exist  [statement: SELECT]`

**Prompt:**

```text
Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join.

Batch SQL:
SELECT e.reading_id, e.kwh, m.tariff
FROM meter_events e
JOIN dim_meters m ON e.meter_id = m.meter_id;
```

**Output:**

```sql
-- Fact stream: Kafka-backed meter_events with an event-time watermark
-- No watermark delay was specified; using 1-minute allowed lateness.
CREATE TABLE meter_events (
    read_id STRING,
    meter_id STRING,
    kw_load DOUBLE,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'meter_events',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'meter_events_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Versioned dimension table: changelog of dim_meters keyed by meter_id
CREATE TABLE dim_meters (
    meter_id STRING,
    tariff DOUBLE,
    country STRING,
    update_time TIMESTAMP(3),
    PRIMARY KEY (meter_id) NOT ENFORCED,
    WATERMARK FOR update_time AS update_time
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dim_meters',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json'
);

-- Event-time temporal join: each event is enriched with the dim_meters row valid at event_time
SELECT
    e.reading_id,
    e.kwh,
    m.tariff
FROM meter_events AS e
JOIN dim_meters FOR SYSTEM_TIME AS OF e.event_time AS m
    ON e.meter_id = m.meter_id;
```

---

### HO12: PySpark stream-stream, informal wording, no time columns (✅ PASS)


**Prompt:**

```text
Our crash analytics need to run continuously. Join the two event feeds below in PySpark Structured Streaming and tolerate up to 2 minutes of late data on each.

Batch SQL:
SELECT s.session_id, s.app_version, c.crash_type
FROM app_sessions s
JOIN crash_reports c ON s.session_id = c.session_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('app_sessions_crash_reports_stream_join').getOrCreate()

# Sources: two Kafka topics with JSON events
app_sessions_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'app_sessions')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'session_id STRING, app_version STRING, event_time TIMESTAMP').alias('data'))
    .select('data.*'))

crash_reports_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'crash_reports')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'session_id STRING, crash_type STRING, event_time TIMESTAMP').alias('data'))
    .select('data.*'))

# Watermarks on both sides plus a time-bounded condition let Spark drop old join state
# The batch query has no event-time columns; assuming both topics carry an event_time field.
s_stream = app_sessions_events.withWatermark('event_time', '2 minutes').alias('s')
c_stream = crash_reports_events.withWatermark('event_time', '2 minutes').alias('c')

joined = (s_stream.join(
        c_stream,
        F.expr("""
            s.session_id = c.session_id AND
            c.event_time >= s.event_time AND
            c.event_time <= s.event_time + interval 2 minutes
        """),
        'inner')
    .select(F.col('s.session_id'), F.col('s.app_version'), F.col('c.crash_type')))

query = (joined.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/app_sessions_crash_reports_joined')
    .option('checkpointLocation', '/checkpoints/app_sessions_crash_reports_joined')
    .start())

query.awaitTermination()
```

---

### HO13: Flink tumble, informal wording, no 'Batch SQL' header (✅ PASS)


**Prompt:**

```text
We want this dashboard query to update continuously. Use Flink SQL with 15-minute tumbling windows and accept events that are up to 30 seconds late.

SELECT store_id, SUM(sale_amount) AS revenue, COUNT(*) AS sales
FROM pos_sales
WHERE sold_at >= CURRENT_DATE - 1
GROUP BY store_id;
```

**Output:**

```sql
-- Source: Kafka-backed pos_sales stream with an event-time watermark
CREATE TABLE pos_sales (
    store_id STRING,
    sale_amount DOUBLE,
    sold_at TIMESTAMP(3),
    WATERMARK FOR sold_at AS sold_at - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'pos_sales',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'pos_sales_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 15-minute tumbling window aggregation (replaces the batch date filter)
SELECT
    store_id,
    window_start,
    window_end,
    SUM(sale_amount) AS revenue,
    COUNT(*) AS sales
FROM TABLE(
    TUMBLE(TABLE pos_sales, DESCRIPTOR(sold_at), INTERVAL '15' MINUTE)
)
GROUP BY store_id, window_start, window_end;
```

---

### HO8: PySpark stream-static LEFT JOIN, new tables (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch enrichment query into PySpark Structured Streaming by joining the live stream with a static dimension table.

Batch SQL:
SELECT r.ride_id, r.fare, z.borough
FROM rides r
LEFT JOIN dim_zones z ON r.zone_id = z.zone_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('rides_enrichment').getOrCreate()

# Source: Kafka topic with JSON events
rides_stream = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'rides')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'ride_id STRING, zone_id STRING, fare DOUBLE').alias('data'))
    .select('data.*'))

# Static dimension table (re-read each micro-batch, so updates are picked up)
dim_zones_df = spark.read.table('dim_zones')

# Stream-to-static left outer join (same semantics as the batch LEFT JOIN)
enriched = (rides_stream.alias('r')
    .join(dim_zones_df.alias('z'), F.col('r.zone_id') == F.col('z.zone_id'), 'left_outer')
    .select(F.col('r.ride_id'), F.col('r.fare'), F.col('z.borough')))

query = (enriched.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/rides_enriched')
    .option('checkpointLocation', '/checkpoints/rides_enriched')
    .start())

query.awaitTermination()
```

---

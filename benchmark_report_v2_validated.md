# Batch-to-Streaming Model Benchmark Report

- **Timestamp:** `2026-10-05 08:39:56`
- **Base Model:** `mlx-community/Qwen2.5-Coder-7B-Instruct-4bit`
- **LoRA Adapter:** `./adapters_7b_v2`
- **Validation:** Flink SQL planned by Apache Flink 1.20 (`EXPLAIN`), PySpark executed on local Spark (see `validate_streaming.py`)
- **Overall Score:** **0/15 (0%)**
  - in-dist: 0/7
  - held-out: 0/8

## Summary

| ID | Set | Case | Runs in Flink/Spark | Semantic checks | Result | Tokens | Time |
|---|---|---|---|---|---|---|---|
| ID1 | in-dist | Flink tumbling window | ❌ | 0/2 | ❌ FAIL | 122 | 7.3s |
| ID2 | in-dist | Flink hopping window | ❌ | 0/2 | ❌ FAIL | 146 | 8.2s |
| ID3 | in-dist | Flink deduplication | ❌ | 2/2 | ❌ FAIL | 128 | 7.2s |
| ID4 | in-dist | Flink temporal join | ❌ | 1/2 | ❌ FAIL | 119 | 6.8s |
| ID5 | in-dist | PySpark window aggregation | ❌ | 1/3 | ❌ FAIL | 191 | 10.5s |
| ID6 | in-dist | PySpark stream-stream join | ❌ | 2/4 | ❌ FAIL | 116 | 6.6s |
| ID7 | in-dist | PySpark stream-static join | ❌ | 1/2 | ❌ FAIL | 113 | 6.5s |
| HO1 | held-out | Flink tumble, loose prompt, no watermark | ❌ | 1/2 | ❌ FAIL | 115 | 6.4s |
| HO2 | held-out | Flink hop, new table, unseen intervals | ❌ | 0/2 | ❌ FAIL | 146 | 8.3s |
| HO3 | held-out | Flink dedup, new table | ❌ | 2/2 | ❌ FAIL | 132 | 7.5s |
| HO4 | held-out | Flink temporal join, new tables | ❌ | 1/2 | ❌ FAIL | 131 | 7.4s |
| HO5 | held-out | PySpark window, lowercase one-line SQL | ❌ | 1/2 | ❌ FAIL | 203 | 11.1s |
| HO6 | held-out | PySpark stream-stream, new tables + gap | ❌ | 1/3 | ❌ FAIL | 118 | 6.9s |
| HO7 | held-out | PySpark stream-stream, no time columns given | ❌ | 0/2 | ❌ FAIL | 118 | 6.7s |
| HO8 | held-out | PySpark stream-static LEFT JOIN, new tables | ❌ | 2/2 | ❌ FAIL | 111 | 6.4s |

---

## Detailed Results

### ID1: Flink tumbling window (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.SqlParserException: SQL parse failed. Incorrect syntax near the keyword 'WATERMARK' at line 6, column 5.  [statement: CREATE TEMPORARY VIEW v_kafka_transactions_raw AS]`
- **Failed checks:** `WATERMARK FOR tx_time AS tx_time - INTERVAL '1' MINUTE`, `TUMBLE\(TABLE transactions_raw, DESCRIPTOR\(tx_time\), INTERVAL '10' MINUTE\)`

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
-- Apache Flink SQL Tumbling Window Pipeline
CREATE TEMPORARY VIEW v_kafka_transactions_raw AS
SELECT 
    merchant_id,
    amount,
    tx_time,
    WATERMARK FOR tx_time AS tx_time - INTERVAL '1 MINUTE'
FROM kafka_transactions_raw;

SELECT merchant_id, window_start, window_end, COUNT(*) AS tx_cnt, SUM(amount) AS total_val
FROM TABLE(
    TUMBLE(TABLE v_kafka_transactions_raw, DESCRIPTOR(tx_time), INTERVAL '10 MINUTE')
)
GROUP BY merchant_id, window_start, window_end;
```

---

### ID2: Flink hopping window (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.SqlParserException: SQL parse failed. Incorrect syntax near the keyword 'WATERMARK' at line 6, column 5.  [statement: CREATE TEMPORARY VIEW v_kafka_iot_telemetry AS]`
- **Failed checks:** `HOP\(TABLE iot_telemetry, DESCRIPTOR\(recorded_at\), INTERVAL '5' MINUTE, INTERVAL '1' HOUR\)`, `INTERVAL '2' MINUTE`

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
-- Apache Flink SQL Sliding/Hopping Window Pipeline
CREATE TEMPORARY VIEW v_kafka_iot_telemetry AS
SELECT 
    device_id,
    temperature,
    recorded_at,
    WATERMARK FOR recorded_at AS recorded_at - INTERVAL '2 MINUTE'
FROM kafka_iot_telemetry;

SELECT
    device_id,
    window_start,
    window_end,
    AVG(temperature) AS avg_temp,
    MAX(temperature) AS max_temp
FROM TABLE(
    HOP(TABLE v_kafka_iot_telemetry, DESCRIPTOR(recorded_at), INTERVAL '5 MINUTE', INTERVAL '1 HOUR')
)
GROUP BY device_id, window_start, window_end;
```

---

### ID3: Flink deduplication (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.SqlParserException: SQL parse failed. Incorrect syntax near the keyword 'WATERMARK' at line 7, column 5.  [statement: CREATE TEMPORARY VIEW v_kafka_clickstream AS]`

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
-- Apache Flink Deduplication / Top-1 Pipeline
CREATE TEMPORARY VIEW v_kafka_clickstream AS
SELECT 
    session_id,
    user_id,
    page_count,
    event_time,
    WATERMARK FOR event_time AS event_time - INTERVAL '1 MINUTE'
FROM kafka_clickstream;

SELECT 
    session_id,
    user_id,
    page_count,
    event_time
FROM (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_time DESC) AS row_num
    FROM v_kafka_clickstream
)
WHERE row_num = 1;
```

---

### ID4: Flink temporal join (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.SqlParserException: SQL parse failed. Incorrect syntax near the keyword 'WATERMARK' at line 7, column 5.  [statement: CREATE TEMPORARY VIEW v_kafka_orders AS]`
- **Failed checks:** `PRIMARY KEY \(customer_id\) NOT ENFORCED`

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
-- Apache Flink Temporal Table Enrichment Join
CREATE TEMPORARY VIEW v_kafka_orders AS
SELECT 
    order_id,
    customer_id,
    order_total,
    order_timestamp,
    WATERMARK FOR order_timestamp AS order_timestamp - INTERVAL '1 MINUTE'
FROM kafka_orders;

SELECT 
    s.order_id,
    s.order_total,
    d.tier,
    d.country
FROM v_kafka_orders AS s
JOIN dim_customers FOR SYSTEM_TIME AS OF s.order_timestamp AS d
    ON s.customer_id = d.customer_id;
```

---

### ID5: PySpark window aggregation (❌ FAIL)

- **Validation error:** `[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `created_at` cannot be resolved. Did you mean one of the following? [`value`, `timestamp`]. SQLSTATE: 42703;`
- **Failed checks:** `window\('created_at', '15 minutes?'\)`, `from_json`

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
from pyspark.sql.functions import col, window, count, avg

spark = SparkSession.builder.appName('Stream_User_Activity').getOrCreate()

streaming_df = (spark.readStream
    .format('kafka')
    .option('subscribe', 'kafka_user_activity')
    .load()
    .withWatermark('created_at', '2 minute')
    .groupBy(
        window(col('created_at'), '15 minute'),
        col('account_id')
    )
    .agg(
        count('*').alias('total_count'),
        avg(col('duration_sec')).alias('avg_val')
    ))

query = (streaming_df.writeStream
    .outputMode('append')
    .format('delta')
    .option('checkpointLocation', '/mnt/checkpoints/kafka_user_activity')
    .start('/mnt/datalake/kafka_user_activity_aggregated'))
```

---

### ID6: PySpark stream-stream join (❌ FAIL)

- **Validation error:** `[TABLE_OR_VIEW_NOT_FOUND] The table or view `transactions` cannot be found. Verify the spelling and correctness of the schema and catalog.`
- **Failed checks:** `\.alias\('a'\)`, `\.alias\('b'\)`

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
from pyspark.sql.functions import expr

left_stream = (spark.readStream.table('transactions')
    .withWatermark('tx_time', '1 minute'))

right_stream = (spark.readStream.table('status_events')
    .withWatermark('status_time', '1 minute'))

joined_stream = left_stream.join(
    right_stream,
    expr("""
        left_stream.account_id = right_stream.account_id AND
        created_at >= CURRENT_DATE - 1 AND
        updated_at >= CURRENT_DATE - 1
    """),
    'inner'
)
```

---

### ID7: PySpark stream-static join (❌ FAIL)

- **Validation error:** `[TABLE_OR_VIEW_NOT_FOUND] The table or view `transactions` cannot be found. Verify the spelling and correctness of the schema and catalog.`
- **Failed checks:** `'inner'`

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
from pyspark.sql.functions import col

# Load static dimensional reference table
static_dim_df = spark.read.table('dim_merchants')

# Streaming DataFrame
streaming_df = spark.readStream.table('transactions')

# Stream-to-Static lookup join
enriched_stream = streaming_df.join(
    static_dim_df,
    streaming_df['merchant_id'] == static_dim_df['merchant_id'],
    'left_outer'
).select(
    streaming_df['tx_id'],
    streaming_df['amount'],
    static_dim_df['category']
)
```

---

### HO1: Flink tumble, loose prompt, no watermark (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.SqlParserException: SQL parse failed. Incorrect syntax near the keyword 'WATERMARK' at line 6, column 5.  [statement: CREATE TEMPORARY VIEW v_kafka_clickstream AS]`
- **Failed checks:** `TUMBLE\(TABLE clickstream, DESCRIPTOR\(event_time\), INTERVAL '5' MINUTE\)`

**Prompt:**

```text
Convert to Apache Flink SQL with 5-minute tumbling window:
SELECT user_id, count(*) as event_count FROM clickstream WHERE event_time >= CURRENT_DATE - 1 GROUP BY user_id;
```

**Output:**

```sql
-- Apache Flink SQL Tumbling Window Pipeline
CREATE TEMPORARY VIEW v_kafka_clickstream AS
SELECT 
    user_id,
    page_count,
    event_time,
    WATERMARK FOR event_time AS event_time - INTERVAL '1 MINUTE'
FROM kafka_clickstream;

SELECT user_id, window_start, window_end, COUNT(*) AS event_count
FROM TABLE(
    TUMBLE(TABLE v_kafka_clickstream, DESCRIPTOR(event_time), INTERVAL '5 MINUTE')
)
GROUP BY user_id, window_start, window_end;
```

---

### HO2: Flink hop, new table, unseen intervals (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.SqlParserException: SQL parse failed. Incorrect syntax near the keyword 'WATERMARK' at line 6, column 5.  [statement: CREATE TEMPORARY VIEW v_kafka_energy_readings AS]`
- **Failed checks:** `HOP\(TABLE energy_readings, DESCRIPTOR\(reading_time\), INTERVAL '10' MINUTE, INTERVAL '30' MINUTE\)`, `INTERVAL '15' SECOND`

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
-- Apache Flink SQL Sliding/Hopping Window Pipeline
CREATE TEMPORARY VIEW v_kafka_energy_readings AS
SELECT 
    meter_id,
    kwh,
    reading_time,
    WATERMARK FOR reading_time AS reading_time - INTERVAL '15 SECOND'
FROM kafka_energy_readings;

SELECT
    meter_id,
    window_start,
    window_end,
    SUM(kwh) AS total_kwh,
    AVG(kwh) AS avg_kwh
FROM TABLE(
    HOP(TABLE v_kafka_energy_readings, DESCRIPTOR(reading_time), INTERVAL '10 MINUTE', INTERVAL '30 MINUTE')
)
GROUP BY meter_id, window_start, window_end;
```

---

### HO3: Flink dedup, new table (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.SqlParserException: SQL parse failed. Incorrect syntax near the keyword 'WATERMARK' at line 6, column 5.  [statement: CREATE TEMPORARY VIEW v_kafka_shipment_status AS]`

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
-- Apache Flink Deduplication / Top-1 Pipeline
CREATE TEMPORARY VIEW v_kafka_shipment_status AS
SELECT 
    shipment_id,
    status,
    updated_at,
    WATERMARK FOR updated_at AS updated_at - INTERVAL '1 MINUTE'
FROM kafka_shipment_status;

SELECT 
    shipment_id,
    status,
    updated_at
FROM (
    SELECT 
        shipment_id,
        status,
        updated_at,
        ROW_NUMBER() OVER (PARTITION BY shipment_id ORDER BY updated_at DESC) AS row_num
    FROM v_kafka_shipment_status
)
WHERE row_num = 1;
```

---

### HO4: Flink temporal join, new tables (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.SqlParserException: SQL parse failed. Incorrect syntax near the keyword 'WATERMARK' at line 7, column 5.  [statement: CREATE TEMPORARY VIEW v_kafka_bike_rentals AS]`
- **Failed checks:** `PRIMARY KEY \(station_id\) NOT ENFORCED`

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
-- Apache Flink Temporal Table Enrichment Join
CREATE TEMPORARY VIEW v_kafka_bike_rentals AS
SELECT 
    rental_id,
    station_id,
    duration_min,
    rental_time,
    WATERMARK FOR rental_time AS rental_time - INTERVAL '1 MINUTE'
FROM kafka_bike_rentals;

SELECT 
    s.rental_id,
    s.duration_min,
    d.city,
    d.capacity
FROM v_kafka_bike_rentals AS s
JOIN dim_stations FOR SYSTEM_TIME AS OF s.rental_time AS d
    ON s.station_id = d.station_id;
```

---

### HO5: PySpark window, lowercase one-line SQL (❌ FAIL)

- **Validation error:** `[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `reading_time` cannot be resolved. Did you mean one of the following? [`timestamp`, `value`]. SQLSTATE: 42703;`
- **Failed checks:** `window\('reading_time', '20 minutes?'\)`

**Prompt:**

```text
Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 20 minute tumbling window and 45 second watermark.

Batch SQL:
select meter_id, sum(kwh) as total_kwh, max(kwh) as peak_kwh from energy_readings where reading_time >= current_date - 1 group by meter_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, count, sum, max

spark = SparkSession.builder.appName('Stream_Energy_Readings').getOrCreate()

streaming_df = (spark.readStream
    .format('kafka')
    .option('subscribe', 'kafka_energy_readings')
    .load()
    .withWatermark('reading_time', '45 second')
    .groupBy(
        window(col('reading_time'), '20 minute'),
        col('meter_id')
    )
    .agg(
        sum(col('kwh')).alias('total_kwh'),
        max(col('kwh')).alias('peak_kwh')
    ))

query = (streaming_df.writeStream
    .outputMode('append')
    .format('delta')
    .option('checkpointLocation', '/mnt/checkpoints/kafka_energy_readings')
    .start('/mnt/datalake/kafka_energy_readings_aggregated'))
```

---

### HO6: PySpark stream-stream, new tables + gap (❌ FAIL)

- **Validation error:** `[TABLE_OR_VIEW_NOT_FOUND] The table or view `cart_events` cannot be found. Verify the spelling and correctness of the schema and catalog.`
- **Failed checks:** `\.alias\('c'\)`, `\.alias\('k'\)`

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
from pyspark.sql.functions import expr

left_stream = (spark.readStream.table('cart_events')
    .withWatermark('cart_time', '2 minute'))

right_stream = (spark.readStream.table('checkouts')
    .withWatermark('checkout_time', '30 minute'))

joined_stream = left_stream.join(
    right_stream,
    expr("""
        left_stream.session_id = right_stream.session_id AND
        created_at >= cart_time AND
        created_at <= cart_time + interval 30 minutes
    """),
    'inner'
)
```

---

### HO7: PySpark stream-stream, no time columns given (❌ FAIL)

- **Validation error:** `[TABLE_OR_VIEW_NOT_FOUND] The table or view `batch_payments` cannot be found. Verify the spelling and correctness of the schema and catalog.`
- **Failed checks:** `\.alias\('o'\)`, `\.alias\('s'\)`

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
from pyspark.sql.functions import expr

left_stream = (spark.readStream.table('batch_payments')
    .withWatermark('tx_time', '2 minute'))

right_stream = (spark.readStream.table('stream_status_events')
    .withWatermark('created_at', '2 minute'))

joined_stream = left_stream.join(
    right_stream,
    expr("""
        left_stream.account_id = right_stream.account_id AND
        created_at >= tx_time AND
        created_at <= tx_time + interval 30 minutes
    """),
    'inner'
)
```

---

### HO8: PySpark stream-static LEFT JOIN, new tables (❌ FAIL)

- **Validation error:** `[TABLE_OR_VIEW_NOT_FOUND] The table or view `rides` cannot be found. Verify the spelling and correctness of the schema and catalog.`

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
from pyspark.sql.functions import col

# Load static dimensional reference table
static_dim_df = spark.read.table('dim_zones')

# Streaming DataFrame
streaming_df = spark.readStream.table('rides')

# Stream-to-Static lookup join
enriched_stream = streaming_df.join(
    static_dim_df,
    streaming_df['zone_id'] == static_dim_df['zone_id'],
    'left_outer'
).select(
    streaming_df['ride_id'],
    streaming_df['fare'],
    static_dim_df['borough']
)
```

---

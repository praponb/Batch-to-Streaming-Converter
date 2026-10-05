# Batch-to-Streaming Model Benchmark Report

- **Timestamp:** `2026-10-04 17:59:23`
- **Base Model:** `mlx-community/Qwen2.5-Coder-7B-Instruct-4bit`
- **LoRA Adapter:** `./adapters_7b_v2`
- **Overall Score:** **6/6 (100.0%)**

## Summary

| ID | Pattern Name | Status | Elapsed | Missing Keywords |
|---|---|---|---|---|
| PATTERN_1 | Flink: Tumbling Window (Table TVF) | ✅ PASS | 11.82s | - |
| PATTERN_2 | Flink: Hopping / Sliding Window | ✅ PASS | 12.87s | - |
| PATTERN_3 | Flink: Event-Time Deduplication (Top-1) | ✅ PASS | 11.74s | - |
| PATTERN_4 | Flink: Temporal Table Enrichment Join | ✅ PASS | 11.01s | - |
| PATTERN_5 | PySpark: Streaming Window Aggregation | ✅ PASS | 15.00s | - |
| PATTERN_6 | PySpark: Stream-to-Stream Join (Dual Watermark) | ✅ PASS | 10.93s | - |

---

## Detailed Results

### PATTERN_1: Flink: Tumbling Window (Table TVF) (✅ PASSED)

- **Execution Time:** 11.82s
- **Required Keywords:** `WATERMARK FOR`, `TABLE(`, `TUMBLE(`, `DESCRIPTOR(`, `window_start`, `window_end`

**Generated Output:**

==========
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
==========
Prompt: 146 tokens, 151.503 tokens-per-sec
Generation: 123 tokens, 19.649 tokens-per-sec
Peak memory: 4.833 GB

---

### PATTERN_2: Flink: Hopping / Sliding Window (✅ PASSED)

- **Execution Time:** 12.87s
- **Required Keywords:** `WATERMARK FOR`, `TABLE(`, `HOP(`, `DESCRIPTOR(`, `window_start`, `window_end`

**Generated Output:**

==========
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
==========
Prompt: 155 tokens, 161.947 tokens-per-sec
Generation: 147 tokens, 19.671 tokens-per-sec
Peak memory: 4.852 GB

---

### PATTERN_3: Flink: Event-Time Deduplication (Top-1) (✅ PASSED)

- **Execution Time:** 11.74s
- **Required Keywords:** `ROW_NUMBER()`, `PARTITION BY`, `ORDER BY`, `DESC`, `= 1`

**Generated Output:**

==========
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
==========
Prompt: 137 tokens, 141.760 tokens-per-sec
Generation: 129 tokens, 19.727 tokens-per-sec
Peak memory: 4.800 GB

---

### PATTERN_4: Flink: Temporal Table Enrichment Join (✅ PASSED)

- **Execution Time:** 11.01s
- **Required Keywords:** `WATERMARK FOR`, `FOR SYSTEM_TIME AS OF`

**Generated Output:**

==========
```sql
-- Apache Flink Temporal Table Enrichment Join
CREATE TEMPORARY VIEW v_kafka_orders AS
SELECT 
    order_id,
    customer_id,
    order_total,
    order_timestamp,
    WATERMARK FOR order_timestamp AS order_timestamp - INTERVAL '30 SECOND'
FROM kafka_orders;

SELECT 
    s.order_id,
    s.order_total,
    d.tier,
    d.country
FROM v_kafka_orders AS s
JOIN dim_users FOR SYSTEM_TIME AS OF s.order_timestamp AS d
    ON s.customer_id = d.user_id;
```
==========
Prompt: 126 tokens, 156.444 tokens-per-sec
Generation: 119 tokens, 19.763 tokens-per-sec
Peak memory: 4.768 GB

---

### PATTERN_5: PySpark: Streaming Window Aggregation (✅ PASSED)

- **Execution Time:** 15.00s
- **Required Keywords:** `readStream`, `withWatermark`, `groupBy`, `window(`, `writeStream`, `checkpointLocation`

**Generated Output:**

==========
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
==========
Prompt: 140 tokens, 146.531 tokens-per-sec
Generation: 192 tokens, 19.646 tokens-per-sec
Peak memory: 4.810 GB

---

### PATTERN_6: PySpark: Stream-to-Stream Join (Dual Watermark) (✅ PASSED)

- **Execution Time:** 10.93s
- **Required Keywords:** `withWatermark`, `join(`, `expr(`, `interval`, `inner`

**Generated Output:**

==========
```python
from pyspark.sql.functions import expr

left_stream = (spark.readStream.table('transactions')
    .withWatermark('tx_time', '1 minute'))

right_stream = (spark.readStream.table('stream_status_events')
    .withWatermark('created_at', '1 minute'))

joined_stream = left_stream.join(
    right_stream,
    expr("""
        left_stream.account_id = right_stream.account_id AND
        created_at >= tx_time AND
        created_at <= tx_time + interval 2 hours
    """),
    'inner'
)
```
==========
Prompt: 128 tokens, 159.469 tokens-per-sec
Generation: 117 tokens, 19.761 tokens-per-sec
Peak memory: 4.775 GB

---

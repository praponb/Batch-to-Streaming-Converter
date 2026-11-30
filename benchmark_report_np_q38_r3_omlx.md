# Batch-to-Streaming Model Benchmark Report

- **Timestamp:** `2026-12-01 05:37:21`
- **Served Model:** `b2s-q38-r3` at `http://127.0.0.1:8080` (OpenAI API)
- **Suite:** `np` (20 cases)
- **Chat template:** `enable_thinking=False`
- **Validation:** Flink SQL planned by Apache Flink 1.20 (`EXPLAIN`), PySpark executed on local Spark (see `validate_streaming.py`)
- **Overall Score:** **3/20 (15%)**
  - new-flink: 3/11
  - new-pyspark: 0/9

## Summary

| ID | Set | Case | Runs in Flink/Spark | Semantic checks | Result | Tokens | Time |
|---|---|---|---|---|---|---|---|
| NF1 | new-flink | Flink session window | ❌ | 4/5 | ❌ FAIL | 237 | 7.8s |
| NF2 | new-flink | Flink window Top-N | ❌ | 3/4 | ❌ FAIL | 415 | 13.3s |
| NF3 | new-flink | Flink tumble + HAVING | ✅ | 2/3 | ❌ FAIL | 240 | 7.7s |
| NF4 | new-flink | Flink tumble + CASE WHEN | ✅ | 3/3 | ✅ PASS | 243 | 7.8s |
| NF5 | new-flink | Flink tumble + COUNT(DISTINCT) | ✅ | 2/2 | ✅ PASS | 241 | 7.8s |
| NF6 | new-flink | Flink interval join (stream-stream) | ❌ | 3/4 | ❌ FAIL | 389 | 12.4s |
| NF7 | new-flink | Flink CTE with business filter | ❌ | 4/4 | ❌ FAIL | 259 | 8.4s |
| NF8 | new-flink | Flink non-windowed running aggregation | ❌ | 7/7 | ❌ FAIL | 231 | 7.4s |
| NF9 | new-flink | Flink temporal join, two dimensions | ❌ | 4/4 | ❌ FAIL | 548 | 17.5s |
| NF10 | new-flink | Flink LEFT temporal join | ✅ | 2/2 | ✅ PASS | 394 | 12.7s |
| NF11 | new-flink | Flink tumble, 2 group keys + filter, lowercase loose | ✅ | 3/4 | ❌ FAIL | 260 | 8.4s |
| NS1 | new-pyspark | PySpark session window | ✅ | 1/2 | ❌ FAIL | 352 | 11.3s |
| NS2 | new-pyspark | PySpark sliding window | ✅ | 1/2 | ❌ FAIL | 337 | 10.9s |
| NS3 | new-pyspark | PySpark dedup with watermark | ✅ | 1/2 | ❌ FAIL | 394 | 12.7s |
| NS4 | new-pyspark | PySpark tumble + HAVING | ✅ | 1/2 | ❌ FAIL | 358 | 11.6s |
| NS5 | new-pyspark | PySpark COUNT(DISTINCT) in a stream | ❌ | 1/2 | ❌ FAIL | 356 | 11.5s |
| NS6 | new-pyspark | PySpark stream-static, two dimensions | ❌ | 2/2 | ❌ FAIL | 392 | 12.6s |
| NS7 | new-pyspark | PySpark tumble + CASE WHEN | ❌ | 2/3 | ❌ FAIL | 362 | 11.7s |
| NS8 | new-pyspark | PySpark stream-stream LEFT OUTER join | ❌ | 4/5 | ❌ FAIL | 502 | 16.2s |
| NS9 | new-pyspark | PySpark tumble, 2 group keys + filter | ✅ | 2/3 | ❌ FAIL | 358 | 11.6s |

---

## Detailed Results

### NF1: Flink session window (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.ValidationException: SQL validation failed. At line 0, column 0: Cannot apply '$SCALAR_QUERY' to arguments of type '$SCALAR_QUERY(<RECORDTYPE(VARCHAR(2147483647) VIEWER_ID, INTEGER WATCH_SEC, TIMESTAMP(3) *ROWTIME* PLAYED_AT)>)'. Supported form(s): '$SCALAR_QUERY(<RECORD  [statement: SELECT]`
- **Failed checks:** `SESSION\(`

**Prompt:**

```text
Requirement: Convert this batch SQL to Apache Flink SQL using session windows with a 30 MINUTE inactivity gap per viewer and a watermark of 1 MINUTE.

Batch SQL:
SELECT viewer_id, COUNT(*) AS plays, SUM(watch_sec) AS total_watch_sec
FROM video_plays
WHERE played_at >= CURRENT_DATE - 1
GROUP BY viewer_id;
```

**Output:**

```sql
-- Source: Kafka-backed video_plays stream with an event-time watermark
CREATE TABLE video_plays (
    viewer_id STRING,
    watch_sec INT,
    played_at TIMESTAMP(3),
    WATERMARK FOR played_at AS played_at - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'video_plays',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'video_plays_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Session window: 30-minute windows that advance when a viewer has no event for 30 minutes
SELECT
    viewer_id,
    window_start,
    window_end,
    COUNT(*) AS plays,
    SUM(watch_sec) AS total_watch_sec
FROM TABLE(
    SESSION_WINDOW(TABLE video_plays, INTERVAL '30' MINUTE)
)
GROUP BY viewer_id, window_start, window_end;
```

---

### NF2: Flink window Top-N (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.ValidationException: SQL validation failed. From line 4, column 37 to line 4, column 43: Column 'revenue' not found in any table  [statement: SELECT product_code, revenue]`
- **Failed checks:** `PARTITION BY window_start, window_end`

**Prompt:**

```text
Requirement: Convert this batch report to Apache Flink SQL: for every 1 HOUR tumbling window, return the top 3 products by revenue. Use a watermark of 30 SECOND.

Batch SQL:
SELECT product_code, revenue FROM (
    SELECT product_code, SUM(line_total) AS revenue,
           ROW_NUMBER() OVER (ORDER BY SUM(line_total) DESC) AS rn
    FROM pharmacy_orders
    WHERE ordered_at >= CURRENT_DATE - 1
    GROUP BY product_code
) t
WHERE rn <= 3;
```

**Output:**

```sql
-- Source: Kafka-backed pharmacy_orders stream with an event-time watermark
CREATE TABLE pharmacy_orders (
    product_code STRING,
    line_total DOUBLE,
    ordered_at TIMESTAMP(3),
    WATERMARK FOR ordered_at AS ordered_at - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'pharmacy_orders',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'pharmacy_orders_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 1-hour tumbling window aggregation (replaces the batch date filter)
SELECT
    product_code,
    window_start,
    window_end,
    SUM(line_total) AS revenue
FROM TABLE(
    TUMBLE(TABLE pharmacy_orders, DESCRIPTOR(ordered_at), INTERVAL '1' HOUR)
)
GROUP BY product_code, window_start, window_end;

-- Event-time deduplication (keeps the latest row per key and produces an append-only result)
SELECT product_code, window_start, window_end, line_total
FROM (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY product_code, window_start, window_end ORDER BY ordered_at DESC) AS row_num
    FROM TABLE(
        TUMBLE(TABLE pharmacy_orders, DESCRIPTOR(ordered_at), INTERVAL '1' HOUR)
    )
)
WHERE row_num = 1;

-- Top 3 products by revenue (replaces the batch subquery)
SELECT product_code, revenue
FROM (
    SELECT *,
        ROW_NUMBER() OVER (ORDER BY revenue DESC) AS rn
    FROM TABLE(
        TUMBLE(TABLE pharmacy_orders, DESCRIPTOR(ordered_at), INTERVAL '1' HOUR)
    )
)
WHERE rn <= 3;
```

---

### NF3: Flink tumble + HAVING (❌ FAIL)

- **Failed checks:** `HAVING COUNT\(\*\) > 5`

**Prompt:**

```text
Requirement: Convert this batch fraud check to Apache Flink SQL with a 1 MINUTE tumbling window and a watermark of 5 SECOND. Only emit cards with more than 5 swipes in a window.

Batch SQL:
SELECT card_no, COUNT(*) AS swipe_cnt, SUM(swipe_amt) AS swipe_total
FROM card_swipes
WHERE swiped_at >= CURRENT_DATE - 1
GROUP BY card_no
HAVING COUNT(*) > 5;
```

**Output:**

```sql
-- Source: Kafka-backed card_swipes stream with an event-time watermark
CREATE TABLE card_swipes (
    card_no STRING,
    swipe_amt DOUBLE,
    swiped_at TIMESTAMP(3),
    WATERMARK FOR swiped_at AS swiped_at - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'card_swipes',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'card_swipes_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 1-minute tumbling window aggregation (replaces the batch date filter)
SELECT
    card_no,
    window_start,
    window_end,
    COUNT(*) AS swipe_cnt,
    SUM(swipe_amt) AS swipe_total
FROM TABLE(
    TUMBLE(TABLE card_swipes, DESCRIPTOR(swiped_at), INTERVAL '1' MINUTE)
)
GROUP BY card_no, window_start, window_end;
```

---

### NF4: Flink tumble + CASE WHEN (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 5 MINUTE and a watermark of 10 SECOND.

Batch SQL:
SELECT gateway,
       COUNT(*) AS attempts,
       SUM(CASE WHEN result_code = 'DECLINED' THEN 1 ELSE 0 END) AS declines
FROM checkout_attempts
WHERE attempted_at >= CURRENT_DATE - 1
GROUP BY gateway;
```

**Output:**

```sql
-- Source: Kafka-backed checkout_attempts stream with an event-time watermark
CREATE TABLE checkout_attempts (
    gateway STRING,
    result_code STRING,
    attempted_at TIMESTAMP(3),
    WATERMARK FOR attempted_at AS attempted_at - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'checkout_attempts',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'checkout_attempts_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 5-minute tumbling window aggregation (replaces the batch date filter)
SELECT
    gateway,
    window_start,
    window_end,
    COUNT(*) AS attempts,
    SUM(CASE WHEN result_code = 'DECLINED' THEN 1 ELSE 0 END) AS declines
FROM TABLE(
    TUMBLE(TABLE checkout_attempts, DESCRIPTOR(attempted_at), INTERVAL '5' MINUTE)
)
GROUP BY gateway, window_start, window_end;
```

---

### NF5: Flink tumble + COUNT(DISTINCT) (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 1 HOUR and a watermark of 1 MINUTE.

Batch SQL:
SELECT podcast_id, COUNT(DISTINCT listener_id) AS unique_listeners, COUNT(*) AS listens
FROM podcast_listens
WHERE listened_at >= CURRENT_DATE - 1
GROUP BY podcast_id;
```

**Output:**

```sql
-- Source: Kafka-backed podcast_listens stream with an event-time watermark
CREATE TABLE podcast_listens (
    podcast_id STRING,
    listener_id STRING,
    listened_at TIMESTAMP(3),
    WATERMARK FOR listened_at AS listened_at - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'podcast_listens',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'podcast_listens_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 1-hour tumbling window aggregation (replaces the batch date filter)
SELECT
    podcast_id,
    window_start,
    window_end,
    COUNT(DISTINCT listener_id) AS unique_listeners,
    COUNT(*) AS listens
FROM TABLE(
    TUMBLE(TABLE podcast_listens, DESCRIPTOR(listened_at), INTERVAL '1' HOUR)
)
GROUP BY podcast_id, window_start, window_end;
```

---

### NF6: Flink interval join (stream-stream) (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.ValidationException: Temporal Table Join requires primary key in versioned table, but no primary key can be found. The physical plan is:  [statement: SELECT]`
- **Failed checks:** `NOT FOR SYSTEM_TIME AS OF`

**Prompt:**

```text
Requirement: Convert this batch join into an Apache Flink SQL interval join between two Kafka streams. A delivery receipt must arrive within 10 MINUTE after the SMS was sent. Use a watermark of 30 SECOND on both streams.

Batch SQL:
SELECT s.msg_id, s.carrier_code, r.delivery_state
FROM sms_sent s
JOIN sms_receipts r ON s.msg_id = r.msg_id
WHERE s.sent_at >= CURRENT_DATE - 1
  AND r.receipt_time >= CURRENT_DATE - 1;
```

**Output:**

```sql
-- Sources: two Kafka topics with JSON events
CREATE TABLE sms_sent (
    msg_id STRING,
    carrier_code STRING,
    sent_at TIMESTAMP(3),
    WATERMARK FOR sent_at AS sent_at - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'sms_sent',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'sms_sent_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

CREATE TABLE sms_receipts (
    msg_id STRING,
    delivery_state STRING,
    receipt_time TIMESTAMP(3),
    WATERMARK FOR receipt_time AS receipt_time - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'sms_receipts',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'sms_receipts_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Event-time interval join: each event in sms_sent is matched with an sms_receipts event
-- within 10 minutes after sent_at; events in sms_receipts older than 10 minutes after sent_at are ignored.
SELECT
    s.msg_id,
    s.carrier_code,
    r.delivery_state
FROM sms_sent AS s
JOIN sms_receipts FOR SYSTEM_TIME AS OF s.sent_at AS r
    ON s.msg_id = r.msg_id
    AND r.receipt_time >= s.sent_at AND r.receipt_time <= s.sent_at + INTERVAL '10' MINUTE;
```

---

### NF7: Flink CTE with business filter (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.ValidationException: SQL validation failed. From line 10, column 7 to line 10, column 21: Column 'transfer_status' not found in any table  [statement: SELECT]`

**Prompt:**

```text
Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 15 MINUTE and a watermark of 2 MINUTE. Keep the business filter.

Batch SQL:
WITH completed AS (
    SELECT branch_code, txn_amt, txn_time
    FROM bank_transfers
    WHERE transfer_status = 'COMPLETED' AND txn_amt > 1000
)
SELECT branch_code, COUNT(*) AS big_transfers, SUM(txn_amt) AS big_total
FROM completed
WHERE txn_time >= CURRENT_DATE - 1
GROUP BY branch_code;
```

**Output:**

```sql
-- Source: Kafka-backed bank_transfers stream with an event-time watermark
CREATE TABLE bank_transfers (
    branch_code STRING,
    txn_amt DOUBLE,
    txn_time TIMESTAMP(3),
    WATERMARK FOR txn_time AS txn_time - INTERVAL '2' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'bank_transfers',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'bank_transfers_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 15-minute tumbling window aggregation (replaces the batch date filter)
SELECT
    branch_code,
    window_start,
    window_end,
    COUNT(*) AS big_transfers,
    SUM(txn_amt) AS big_total
FROM TABLE(
    TUMBLE(TABLE bank_transfers, DESCRIPTOR(txn_time), INTERVAL '15' MINUTE)
)
WHERE transfer_status = 'COMPLETED' AND txn_amt > 1000
GROUP BY branch_code, window_start, window_end;
```

---

### NF8: Flink non-windowed running aggregation (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.SqlParserException: SQL parse failed. Incorrect syntax near the keyword 'GROUP_CONCAT' at line 6, column 5.  [statement: SELECT]`

**Prompt:**

```text
Requirement: Convert this batch SQL to Apache Flink SQL as a continuously updating aggregation with no time windows: keep a running total per hotel since the job started.

Batch SQL:
SELECT hotel_code, COUNT(*) AS bookings, SUM(room_nights) AS nights
FROM hotel_bookings
GROUP BY hotel_code;
```

**Output:**

```sql
-- Source: Kafka-backed hotel_bookings stream with an event-time watermark
-- No watermark delay was specified; using 1-minute allowed lateness.
CREATE TABLE hotel_bookings (
    hotel_code STRING,
    room_nights INT,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'hotel_bookings',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'hotel_bookings_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Running total aggregation (replaces the batch GROUP BY)
SELECT
    hotel_code,
    COUNT(*) AS bookings,
    SUM(room_nights) AS nights
FROM TABLE(
    GROUP_CONCAT(hotel_bookings, 'hotel_code', 'bookings', 'nights')
)
GROUP BY hotel_code;
```

---

### NF9: Flink temporal join, two dimensions (❌ FAIL)

- **Validation error:** `: org.apache.flink.table.api.ValidationException: SQL validation failed. From line 10, column 10 to line 10, column 20: Column 'picker_code' not found in table 'w'  [statement: SELECT]`

**Prompt:**

```text
Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join. Both dimension tables are versioned changelogs.

Batch SQL:
SELECT w.pick_id, w.qty_picked, b.bin_zone, p.picker_name
FROM warehouse_picks w
JOIN dim_bins b ON w.bin_code = b.bin_code
JOIN dim_pickers p ON w.picker_code = p.picker_code
WHERE w.picked_at >= CURRENT_DATE - 1;
```

**Output:**

```sql
-- Fact stream: Kafka-backed warehouse_picks with an event-time watermark
-- No watermark delay was specified; using 1-minute allowed lateness.
CREATE TABLE warehouse_picks (
    pick_id STRING,
    bin_code STRING,
    qty_picked INT,
    picked_at TIMESTAMP(3),
    WATERMARK FOR picked_at AS picked_at - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'warehouse_picks',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'warehouse_picks_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Versioned dimension table: changelog of dim_bins keyed by bin_code
CREATE TABLE dim_bins (
    bin_code STRING,
    bin_zone STRING,
    bin_capacity INT,
    update_time TIMESTAMP(3),
    PRIMARY KEY (bin_code) NOT ENFORCED,
    WATERMARK FOR update_time AS update_time
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dim_bins',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json'
);

-- Versioned dimension table: changelog of dim_pickers keyed by picker_code
CREATE TABLE dim_pickers (
    picker_code STRING,
    picker_name STRING,
    update_time TIMESTAMP(3),
    PRIMARY KEY (picker_code) NOT ENFORCED,
    WATERMARK FOR update_time AS update_time
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dim_pickers',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json'
);

-- Event-time temporal join: each event is enriched with the dim_bins and dim_pickers rows valid at picked_at
SELECT
    w.pick_id,
    w.qty_picked,
    b.bin_zone,
    p.picker_name
FROM warehouse_picks AS w
JOIN dim_bins FOR SYSTEM_TIME AS OF w.picked_at AS b
    ON w.bin_code = b.bin_code
JOIN dim_pickers FOR SYSTEM_TIME AS OF w.picked_at AS p
    ON w.picker_code = p.picker_code;
```

---

### NF10: Flink LEFT temporal join (✅ PASS)


**Prompt:**

```text
Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join. Keep every charging session even when the charger is unknown.

Batch SQL:
SELECT c.charge_id, c.energy_wh, s.operator_name, s.max_power
FROM ev_charging c
LEFT JOIN dim_chargers s ON c.charger_code = s.charger_code
WHERE c.plugged_at >= CURRENT_DATE - 1;
```

**Output:**

```sql
-- Fact stream: Kafka-backed ev_charging with an event-time watermark
-- No watermark delay was specified; using 1-minute allowed lateness.
CREATE TABLE ev_charging (
    charge_id STRING,
    charger_code STRING,
    energy_wh DOUBLE,
    plugged_at TIMESTAMP(3),
    WATERMARK FOR plugged_at AS plugged_at - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'ev_charging',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'ev_charging_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- Versioned dimension table: changelog of dim_chargers keyed by charger_code
CREATE TABLE dim_chargers (
    charger_code STRING,
    operator_name STRING,
    max_power DOUBLE,
    update_time TIMESTAMP(3),
    PRIMARY KEY (charger_code) NOT ENFORCED,
    WATERMARK FOR update_time AS update_time
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'dim_chargers',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json'
);

-- Event-time temporal join: each event is enriched with the dim_chargers row valid at plugged_at
SELECT
    c.charge_id,
    c.energy_wh,
    s.operator_name,
    s.max_power
FROM ev_charging AS c
LEFT JOIN dim_chargers FOR SYSTEM_TIME AS OF c.plugged_at AS s
    ON c.charger_code = s.charger_code;
```

---

### NF11: Flink tumble, 2 group keys + filter, lowercase loose (❌ FAIL)

- **Failed checks:** `verdict = 'REJECT'`

**Prompt:**

```text
Convert to Apache Flink SQL with 10-minute tumbling windows and a 20 second watermark:
select line_no, shift_cd, count(*) as defects, avg(defect_size_mm) as avg_size from qa_inspections where verdict = 'REJECT' and inspected_at >= current_date - 1 group by line_no, shift_cd;
```

**Output:**

```sql
-- Source: Kafka-backed qa_inspections stream with an event-time watermark
CREATE TABLE qa_inspections (
    line_no STRING,
    shift_cd STRING,
    defect_size_mm DOUBLE,
    inspected_at TIMESTAMP(3),
    WATERMARK FOR inspected_at AS inspected_at - INTERVAL '20' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'qa_inspections',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'qa_inspections_streaming',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 10-minute tumbling window aggregation (replaces the batch date filter)
SELECT
    line_no,
    shift_cd,
    window_start,
    window_end,
    COUNT(*) AS defects,
    AVG(defect_size_mm) AS avg_size
FROM TABLE(
    TUMBLE(TABLE qa_inspections, DESCRIPTOR(inspected_at), INTERVAL '10' MINUTE)
)
GROUP BY line_no, shift_cd, window_start, window_end;
```

---

### NS1: PySpark session window (❌ FAIL)

- **Failed checks:** `session_window\((F\.col\()?['\"]browsed_at['\"]\)?, '20 minutes'\)`

**Prompt:**

```text
Requirement: Convert this batch aggregation into PySpark Structured Streaming using session windows with a 20 minute gap and a 1 minute watermark.

Batch SQL:
SELECT shopper_id, COUNT(*) AS page_hits, MAX(cart_value) AS max_cart
FROM shop_browsing
WHERE browsed_at >= CURRENT_DATE - 1
GROUP BY shopper_id;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('shop_browsing_windowed_aggregation').getOrCreate()

# Source: Kafka topic with JSON events
events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'shop_browsing')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'shopper_id STRING, cart_value DOUBLE, browsed_at TIMESTAMP').alias('data'))
    .select('data.*'))

# 20-minute session window; the watermark bounds state for late events
aggregated = (events
    .withWatermark('browsed_at', '1 minute')
    .groupBy(F.window('browsed_at', '20 minutes'), 'shopper_id')
    .agg(
        F.count('*').alias('page_hits'),
        F.max('cart_value').alias('max_cart'))
    .select('shopper_id', F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'), 'page_hits', 'max_cart'))

query = (aggregated.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/shop_browsing_windowed')
    .option('checkpointLocation', '/checkpoints/shop_browsing_windowed')
    .start())

query.awaitTermination()
```

---

### NS2: PySpark sliding window (❌ FAIL)

- **Failed checks:** `window\((F\.col\()?['\"]requested_at['\"]\)?, '(1 hours?|60 minutes)', '10 minutes'\)`

**Prompt:**

```text
Requirement: Convert this batch aggregation into PySpark Structured Streaming with a sliding window of 1 hour that slides every 10 minutes and a 5 minute watermark.

Batch SQL:
SELECT api_route, COUNT(*) AS calls, AVG(latency_ms) AS avg_latency
FROM api_requests
WHERE requested_at >= CURRENT_DATE - 1
GROUP BY api_route;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('api_requests_windowed_aggregation').getOrCreate()

# Source: Kafka topic with JSON events
events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'api_requests')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'api_route STRING, latency_ms BIGINT, requested_at TIMESTAMP').alias('data'))
    .select('data.*'))

# 1-hour windows that advance every 10 minutes
aggregated = (events
    .withWatermark('requested_at', '5 minutes')
    .groupBy(F.window('requested_at', '10 minutes'), 'api_route')
    .agg(
        F.count('*').alias('calls'),
        F.avg('latency_ms').alias('avg_latency'))
    .select('api_route', F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'), 'calls', 'avg_latency'))

query = (aggregated.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/api_requests_windowed')
    .option('checkpointLocation', '/checkpoints/api_requests_windowed')
    .start())

query.awaitTermination()
```

---

### NS3: PySpark dedup with watermark (❌ FAIL)

- **Failed checks:** `dropDuplicates(WithinWatermark)?\(\[?'beat_id'`

**Prompt:**

```text
Requirement: Convert this batch deduplication into PySpark Structured Streaming. Kafka can deliver the same heartbeat more than once; drop duplicates by beat_id, tolerating 10 minutes of late data.

Batch SQL:
SELECT DISTINCT beat_id, host_name, cpu_pct, beat_time
FROM host_heartbeats
WHERE beat_time >= CURRENT_DATE - 1;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('host_heartbeats_deduplication').getOrCreate()

# Source: Kafka topic with JSON events
events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'host_heartbeats')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'beat_id STRING, host_name STRING, cpu_pct DOUBLE, beat_time TIMESTAMP').alias('data'))
    .select('data.*'))

# 10-minute time-bounded deduplication: keeps the latest row per key and emits an update when a newer row arrives
deduped = (events
    .withWatermark('beat_time', '10 minutes')
    .groupBy(F.window('beat_time', '10 minutes'), 'beat_id')
    .agg(
        F.max('host_name').alias('host_name'),
        F.max('cpu_pct').alias('cpu_pct'),
        F.max('beat_time').alias('beat_time'))
    .select('beat_id', F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'), 'host_name', 'cpu_pct', 'beat_time'))

query = (deduped.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/host_heartbeats_deduped')
    .option('checkpointLocation', '/checkpoints/host_heartbeats_deduped')
    .start())

query.awaitTermination()
```

---

### NS4: PySpark tumble + HAVING (❌ FAIL)

- **Failed checks:** `\.(filter|where)\(.{0,60}> ?20`

**Prompt:**

```text
Requirement: Convert this batch query into PySpark Structured Streaming with a 10 minute tumbling window and 1 minute watermark. Only keep ATMs with more than 20 withdrawals in a window.

Batch SQL:
SELECT atm_code, COUNT(*) AS withdrawals, SUM(cash_out) AS cash_total
FROM atm_withdrawals
WHERE withdrawn_at >= CURRENT_DATE - 1
GROUP BY atm_code
HAVING COUNT(*) > 20;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('atm_withdrawals_windowed_aggregation').getOrCreate()

# Source: Kafka topic with JSON events
events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'atm_withdrawals')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'atm_code STRING, cash_out DOUBLE, withdrawn_at TIMESTAMP').alias('data'))
    .select('data.*'))

# 10-minute tumbling window; the watermark bounds state for late events
aggregated = (events
    .withWatermark('withdrawn_at', '1 minute')
    .groupBy(F.window('withdrawn_at', '10 minutes'), 'atm_code')
    .agg(
        F.count('*').alias('withdrawals'),
        F.sum('cash_out').alias('cash_total'))
    .select('atm_code', F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'), 'withdrawals', 'cash_total'))

query = (aggregated.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/atm_withdrawals_windowed')
    .option('checkpointLocation', '/checkpoints/atm_withdrawals_windowed')
    .start())

query.awaitTermination()
```

---

### NS5: PySpark COUNT(DISTINCT) in a stream (❌ FAIL)

- **Validation error:** `Distinct aggregations are not supported on streaming DataFrames/Datasets. Consider using approx_count_distinct() instead.;`
- **Failed checks:** `approx_count_distinct|approxCountDistinct|foreachBatch`

**Prompt:**

```text
Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 1 hour tumbling window and 2 minute watermark.

Batch SQL:
SELECT store_code, COUNT(DISTINCT member_id) AS unique_members, SUM(basket_amt) AS sales
FROM loyalty_scans
WHERE scanned_at >= CURRENT_DATE - 1
GROUP BY store_code;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('loyalty_scans_windowed_aggregation').getOrCreate()

# Source: Kafka topic with JSON events
events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'loyalty_scans')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'store_code STRING, member_id STRING, basket_amt DOUBLE, scanned_at TIMESTAMP').alias('data'))
    .select('data.*'))

# 1-hour tumbling window; the watermark bounds state for late events
aggregated = (events
    .withWatermark('scanned_at', '2 minutes')
    .groupBy(F.window('scanned_at', '1 hour'), 'store_code')
    .agg(
        F.countDistinct('member_id').alias('unique_members'),
        F.sum('basket_amt').alias('sales'))
    .select('store_code', F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'), 'unique_members', 'sales'))

query = (aggregated.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/loyalty_scans_windowed')
    .option('checkpointLocation', '/checkpoints/loyalty_scans_windowed')
    .start())

query.awaitTermination()
```

---

### NS6: PySpark stream-static, two dimensions (❌ FAIL)

- **Validation error:** `[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `t`.`event_code` cannot be resolved. Did you mean one of the following? [`e`.`event_code`, `t`.`venue_code`, `v`.`venue_code`, `t`.`seat_price`, `v`.`venue_name`]. SQLSTATE: 42703;`

**Prompt:**

```text
Requirement: Convert this batch enrichment query into PySpark Structured Streaming by joining the live stream with two static dimension tables.

Batch SQL:
SELECT t.ticket_id, t.seat_price, v.venue_name, e.artist
FROM ticket_sales t
JOIN dim_venues v ON t.venue_code = v.venue_code
JOIN dim_events e ON t.event_code = e.event_code;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('ticket_sales_enrichment').getOrCreate()

# Source: Kafka topic with JSON events
ticket_sales_stream = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'ticket_sales')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'ticket_id STRING, venue_code STRING, seat_price DOUBLE').alias('data'))
    .select('data.*'))

# Static dimension tables (re-read each micro-batch, so updates are picked up)
dim_venues_df = spark.read.table('dim_venues')
dim_events_df = spark.read.table('dim_events')

# Stream-to-static inner joins (same semantics as the batch JOINs)
enriched = (ticket_sales_stream.alias('t')
    .join(dim_venues_df.alias('v'), F.col('t.venue_code') == F.col('v.venue_code'), 'inner')
    .join(dim_events_df.alias('e'), F.col('t.event_code') == F.col('e.event_code'), 'inner')
    .select(F.col('t.ticket_id'), F.col('t.seat_price'), F.col('v.venue_name'), F.col('e.artist')))

query = (enriched.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/ticket_sales_enriched')
    .option('checkpointLocation', '/checkpoints/ticket_sales_enriched')
    .start())

query.awaitTermination()
```

---

### NS7: PySpark tumble + CASE WHEN (❌ FAIL)

- **Validation error:** `[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve "sum((drop_status = LATE))" due to data type mismatch: The first parameter requires the "NUMERIC" or "ANSI INTERVAL" type, however "(drop_status = LATE)" has the type "BOOLEAN". SQLSTATE: 42K09;`
- **Failed checks:** `when\(\(?F\.col\(['\"]drop_status['\"]\) ?== ?['\"]LATE['\"]|CASE WHEN drop_status ?= ?'LATE'`

**Prompt:**

```text
Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 5 minute tumbling window and 30 second watermark.

Batch SQL:
SELECT courier_code,
       COUNT(*) AS drops,
       SUM(CASE WHEN drop_status = 'LATE' THEN 1 ELSE 0 END) AS late_drops
FROM courier_drops
WHERE dropped_at >= CURRENT_DATE - 1
GROUP BY courier_code;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('courier_drops_windowed_aggregation').getOrCreate()

# Source: Kafka topic with JSON events
events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'courier_drops')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'courier_code STRING, drop_status STRING, dropped_at TIMESTAMP').alias('data'))
    .select('data.*'))

# 5-minute tumbling window; the watermark bounds state for late events
aggregated = (events
    .withWatermark('dropped_at', '30 seconds')
    .groupBy(F.window('dropped_at', '5 minutes'), 'courier_code')
    .agg(
        F.count('*').alias('drops'),
        F.sum(F.col('drop_status') == 'LATE').alias('late_drops'))
    .select('courier_code', F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'), 'drops', 'late_drops'))

query = (aggregated.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/courier_drops_windowed')
    .option('checkpointLocation', '/checkpoints/courier_drops_windowed')
    .start())

query.awaitTermination()
```

---

### NS8: PySpark stream-stream LEFT OUTER join (❌ FAIL)

- **Validation error:** `[ATTRIBUTE_NOT_SUPPORTED] Attribute `left_outer_join` is not supported.`
- **Failed checks:** `'left_?outer'|'left'`

**Prompt:**

```text
Requirement: Convert this batch LEFT JOIN into a PySpark Stream-to-Stream left outer join with 1 minute watermarks. Ratings carry a rated_at timestamp; a rating belongs to a ride if it arrives within 2 hours after the ride ended, and rides without a rating must still be emitted.

Batch SQL:
SELECT r.ride_ref, r.ride_fare, g.stars
FROM ride_ends r
LEFT JOIN ride_ratings g ON r.ride_ref = g.ride_ref
WHERE r.ended_at >= CURRENT_DATE - 1;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('ride_ends_ride_ratings_stream_join').getOrCreate()

# Sources: two Kafka topics with JSON events
ride_ends_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'ride_ends')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'ride_ref STRING, ride_fare DOUBLE, ended_at TIMESTAMP').alias('data'))
    .select('data.*'))

ride_ratings_events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'ride_ratings')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'ride_ref STRING, stars INT, rated_at TIMESTAMP').alias('data'))
    .select('data.*'))

# Watermarks on both sides plus a time-bounded condition let Spark drop old join state
# The batch query has no event-time columns; assuming both topics carry an event_time field.
r_stream = ride_ends_events.withWatermark('ended_at', '1 minute').alias('r')
g_stream = ride_ratings_events.withWatermark('rated_at', '1 minute').alias('g')

joined = (r_stream.left_outer_join(g_stream, F.expr("""
    r.ride_ref = g.ride_ref AND
    g.rated_at >= r.ended_at AND
    g.rated_at <= r.ended_at + interval 2 hours
"""))
    .select(F.col('r.ride_ref'), F.col('r.ride_fare'), F.col('g.stars')))

query = (joined.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/ride_ends_ride_ratings_joined')
    .option('checkpointLocation', '/checkpoints/ride_ends_ride_ratings_joined')
    .start())

query.awaitTermination()
```

---

### NS9: PySpark tumble, 2 group keys + filter (❌ FAIL)

- **Failed checks:** `pump_state['\"]?\)? ?={1,2} ?['\"]OK['\"]`

**Prompt:**

```text
Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 30 minute tumbling window and 1 minute watermark.

Batch SQL:
SELECT region_cd, fuel_type, COUNT(*) AS fills, SUM(litres) AS total_litres
FROM fuel_fills
WHERE pump_state = 'OK' AND filled_at >= CURRENT_DATE - 1
GROUP BY region_cd, fuel_type;
```

**Output:**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName('fuel_fills_windowed_aggregation').getOrCreate()

# Source: Kafka topic with JSON events
events = (spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'fuel_fills')
    .option('startingOffsets', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), 'region_cd STRING, fuel_type STRING, litres DOUBLE, filled_at TIMESTAMP').alias('data'))
    .select('data.*'))

# 30-minute tumbling window; the watermark bounds state for late events
aggregated = (events
    .withWatermark('filled_at', '1 minute')
    .groupBy(F.window('filled_at', '30 minutes'), 'region_cd', 'fuel_type')
    .agg(
        F.count('*').alias('fills'),
        F.sum('litres').alias('total_litres'))
    .select('region_cd', 'fuel_type', F.col('window.start').alias('window_start'), F.col('window.end').alias('window_end'), 'fills', 'total_litres'))

query = (aggregated.writeStream
    .outputMode('append')
    .format('parquet')
    .option('path', '/data/streaming/fuel_fills_windowed')
    .option('checkpointLocation', '/checkpoints/fuel_fills_windowed')
    .start())

query.awaitTermination()
```

---

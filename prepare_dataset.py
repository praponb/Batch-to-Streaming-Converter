import json
import os
import random

os.makedirs("data", exist_ok=True)

# ฐานข้อมูลตัวอย่างสำหรับสร้างสถานการณ์จำลองที่หลากหลาย
DOMAINS = [
    {
        "domain": "Fintech / Payments",
        "batch_table": "batch_payments",
        "stream_source": "kafka_payment_events",
        "key": "account_id",
        "val_col": "amount",
        "time_col": "payment_time",
        "metric": "total_amount",
    },
    {
        "domain": "E-Commerce",
        "batch_table": "orders_daily_summary",
        "stream_source": "kinesis_orders_raw",
        "key": "merchant_id",
        "val_col": "order_total",
        "time_col": "order_timestamp",
        "metric": "gmv",
    },
    {
        "domain": "IoT & Telemetry",
        "batch_table": "sensor_hourly_metrics",
        "stream_source": "kafka_sensor_telemetry",
        "key": "device_id",
        "val_col": "temperature",
        "time_col": "recorded_at",
        "metric": "avg_temp",
    },
    {
        "domain": "Ride Hailing",
        "batch_table": "trips_batch_stage",
        "stream_source": "kafka_trip_updates",
        "key": "driver_id",
        "val_col": "fare_amount",
        "time_col": "dropoff_time",
        "metric": "total_earnings",
    },
    {
        "domain": "AdTech & Clickstream",
        "batch_table": "ad_clicks_hourly",
        "stream_source": "pubsub_ad_clicks",
        "key": "campaign_id",
        "val_col": "bid_price",
        "time_col": "click_time",
        "metric": "total_spend",
    },
]

WINDOWS = ["5 MINUTE", "10 MINUTE", "15 MINUTE", "1 HOUR"]
WATERMARKS = ["30 SECOND", "1 MINUTE", "2 MINUTE", "5 MINUTE"]

SYSTEM_PROMPT = (
    "You are a Senior Data Engineer specializing in converting batch ETL workloads "
    "into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming)."
)

dataset = []

# Pattern 1: Flink SQL - Tumbling Window Aggregation (25 ตัวอย่าง)
for i in range(25):
    d = DOMAINS[i % len(DOMAINS)]
    win = WINDOWS[i % len(WINDOWS)]
    wm = WATERMARKS[i % len(WATERMARKS)]
    
    prompt = (
        f"Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of {win} "
        f"and handle out-of-order data with a watermark of {wm}.\n\n"
        f"Batch SQL:\n"
        f"SELECT {d['key']}, COUNT(*) AS event_count, SUM({d['val_col']}) AS {d['metric']}\n"
        f"FROM {d['batch_table']}\n"
        f"WHERE {d['time_col']} >= CURRENT_DATE - 1\n"
        f"GROUP BY {d['key']};"
    )
    
    response = (
        f"```sql\n"
        f"-- Apache Flink SQL Tumbling Window Pipeline\n"
        f"CREATE TEMPORARY VIEW v_{d['stream_source']} AS\n"
        f"SELECT \n"
        f"    {d['key']},\n"
        f"    {d['val_col']},\n"
        f"    {d['time_col']},\n"
        f"    WATERMARK FOR {d['time_col']} AS {d['time_col']} - INTERVAL '{wm}'\n"
        f"FROM {d['stream_source']};\n\n"
        f"SELECT\n"
        f"    {d['key']},\n"
        f"    window_start,\n"
        f"    window_end,\n"
        f"    COUNT(*) AS event_count,\n"
        f"    SUM({d['val_col']}) AS {d['metric']}\n"
        f"FROM TABLE(\n"
        f"    TUMBLE(TABLE v_{d['stream_source']}, DESCRIPTOR({d['time_col']}), INTERVAL '{win}')\n"
        f")\n"
        f"GROUP BY {d['key']}, window_start, window_end;\n"
        f"```"
    )
    dataset.append({"messages": [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": prompt}, {"role": "assistant", "content": response}]})

# Pattern 2: PySpark Structured Streaming - Windowing & Watermark (25 ตัวอย่าง)
for i in range(25):
    d = DOMAINS[i % len(DOMAINS)]
    win = WINDOWS[i % len(WINDOWS)].lower()
    wm = WATERMARKS[i % len(WATERMARKS)].lower()
    
    prompt = (
        f"Requirement: Migrate this daily batch aggregation to PySpark Structured Streaming "
        f"with a watermark delay of {wm} and window duration of {win}.\n\n"
        f"Batch SQL:\n"
        f"SELECT {d['key']}, AVG({d['val_col']}) as {d['metric']}\n"
        f"FROM {d['batch_table']}\n"
        f"GROUP BY {d['key']};"
    )
    
    response = (
        f"```python\n"
        f"from pyspark.sql import SparkSession\n"
        f"from pyspark.sql.functions import col, window, avg\n\n"
        f"spark = SparkSession.builder.appName('Stream_{d['domain'].replace(' ', '_')}').getOrCreate()\n\n"
        f"streaming_df = (spark.readStream\n"
        f"    .format('kafka')\n"
        f"    .option('subscribe', '{d['stream_source']}')\n"
        f"    .load()\n"
        f"    .withWatermark('{d['time_col']}', '{wm}')\n"
        f"    .groupBy(\n"
        f"        window(col('{d['time_col']}'), '{win}'),\n"
        f"        col('{d['key']}')\n"
        f"    )\n"
        f"    .agg(avg(col('{d['val_col']}')).alias('{d['metric']}')))\n\n"
        f"query = (streaming_df.writeStream\n"
        f"    .outputMode('append')\n"
        f"    .format('parquet')\n"
        f"    .option('path', '/mnt/datalake/{d['stream_source']}_stream')\n"
        f"    .option('checkpointLocation', '/mnt/checkpoints/{d['stream_source']}')\n"
        f"    .start())\n"
        f"```"
    )
    dataset.append({"messages": [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": prompt}, {"role": "assistant", "content": response}]})

# Pattern 3: Flink SQL - Event-Time Deduplication using ROW_NUMBER (25 ตัวอย่าง)
for i in range(25):
    d = DOMAINS[i % len(DOMAINS)]
    wm = WATERMARKS[i % len(WATERMARKS)]
    
    prompt = (
        f"Requirement: In our batch job, we use DISTINCT to eliminate duplicate entries for {d['key']}. "
        f"Convert this to Apache Flink SQL streaming deduplication keeping the latest record.\n\n"
        f"Batch SQL:\n"
        f"SELECT DISTINCT ON ({d['key']}) {d['key']}, {d['val_col']}, {d['time_col']}\n"
        f"FROM {d['batch_table']}\n"
        f"ORDER BY {d['key']}, {d['time_col']} DESC;"
    )
    
    response = (
        f"```sql\n"
        f"-- Apache Flink Event-time Deduplication\n"
        f"CREATE TEMPORARY VIEW v_deduped_stream AS\n"
        f"SELECT \n"
        f"    {d['key']},\n"
        f"    {d['val_col']},\n"
        f"    {d['time_col']},\n"
        f"    ROW_NUMBER() OVER (\n"
        f"        PARTITION BY {d['key']} \n"
        f"        ORDER BY {d['time_col']} DESC\n"
        f"    ) as row_num\n"
        f"FROM {d['stream_source']};\n\n"
        f"-- Filter top 1 record to ensure exactly-once deduplicated emission\n"
        f"SELECT {d['key']}, {d['val_col']}, {d['time_col']}\n"
        f"FROM v_deduped_stream\n"
        f"WHERE row_num = 1;\n"
        f"```"
    )
    dataset.append({"messages": [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": prompt}, {"role": "assistant", "content": response}]})

# Pattern 4: PySpark Streaming - Stream-to-Stream Join with Watermarks (25 ตัวอย่าง)
for i in range(25):
    d = DOMAINS[i % len(DOMAINS)]
    wm = WATERMARKS[i % len(WATERMARKS)].lower()
    
    prompt = (
        f"Requirement: Convert this batch inner join between {d['batch_table']} and metadata table into a "
        f"PySpark Stream-to-Stream inner join with watermark constraints.\n\n"
        f"Batch SQL:\n"
        f"SELECT o.{d['key']}, o.{d['val_col']}, s.status\n"
        f"FROM {d['batch_table']} o\n"
        f"JOIN stream_status_events s ON o.{d['key']} = s.{d['key']};"
    )
    
    response = (
        f"```python\n"
        f"# PySpark Stream-Stream Join with State-limiting Watermark\n"
        f"from pyspark.sql.functions import expr\n\n"
        f"left_stream = (spark.readStream.table('{d['stream_source']}')\n"
        f"    .withWatermark('{d['time_col']}', '{wm}'))\n\n"
        f"right_stream = (spark.readStream.table('stream_status_events')\n"
        f"    .withWatermark('status_time', '{wm}'))\n\n"
        f"joined_stream = left_stream.join(\n"
        f"    right_stream,\n"
        f"    expr(\"\"\"\n"
        f"        left_stream.{d['key']} = right_stream.{d['key']} AND\n"
        f"        status_time >= {d['time_col']} AND\n"
        f"        status_time <= {d['time_col']} + interval 1 hour\n"
        f"    \"\"\"),\n"
        f"    'inner'\n"
        f")\n"
        f"```"
    )
    dataset.append({"messages": [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": prompt}, {"role": "assistant", "content": response}]})

# สับเปลี่ยนลำดับข้อมูลเพื่อกระจาย pattern ให้คละกัน
random.seed(42)
random.shuffle(dataset)

train_data = dataset[:85]
valid_data = dataset[85:]

# เขียนไฟล์ train.jsonl
with open("data/train.jsonl", "w", encoding="utf-8") as f:
    for item in train_data:
        f.write(json.dumps(item, ensure_ascii=False) + "\n")

# เขียนไฟล์ valid.jsonl
with open("data/valid.jsonl", "w", encoding="utf-8") as f:
    for item in valid_data:
        f.write(json.dumps(item, ensure_ascii=False) + "\n")

print("Dataset generated successfully!")
print(f"- data/train.jsonl: {len(train_data)} examples")
print(f"- data/valid.jsonl: {len(valid_data)} examples")

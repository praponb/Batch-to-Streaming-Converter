# Prompt templates สำหรับ Web App
# ต้องตรงกับรูปแบบใน generate_dataset_10k.py เพราะโมเดลถูกเทรนมาเฉพาะรูปแบบนี้

SYSTEM_PROMPT = (
    "You are a Senior Data Engineer specializing in converting batch ETL workloads "
    "into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming)."
)

FLINK_WINDOWS = ["1 MINUTE", "5 MINUTE", "10 MINUTE", "15 MINUTE", "30 MINUTE", "1 HOUR"]
FLINK_WATERMARKS = ["5 SECOND", "10 SECOND", "30 SECOND", "1 MINUTE", "2 MINUTE", "5 MINUTE"]
SPARK_WINDOWS = [w.lower() for w in FLINK_WINDOWS]
SPARK_WATERMARKS = [w.lower() for w in FLINK_WATERMARKS]

PATTERNS = {
    "flink_tumble": {
        "target": "flink",
        "label": "Tumbling window",
        "template": "Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of {window} "
                    "and handle late data with a watermark of {watermark}.",
        "fields": {"window": FLINK_WINDOWS, "watermark": FLINK_WATERMARKS},
        "example": {
            "params": {"window": "10 MINUTE", "watermark": "1 MINUTE"},
            "sql": "SELECT merchant_id, COUNT(*) AS tx_cnt, SUM(amount) AS total_val\nFROM transactions_raw\n"
                   "WHERE tx_time >= CURRENT_DATE - 1\nGROUP BY merchant_id;",
        },
    },
    "flink_hop": {
        "target": "flink",
        "label": "Hopping (sliding) window",
        "template": "Requirement: Convert this batch aggregation into an Apache Flink sliding (hopping) window of {size} "
                    "sliding every {slide} with a watermark delay of {watermark}.",
        "fields": {"size": ["15 MINUTE", "1 HOUR"], "slide": ["1 MINUTE", "5 MINUTE"], "watermark": FLINK_WATERMARKS},
        "example": {
            "params": {"size": "1 HOUR", "slide": "5 MINUTE", "watermark": "2 MINUTE"},
            "sql": "SELECT device_id, AVG(temperature) AS avg_temp, MAX(temperature) AS max_temp\nFROM iot_telemetry\n"
                   "WHERE recorded_at >= CURRENT_DATE - 1\nGROUP BY device_id;",
        },
    },
    "flink_dedup": {
        "target": "flink",
        "label": "Deduplication / Top-1",
        "template": "Requirement: Convert this batch deduplication logic to Apache Flink SQL to retain the latest record per {key}.",
        "fields": {"key": "text"},
        "example": {
            "params": {"key": "user_id"},
            "sql": "SELECT * FROM (\n    SELECT *, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_time DESC) AS rk\n"
                   "    FROM clickstream\n) WHERE rk = 1;",
        },
    },
    "flink_temporal_join": {
        "target": "flink",
        "label": "Temporal table join",
        "template": "Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join.",
        "fields": {},
        "example": {
            "params": {},
            "sql": "SELECT s.order_id, s.order_total, d.tier, d.country\nFROM orders s\n"
                   "JOIN dim_customers d ON s.customer_id = d.customer_id\nWHERE s.order_timestamp >= CURRENT_DATE - 1;",
        },
    },
    "pyspark_window": {
        "target": "pyspark",
        "label": "Window aggregation",
        "template": "Requirement: Convert this batch aggregation into PySpark Structured Streaming with a {window} tumbling window "
                    "and {watermark} watermark.",
        "fields": {"window": SPARK_WINDOWS, "watermark": SPARK_WATERMARKS},
        "example": {
            "params": {"window": "15 minute", "watermark": "2 minute"},
            "sql": "SELECT account_id, COUNT(*) AS total_count, AVG(duration_sec) AS avg_val\nFROM user_activity\n"
                   "WHERE created_at >= CURRENT_DATE - 1\nGROUP BY account_id;",
        },
    },
    "pyspark_stream_stream": {
        "target": "pyspark",
        "label": "Stream-to-stream join",
        "template": "Requirement: Convert this batch inner join into a PySpark Stream-to-Stream join with {watermark} watermark constraints.",
        "fields": {"watermark": SPARK_WATERMARKS},
        "example": {
            "params": {"watermark": "1 minute"},
            "sql": "SELECT a.account_id, a.amount, b.status\nFROM transactions a\n"
                   "JOIN status_events b\n  ON a.account_id = b.account_id\n"
                   "WHERE a.tx_time >= CURRENT_DATE - 1\n  AND b.status_time >= CURRENT_DATE - 1;",
        },
    },
    "pyspark_stream_static": {
        "target": "pyspark",
        "label": "Stream-to-static join",
        "template": "Requirement: Convert this batch enrichment query into PySpark Structured Streaming by joining "
                    "the live stream with a static dimension table.",
        "fields": {},
        "example": {
            "params": {},
            "sql": "SELECT s.tx_id, s.amount, d.category\nFROM transactions s\n"
                   "JOIN dim_merchants d ON s.merchant_id = d.merchant_id;",
        },
    },
}


def build_messages(requirement: str, sql: str) -> list[dict]:
    user = f"{requirement.strip()}\n\nBatch SQL:\n{sql.strip()}"
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user},
    ]

"""Hand-written reference answers for benchmark_np.CASES.

They prove each new-pattern case is passable (valid in Flink 1.20 / Spark + all regex checks):
  python3 benchmark.py --suite np --reference --report benchmark_report_np_reference.md
Benchmark answers: NEVER copy these into training data.
"""


def _kafka_table(name, cols, wm):
    """Flink CREATE TABLE ของ Kafka source พร้อม watermark (wm = (col, interval) หรือ None)"""
    lines = [f"    {c} {t}" for c, t in cols]
    if wm:
        lines.append(f"    WATERMARK FOR {wm[0]} AS {wm[0]} - INTERVAL {wm[1]}")
    body = ",\n".join(lines)
    return (f"CREATE TABLE {name} (\n{body}\n) WITH (\n    'connector' = 'kafka',\n    'topic' = '{name}',\n"
            f"    'properties.bootstrap.servers' = 'kafka:9092',\n    'scan.startup.mode' = 'latest-offset',\n    'format' = 'json'\n);")


def _versioned_dim(name, key, attrs):
    cols = ",\n".join(f"    {a} STRING" for a in attrs)
    return (f"CREATE TABLE {name} (\n    {key} STRING,\n{cols},\n    update_time TIMESTAMP(3),\n"
            f"    PRIMARY KEY ({key}) NOT ENFORCED,\n    WATERMARK FOR update_time AS update_time\n) WITH (\n"
            f"    'connector' = 'upsert-kafka',\n    'topic' = '{name}',\n    'properties.bootstrap.servers' = 'kafka:9092',\n"
            f"    'key.format' = 'json',\n    'value.format' = 'json'\n);")


def _sql(*parts):
    return "```sql\n" + "\n\n".join(parts) + "\n```"


def _spark_source(var, topic, schema):
    return (f"{var} = (spark.readStream\n    .format('kafka')\n    .option('kafka.bootstrap.servers', 'kafka:9092')\n"
            f"    .option('subscribe', '{topic}')\n    .option('startingOffsets', 'latest')\n    .load()\n"
            f"    .select(F.from_json(F.col('value').cast('string'), '{schema}').alias('data'))\n    .select('data.*'))")


def _py(app, body, out_df, name, mode="append"):
    return ("```python\nfrom pyspark.sql import SparkSession\nfrom pyspark.sql import functions as F\n\n"
            f"spark = SparkSession.builder.appName('{app}').getOrCreate()\n\n{body}\n\n"
            f"query = ({out_df}.writeStream\n    .outputMode('{mode}')\n    .format('parquet')\n"
            f"    .option('path', '/data/streaming/{name}')\n    .option('checkpointLocation', '/checkpoints/{name}')\n"
            "    .start())\n\nquery.awaitTermination()\n```")


TS = "TIMESTAMP(3)"

REFERENCE = {
    "NF1": _sql(
        _kafka_table("video_plays", [("viewer_id", "STRING"), ("watch_sec", "INT"), ("played_at", TS)], ("played_at", "'1' MINUTE")),
        "SELECT viewer_id, window_start, window_end, COUNT(*) AS plays, SUM(watch_sec) AS total_watch_sec\n"
        "FROM TABLE(\n    SESSION(TABLE video_plays PARTITION BY viewer_id, DESCRIPTOR(played_at), INTERVAL '30' MINUTE)\n)\n"
        "GROUP BY viewer_id, window_start, window_end;"),
    "NF2": _sql(
        _kafka_table("pharmacy_orders", [("product_code", "STRING"), ("line_total", "DOUBLE"), ("ordered_at", TS)], ("ordered_at", "'30' SECOND")),
        "SELECT window_start, window_end, product_code, revenue\nFROM (\n"
        "    SELECT *, ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY revenue DESC) AS rn\n    FROM (\n"
        "        SELECT window_start, window_end, product_code, SUM(line_total) AS revenue\n"
        "        FROM TABLE(TUMBLE(TABLE pharmacy_orders, DESCRIPTOR(ordered_at), INTERVAL '1' HOUR))\n"
        "        GROUP BY window_start, window_end, product_code\n    )\n)\nWHERE rn <= 3;"),
    "NF3": _sql(
        _kafka_table("card_swipes", [("card_no", "STRING"), ("swipe_amt", "DOUBLE"), ("swiped_at", TS)], ("swiped_at", "'5' SECOND")),
        "SELECT card_no, window_start, window_end, COUNT(*) AS swipe_cnt, SUM(swipe_amt) AS swipe_total\n"
        "FROM TABLE(TUMBLE(TABLE card_swipes, DESCRIPTOR(swiped_at), INTERVAL '1' MINUTE))\n"
        "GROUP BY card_no, window_start, window_end\nHAVING COUNT(*) > 5;"),
    "NF4": _sql(
        _kafka_table("checkout_attempts", [("gateway", "STRING"), ("result_code", "STRING"), ("attempted_at", TS)], ("attempted_at", "'10' SECOND")),
        "SELECT gateway, window_start, window_end, COUNT(*) AS attempts,\n"
        "    SUM(CASE WHEN result_code = 'DECLINED' THEN 1 ELSE 0 END) AS declines\n"
        "FROM TABLE(TUMBLE(TABLE checkout_attempts, DESCRIPTOR(attempted_at), INTERVAL '5' MINUTE))\n"
        "GROUP BY gateway, window_start, window_end;"),
    "NF5": _sql(
        _kafka_table("podcast_listens", [("podcast_id", "STRING"), ("listener_id", "STRING"), ("listened_at", TS)], ("listened_at", "'1' MINUTE")),
        "SELECT podcast_id, window_start, window_end, COUNT(DISTINCT listener_id) AS unique_listeners, COUNT(*) AS listens\n"
        "FROM TABLE(TUMBLE(TABLE podcast_listens, DESCRIPTOR(listened_at), INTERVAL '1' HOUR))\n"
        "GROUP BY podcast_id, window_start, window_end;"),
    "NF6": _sql(
        _kafka_table("sms_sent", [("msg_id", "STRING"), ("carrier_code", "STRING"), ("sent_at", TS)], ("sent_at", "'30' SECOND")),
        _kafka_table("sms_receipts", [("msg_id", "STRING"), ("delivery_state", "STRING"), ("receipt_time", TS)], ("receipt_time", "'30' SECOND")),
        "SELECT s.msg_id, s.carrier_code, r.delivery_state\nFROM sms_sent s\nJOIN sms_receipts r ON s.msg_id = r.msg_id\n"
        "WHERE r.receipt_time BETWEEN s.sent_at AND s.sent_at + INTERVAL '10' MINUTE;"),
    "NF7": _sql(
        _kafka_table("bank_transfers", [("branch_code", "STRING"), ("transfer_status", "STRING"), ("txn_amt", "DOUBLE"), ("txn_time", TS)],
                     ("txn_time", "'2' MINUTE")),
        "SELECT branch_code, window_start, window_end, COUNT(*) AS big_transfers, SUM(txn_amt) AS big_total\n"
        "FROM TABLE(TUMBLE(TABLE bank_transfers, DESCRIPTOR(txn_time), INTERVAL '15' MINUTE))\n"
        "WHERE transfer_status = 'COMPLETED' AND txn_amt > 1000\nGROUP BY branch_code, window_start, window_end;"),
    "NF8": _sql(
        _kafka_table("hotel_bookings", [("hotel_code", "STRING"), ("room_nights", "INT")], None),
        "SELECT hotel_code, COUNT(*) AS bookings, SUM(room_nights) AS nights\nFROM hotel_bookings\nGROUP BY hotel_code;"),
    "NF9": _sql(
        _kafka_table("warehouse_picks", [("pick_id", "STRING"), ("bin_code", "STRING"), ("picker_code", "STRING"), ("qty_picked", "INT"),
                                         ("picked_at", TS)], ("picked_at", "'1' MINUTE")),
        _versioned_dim("dim_bins", "bin_code", ["bin_zone"]),
        _versioned_dim("dim_pickers", "picker_code", ["picker_name"]),
        "SELECT w.pick_id, w.qty_picked, b.bin_zone, p.picker_name\nFROM warehouse_picks AS w\n"
        "JOIN dim_bins FOR SYSTEM_TIME AS OF w.picked_at AS b ON w.bin_code = b.bin_code\n"
        "JOIN dim_pickers FOR SYSTEM_TIME AS OF w.picked_at AS p ON w.picker_code = p.picker_code;"),
    "NF10": _sql(
        _kafka_table("ev_charging", [("charge_id", "STRING"), ("charger_code", "STRING"), ("energy_wh", "DOUBLE"), ("plugged_at", TS)],
                     ("plugged_at", "'1' MINUTE")),
        _versioned_dim("dim_chargers", "charger_code", ["operator_name", "max_power"]),
        "SELECT c.charge_id, c.energy_wh, s.operator_name, s.max_power\nFROM ev_charging AS c\n"
        "LEFT JOIN dim_chargers FOR SYSTEM_TIME AS OF c.plugged_at AS s ON c.charger_code = s.charger_code;"),
    "NF11": _sql(
        _kafka_table("qa_inspections", [("line_no", "STRING"), ("shift_cd", "STRING"), ("verdict", "STRING"), ("defect_size_mm", "DOUBLE"),
                                        ("inspected_at", TS)], ("inspected_at", "'20' SECOND")),
        "SELECT line_no, shift_cd, window_start, window_end, COUNT(*) AS defects, AVG(defect_size_mm) AS avg_size\n"
        "FROM TABLE(TUMBLE(TABLE qa_inspections, DESCRIPTOR(inspected_at), INTERVAL '10' MINUTE))\n"
        "WHERE verdict = 'REJECT'\nGROUP BY line_no, shift_cd, window_start, window_end;"),
    "NS1": _py("shop_browsing_sessions",
               _spark_source("events", "shop_browsing", "shopper_id STRING, cart_value DOUBLE, browsed_at TIMESTAMP") + "\n\n"
               "sessions = (events\n    .withWatermark('browsed_at', '1 minute')\n    .groupBy(F.session_window('browsed_at', '20 minutes'), 'shopper_id')\n"
               "    .agg(F.count('*').alias('page_hits'), F.max('cart_value').alias('max_cart')))",
               "sessions", "shop_browsing_sessions"),
    "NS2": _py("api_requests_sliding",
               _spark_source("events", "api_requests", "api_route STRING, latency_ms BIGINT, requested_at TIMESTAMP") + "\n\n"
               "aggregated = (events\n    .withWatermark('requested_at', '5 minutes')\n    .groupBy(F.window('requested_at', '1 hour', '10 minutes'), 'api_route')\n"
               "    .agg(F.count('*').alias('calls'), F.avg('latency_ms').alias('avg_latency')))",
               "aggregated", "api_requests_sliding"),
    "NS3": _py("host_heartbeats_dedup",
               _spark_source("events", "host_heartbeats", "beat_id STRING, host_name STRING, cpu_pct DOUBLE, beat_time TIMESTAMP") + "\n\n"
               "deduped = (events\n    .withWatermark('beat_time', '10 minutes')\n    .dropDuplicatesWithinWatermark(['beat_id']))",
               "deduped", "host_heartbeats_dedup"),
    "NS4": _py("atm_withdrawals_alerts",
               _spark_source("events", "atm_withdrawals", "atm_code STRING, cash_out DOUBLE, withdrawn_at TIMESTAMP") + "\n\n"
               "busy = (events\n    .withWatermark('withdrawn_at', '1 minute')\n    .groupBy(F.window('withdrawn_at', '10 minutes'), 'atm_code')\n"
               "    .agg(F.count('*').alias('withdrawals'), F.sum('cash_out').alias('cash_total'))\n    .filter(F.col('withdrawals') > 20))",
               "busy", "atm_withdrawals_alerts"),
    "NS5": _py("loyalty_scans_hourly",
               _spark_source("events", "loyalty_scans", "store_code STRING, member_id STRING, basket_amt DOUBLE, scanned_at TIMESTAMP") + "\n\n"
               "# exact COUNT(DISTINCT) is not supported on streams; approx_count_distinct is\n"
               "aggregated = (events\n    .withWatermark('scanned_at', '2 minutes')\n    .groupBy(F.window('scanned_at', '1 hour'), 'store_code')\n"
               "    .agg(F.approx_count_distinct('member_id').alias('unique_members'), F.sum('basket_amt').alias('sales')))",
               "aggregated", "loyalty_scans_hourly"),
    "NS6": _py("ticket_sales_enrichment",
               _spark_source("sales", "ticket_sales", "ticket_id STRING, venue_code STRING, event_code STRING, seat_price DOUBLE") + "\n\n"
               "dim_venues_df = spark.read.table('dim_venues')\ndim_events_df = spark.read.table('dim_events')\n\n"
               "enriched = (sales.alias('t')\n    .join(dim_venues_df.alias('v'), F.col('t.venue_code') == F.col('v.venue_code'), 'inner')\n"
               "    .join(dim_events_df.alias('e'), F.col('t.event_code') == F.col('e.event_code'), 'inner')\n"
               "    .select('t.ticket_id', 't.seat_price', 'v.venue_name', 'e.artist'))",
               "enriched", "ticket_sales_enriched"),
    "NS7": _py("courier_drops_windowed",
               _spark_source("events", "courier_drops", "courier_code STRING, drop_status STRING, dropped_at TIMESTAMP") + "\n\n"
               "aggregated = (events\n    .withWatermark('dropped_at', '30 seconds')\n    .groupBy(F.window('dropped_at', '5 minutes'), 'courier_code')\n"
               "    .agg(F.count('*').alias('drops'),\n         F.sum(F.when(F.col('drop_status') == 'LATE', 1).otherwise(0)).alias('late_drops')))",
               "aggregated", "courier_drops_windowed"),
    "NS8": _py("ride_ratings_left_join",
               _spark_source("ride_ends", "ride_ends", "ride_ref STRING, ride_fare DOUBLE, ended_at TIMESTAMP") + "\n\n"
               + _spark_source("ride_ratings", "ride_ratings", "ride_ref STRING, stars INT, rated_at TIMESTAMP") + "\n\n"
               "r_stream = ride_ends.withWatermark('ended_at', '1 minute').alias('r')\n"
               "g_stream = ride_ratings.withWatermark('rated_at', '1 minute').alias('g')\n\n"
               "joined = (r_stream.join(\n        g_stream,\n        F.expr(\"\"\"\n            r.ride_ref = g.ride_ref AND\n"
               "            g.rated_at >= r.ended_at AND\n            g.rated_at <= r.ended_at + interval 2 hours\n        \"\"\"),\n"
               "        'left_outer')\n    .select(F.col('r.ride_ref'), F.col('r.ride_fare'), F.col('g.stars')))",
               "joined", "ride_ratings_joined"),
    "NS9": _py("fuel_fills_windowed",
               _spark_source("events", "fuel_fills", "region_cd STRING, fuel_type STRING, pump_state STRING, litres DOUBLE, filled_at TIMESTAMP") + "\n\n"
               "aggregated = (events\n    .filter(F.col('pump_state') == 'OK')\n    .withWatermark('filled_at', '1 minute')\n"
               "    .groupBy(F.window('filled_at', '30 minutes'), 'region_cd', 'fuel_type')\n"
               "    .agg(F.count('*').alias('fills'), F.sum('litres').alias('total_litres')))",
               "aggregated", "fuel_fills_windowed"),
}

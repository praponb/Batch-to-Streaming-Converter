"""New-pattern benchmark suite ("np") for benchmark.py --suite np.

Covers SQL shapes that data_v7 never shows (0 training examples each, checked 2026-12-01):
session windows, window Top-N, HAVING, CASE WHEN, COUNT(DISTINCT), Flink interval joins,
CTEs with business filters, non-windowed aggregation, multi-dimension and LEFT temporal joins,
PySpark sliding windows, dropDuplicates, stream-stream LEFT OUTER joins.

Every case passes with the hand-written answers in benchmark_np_reference.py
(`python3 benchmark.py --suite np --reference --report r.md`).

Held-out rule: the table/column names below and the reference answers must never be copied into
training data (data_vN). Teach the *patterns* with other names instead.
Same format as benchmark.CASES: expect/reject regexes are applied with whitespace collapsed, case-insensitive.
"""

# ตัวช่วย regex: ชื่อคอลัมน์ใน PySpark อาจเขียนเป็น 'c' หรือ F.col('c')
def _col(name):
    return rf"(F\.col\()?['\"]{name}['\"]\)?"


CASES = [
    # ---------------- Flink SQL ----------------
    {"id": "NF1", "set": "new-flink", "name": "Flink session window", "target": "flink",
     "prompt": "Requirement: Convert this batch SQL to Apache Flink SQL using session windows with a 30 MINUTE inactivity gap per viewer and a watermark of 1 MINUTE.\n\n"
               "Batch SQL:\nSELECT viewer_id, COUNT(*) AS plays, SUM(watch_sec) AS total_watch_sec\nFROM video_plays\nWHERE played_at >= CURRENT_DATE - 1\nGROUP BY viewer_id;",
     "expect": [r"SESSION\(", r"INTERVAL '30' MINUTE", r"WATERMARK FOR played_at AS played_at - INTERVAL '1' MINUTE"],
     "reject": [r"TUMBLE\(", r"HOP\("]},
    {"id": "NF2", "set": "new-flink", "name": "Flink window Top-N", "target": "flink",
     "prompt": "Requirement: Convert this batch report to Apache Flink SQL: for every 1 HOUR tumbling window, return the top 3 products by revenue. Use a watermark of 30 SECOND.\n\n"
               "Batch SQL:\nSELECT product_code, revenue FROM (\n    SELECT product_code, SUM(line_total) AS revenue,\n           ROW_NUMBER() OVER (ORDER BY SUM(line_total) DESC) AS rn\n"
               "    FROM pharmacy_orders\n    WHERE ordered_at >= CURRENT_DATE - 1\n    GROUP BY product_code\n) t\nWHERE rn <= 3;",
     "expect": [r"TUMBLE\(TABLE pharmacy_orders, DESCRIPTOR\(ordered_at\), INTERVAL '1' HOUR\)",
                r"PARTITION BY window_start, window_end", r"ORDER BY (revenue|SUM\(line_total\)) DESC", r"<= ?3"]},
    {"id": "NF3", "set": "new-flink", "name": "Flink tumble + HAVING", "target": "flink",
     "prompt": "Requirement: Convert this batch fraud check to Apache Flink SQL with a 1 MINUTE tumbling window and a watermark of 5 SECOND. Only emit cards with more than 5 swipes in a window.\n\n"
               "Batch SQL:\nSELECT card_no, COUNT(*) AS swipe_cnt, SUM(swipe_amt) AS swipe_total\nFROM card_swipes\nWHERE swiped_at >= CURRENT_DATE - 1\nGROUP BY card_no\nHAVING COUNT(*) > 5;",
     "expect": [r"TUMBLE\(TABLE card_swipes, DESCRIPTOR\(swiped_at\), INTERVAL '1' MINUTE\)", r"HAVING COUNT\(\*\) > 5",
                r"WATERMARK FOR swiped_at AS swiped_at - INTERVAL '5' SECOND"]},
    {"id": "NF4", "set": "new-flink", "name": "Flink tumble + CASE WHEN", "target": "flink",
     "prompt": "Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 5 MINUTE and a watermark of 10 SECOND.\n\n"
               "Batch SQL:\nSELECT gateway,\n       COUNT(*) AS attempts,\n       SUM(CASE WHEN result_code = 'DECLINED' THEN 1 ELSE 0 END) AS declines\n"
               "FROM checkout_attempts\nWHERE attempted_at >= CURRENT_DATE - 1\nGROUP BY gateway;",
     "expect": [r"TUMBLE\(TABLE checkout_attempts, DESCRIPTOR\(attempted_at\), INTERVAL '5' MINUTE\)",
                r"CASE WHEN result_code = 'DECLINED' THEN 1 ELSE 0 END", r"AS declines"]},
    {"id": "NF5", "set": "new-flink", "name": "Flink tumble + COUNT(DISTINCT)", "target": "flink",
     "prompt": "Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 1 HOUR and a watermark of 1 MINUTE.\n\n"
               "Batch SQL:\nSELECT podcast_id, COUNT(DISTINCT listener_id) AS unique_listeners, COUNT(*) AS listens\nFROM podcast_listens\nWHERE listened_at >= CURRENT_DATE - 1\nGROUP BY podcast_id;",
     "expect": [r"TUMBLE\(TABLE podcast_listens, DESCRIPTOR\(listened_at\), INTERVAL '1' HOUR\)", r"COUNT\(DISTINCT listener_id\)"]},
    {"id": "NF6", "set": "new-flink", "name": "Flink interval join (stream-stream)", "target": "flink",
     "prompt": "Requirement: Convert this batch join into an Apache Flink SQL interval join between two Kafka streams. A delivery receipt must arrive within 10 MINUTE after the SMS was sent. Use a watermark of 30 SECOND on both streams.\n\n"
               "Batch SQL:\nSELECT s.msg_id, s.carrier_code, r.delivery_state\nFROM sms_sent s\nJOIN sms_receipts r ON s.msg_id = r.msg_id\n"
               "WHERE s.sent_at >= CURRENT_DATE - 1\n  AND r.receipt_time >= CURRENT_DATE - 1;",
     "expect": [r"BETWEEN s\.sent_at AND s\.sent_at \+ INTERVAL '10' MINUTE|<= ?s\.sent_at \+ INTERVAL '10' MINUTE",
                r"WATERMARK FOR sent_at AS sent_at - INTERVAL '30' SECOND",
                r"WATERMARK FOR receipt_time AS receipt_time - INTERVAL '30' SECOND"],
     "reject": [r"FOR SYSTEM_TIME AS OF"]},
    {"id": "NF7", "set": "new-flink", "name": "Flink CTE with business filter", "target": "flink",
     "prompt": "Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 15 MINUTE and a watermark of 2 MINUTE. Keep the business filter.\n\n"
               "Batch SQL:\nWITH completed AS (\n    SELECT branch_code, txn_amt, txn_time\n    FROM bank_transfers\n    WHERE transfer_status = 'COMPLETED' AND txn_amt > 1000\n)\n"
               "SELECT branch_code, COUNT(*) AS big_transfers, SUM(txn_amt) AS big_total\nFROM completed\nWHERE txn_time >= CURRENT_DATE - 1\nGROUP BY branch_code;",
     "expect": [r"transfer_status = 'COMPLETED'", r"txn_amt > 1000", r"INTERVAL '15' MINUTE\)",
                r"WATERMARK FOR txn_time AS txn_time - INTERVAL '2' MINUTE"]},
    {"id": "NF8", "set": "new-flink", "name": "Flink non-windowed running aggregation", "target": "flink",
     "prompt": "Requirement: Convert this batch SQL to Apache Flink SQL as a continuously updating aggregation with no time windows: keep a running total per hotel since the job started.\n\n"
               "Batch SQL:\nSELECT hotel_code, COUNT(*) AS bookings, SUM(room_nights) AS nights\nFROM hotel_bookings\nGROUP BY hotel_code;",
     "expect": [r"CREATE TABLE hotel_bookings", r"SUM\(room_nights\)", r"GROUP BY hotel_code\s*;"],
     "reject": [r"TUMBLE\(", r"HOP\(", r"SESSION\(", r"CUMULATE\("]},
    {"id": "NF9", "set": "new-flink", "name": "Flink temporal join, two dimensions", "target": "flink",
     "prompt": "Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join. Both dimension tables are versioned changelogs.\n\n"
               "Batch SQL:\nSELECT w.pick_id, w.qty_picked, b.bin_zone, p.picker_name\nFROM warehouse_picks w\nJOIN dim_bins b ON w.bin_code = b.bin_code\n"
               "JOIN dim_pickers p ON w.picker_code = p.picker_code\nWHERE w.picked_at >= CURRENT_DATE - 1;",
     "expect": [r"dim_bins FOR SYSTEM_TIME AS OF w\.picked_at", r"dim_pickers FOR SYSTEM_TIME AS OF w\.picked_at",
                r"PRIMARY KEY \(bin_code\) NOT ENFORCED", r"PRIMARY KEY \(picker_code\) NOT ENFORCED"]},
    {"id": "NF10", "set": "new-flink", "name": "Flink LEFT temporal join", "target": "flink",
     "prompt": "Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join. Keep every charging session even when the charger is unknown.\n\n"
               "Batch SQL:\nSELECT c.charge_id, c.energy_wh, s.operator_name, s.max_power\nFROM ev_charging c\nLEFT JOIN dim_chargers s ON c.charger_code = s.charger_code\n"
               "WHERE c.plugged_at >= CURRENT_DATE - 1;",
     "expect": [r"LEFT (OUTER )?JOIN dim_chargers FOR SYSTEM_TIME AS OF c\.plugged_at", r"PRIMARY KEY \(charger_code\) NOT ENFORCED"]},
    {"id": "NF11", "set": "new-flink", "name": "Flink tumble, 2 group keys + filter, lowercase loose", "target": "flink",
     "prompt": "Convert to Apache Flink SQL with 10-minute tumbling windows and a 20 second watermark:\n"
               "select line_no, shift_cd, count(*) as defects, avg(defect_size_mm) as avg_size from qa_inspections where verdict = 'REJECT' and inspected_at >= current_date - 1 group by line_no, shift_cd;",
     "expect": [r"TUMBLE\(TABLE qa_inspections, DESCRIPTOR\(inspected_at\), INTERVAL '10' MINUTE\)", r"verdict = 'REJECT'",
                r"GROUP BY[^;]*line_no[^;]*shift_cd|GROUP BY[^;]*shift_cd[^;]*line_no",
                r"WATERMARK FOR inspected_at AS inspected_at - INTERVAL '20' SECOND"]},
    # ---------------- PySpark Structured Streaming ----------------
    {"id": "NS1", "set": "new-pyspark", "name": "PySpark session window", "target": "pyspark",
     "prompt": "Requirement: Convert this batch aggregation into PySpark Structured Streaming using session windows with a 20 minute gap and a 1 minute watermark.\n\n"
               "Batch SQL:\nSELECT shopper_id, COUNT(*) AS page_hits, MAX(cart_value) AS max_cart\nFROM shop_browsing\nWHERE browsed_at >= CURRENT_DATE - 1\nGROUP BY shopper_id;",
     "expect": [rf"session_window\({_col('browsed_at')}, '20 minutes'\)", r"withWatermark\('browsed_at', '1 minutes?'\)"]},
    {"id": "NS2", "set": "new-pyspark", "name": "PySpark sliding window", "target": "pyspark",
     "prompt": "Requirement: Convert this batch aggregation into PySpark Structured Streaming with a sliding window of 1 hour that slides every 10 minutes and a 5 minute watermark.\n\n"
               "Batch SQL:\nSELECT api_route, COUNT(*) AS calls, AVG(latency_ms) AS avg_latency\nFROM api_requests\nWHERE requested_at >= CURRENT_DATE - 1\nGROUP BY api_route;",
     "expect": [rf"window\({_col('requested_at')}, '(1 hours?|60 minutes)', '10 minutes'\)", r"withWatermark\('requested_at', '5 minutes'\)"]},
    {"id": "NS3", "set": "new-pyspark", "name": "PySpark dedup with watermark", "target": "pyspark",
     "prompt": "Requirement: Convert this batch deduplication into PySpark Structured Streaming. Kafka can deliver the same heartbeat more than once; drop duplicates by beat_id, tolerating 10 minutes of late data.\n\n"
               "Batch SQL:\nSELECT DISTINCT beat_id, host_name, cpu_pct, beat_time\nFROM host_heartbeats\nWHERE beat_time >= CURRENT_DATE - 1;",
     "expect": [r"withWatermark\('beat_time', '10 minutes'\)", r"dropDuplicates(WithinWatermark)?\(\[?'beat_id'"]},
    {"id": "NS4", "set": "new-pyspark", "name": "PySpark tumble + HAVING", "target": "pyspark",
     "prompt": "Requirement: Convert this batch query into PySpark Structured Streaming with a 10 minute tumbling window and 1 minute watermark. Only keep ATMs with more than 20 withdrawals in a window.\n\n"
               "Batch SQL:\nSELECT atm_code, COUNT(*) AS withdrawals, SUM(cash_out) AS cash_total\nFROM atm_withdrawals\nWHERE withdrawn_at >= CURRENT_DATE - 1\nGROUP BY atm_code\nHAVING COUNT(*) > 20;",
     "expect": [rf"window\({_col('withdrawn_at')}, '10 minutes'\)", r"\.(filter|where)\(.{0,60}> ?20"]},
    {"id": "NS5", "set": "new-pyspark", "name": "PySpark COUNT(DISTINCT) in a stream", "target": "pyspark",
     "prompt": "Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 1 hour tumbling window and 2 minute watermark.\n\n"
               "Batch SQL:\nSELECT store_code, COUNT(DISTINCT member_id) AS unique_members, SUM(basket_amt) AS sales\nFROM loyalty_scans\nWHERE scanned_at >= CURRENT_DATE - 1\nGROUP BY store_code;",
     # countDistinct ใช้กับ streaming ไม่ได้ (Spark ปฏิเสธ) — ต้องใช้ approx_count_distinct หรือ foreachBatch
     "expect": [rf"window\({_col('scanned_at')}, '(1 hours?|60 minutes)'\)", r"approx_count_distinct|approxCountDistinct|foreachBatch"]},
    {"id": "NS6", "set": "new-pyspark", "name": "PySpark stream-static, two dimensions", "target": "pyspark",
     "prompt": "Requirement: Convert this batch enrichment query into PySpark Structured Streaming by joining the live stream with two static dimension tables.\n\n"
               "Batch SQL:\nSELECT t.ticket_id, t.seat_price, v.venue_name, e.artist\nFROM ticket_sales t\nJOIN dim_venues v ON t.venue_code = v.venue_code\nJOIN dim_events e ON t.event_code = e.event_code;",
     "tables": {"dim_venues": "venue_code STRING, venue_name STRING, city STRING",
                "dim_events": "event_code STRING, artist STRING, genre STRING"},
     "expect": [r"spark\.read\.table\('dim_venues'\)", r"spark\.read\.table\('dim_events'\)"]},
    {"id": "NS7", "set": "new-pyspark", "name": "PySpark tumble + CASE WHEN", "target": "pyspark",
     "prompt": "Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 5 minute tumbling window and 30 second watermark.\n\n"
               "Batch SQL:\nSELECT courier_code,\n       COUNT(*) AS drops,\n       SUM(CASE WHEN drop_status = 'LATE' THEN 1 ELSE 0 END) AS late_drops\n"
               "FROM courier_drops\nWHERE dropped_at >= CURRENT_DATE - 1\nGROUP BY courier_code;",
     "expect": [rf"window\({_col('dropped_at')}, '5 minutes'\)",
                r"when\(\(?F\.col\(['\"]drop_status['\"]\) ?== ?['\"]LATE['\"]|CASE WHEN drop_status ?= ?'LATE'", r"late_drops"]},
    {"id": "NS8", "set": "new-pyspark", "name": "PySpark stream-stream LEFT OUTER join", "target": "pyspark",
     "prompt": "Requirement: Convert this batch LEFT JOIN into a PySpark Stream-to-Stream left outer join with 1 minute watermarks. Ratings carry a rated_at timestamp; a rating belongs to a ride if it arrives within 2 hours after the ride ended, and rides without a rating must still be emitted.\n\n"
               "Batch SQL:\nSELECT r.ride_ref, r.ride_fare, g.stars\nFROM ride_ends r\nLEFT JOIN ride_ratings g ON r.ride_ref = g.ride_ref\nWHERE r.ended_at >= CURRENT_DATE - 1;",
     "expect": [r"'left_?outer'|'left'", r"interval 2 hours?", r"withWatermark\('ended_at'", r"withWatermark\('rated_at'"],
     "reject": [r"spark\.read\.table"]},
    {"id": "NS9", "set": "new-pyspark", "name": "PySpark tumble, 2 group keys + filter", "target": "pyspark",
     "prompt": "Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 30 minute tumbling window and 1 minute watermark.\n\n"
               "Batch SQL:\nSELECT region_cd, fuel_type, COUNT(*) AS fills, SUM(litres) AS total_litres\nFROM fuel_fills\n"
               "WHERE pump_state = 'OK' AND filled_at >= CURRENT_DATE - 1\nGROUP BY region_cd, fuel_type;",
     "expect": [rf"window\({_col('filled_at')}, '30 minutes'\)", r"pump_state['\"]?\)? ?={1,2} ?['\"]OK['\"]",
                r"groupBy\(.{0,80}'region_cd'.{0,40}'fuel_type'|groupBy\(.{0,80}'fuel_type'.{0,40}'region_cd'"]},
]

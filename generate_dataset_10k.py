import os
import re
import json
import random
from collections import Counter

SYSTEM_PROMPT = (
    "You are a Senior Data Engineer specializing in converting batch ETL workloads "
    "into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming)."
)

SEED = 42
KAFKA_BOOTSTRAP = "kafka:9092"

# ----------------------------------------------------------------------
# คลังคำศัพท์ (Diversity Vocabulary) — ระบุชนิดข้อมูลของแต่ละคอลัมน์
# เพื่อสร้าง Flink DDL และ PySpark schema ที่ถูกต้อง
# ----------------------------------------------------------------------

# (table, row_id, group_col, num_col, num_type, time_col)
TABLE_DOMAINS = [
    ("transactions", "tx_id", "merchant_id", "amount", "DOUBLE", "tx_time"),
    ("clickstream", "session_id", "user_id", "page_count", "INT", "event_time"),
    ("iot_telemetry", "metric_id", "device_id", "temperature", "DOUBLE", "recorded_at"),
    ("user_activity", "action_id", "account_id", "duration_sec", "INT", "created_at"),
    ("orders", "order_id", "customer_id", "order_total", "DOUBLE", "order_timestamp"),
    ("log_events", "trace_id", "service_name", "response_time_ms", "BIGINT", "log_time"),
    ("payments", "payment_id", "account_id", "amount", "DOUBLE", "payment_time"),
    ("ad_clicks", "click_id", "campaign_id", "bid_price", "DOUBLE", "click_time"),
    ("trips", "trip_id", "driver_id", "fare_amount", "DOUBLE", "dropoff_time"),
    ("page_views", "view_id", "page_id", "load_time_ms", "BIGINT", "view_time"),
    ("inventory_updates", "update_id", "sku", "quantity", "INT", "updated_at"),
    ("game_events", "event_id", "player_id", "score", "INT", "event_ts"),
]
# ค่าที่ลงท้ายด้วย "_" คือ prefix
TABLE_SUFFIXES = ["", "", "", "_raw", "_daily", "_batch", "stg_", "batch_"]

# (dim_table, key, attr1, attr2) — key ตรงกับ group_col ของ TABLE_DOMAINS
DIM_TABLES = [
    ("dim_merchants", "merchant_id", "category", "region"),
    ("dim_users", "user_id", "tier", "country"),
    ("dim_devices", "device_id", "model_version", "firmware"),
    ("dim_accounts", "account_id", "plan", "status"),
    ("dim_customers", "customer_id", "segment", "country"),
    ("dim_campaigns", "campaign_id", "advertiser", "channel"),
    ("dim_drivers", "driver_id", "vehicle_type", "city"),
    ("dim_products", "sku", "product_name", "brand"),
]

# คู่ stream-to-stream join: (left_tbl, left_val, left_type, left_time), (right_tbl, right_val, right_type, right_time), key
JOIN_PAIRS = [
    (("orders", "order_total", "DOUBLE", "order_timestamp"), ("payments", "amount", "DOUBLE", "payment_time"), "customer_id"),
    (("ad_impressions", "placement", "STRING", "impression_time"), ("ad_clicks", "bid_price", "DOUBLE", "click_time"), "ad_id"),
    (("transactions", "amount", "DOUBLE", "tx_time"), ("status_events", "status", "STRING", "status_time"), "account_id"),
    (("ride_requests", "pickup_zone", "STRING", "request_time"), ("ride_completions", "fare_amount", "DOUBLE", "dropoff_time"), "trip_id"),
    (("shipments", "carrier", "STRING", "shipped_at"), ("deliveries", "delivery_status", "STRING", "delivered_at"), "order_id"),
    (("logins", "device_type", "STRING", "login_time"), ("purchases", "purchase_amount", "DOUBLE", "purchase_time"), "user_id"),
    (("sensor_alerts", "alert_level", "STRING", "alert_time"), ("maintenance_events", "technician", "STRING", "maintenance_time"), "device_id"),
    # ชื่อฝั่งขวาฟังดูเหมือน dimension แต่ requirement ระบุ Stream-to-Stream — ต้องทำตาม requirement
    (("orders", "order_total", "DOUBLE", "order_timestamp"), ("customer_metadata", "segment", "STRING", "updated_at"), "customer_id"),
    (("payments", "amount", "DOUBLE", "payment_time"), ("account_status", "status", "STRING", "status_time"), "account_id"),
    (("page_views", "load_time_ms", "BIGINT", "view_time"), ("user_profiles", "tier", "STRING", "profile_updated_at"), "user_id"),
    (("iot_telemetry", "temperature", "DOUBLE", "recorded_at"), ("device_metadata", "firmware", "STRING", "reported_at"), "device_id"),
]
# row id ของแต่ละ stream ใน JOIN_PAIRS (None = ตารางแบบ metadata/status) — ใช้สุ่ม SELECT คอลัมน์ที่ไม่ใช่ join key
# หมายเหตุ: ห้ามใช้ชื่อที่อยู่ใน held-out benchmark (เช่น parcel_id, session_id, customer_profiles)
JOIN_ROW_IDS = {
    "orders": "order_id", "payments": "payment_id", "ad_impressions": "impression_id", "ad_clicks": "click_id",
    "transactions": "tx_id", "status_events": "status_event_id", "ride_requests": "request_id",
    "ride_completions": "completion_id", "shipments": "shipment_id", "deliveries": "delivery_id",
    "logins": "login_id", "purchases": "purchase_id", "sensor_alerts": "alert_id",
    "maintenance_events": "work_order_id", "page_views": "view_id", "iot_telemetry": "metric_id",
    "customer_metadata": None, "account_status": None, "user_profiles": None, "device_metadata": None,
}

# ชื่อคอลัมน์ทดแทน (สั้น/แปลก/ขึ้นต้นด้วย k) เพื่อให้โมเดลคัดลอกชื่อคอลัมน์จาก prompt แทนการเดา
# หมายเหตุ: ห้ามใช้ชื่อที่อยู่ใน held-out benchmark (เช่น kwh, meter_id, energy_readings)
NUM_POOL = [
    ("kw_load", "DOUBLE"), ("kg_weight", "DOUBLE"), ("km_driven", "DOUBLE"), ("kpi_score", "DOUBLE"),
    ("kcal_burned", "INT"), ("knots", "DOUBLE"), ("kbps", "BIGINT"), ("k_factor", "DOUBLE"),
    ("kelvin_temp", "DOUBLE"), ("keystrokes", "INT"), ("qty", "INT"), ("amt", "DOUBLE"), ("bps", "BIGINT"),
    ("rpm", "INT"), ("psi", "DOUBLE"), ("co2_ppm", "DOUBLE"), ("gb_used", "DOUBLE"), ("lat_ms", "BIGINT"),
    ("usd_amt", "DOUBLE"), ("x_val", "DOUBLE"),
]
STR_VAL_POOL = [("kyc_status", "STRING"), ("tier_cd", "STRING"), ("risk_band", "STRING"), ("label", "STRING"), ("state_cd", "STRING")]
GROUP_POOL = ["k_id", "kiosk_id", "zone_cd", "region_code", "sku_code", "tenant_id", "node_id", "pod_name", "store_no", "vin"]
TIME_POOL = ["ts", "event_ts", "logged_at", "captured_at", "observed_at", "ingest_time", "created_ts", "k_ts", "sample_time"]

WINDOWS = [(1, "MINUTE"), (5, "MINUTE"), (10, "MINUTE"), (15, "MINUTE"), (30, "MINUTE"), (1, "HOUR")]
WATERMARKS = [(5, "SECOND"), (10, "SECOND"), (30, "SECOND"), (1, "MINUTE"), (2, "MINUTE"), (5, "MINUTE")]
DEFAULT_WATERMARK = (1, "MINUTE")
# Flink HOP: size ต้องเป็นจำนวนเท่าของ slide
HOP_PAIRS = [
    ((30, "SECOND"), (5, "MINUTE")), ((1, "MINUTE"), (15, "MINUTE")), ((5, "MINUTE"), (15, "MINUTE")),
    ((1, "MINUTE"), (1, "HOUR")), ((5, "MINUTE"), (1, "HOUR")), ((10, "MINUTE"), (1, "HOUR")), ((15, "MINUTE"), (1, "HOUR")),
]
JOIN_GAPS = [(15, "MINUTE"), (30, "MINUTE"), (1, "HOUR"), (2, "HOUR")]
DEFAULT_JOIN_GAP = (1, "HOUR")
# เมื่อ batch SQL ไม่มีคอลัมน์เวลา ใช้ชื่อมาตรฐานนี้และบอกไว้ใน comment
ASSUMED_TIME_COL = "event_time"

FLINK_TYPES = {"STRING": "STRING", "DOUBLE": "DOUBLE", "INT": "INT", "BIGINT": "BIGINT"}

# ----------------------------------------------------------------------
# Helpers: interval formatting & SQL styling
# ----------------------------------------------------------------------

def flink_interval(iv):
    n, unit = iv
    return f"INTERVAL '{n}' {unit}"

def spark_interval(iv):
    n, unit = iv
    return f"{n} {unit.lower()}{'' if n == 1 else 's'}"

def prompt_interval(iv, upper=True):
    """รูปแบบช่วงเวลาที่ผู้ใช้พิมพ์มาใน prompt (หลากหลายรูปแบบ)"""
    n, unit = iv
    if upper:
        return random.choice([f"{n} {unit}", f"{n} {unit}", f"{n} {unit.lower()}", spark_interval(iv)])
    return random.choice([f"{n} {unit.lower()}", spark_interval(iv), f"{n}-{unit.lower()}"])

def describe_interval(iv):
    n, unit = iv
    return f"{n}-{unit.lower()}"

def pick_domain(keys=None):
    """สุ่ม domain แล้วสุ่มเปลี่ยนชื่อคอลัมน์; keys = จำกัดให้ group_col ตรงกับ key ของ dimension"""
    base, row_id, group_col, num_col, num_type, time_col = random.choice(
        [t for t in TABLE_DOMAINS if keys is None or t[2] in keys])
    if random.random() < 0.35:
        num_col, num_type = random.choice(NUM_POOL)
    if keys is None and random.random() < 0.2:
        group_col = random.choice(GROUP_POOL)
    if random.random() < 0.2:
        time_col = random.choice(TIME_POOL)
    return base, row_id, group_col, num_col, num_type, time_col

def batch_table_name(tbl):
    suffix = random.choice(TABLE_SUFFIXES)
    return f"{suffix}{tbl}" if suffix.endswith("_") else f"{tbl}{suffix}"

def time_filter(col, alias=None):
    ref = f"{alias}.{col}" if alias else col
    return random.choice([
        f"{ref} >= CURRENT_DATE - 1",
        f"{ref} >= CURRENT_DATE - 1",
        f"{ref} >= CURRENT_DATE - INTERVAL '1' DAY",
        f"DATE({ref}) = CURRENT_DATE - 1",
    ])

SQL_KEYWORDS = [
    "SELECT", "FROM", "WHERE", "GROUP BY", "ORDER BY", "PARTITION BY", "LEFT JOIN", "JOIN", "ON", "AND",
    "AS", "COUNT", "SUM", "AVG", "MAX", "MIN", "ROW_NUMBER", "OVER", "DESC", "ASC", "CURRENT_DATE",
    "INTERVAL", "DAY", "DATE", "BETWEEN", "HAVING", "DISTINCT", "CASE", "WHEN", "THEN", "ELSE", "END", "LIMIT", "WITH",
]

def style_sql(sql):
    """สุ่มรูปแบบ SQL (ตัวพิมพ์เล็ก / บรรทัดเดียว) เพื่อให้โมเดล generalize"""
    if random.random() < 0.2:
        for kw in SQL_KEYWORDS:
            sql = re.sub(rf"\b{kw}\b", kw.lower(), sql)
    if random.random() < 0.25:
        sql = re.sub(r"\s+", " ", sql).replace("( ", "(").replace(" )", ")")
    return sql

def build_user_prompt(requirement, sql, loose_template=None):
    """สุ่มรูปแบบ prompt: ไม่มี "Requirement:", SQL ขึ้นก่อน, หรือ SQL อยู่ใน code fence"""
    sql = style_sql(sql)
    if loose_template and random.random() < 0.3:
        return f"{loose_template}\n{sql}"
    plain = requirement.removeprefix("Requirement: ")
    r = random.random()
    if r < 0.65:
        return f"{requirement}\n\nBatch SQL:\n{sql}"
    if r < 0.78:
        return f"{plain}\n\n{sql}"
    if r < 0.88:
        return f"Batch SQL:\n{sql}\n\n{requirement}"
    return f"{plain}\n\n```sql\n{sql}\n```"

def join_watermark_text(wm):
    """วลี watermark ของ stream-stream join หลายแบบ"""
    w = prompt_interval(wm, upper=False)
    return random.choice([
        f" with {w} watermark constraints",
        f" with a {w} watermark on both streams",
        f", applying a {w} watermark to each stream",
        f" with a {w} watermark per stream",
        f" using {w} watermarks",
        f" and allow {spark_interval(wm)} of lateness on both inputs",
    ])

# ----------------------------------------------------------------------
# Flink building blocks
# ----------------------------------------------------------------------

def flink_kafka_source(table, cols, time_col, wm):
    """Kafka source table พร้อม event-time watermark (WATERMARK ต้องอยู่ใน CREATE TABLE เท่านั้น)"""
    col_lines = [f"    {name} {FLINK_TYPES[typ]}," for name, typ in cols]
    col_lines.append(f"    {time_col} TIMESTAMP(3),")
    col_lines.append(f"    WATERMARK FOR {time_col} AS {time_col} - {flink_interval(wm)}")
    return (
        f"CREATE TABLE {table} (\n" + "\n".join(col_lines) + "\n"
        f") WITH (\n"
        f"    'connector' = 'kafka',\n"
        f"    'topic' = '{table}',\n"
        f"    'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',\n"
        f"    'properties.group.id' = '{table}_streaming',\n"
        f"    'scan.startup.mode' = 'latest-offset',\n"
        f"    'format' = 'json'\n"
        f");"
    )

def flink_versioned_dim(dim, key, attrs):
    """Versioned table สำหรับ event-time temporal join: ต้องมี PRIMARY KEY และ event-time attribute"""
    col_lines = [f"    {key} STRING,"] + [f"    {a} STRING," for a in attrs]
    col_lines += ["    update_time TIMESTAMP(3),", f"    PRIMARY KEY ({key}) NOT ENFORCED,",
                  "    WATERMARK FOR update_time AS update_time"]
    return (
        f"CREATE TABLE {dim} (\n" + "\n".join(col_lines) + "\n"
        f") WITH (\n"
        f"    'connector' = 'upsert-kafka',\n"
        f"    'topic' = '{dim}',\n"
        f"    'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',\n"
        f"    'key.format' = 'json',\n"
        f"    'value.format' = 'json'\n"
        f");"
    )

def missing_time_note(prefix, time_given):
    if time_given:
        return ""
    return f"{prefix} The batch query has no event-time column; assuming each record carries an {ASSUMED_TIME_COL} field.\n"

def watermark_comment(wm_given, wm):
    if wm_given:
        return ""
    return f"-- No watermark delay was specified; using {describe_interval(wm)} allowed lateness.\n"

def random_aggs(num_col):
    count_alias = random.choice(["event_count", "total_events", "cnt", "record_count"])
    options = [
        [("COUNT", "*", count_alias)],
        [("SUM", num_col, f"total_{num_col}")],
        [("AVG", num_col, f"avg_{num_col}")],
        [("MAX", num_col, f"max_{num_col}")],
        [("COUNT", "*", count_alias), ("SUM", num_col, f"total_{num_col}")],
        [("COUNT", "*", count_alias), ("AVG", num_col, f"avg_{num_col}")],
        [("AVG", num_col, f"avg_{num_col}"), ("MAX", num_col, f"max_{num_col}")],
        [("MIN", num_col, f"min_{num_col}"), ("MAX", num_col, f"max_{num_col}")],
    ]
    return random.choice(options)

def agg_sql_expr(func, col):
    """func พิเศษ (data_v8): COUNT_DISTINCT (col = ชื่อคอลัมน์), CASE_COUNT (col = (คอลัมน์สถานะ, ค่า))"""
    if func == "COUNT_DISTINCT":
        return f"COUNT(DISTINCT {col})"
    if func == "CASE_COUNT":
        return f"SUM(CASE WHEN {col[0]} = '{col[1]}' THEN 1 ELSE 0 END)"
    return f"{func}({col})"

def sql_agg(func, col, alias):
    return f"{agg_sql_expr(func, col)} AS {alias}"

def needs_num(aggs):
    return any(f in SPARK_AGG and c != "*" for f, c, _ in aggs)

# ----------------------------------------------------------------------
# data_v8: ส่วนเสริมของ aggregation — business filter, HAVING, CASE WHEN, COUNT(DISTINCT), group key ที่สอง
# โมเดล r3 ทิ้ง HAVING / WHERE ที่ไม่ใช่ตัวกรองเวลาแบบเงียบ ๆ จึงต้องมีตัวอย่างที่เก็บไว้ครบ
# ห้ามใช้ชื่อใน benchmark_np.py (เช่น COMPLETED, DECLINED, REJECT, LATE, OK, region_cd, member_id)
# ----------------------------------------------------------------------
FILTER_POOL = [("status_cd", "ACTIVE"), ("state_flag", "VALID"), ("outcome", "SUCCESS"), ("channel", "MOBILE"),
               ("severity", "HIGH"), ("tx_type", "REFUND"), ("event_type", "PURCHASE"), ("source_sys", "POS")]
CASE_POOL = [("outcome", "FAILED", "failed_cnt"), ("severity", "CRITICAL", "critical_cnt"), ("event_type", "ERROR", "error_cnt"),
             ("tx_type", "CHARGEBACK", "chargeback_cnt"), ("delivery_flag", "DELAYED", "delayed_cnt"),
             ("auth_result", "DENIED", "denied_cnt")]
DISTINCT_POOL = ["user_ref", "device_ref", "client_id", "visitor_key", "customer_ref", "card_ref"]
GROUP2_POOL = ["channel_cd", "country_cd", "site_cd", "plan_cd", "os_type", "brand_cd"]
CTE_NAMES = ["filtered", "base", "valid_rows", "src", "scoped"]

def no_extras():
    return {"group2": None, "filter": None, "having": None, "cte": None}

def pick_extras(aggs, num_col, p=0.5, allow_group2=True):
    """สุ่มส่วนเสริม 1–2 อย่าง; คืน (aggs ใหม่, extras) — extras ว่างคือ query แบบเดิมของ data_v7"""
    ex = no_extras()
    if random.random() >= p:
        return list(aggs), ex
    aggs = list(aggs)
    kinds = ["filter", "having", "case", "distinct"] + (["group2"] if allow_group2 else [])
    chosen = random.sample(kinds, k=random.choice([1, 1, 2]))
    if "case" in chosen:
        s, v, alias = random.choice(CASE_POOL)
        aggs.append(("CASE_COUNT", (s, v), alias))
    if "distinct" in chosen:
        c = random.choice(DISTINCT_POOL)
        aggs.append(("COUNT_DISTINCT", c, f"unique_{c}s"))
    if "group2" in chosen:
        ex["group2"] = random.choice(GROUP2_POOL)
    if "filter" in chosen:
        used = {c[0] for f, c, _ in aggs if f == "CASE_COUNT"}
        if random.random() < 0.7:
            col, val = random.choice([x for x in FILTER_POOL if x[0] not in used])
            ex["filter"] = {"col": col, "type": "STRING", "sql": f"{col} = '{val}'", "spark": f"F.col('{col}') == '{val}'"}
        else:
            thr = random.choice([0, 10, 100, 1000])
            ex["filter"] = {"col": num_col, "type": None, "sql": f"{num_col} > {thr}", "spark": f"F.col('{num_col}') > {thr}"}
        if random.random() < 0.3:
            ex["cte"] = random.choice(CTE_NAMES)
    if "having" in chosen:
        func, col, alias = random.choice(aggs)
        if func in ("COUNT", "CASE_COUNT", "COUNT_DISTINCT"):
            thr = random.choice([1, 2, 3, 5, 10, 20, 50, 100])
        else:
            thr = random.choice([100, 500, 1000, 5000])
        ex["having"] = {"sql": f"{agg_sql_expr(func, col)} > {thr}", "alias": alias, "thr": thr}
    return aggs, ex

def extra_cols(aggs, ex, num_col, num_type):
    """คอลัมน์เพิ่มใน source schema ที่ส่วนเสริมต้องใช้ (ไม่ซ้ำกัน)"""
    cols = []
    if ex["group2"]:
        cols.append((ex["group2"], "STRING"))
    for f, c, _ in aggs:
        if f == "CASE_COUNT":
            cols.append((c[0], "STRING"))
        elif f == "COUNT_DISTINCT":
            cols.append((c, "STRING"))
    if ex["filter"]:
        cols.append((ex["filter"]["col"], ex["filter"]["type"] or num_type))
    out, seen = [], set()
    for c in cols:
        if c[0] not in seen:
            seen.add(c[0])
            out.append(c)
    return out

def merge_cols(base_cols, more):
    names = {c for c, _ in base_cols}
    return base_cols + [c for c in more if c[0] not in names]

def batch_agg_sql(table, group_col, aggs, time_col, ex=None):
    """time_col=None → batch query ไม่มีตัวกรองเวลา; ex=None → แบบเดิมของ data_v7"""
    ex = ex or no_extras()
    groups = [group_col] + ([ex["group2"]] if ex["group2"] else [])
    select = ", ".join(groups + [sql_agg(*a) for a in aggs])
    having = f"\nHAVING {ex['having']['sql']}" if ex["having"] else ""
    time_cond = [time_filter(time_col)] if time_col else []
    if ex["filter"] and ex["cte"]:
        cte = ex["cte"]
        where = f"WHERE {' AND '.join(time_cond)}\n" if time_cond else ""
        return (f"WITH {cte} AS (\n    SELECT *\n    FROM {table}\n    WHERE {ex['filter']['sql']}\n)\n"
                f"SELECT {select}\nFROM {cte}\n{where}GROUP BY {', '.join(groups)}{having};")
    conds = ([ex["filter"]["sql"]] if ex["filter"] else []) + time_cond
    where = f"WHERE {' AND '.join(conds)}\n" if conds else ""
    return f"SELECT {select}\nFROM {table}\n{where}GROUP BY {', '.join(groups)}{having};"

def extras_requirement_hint(ex, group_col):
    """บางครั้งบอกเงื่อนไขใน requirement ด้วย (ส่วนใหญ่โมเดลต้องอ่านจาก SQL เอง)"""
    hints = []
    if ex["having"] and random.random() < 0.4:
        hints.append(random.choice([
            f" Only emit results where {ex['having']['alias']} is above {ex['having']['thr']}.",
            f" Keep the HAVING condition.",
        ]))
    if ex["filter"] and random.random() < 0.3:
        hints.append(random.choice([" Keep the business filter.", f" Keep the filter on {ex['filter']['col']}."]))
    return "".join(hints)

def flink_extras_comments(ex):
    lines = []
    if ex["filter"]:
        lines.append(f"-- Keeps the batch filter {ex['filter']['sql']}; only the date filter is replaced by the window")
    if ex["having"]:
        lines.append(f"-- HAVING is evaluated per window")
    return "".join(l + "\n" for l in lines)

def flink_window_select(table, tvf, groups, aggs, ex):
    """SELECT ... FROM TABLE(<tvf>) [WHERE] GROUP BY ..., window_start, window_end [HAVING]"""
    select_lines = [f"    {g}," for g in groups] + ["    window_start,", "    window_end,"]
    select_lines += [f"    {sql_agg(*a)}," for a in aggs]
    select_lines[-1] = select_lines[-1].rstrip(",")
    where = f"WHERE {ex['filter']['sql']}\n" if ex["filter"] else ""
    having = f"\nHAVING {ex['having']['sql']}" if ex["having"] else ""
    return ("SELECT\n" + "\n".join(select_lines) + "\n"
            f"FROM TABLE(\n    {tvf}\n)\n{where}"
            f"GROUP BY {', '.join(groups)}, window_start, window_end{having};")

def spark_agg_expr(func, col, alias):
    if func == "COUNT_DISTINCT":
        return f"F.approx_count_distinct('{col}').alias('{alias}')"
    if func == "CASE_COUNT":
        return f"F.sum(F.when(F.col('{col[0]}') == '{col[1]}', 1).otherwise(0)).alias('{alias}')"
    arg = "'*'" if col == "*" else f"'{col}'"
    return f"F.{SPARK_AGG[func]}({arg}).alias('{alias}')"

def spark_extras_comments(aggs, ex):
    lines = []
    if any(f == "COUNT_DISTINCT" for f, _, _ in aggs):
        lines.append("# Exact COUNT(DISTINCT) is not supported on streaming DataFrames; approx_count_distinct is used instead")
    if ex["filter"]:
        lines.append(f"# Keeps the batch filter {ex['filter']['sql']}; only the date filter is replaced by the window")
    if ex["having"]:
        lines.append("# The HAVING condition becomes a filter on each window's aggregate")
    return "".join(l + "\n" for l in lines)

def spark_window_chain(src, time_col, wm, window_expr, groups, aggs, ex, out_var="aggregated"):
    """events -> [filter] -> watermark -> groupBy(window, ...) -> agg -> [having filter] -> select"""
    agg_lines = [f"        {spark_agg_expr(*a)}" for a in aggs]
    out_cols = ", ".join([f"'{g}'" for g in groups] + ["F.col('window.start').alias('window_start')",
                          "F.col('window.end').alias('window_end')"] + [f"'{a}'" for _, _, a in aggs])
    pre = f"    .filter({ex['filter']['spark']})\n" if ex["filter"] else ""
    post = f"    .filter(F.col('{ex['having']['alias']}') > {ex['having']['thr']})\n" if ex["having"] else ""
    group_args = ", ".join([window_expr] + [f"'{g}'" for g in groups])
    return (f"{out_var} = ({src}\n{pre}"
            f"    .withWatermark('{time_col}', '{spark_interval(wm)}')\n"
            f"    .groupBy({group_args})\n"
            "    .agg(\n" + ",\n".join(agg_lines) + ")\n"
            f"{post}"
            f"    .select({out_cols}))")

# ----------------------------------------------------------------------
# 1. FLINK PATTERNS
# ----------------------------------------------------------------------

def gen_flink_tumble():
    base, _, group_col, num_col, num_type, time_col = pick_domain()
    table = batch_table_name(base)
    win = random.choice(WINDOWS)
    aggs, ex = pick_extras(random_aggs(num_col), num_col)
    wm_given = random.random() < 0.75
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    time_given = random.random() < 0.85

    sql = batch_agg_sql(table, group_col, aggs, time_col if time_given else None, ex)
    time_col = time_col if time_given else ASSUMED_TIME_COL
    hint = extras_requirement_hint(ex, group_col)
    if wm_given:
        requirement = random.choice([
            f"Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of {prompt_interval(win)} "
            f"and handle late data with a watermark of {prompt_interval(wm)}.",
            f"Requirement: Rewrite this daily batch query as an Apache Flink SQL streaming job with "
            f"{describe_interval(win)} tumbling windows and a {prompt_interval(wm, upper=False)} watermark.",
            f"Requirement: I need this batch aggregation as a continuous Apache Flink SQL query with "
            f"{describe_interval(win)} tumbling windows; late events can arrive up to {spark_interval(wm)} late.",
        ])
    else:
        requirement = f"Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of {prompt_interval(win)}."
    requirement += hint
    loose = f"Convert to Apache Flink SQL with {describe_interval(win)} tumbling window:" if not wm_given else None

    cols = [(group_col, "STRING")] + ([(num_col, num_type)] if needs_num(aggs) else [])
    cols = merge_cols(cols, extra_cols(aggs, ex, num_col, num_type))
    groups = [group_col] + ([ex["group2"]] if ex["group2"] else [])
    tvf = f"TUMBLE(TABLE {table}, DESCRIPTOR({time_col}), {flink_interval(win)})"
    answer = (
        "```sql\n"
        f"-- Source: Kafka-backed {table} stream with an event-time watermark\n"
        f"{missing_time_note('--', time_given)}"
        f"{watermark_comment(wm_given, wm)}"
        f"{flink_kafka_source(table, cols, time_col, wm)}\n\n"
        f"-- {describe_interval(win)} tumbling window aggregation{' (replaces the batch date filter)' if time_given else ''}\n"
        f"{flink_extras_comments(ex)}"
        f"{flink_window_select(table, tvf, groups, aggs, ex)}\n"
        "```"
    )
    return build_user_prompt(requirement, sql, loose), answer

def gen_flink_hop():
    base, _, group_col, num_col, num_type, time_col = pick_domain()
    table = batch_table_name(base)
    slide, size = random.choice(HOP_PAIRS)
    aggs, ex = pick_extras(random_aggs(num_col), num_col)
    wm_given = random.random() < 0.8
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    time_given = random.random() < 0.85

    sql = batch_agg_sql(table, group_col, aggs, time_col if time_given else None, ex)
    time_col = time_col if time_given else ASSUMED_TIME_COL
    wm_text = f" with a watermark delay of {prompt_interval(wm)}" if wm_given else ""
    requirement = random.choice([
        f"Requirement: Convert this batch aggregation into an Apache Flink sliding (hopping) window of {prompt_interval(size)} "
        f"sliding every {prompt_interval(slide)}{wm_text}.",
        f"Requirement: Convert this batch SQL to Apache Flink SQL with a hopping window: size {prompt_interval(size)}, "
        f"slide {prompt_interval(slide)}{wm_text}.",
        f"Requirement: Compute this aggregation over a rolling {describe_interval(size)} window in Apache Flink SQL, "
        f"refreshed every {spark_interval(slide)}{wm_text}.",
    ]) + extras_requirement_hint(ex, group_col)

    cols = [(group_col, "STRING")] + ([(num_col, num_type)] if needs_num(aggs) else [])
    cols = merge_cols(cols, extra_cols(aggs, ex, num_col, num_type))
    groups = [group_col] + ([ex["group2"]] if ex["group2"] else [])
    tvf = f"HOP(TABLE {table}, DESCRIPTOR({time_col}), {flink_interval(slide)}, {flink_interval(size)})"
    answer = (
        "```sql\n"
        f"-- Source: Kafka-backed {table} stream with an event-time watermark\n"
        f"{missing_time_note('--', time_given)}"
        f"{watermark_comment(wm_given, wm)}"
        f"{flink_kafka_source(table, cols, time_col, wm)}\n\n"
        f"-- Hopping window: {describe_interval(size)} windows that advance every {spark_interval(slide)}\n"
        f"{flink_extras_comments(ex)}"
        f"{flink_window_select(table, tvf, groups, aggs, ex)}\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

def gen_flink_dedup():
    base, row_id, group_col, num_col, num_type, time_col = pick_domain()
    table = batch_table_name(base)
    latest = random.random() < 0.75
    order = "DESC" if latest else "ASC"
    wm_given = random.random() < 0.4
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    select_star = random.random() < 0.5

    all_cols = [(row_id, "STRING"), (group_col, "STRING"), (num_col, num_type)]
    if select_star:
        cols = all_cols
        sql = (f"SELECT * FROM (\n    SELECT *, ROW_NUMBER() OVER (PARTITION BY {group_col} ORDER BY {time_col} {order}) AS rk\n"
               f"    FROM {table}\n) WHERE rk = 1;")
    else:
        cols = [(group_col, "STRING"), (num_col, num_type)]
        sel = f"{group_col}, {num_col}, {time_col}"
        sql = (f"SELECT {sel}\nFROM (\n    SELECT {sel},\n           ROW_NUMBER() OVER (PARTITION BY {group_col} ORDER BY {time_col} {order}) AS rk\n"
               f"    FROM {table}\n) t\nWHERE rk = 1;")
    which = "latest" if latest else "first"
    wm_text = f" Use a watermark of {prompt_interval(wm)}." if wm_given else ""
    requirement = random.choice([
        f"Requirement: Convert this batch deduplication logic to Apache Flink SQL to retain the {which} record per {group_col}.{wm_text}",
        f"Requirement: Convert this batch Top-1 query into Apache Flink SQL streaming deduplication keeping the {which} event per {group_col}.{wm_text}",
        f"Requirement: In Apache Flink SQL, emit only the {which} row for each {group_col} from the stream instead of running this batch query.{wm_text}",
    ])

    out_cols = ", ".join([c for c, _ in cols] + [time_col])
    behaviour = ("keeps the latest row per key and emits an update when a newer row arrives" if latest
                 else "keeps the first row per key and produces an append-only result")
    answer = (
        "```sql\n"
        f"-- Source: Kafka-backed {table} stream with an event-time watermark\n"
        f"{watermark_comment(wm_given, wm)}"
        f"{flink_kafka_source(table, cols, time_col, wm)}\n\n"
        f"-- Event-time deduplication: {behaviour}\n"
        f"SELECT {out_cols}\n"
        "FROM (\n"
        "    SELECT *,\n"
        f"        ROW_NUMBER() OVER (PARTITION BY {group_col} ORDER BY {time_col} {order}) AS row_num\n"
        f"    FROM {table}\n"
        ")\n"
        "WHERE row_num = 1;\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

def gen_flink_temporal_join():
    dims_by_key = {d[1]: d for d in DIM_TABLES}
    base, row_id, group_col, num_col, num_type, time_col = pick_domain(dims_by_key)
    dim, key, attr1, attr2 = dims_by_key[group_col]
    table = batch_table_name(base)
    s, d = random.choice([("s", "d"), ("f", "d"), ("e", "m"), ("t", "x")])
    attrs = [attr1, attr2] if random.random() < 0.6 else [attr1]
    wm_given = random.random() < 0.3
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    time_given = random.random() < 0.75
    # data_v8: LEFT temporal join และ join สอง dimension
    left = random.random() < 0.25
    dim2 = random.choice([x for x in DIM_TABLES if x[1] != key]) if random.random() < 0.25 else None
    join_kw = "LEFT JOIN" if left else "JOIN"

    sel = [f"{s}.{row_id}", f"{s}.{num_col}"] + [f"{d}.{a}" for a in attrs]
    joins = f"{join_kw} {dim} {d} ON {s}.{group_col} = {d}.{key}"
    if dim2:
        z = "z"
        sel.append(f"{z}.{dim2[2]}")
        joins += f"\n{join_kw} {dim2[0]} {z} ON {s}.{dim2[1]} = {z}.{dim2[1]}"
    where = f"\nWHERE {time_filter(time_col, s)}" if time_given else ""
    sql = f"SELECT {', '.join(sel)}\nFROM {table} {s}\n{joins}{where};"
    time_col = time_col if time_given else ASSUMED_TIME_COL
    wm_text = f" with a watermark of {prompt_interval(wm)}" if wm_given else ""
    dims_txt = f"{dim} and {dim2[0]}" if dim2 else dim
    requirement = random.choice([
        f"Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join{wm_text}.",
        f"Requirement: Convert this batch dimension lookup into Apache Flink SQL, joining each event with the version of {dims_txt} valid at event time{wm_text}.",
        f"Requirement: Enrich the {table} stream in Apache Flink SQL with the {dims_txt} attributes that were valid when each event happened{wm_text}.",
    ])
    if left and random.random() < 0.5:
        requirement += random.choice([" Keep every event even when no dimension row matches.",
                                      f" Events without a matching {dim} row must still be emitted."])

    cols = [(row_id, "STRING"), (group_col, "STRING"), (num_col, num_type)] + ([(dim2[1], "STRING")] if dim2 else [])
    out_sel = [f"    {x}" for x in sel]
    dim_tables = f"-- Versioned dimension table: changelog of {dim} keyed by {key}\n{flink_versioned_dim(dim, key, [attr1, attr2])}\n\n"
    join_lines = f"{join_kw} {dim} FOR SYSTEM_TIME AS OF {s}.{time_col} AS {d}\n    ON {s}.{group_col} = {d}.{key}"
    if dim2:
        dim_tables += (f"-- Versioned dimension table: changelog of {dim2[0]} keyed by {dim2[1]}\n"
                       f"{flink_versioned_dim(dim2[0], dim2[1], [dim2[2], dim2[3]])}\n\n")
        join_lines += f"\n{join_kw} {dim2[0]} FOR SYSTEM_TIME AS OF {s}.{time_col} AS z\n    ON {s}.{dim2[1]} = z.{dim2[1]}"
    kind = ("LEFT temporal join: events without a matching dimension row are kept with NULLs" if left
            else f"temporal join: each event is enriched with the {dims_txt} row{'s' if dim2 else ''} valid at {time_col}")
    answer = (
        "```sql\n"
        f"-- Fact stream: Kafka-backed {table} with an event-time watermark\n"
        f"{missing_time_note('--', time_given)}"
        f"{watermark_comment(wm_given, wm)}"
        f"{flink_kafka_source(table, cols, time_col, wm)}\n\n"
        f"{dim_tables}"
        f"-- Event-time {kind}\n"
        "SELECT\n"
        + ",\n".join(out_sel) + "\n"
        f"FROM {table} AS {s}\n"
        f"{join_lines};\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

# ----------------------------------------------------------------------
# 2. PYSPARK PATTERNS
# ----------------------------------------------------------------------

def spark_schema(cols, time_col=None):
    parts = [f"{name} {typ}" for name, typ in cols]
    if time_col:
        parts.append(f"{time_col} TIMESTAMP")
    return ", ".join(parts)

def spark_kafka_reader(var, topic, schema):
    """อ่าน Kafka แล้ว parse JSON value ด้วย schema (ไม่ใช้คอลัมน์ดิบ key/value/timestamp ของ Kafka)"""
    return (
        f"{var} = (spark.readStream\n"
        f"    .format('kafka')\n"
        f"    .option('kafka.bootstrap.servers', '{KAFKA_BOOTSTRAP}')\n"
        f"    .option('subscribe', '{topic}')\n"
        f"    .option('startingOffsets', 'latest')\n"
        f"    .load()\n"
        f"    .select(F.from_json(F.col('value').cast('string'), '{schema}').alias('data'))\n"
        f"    .select('data.*'))"
    )

def spark_parquet_sink(df_var, name):
    return (
        f"query = ({df_var}.writeStream\n"
        f"    .outputMode('append')\n"
        f"    .format('parquet')\n"
        f"    .option('path', '/data/streaming/{name}')\n"
        f"    .option('checkpointLocation', '/checkpoints/{name}')\n"
        f"    .start())\n\n"
        f"query.awaitTermination()"
    )

SPARK_AGG = {"COUNT": "count", "SUM": "sum", "AVG": "avg", "MAX": "max", "MIN": "min"}

def gen_pyspark_window_agg():
    base, _, group_col, num_col, num_type, time_col = pick_domain()
    table = batch_table_name(base)
    win = random.choice(WINDOWS)
    # data_v8: 30% เป็น sliding window (window(time, size, slide))
    sliding = random.random() < 0.3
    slide, size = random.choice(HOP_PAIRS)
    aggs, ex = pick_extras(random_aggs(num_col), num_col)
    wm_given = random.random() < 0.8
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    time_given = random.random() < 0.85

    sql = batch_agg_sql(table, group_col, aggs, time_col if time_given else None, ex)
    time_col = time_col if time_given else ASSUMED_TIME_COL
    wm_text = prompt_interval(wm, upper=False)
    if sliding:
        wm_part = f" and {wm_text} watermark" if wm_given else ""
        requirement = random.choice([
            f"Requirement: Convert this batch aggregation into PySpark Structured Streaming with a sliding window of "
            f"{prompt_interval(size, upper=False)} that slides every {prompt_interval(slide, upper=False)}{wm_part}.",
            f"Requirement: Convert this batch aggregation into PySpark Structured Streaming using {describe_interval(size)} "
            f"hopping windows advancing every {spark_interval(slide)}{wm_part}.",
            f"Requirement: Compute this aggregation in PySpark Structured Streaming over a rolling {describe_interval(size)} "
            f"window, refreshed every {spark_interval(slide)}{wm_part}.",
        ])
        loose = None
    elif wm_given:
        requirement = random.choice([
            f"Requirement: Convert this batch aggregation into PySpark Structured Streaming with a {prompt_interval(win, upper=False)} "
            f"tumbling window and {wm_text} watermark.",
            f"Requirement: Migrate this daily batch aggregation to PySpark Structured Streaming with a watermark delay of "
            f"{wm_text} and window duration of {prompt_interval(win, upper=False)}.",
            f"Requirement: Run this aggregation continuously in PySpark Structured Streaming using {describe_interval(win)} "
            f"tumbling windows; allow {spark_interval(wm)} for late events.",
        ])
        loose = None
    else:
        requirement = (f"Requirement: Convert this batch aggregation into PySpark Structured Streaming with a "
                       f"{prompt_interval(win, upper=False)} tumbling window.")
        loose = f"Convert to PySpark Structured Streaming with {describe_interval(win)} windows:"
    requirement += extras_requirement_hint(ex, group_col)

    cols = [(group_col, "STRING")] + ([(num_col, num_type)] if needs_num(aggs) else [])
    cols = merge_cols(cols, extra_cols(aggs, ex, num_col, num_type))
    groups = [group_col] + ([ex["group2"]] if ex["group2"] else [])
    if sliding:
        window_expr = f"F.window('{time_col}', '{spark_interval(size)}', '{spark_interval(slide)}')"
        win_comment = f"# {describe_interval(size)} sliding windows that advance every {spark_interval(slide)}; the watermark bounds state for late events\n"
    else:
        window_expr = f"F.window('{time_col}', '{spark_interval(win)}')"
        win_comment = f"# {describe_interval(win)} tumbling window; the watermark bounds state for late events\n"
    wm_note = "" if wm_given else f"# No watermark delay was specified; using {spark_interval(wm)} of allowed lateness.\n"
    answer = (
        "```python\n"
        "from pyspark.sql import SparkSession\n"
        "from pyspark.sql import functions as F\n\n"
        f"spark = SparkSession.builder.appName('{base}_windowed_aggregation').getOrCreate()\n\n"
        f"# Source: Kafka topic with JSON events\n"
        f"{missing_time_note('#', time_given)}"
        f"{spark_kafka_reader('events', table, spark_schema(cols, time_col))}\n\n"
        f"{win_comment}"
        f"{wm_note}"
        f"{spark_extras_comments(aggs, ex)}"
        f"{spark_window_chain('events', time_col, wm, window_expr, groups, aggs, ex)}\n\n"
        f"{spark_parquet_sink('aggregated', f'{base}_windowed')}\n"
        "```"
    )
    return build_user_prompt(requirement, sql, loose), answer

def gen_pyspark_stream_stream_join():
    (l_tbl, l_val, l_type, l_time), (r_tbl, r_val, r_type, r_time), key = random.choice(JOIN_PAIRS)
    if random.random() < 0.5:
        (l_tbl, l_val, l_type, l_time), (r_tbl, r_val, r_type, r_time) = (r_tbl, r_val, r_type, r_time), (l_tbl, l_val, l_type, l_time)
    # สุ่มเปลี่ยนชื่อคอลัมน์ค่า/เวลา เพื่อให้โมเดลคัดลอกชื่อจาก prompt
    if random.random() < 0.3:
        l_val, l_type = random.choice(NUM_POOL + STR_VAL_POOL)
    if random.random() < 0.3:
        r_val, r_type = random.choice([v for v in NUM_POOL + STR_VAL_POOL if v[0] != l_val])
    if random.random() < 0.2:
        l_time, r_time = random.sample(TIME_POOL, 2)
    l_id, r_id = JOIN_ROW_IDS[l_tbl], JOIN_ROW_IDS[r_tbl]
    # สุ่มคอลัมน์ที่ SELECT: บางครั้งไม่เลือก key, เลือก row id ที่ไม่ใช่ key หรือหลายคอลัมน์ต่อฝั่ง
    # schema ของแต่ละฝั่ง = key + คอลัมน์ที่เลือก + คอลัมน์เวลาเสมอ (แม้ SELECT จะไม่มี key หรือคอลัมน์เวลา)
    used = {key, l_val, r_val, l_time, r_time, ASSUMED_TIME_COL, l_id, r_id}
    def extra_col():
        col = random.choice([v for v in NUM_POOL + STR_VAL_POOL if v[0] not in used])
        used.add(col[0])
        return col
    l_sel, r_sel = [(key, "STRING"), (l_val, l_type)], [(r_val, r_type)]
    if l_id and random.random() < 0.35:
        l_sel = random.choice([[(l_id, "STRING"), (l_val, l_type)], [(l_id, "STRING"), (key, "STRING"), (l_val, l_type)]])
    if random.random() < 0.2:
        l_sel.append(extra_col())
    if random.random() < 0.2:
        r_sel.append(extra_col())
    if r_id and random.random() < 0.1:
        r_sel.insert(0, (r_id, "STRING"))
    l_schema = [(key, "STRING")] + [c for c in l_sel if c[0] != key]
    r_schema = [(key, "STRING")] + r_sel
    l_tbl, r_tbl = batch_table_name(l_tbl), batch_table_name(r_tbl)
    a, b = random.choice([("a", "b"), ("l", "r"), ("o", "s"), (l_tbl[0], r_tbl[0] if r_tbl[0] != l_tbl[0] else "y")])
    wm_given = random.random() < 0.8
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    # บางครั้ง batch SQL ไม่มีคอลัมน์เวลาเลย → ใช้ event_time ทั้งสองฝั่ง
    time_given = random.random() < 0.55
    if not time_given:
        l_time = r_time = ASSUMED_TIME_COL

    # ช่วงเวลา join: ระบุใน batch SQL, ใน requirement, หรือใช้ค่า default
    gap_mode = random.choice(["sql", "requirement", "default"] if time_given else ["requirement", "default"])
    gap = random.choice(JOIN_GAPS) if gap_mode != "default" else DEFAULT_JOIN_GAP
    # data_v8: 25% เป็น LEFT OUTER join (ตัวกรองเวลาฝั่งขวาใน WHERE จะทำให้กลายเป็น inner จึงกรองเฉพาะฝั่งซ้าย)
    left = random.random() < 0.25
    on = f"{a}.{key} = {b}.{key}"
    where = f"\nWHERE {time_filter(l_time, a)}\n  AND {time_filter(r_time, b)}" if time_given else ""
    if gap_mode == "sql" or (left and time_given):
        where = f"\nWHERE {time_filter(l_time, a)}"
    if gap_mode == "sql":
        on += (f"\n AND {b}.{r_time} BETWEEN {a}.{l_time} AND {a}.{l_time} + INTERVAL '{gap[0]}' {gap[1]}")
    select = ", ".join([f"{a}.{c}" for c, _ in l_sel] + [f"{b}.{c}" for c, _ in r_sel])
    sql = (f"SELECT {select}\nFROM {l_tbl} {a}\n{'LEFT JOIN' if left else 'JOIN'} {r_tbl} {b}\n  ON {on}{where};")

    wm_text = join_watermark_text(wm) if wm_given else ""
    gap_text = f" Match {r_tbl} events that occur within {spark_interval(gap)} after the {l_tbl} event." if gap_mode == "requirement" else ""
    # ชื่อฝั่งขวาในคำอธิบายอาจเป็น "metadata table" ฯลฯ แต่ requirement บอก Stream-to-Stream เสมอ
    r_desc = random.choice([r_tbl, f"{r_tbl} table", "metadata table", "status table", "reference table"])
    requirement = random.choice([
        f"Requirement: Convert this batch inner join into a PySpark Stream-to-Stream join{wm_text}.{gap_text}",
        f"Requirement: Convert this batch join between {l_tbl} and {r_tbl} into a PySpark Structured Streaming "
        f"stream-to-stream inner join{wm_text}.{gap_text}",
        f"Requirement: Convert this batch inner join between {l_tbl} and {r_desc} into a PySpark Stream-to-Stream "
        f"inner join{wm_text}.{gap_text}",
        f"Requirement: Both {l_tbl} and {r_tbl} arrive as Kafka streams. Convert this batch join into a PySpark "
        f"Stream-to-Stream join{wm_text}.{gap_text}",
        f"Requirement: Rewrite this join as a PySpark Structured Streaming job that reads {l_tbl} and {r_tbl} from Kafka{wm_text}.{gap_text}",
        f"Requirement: Make this batch join real-time. {l_tbl} and {r_tbl} are both Kafka topics, so join them as two streams "
        f"in PySpark{wm_text}.{gap_text}",
        f"Requirement: Turn this batch query into a streaming join between the {l_tbl} and {r_tbl} event streams in PySpark "
        f"Structured Streaming{wm_text}.{gap_text}",
        f"Requirement: Join these two Kafka streams with PySpark Structured Streaming instead of running the batch join{wm_text}.{gap_text}",
        f"Requirement: {l_tbl} and {r_tbl} now arrive in real time. Replace this batch join with a PySpark stream-stream join{wm_text}.{gap_text}",
    ])
    if left:
        keep = random.choice([f" {l_tbl} rows without a match must still be emitted.", " Unmatched rows from the left side must be kept.", ""])
        requirement = random.choice([
            f"Requirement: Convert this batch LEFT JOIN into a PySpark Stream-to-Stream left outer join{wm_text}.{gap_text}{keep}",
            f"Requirement: Both {l_tbl} and {r_tbl} arrive as Kafka streams. Convert this batch left join into a PySpark "
            f"Structured Streaming left outer join{wm_text}.{gap_text}{keep}",
            f"Requirement: Rewrite this LEFT JOIN as a PySpark stream-stream join between the {l_tbl} and {r_tbl} event streams{wm_text}.{gap_text}{keep}",
        ])

    notes = []
    if not time_given:
        notes.append(f"# The batch query has no event-time columns; assuming both topics carry an {ASSUMED_TIME_COL} field.")
    if not wm_given:
        notes.append(f"# No watermark delay was specified; using {spark_interval(wm)} on both streams.")
    if gap_mode == "default":
        notes.append(f"# No join time range was specified; matching {r_tbl} events within {spark_interval(gap)} after the {l_tbl} event.")
    note_text = ("\n".join(notes) + "\n") if notes else ""
    out_cols = ", ".join([f"F.col('{a}.{c}')" for c, _ in l_sel] + [f"F.col('{b}.{c}')" for c, _ in r_sel])
    answer = (
        "```python\n"
        "from pyspark.sql import SparkSession\n"
        "from pyspark.sql import functions as F\n\n"
        f"spark = SparkSession.builder.appName('{l_tbl}_{r_tbl}_stream_join').getOrCreate()\n\n"
        f"# Sources: two Kafka topics with JSON events\n"
        f"{spark_kafka_reader(f'{l_tbl}_events', l_tbl, spark_schema(l_schema, l_time))}\n\n"
        f"{spark_kafka_reader(f'{r_tbl}_events', r_tbl, spark_schema(r_schema, r_time))}\n\n"
        f"# Watermarks on both sides plus a time-bounded condition let Spark drop old join state\n"
        + (f"# Left outer join: a {l_tbl} row without a match is emitted with NULLs once the watermark passes its time bound\n" if left else "")
        + f"{note_text}"
        f"{a}_stream = {l_tbl}_events.withWatermark('{l_time}', '{spark_interval(wm)}').alias('{a}')\n"
        f"{b}_stream = {r_tbl}_events.withWatermark('{r_time}', '{spark_interval(wm)}').alias('{b}')\n\n"
        f"joined = ({a}_stream.join(\n"
        f"        {b}_stream,\n"
        "        F.expr(\"\"\"\n"
        f"            {a}.{key} = {b}.{key} AND\n"
        f"            {b}.{r_time} >= {a}.{l_time} AND\n"
        f"            {b}.{r_time} <= {a}.{l_time} + interval {spark_interval(gap)}\n"
        "        \"\"\"),\n"
        f"        '{'left_outer' if left else 'inner'}')\n"
        f"    .select({out_cols}))\n\n"
        f"{spark_parquet_sink('joined', f'{l_tbl}_{r_tbl}_joined')}\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

def gen_pyspark_stream_static_join():
    dims_by_key = {d[1]: d for d in DIM_TABLES}
    base, row_id, group_col, num_col, num_type, _ = pick_domain(dims_by_key)
    dim, key, attr1, attr2 = dims_by_key[group_col]
    table = batch_table_name(base)
    s, d = random.choice([("s", "d"), ("f", "d"), ("e", "m")])
    left = random.random() < 0.4
    attrs = [attr1, attr2] if random.random() < 0.5 else [attr1]
    # data_v8: 30% join สอง dimension
    dim2 = random.choice([x for x in DIM_TABLES if x[1] != key]) if random.random() < 0.3 else None

    join_kw = "LEFT JOIN" if left else "JOIN"
    sel = [f"{s}.{row_id}", f"{s}.{num_col}"] + [f"{d}.{a}" for a in attrs] + ([f"z.{dim2[2]}"] if dim2 else [])
    joins = f"{join_kw} {dim} {d} ON {s}.{group_col} = {d}.{key}"
    if dim2:
        joins += f"\n{join_kw} {dim2[0]} z ON {s}.{dim2[1]} = z.{dim2[1]}"
    sql = f"SELECT {', '.join(sel)}\nFROM {table} {s}\n{joins};"
    if dim2:
        requirement = random.choice([
            "Requirement: Convert this batch enrichment query into PySpark Structured Streaming by joining the live stream with two static dimension tables.",
            f"Requirement: Convert this batch query into PySpark Structured Streaming, enriching the {base} stream with the static {dim} and {dim2[0]} tables.",
            f"Requirement: Look up {dim} and {dim2[0]} for each incoming {base} event in PySpark Structured Streaming (both dimensions are static tables).",
        ])
    else:
        requirement = random.choice([
            "Requirement: Convert this batch enrichment query into PySpark Structured Streaming by joining the live stream with a static dimension table.",
            f"Requirement: Convert this batch query into PySpark Structured Streaming, enriching the {base} stream with the static {dim} table.",
            f"Requirement: Look up {dim} for each incoming {base} event in PySpark Structured Streaming (the dimension is a static table).",
        ])

    join_type = "left_outer" if left else "inner"
    out_cols = ", ".join([f"F.col('{x}')" for x in sel])
    schema = [(row_id, 'STRING'), (group_col, 'STRING'), (num_col, num_type)] + ([(dim2[1], 'STRING')] if dim2 else [])
    dim_reads = f"{dim}_df = spark.read.table('{dim}')"
    join_chain = f"    .join({dim}_df.alias('{d}'), F.col('{s}.{group_col}') == F.col('{d}.{key}'), '{join_type}')\n"
    if dim2:
        dim_reads += f"\n{dim2[0]}_df = spark.read.table('{dim2[0]}')"
        join_chain += f"    .join({dim2[0]}_df.alias('z'), F.col('{s}.{dim2[1]}') == F.col('z.{dim2[1]}'), '{join_type}')\n"
    answer = (
        "```python\n"
        "from pyspark.sql import SparkSession\n"
        "from pyspark.sql import functions as F\n\n"
        f"spark = SparkSession.builder.appName('{base}_enrichment').getOrCreate()\n\n"
        f"# Source: Kafka topic with JSON events\n"
        f"{spark_kafka_reader(f'{base}_stream', table, spark_schema(schema))}\n\n"
        f"# Static dimension table{'s' if dim2 else ''} (re-read each micro-batch, so updates are picked up)\n"
        f"{dim_reads}\n\n"
        f"# Stream-to-static {join_type.replace('_', ' ')} join{'s' if dim2 else ''} (same semantics as the batch {join_kw})\n"
        f"enriched = ({base}_stream.alias('{s}')\n"
        f"{join_chain}"
        f"    .select({out_cols}))\n\n"
        f"{spark_parquet_sink('enriched', f'{base}_enriched')}\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

# ----------------------------------------------------------------------
# 2b. DATA_V8 PATTERNS (ไม่มีใน data_v7): session window, window Top-N, interval join,
#     non-windowed aggregation, PySpark session window, PySpark dedup
# ----------------------------------------------------------------------
SESSION_GAPS = [(5, "MINUTE"), (10, "MINUTE"), (15, "MINUTE"), (30, "MINUTE"), (45, "MINUTE"), (1, "HOUR")]

def flink_kafka_source_plain(table, cols):
    """Kafka source ไม่มี event time (สำหรับ aggregation แบบไม่มี window)"""
    col_lines = [f"    {name} {FLINK_TYPES[typ]}" for name, typ in cols]
    return (
        f"CREATE TABLE {table} (\n" + ",\n".join(col_lines) + "\n"
        f") WITH (\n"
        f"    'connector' = 'kafka',\n"
        f"    'topic' = '{table}',\n"
        f"    'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',\n"
        f"    'properties.group.id' = '{table}_streaming',\n"
        f"    'scan.startup.mode' = 'latest-offset',\n"
        f"    'format' = 'json'\n"
        f");"
    )

def gen_flink_session():
    base, _, group_col, num_col, num_type, time_col = pick_domain()
    table = batch_table_name(base)
    gap = random.choice(SESSION_GAPS)
    aggs, ex = pick_extras(random_aggs(num_col), num_col, p=0.35, allow_group2=False)
    wm_given = random.random() < 0.8
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    time_given = random.random() < 0.85

    sql = batch_agg_sql(table, group_col, aggs, time_col if time_given else None, ex)
    time_col = time_col if time_given else ASSUMED_TIME_COL
    wm_text = f" and a watermark of {prompt_interval(wm)}" if wm_given else ""
    requirement = random.choice([
        f"Requirement: Convert this batch SQL to Apache Flink SQL using session windows with a {prompt_interval(gap)} inactivity gap per {group_col}{wm_text}.",
        f"Requirement: In Apache Flink SQL, group each {group_col}'s events into sessions that close after {spark_interval(gap)} of inactivity{wm_text}.",
        f"Requirement: Rewrite this batch aggregation as an Apache Flink SQL session window job (gap {prompt_interval(gap)}){wm_text}.",
    ]) + extras_requirement_hint(ex, group_col)

    cols = [(group_col, "STRING")] + ([(num_col, num_type)] if needs_num(aggs) else [])
    cols = merge_cols(cols, extra_cols(aggs, ex, num_col, num_type))
    tvf = f"SESSION(TABLE {table} PARTITION BY {group_col}, DESCRIPTOR({time_col}), {flink_interval(gap)})"
    answer = (
        "```sql\n"
        f"-- Source: Kafka-backed {table} stream with an event-time watermark\n"
        f"{missing_time_note('--', time_given)}"
        f"{watermark_comment(wm_given, wm)}"
        f"{flink_kafka_source(table, cols, time_col, wm)}\n\n"
        f"-- Session window per {group_col}: a session closes after {spark_interval(gap)} without events\n"
        f"{flink_extras_comments(ex)}"
        f"{flink_window_select(table, tvf, [group_col], aggs, ex)}\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

def gen_flink_topn():
    base, _, group_col, num_col, num_type, time_col = pick_domain()
    table = batch_table_name(base)
    win = random.choice(WINDOWS[1:])
    k = random.choice([1, 2, 3, 3, 5, 5, 10])
    by_count = random.random() < 0.35
    agg_expr = "COUNT(*)" if by_count else random.choice([f"SUM({num_col})", f"MAX({num_col})", f"AVG({num_col})"])
    alias = random.choice(["event_cnt", "hits"]) if by_count else random.choice([f"total_{num_col}", "score_val", "metric_val"])
    part = random.choice(GROUP2_POOL) if random.random() < 0.3 else None
    wm_given = random.random() < 0.75
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    rn = random.choice(["rn", "rnk", "row_num"])

    tf = time_filter(time_col)
    if part is None and random.random() < 0.35:
        sql = (f"SELECT {group_col}, {agg_expr} AS {alias}\nFROM {table}\nWHERE {tf}\n"
               f"GROUP BY {group_col}\nORDER BY {alias} DESC\nLIMIT {k};")
    else:
        pb = f"PARTITION BY {part} " if part else ""
        pcols = f"{part}, " if part else ""
        sql = (f"SELECT {pcols}{group_col}, {alias} FROM (\n    SELECT {pcols}{group_col}, {agg_expr} AS {alias},\n"
               f"           ROW_NUMBER() OVER ({pb}ORDER BY {agg_expr} DESC) AS {rn}\n    FROM {table}\n    WHERE {tf}\n"
               f"    GROUP BY {pcols}{group_col}\n) t\nWHERE {rn} <= {k};")
    per = f" per {part}" if part else ""
    wm_text = f" Use a watermark of {prompt_interval(wm)}." if wm_given else ""
    requirement = random.choice([
        f"Requirement: Convert this batch report to Apache Flink SQL: for every {prompt_interval(win)} tumbling window, return the top {k} {group_col} values{per} by {alias}.{wm_text}",
        f"Requirement: Convert this batch Top-N query into an Apache Flink SQL window Top-N over {describe_interval(win)} tumbling windows.{wm_text}",
        f"Requirement: In Apache Flink SQL, emit the {k} highest {alias} {group_col}s{per} for each {describe_interval(win)} window.{wm_text}",
    ])

    cols = [(group_col, "STRING")] + ([(part, "STRING")] if part else []) + ([] if by_count else [(num_col, num_type)])
    pcols = f"{part}, " if part else ""
    answer = (
        "```sql\n"
        f"-- Source: Kafka-backed {table} stream with an event-time watermark\n"
        f"{watermark_comment(wm_given, wm)}"
        f"{flink_kafka_source(table, cols, time_col, wm)}\n\n"
        f"-- Window Top-N: aggregate per {describe_interval(win)} tumbling window, then rank inside each window{per}\n"
        f"SELECT window_start, window_end, {pcols}{group_col}, {alias}\n"
        "FROM (\n"
        f"    SELECT *, ROW_NUMBER() OVER (PARTITION BY window_start, window_end{', ' + part if part else ''} ORDER BY {alias} DESC) AS {rn}\n"
        "    FROM (\n"
        f"        SELECT window_start, window_end, {pcols}{group_col}, {agg_expr} AS {alias}\n"
        f"        FROM TABLE(TUMBLE(TABLE {table}, DESCRIPTOR({time_col}), {flink_interval(win)}))\n"
        f"        GROUP BY window_start, window_end, {pcols}{group_col}\n"
        "    )\n"
        ")\n"
        f"WHERE {rn} <= {k};\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

def gen_flink_interval_join():
    (l_tbl, l_val, l_type, l_time), (r_tbl, r_val, r_type, r_time), key = random.choice(JOIN_PAIRS)
    if random.random() < 0.5:
        (l_tbl, l_val, l_type, l_time), (r_tbl, r_val, r_type, r_time) = (r_tbl, r_val, r_type, r_time), (l_tbl, l_val, l_type, l_time)
    if random.random() < 0.3:
        l_val, l_type = random.choice(NUM_POOL + STR_VAL_POOL)
    if random.random() < 0.3:
        r_val, r_type = random.choice([v for v in NUM_POOL + STR_VAL_POOL if v[0] != l_val])
    if random.random() < 0.2:
        l_time, r_time = random.sample(TIME_POOL, 2)
    l_id = JOIN_ROW_IDS[l_tbl]
    l_tbl, r_tbl = batch_table_name(l_tbl), batch_table_name(r_tbl)
    a, b = random.choice([("a", "b"), ("l", "r"), ("o", "s"), ("x", "y")])
    wm_given = random.random() < 0.8
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    left = random.random() < 0.2
    gap_mode = random.choice(["sql", "requirement", "default"])
    gap = random.choice(JOIN_GAPS) if gap_mode != "default" else DEFAULT_JOIN_GAP

    l_sel = [(l_id, "STRING"), (l_val, l_type)] if l_id else [(key, "STRING"), (l_val, l_type)]
    r_sel = [(r_val, r_type)]
    on = f"{a}.{key} = {b}.{key}"
    if gap_mode == "sql":
        on += f"\n AND {b}.{r_time} BETWEEN {a}.{l_time} AND {a}.{l_time} + INTERVAL '{gap[0]}' {gap[1]}"
        where = f"\nWHERE {time_filter(l_time, a)}"
    else:
        where = f"\nWHERE {time_filter(l_time, a)}" + ("" if left else f"\n  AND {time_filter(r_time, b)}")
    select = ", ".join([f"{a}.{c}" for c, _ in l_sel] + [f"{b}.{c}" for c, _ in r_sel])
    sql = f"SELECT {select}\nFROM {l_tbl} {a}\n{'LEFT JOIN' if left else 'JOIN'} {r_tbl} {b}\n  ON {on}{where};"

    w = prompt_interval(wm)
    wm_text = random.choice([f" Use a watermark of {w} on both streams.", f" Both streams use a {w} watermark.", ""]) if wm_given else ""
    gap_text = f" A {r_tbl} event matches if it occurs within {prompt_interval(gap)} after the {l_tbl} event." if gap_mode == "requirement" else ""
    keep = f" {l_tbl} rows without a match must still be emitted." if left and random.random() < 0.6 else ""
    requirement = random.choice([
        f"Requirement: Convert this batch join into an Apache Flink SQL interval join between two Kafka streams.{gap_text}{wm_text}{keep}",
        f"Requirement: {l_tbl} and {r_tbl} are both Kafka topics. Rewrite this batch join as a streaming Apache Flink SQL join.{gap_text}{wm_text}{keep}",
        f"Requirement: Join the {l_tbl} and {r_tbl} event streams in Apache Flink SQL instead of running this batch join.{gap_text}{wm_text}{keep}",
    ])

    l_schema = [(key, "STRING")] + [c for c in l_sel if c[0] != key]
    r_schema = [(key, "STRING")] + r_sel
    notes = []
    if not wm_given:
        notes.append(f"-- No watermark delay was specified; using {describe_interval(wm)} allowed lateness on both streams.")
    if gap_mode == "default":
        notes.append(f"-- No join time range was specified; matching {r_tbl} events within {spark_interval(gap)} after the {l_tbl} event.")
    note_text = ("\n".join(notes) + "\n") if notes else ""
    cond = f"{b}.{r_time} BETWEEN {a}.{l_time} AND {a}.{l_time} + {flink_interval(gap)}"
    if left:
        join_sql = f"FROM {l_tbl} {a}\nLEFT JOIN {r_tbl} {b}\n    ON {a}.{key} = {b}.{key}\n    AND {cond};"
        kind = f"-- Interval LEFT join: the time bound lets Flink expire state; unmatched {l_tbl} rows are emitted with NULLs\n"
    else:
        join_sql = f"FROM {l_tbl} {a}\nJOIN {r_tbl} {b}\n    ON {a}.{key} = {b}.{key}\nWHERE {cond};"
        kind = "-- Interval join: the time bound lets Flink expire join state as the watermarks advance\n"
    out_cols = ",\n".join([f"    {a}.{c}" for c, _ in l_sel] + [f"    {b}.{c}" for c, _ in r_sel])
    answer = (
        "```sql\n"
        f"-- Sources: two Kafka-backed streams with event-time watermarks\n"
        f"{note_text}"
        f"{flink_kafka_source(l_tbl, l_schema, l_time, wm)}\n\n"
        f"{flink_kafka_source(r_tbl, r_schema, r_time, wm)}\n\n"
        f"{kind}"
        f"SELECT\n{out_cols}\n"
        f"{join_sql}\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

def gen_flink_running_agg():
    base, _, group_col, num_col, num_type, _ = pick_domain()
    table = batch_table_name(base)
    aggs, ex = pick_extras(random_aggs(num_col), num_col, p=0.45)
    sql = batch_agg_sql(table, group_col, aggs, None, ex)
    requirement = random.choice([
        "Requirement: Convert this batch SQL to Apache Flink SQL as a continuously updating aggregation with no time windows.",
        f"Requirement: Keep these results up to date in real time with Apache Flink SQL: running totals per {group_col} since the job started, no windows.",
        f"Requirement: Turn this batch query into an Apache Flink SQL streaming query that updates each {group_col}'s result as new events arrive, without windowing.",
        "Requirement: Convert this batch SQL to a non-windowed Apache Flink SQL streaming aggregation.",
    ]) + extras_requirement_hint(ex, group_col)

    cols = [(group_col, "STRING")] + ([(num_col, num_type)] if needs_num(aggs) else [])
    cols = merge_cols(cols, extra_cols(aggs, ex, num_col, num_type))
    groups = [group_col] + ([ex["group2"]] if ex["group2"] else [])
    select_lines = [f"    {g}," for g in groups] + [f"    {sql_agg(*a_)}," for a_ in aggs]
    select_lines[-1] = select_lines[-1].rstrip(",")
    where = f"WHERE {ex['filter']['sql']}\n" if ex["filter"] else ""
    having = f"\nHAVING {ex['having']['sql']}" if ex["having"] else ""
    answer = (
        "```sql\n"
        f"-- Source: Kafka-backed {table} stream (no event time needed: there is no window)\n"
        f"{flink_kafka_source_plain(table, cols)}\n\n"
        "-- Non-windowed aggregation: Flink keeps one row of state per key and emits an update whenever it changes,\n"
        "-- so write the result to an upsert sink (e.g. upsert-kafka or a JDBC table with a primary key)\n"
        f"{flink_extras_comments(ex).replace('; only the date filter is replaced by the window', '').replace(' per window', ' on every update')}"
        "SELECT\n" + "\n".join(select_lines) + "\n"
        f"FROM {table}\n{where}"
        f"GROUP BY {', '.join(groups)}{having};\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

def gen_pyspark_session():
    base, _, group_col, num_col, num_type, time_col = pick_domain()
    table = batch_table_name(base)
    gap = random.choice(SESSION_GAPS)
    aggs, ex = pick_extras(random_aggs(num_col), num_col, p=0.35, allow_group2=False)
    wm_given = random.random() < 0.8
    wm = random.choice(WATERMARKS) if wm_given else DEFAULT_WATERMARK
    time_given = random.random() < 0.85

    sql = batch_agg_sql(table, group_col, aggs, time_col if time_given else None, ex)
    time_col = time_col if time_given else ASSUMED_TIME_COL
    wm_text = f" and a {prompt_interval(wm, upper=False)} watermark" if wm_given else ""
    requirement = random.choice([
        f"Requirement: Convert this batch aggregation into PySpark Structured Streaming using session windows with a {prompt_interval(gap, upper=False)} gap{wm_text}.",
        f"Requirement: In PySpark Structured Streaming, group each {group_col}'s events into sessions that end after {spark_interval(gap)} of inactivity{wm_text}.",
        f"Requirement: Rewrite this batch query as a PySpark Structured Streaming session window aggregation (gap {spark_interval(gap)}){wm_text}.",
    ]) + extras_requirement_hint(ex, group_col)

    cols = [(group_col, "STRING")] + ([(num_col, num_type)] if needs_num(aggs) else [])
    cols = merge_cols(cols, extra_cols(aggs, ex, num_col, num_type))
    window_expr = f"F.session_window('{time_col}', '{spark_interval(gap)}')"
    wm_note = "" if wm_given else f"# No watermark delay was specified; using {spark_interval(wm)} of allowed lateness.\n"
    chain = spark_window_chain("events", time_col, wm, window_expr, [group_col], aggs, ex, out_var="sessions")
    chain = chain.replace("F.col('window.start')", "F.col('session_window.start')").replace("F.col('window.end')", "F.col('session_window.end')")
    answer = (
        "```python\n"
        "from pyspark.sql import SparkSession\n"
        "from pyspark.sql import functions as F\n\n"
        f"spark = SparkSession.builder.appName('{base}_sessions').getOrCreate()\n\n"
        f"# Source: Kafka topic with JSON events\n"
        f"{missing_time_note('#', time_given)}"
        f"{spark_kafka_reader('events', table, spark_schema(cols, time_col))}\n\n"
        f"# Session window per {group_col}: a session closes after {spark_interval(gap)} without events\n"
        f"{wm_note}"
        f"{spark_extras_comments(aggs, ex)}"
        f"{chain}\n\n"
        f"{spark_parquet_sink('sessions', f'{base}_sessions')}\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

def gen_pyspark_dedup():
    base, row_id, group_col, num_col, num_type, time_col = pick_domain()
    table = batch_table_name(base)
    wm_given = random.random() < 0.8
    wm = random.choice(WATERMARKS + [(10, "MINUTE"), (30, "MINUTE"), (1, "HOUR")]) if wm_given else DEFAULT_WATERMARK
    sel = f"{row_id}, {group_col}, {num_col}, {time_col}"
    tf = time_filter(time_col)
    if random.random() < 0.6:
        sql = f"SELECT DISTINCT {sel}\nFROM {table}\nWHERE {tf};"
    else:
        sql = (f"SELECT {sel}\nFROM (\n    SELECT {sel},\n           ROW_NUMBER() OVER (PARTITION BY {row_id} ORDER BY {time_col}) AS dup_rank\n"
               f"    FROM {table}\n    WHERE {tf}\n) t\nWHERE dup_rank = 1;")
    w = prompt_interval(wm, upper=False)
    wm_text = f", tolerating {w} of late data" if wm_given else ""
    requirement = random.choice([
        f"Requirement: Convert this batch deduplication into PySpark Structured Streaming. Duplicate events share the same {row_id}{wm_text}.",
        f"Requirement: Kafka may deliver {table} events more than once. Drop duplicate {row_id}s in PySpark Structured Streaming{wm_text}.",
        f"Requirement: Remove repeated {table} events by {row_id} in a PySpark Structured Streaming job{wm_text}.",
    ])

    cols = [(row_id, "STRING"), (group_col, "STRING"), (num_col, num_type)]
    wm_note = "" if wm_given else f"# No watermark delay was specified; using {spark_interval(wm)}.\n"
    answer = (
        "```python\n"
        "from pyspark.sql import SparkSession\n"
        "from pyspark.sql import functions as F\n\n"
        f"spark = SparkSession.builder.appName('{base}_dedup').getOrCreate()\n\n"
        f"# Source: Kafka topic with JSON events\n"
        f"{spark_kafka_reader('events', table, spark_schema(cols, time_col))}\n\n"
        f"# Streaming deduplication by {row_id}: a repeat that arrives within the watermark delay is dropped,\n"
        "# and Spark discards the dedup state once the watermark passes\n"
        f"{wm_note}"
        "deduped = (events\n"
        f"    .withWatermark('{time_col}', '{spark_interval(wm)}')\n"
        f"    .dropDuplicatesWithinWatermark(['{row_id}']))\n\n"
        f"{spark_parquet_sink('deduped', f'{base}_deduped')}\n"
        "```"
    )
    return build_user_prompt(requirement, sql), answer

# ----------------------------------------------------------------------
# 3. GENERATION ENGINE & TRAIN/VALID/TEST SPLIT
# ----------------------------------------------------------------------

GENERATORS = [
    ("flink_tumble", gen_flink_tumble, 0.12),
    ("flink_hop", gen_flink_hop, 0.07),
    ("flink_dedup", gen_flink_dedup, 0.08),
    ("flink_temporal_join", gen_flink_temporal_join, 0.09),
    ("pyspark_window", gen_pyspark_window_agg, 0.13),
    ("pyspark_stream_stream", gen_pyspark_stream_stream_join, 0.10),
    ("pyspark_stream_static", gen_pyspark_stream_static_join, 0.08),
    # data_v8
    ("flink_session", gen_flink_session, 0.05),
    ("flink_topn", gen_flink_topn, 0.05),
    ("flink_interval_join", gen_flink_interval_join, 0.05),
    ("flink_running_agg", gen_flink_running_agg, 0.04),
    ("pyspark_session", gen_pyspark_session, 0.05),
    ("pyspark_dedup", gen_pyspark_dedup, 0.05),
]

def generate_samples(total_count):
    """สร้างตัวอย่างโดยตัด prompt ที่ซ้ำกันออก"""
    names, funcs, weights = zip(*GENERATORS)
    dataset, seen = [], set()
    while len(dataset) < total_count:
        idx = random.choices(range(len(funcs)), weights=weights, k=1)[0]
        user_p, asst_p = funcs[idx]()
        if user_p in seen:
            continue
        seen.add(user_p)
        dataset.append({
            "pattern": names[idx],
            "messages": [
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": user_p},
                {"role": "assistant", "content": asst_p},
            ],
        })
    return dataset

def write_jsonl(path, rows):
    with open(path, "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps({"messages": row["messages"]}, ensure_ascii=False) + "\n")

def main():
    TOTAL = 10000
    OUT_DIR = "./data_v8"
    random.seed(SEED)

    print(f"Generating {TOTAL} synthetic examples across Flink and PySpark patterns...")
    data = generate_samples(TOTAL)
    random.shuffle(data)

    train, valid, test = data[:9000], data[9000:9500], data[9500:]
    os.makedirs(OUT_DIR, exist_ok=True)
    write_jsonl(f"{OUT_DIR}/train.jsonl", train)
    write_jsonl(f"{OUT_DIR}/valid.jsonl", valid)
    write_jsonl(f"{OUT_DIR}/test.jsonl", test)

    print("Done.")
    print(f"- {OUT_DIR}/ (Train: {len(train)}, Valid: {len(valid)}, Test: {len(test)})")
    for name, n in sorted(Counter(r["pattern"] for r in data).items()):
        print(f"  {name:<24} {n}")

if __name__ == "__main__":
    main()

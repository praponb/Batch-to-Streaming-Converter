"""Benchmark a LoRA adapter: generate with the proper chat template, then validate the code with
real Flink / Spark planners (validate_streaming.py in .venv-validate) plus per-case semantic checks.

  python3 benchmark.py --adapter ./adapters_7b_v3 --report benchmark_report_v3.md
  # Qwen 3.5 base: thinking off, as in serving
  python3 benchmark.py --model mlx-community/Qwen3.5-9B-MLX-4bit --no-thinking --adapter ./adapters_q35_9b_v7 --report r.md
  # What oMLX actually serves (model alias from ~/.omlx/model_settings.json)
  python3 benchmark.py --api-url http://127.0.0.1:8080 --api-model b2s-v6 --no-thinking --report r.md
  # New-pattern suite (benchmark_np.py); --reference scores the hand-written answers instead of a model
  python3 benchmark.py --suite np --api-url http://127.0.0.1:8080 --api-model b2s-q38-r3 --no-thinking --report r.md

Suite "core" (default, the deploy gate) is split into
  - in-distribution: the web app's canonical prompt for each of the 7 patterns
  - held-out: unseen tables/columns, loose phrasing, unusual intervals, lowercase/one-line SQL
Suite "np" (benchmark_np.py): SQL shapes data_v7 never shows (session windows, Top-N, HAVING, ...).
"""
import argparse
import json
import re
import subprocess
import tempfile
import time
import urllib.request
from datetime import datetime
from pathlib import Path


ROOT = Path(__file__).parent
SYSTEM_PROMPT = (
    "You are a Senior Data Engineer specializing in converting batch ETL workloads "
    "into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming)."
)

# expect: regexes that must match the output; reject: regexes that must NOT match
# (both applied with whitespace collapsed, case-insensitive)
CASES = [
    # ---------------- in-distribution (web app prompts) ----------------
    {"id": "ID1", "set": "in-dist", "name": "Flink tumbling window", "target": "flink",
     "prompt": "Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 10 MINUTE and handle late data with a watermark of 1 MINUTE.\n\n"
               "Batch SQL:\nSELECT merchant_id, COUNT(*) AS tx_cnt, SUM(amount) AS total_val\nFROM transactions_raw\nWHERE tx_time >= CURRENT_DATE - 1\nGROUP BY merchant_id;",
     "expect": [r"WATERMARK FOR tx_time AS tx_time - INTERVAL '1' MINUTE", r"TUMBLE\(TABLE transactions_raw, DESCRIPTOR\(tx_time\), INTERVAL '10' MINUTE\)"]},
    {"id": "ID2", "set": "in-dist", "name": "Flink hopping window", "target": "flink",
     "prompt": "Requirement: Convert this batch aggregation into an Apache Flink sliding (hopping) window of 1 HOUR sliding every 5 MINUTE with a watermark delay of 2 MINUTE.\n\n"
               "Batch SQL:\nSELECT device_id, AVG(temperature) AS avg_temp, MAX(temperature) AS max_temp\nFROM iot_telemetry\nWHERE recorded_at >= CURRENT_DATE - 1\nGROUP BY device_id;",
     "expect": [r"HOP\(TABLE iot_telemetry, DESCRIPTOR\(recorded_at\), INTERVAL '5' MINUTE, INTERVAL '1' HOUR\)", r"INTERVAL '2' MINUTE"]},
    {"id": "ID3", "set": "in-dist", "name": "Flink deduplication", "target": "flink",
     "prompt": "Requirement: Convert this batch deduplication logic to Apache Flink SQL to retain the latest record per user_id.\n\n"
               "Batch SQL:\nSELECT * FROM (\n    SELECT *, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_time DESC) AS rk\n    FROM clickstream\n) WHERE rk = 1;",
     "expect": [r"PARTITION BY user_id ORDER BY event_time DESC", r"WATERMARK FOR event_time"]},
    {"id": "ID4", "set": "in-dist", "name": "Flink temporal join", "target": "flink",
     "prompt": "Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join.\n\n"
               "Batch SQL:\nSELECT s.order_id, s.order_total, d.tier, d.country\nFROM orders s\nJOIN dim_customers d ON s.customer_id = d.customer_id\nWHERE s.order_timestamp >= CURRENT_DATE - 1;",
     "expect": [r"FOR SYSTEM_TIME AS OF s\.order_timestamp", r"PRIMARY KEY \(customer_id\) NOT ENFORCED"]},
    {"id": "ID5", "set": "in-dist", "name": "PySpark window aggregation", "target": "pyspark",
     "prompt": "Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 15 minute tumbling window and 2 minute watermark.\n\n"
               "Batch SQL:\nSELECT account_id, COUNT(*) AS total_count, AVG(duration_sec) AS avg_val\nFROM user_activity\nWHERE created_at >= CURRENT_DATE - 1\nGROUP BY account_id;",
     "expect": [r"withWatermark\('created_at', '2 minutes?'\)", r"window\('created_at', '15 minutes?'\)", r"from_json"]},
    {"id": "ID6", "set": "in-dist", "name": "PySpark stream-stream join", "target": "pyspark",
     "prompt": "Requirement: Convert this batch inner join into a PySpark Stream-to-Stream join with 1 minute watermark constraints.\n\n"
               "Batch SQL:\nSELECT a.account_id, a.amount, b.status\nFROM transactions a\nJOIN status_events b\n  ON a.account_id = b.account_id\n"
               "WHERE a.tx_time >= CURRENT_DATE - 1\n  AND b.status_time >= CURRENT_DATE - 1;",
     "expect": [r"\.alias\('a'\)", r"\.alias\('b'\)", r"withWatermark\('tx_time'", r"withWatermark\('status_time'"],
     "reject": [r"spark\.read\.table"]},
    {"id": "ID7", "set": "in-dist", "name": "PySpark stream-static join", "target": "pyspark",
     "prompt": "Requirement: Convert this batch enrichment query into PySpark Structured Streaming by joining the live stream with a static dimension table.\n\n"
               "Batch SQL:\nSELECT s.tx_id, s.amount, d.category\nFROM transactions s\nJOIN dim_merchants d ON s.merchant_id = d.merchant_id;",
     "tables": {"dim_merchants": "merchant_id STRING, category STRING, region STRING"},
     "expect": [r"spark\.read\.table\('dim_merchants'\)", r"'inner'"]},
    # ---------------- held-out (unseen tables / phrasing) ----------------
    {"id": "HO1", "set": "held-out", "name": "Flink tumble, loose prompt, no watermark", "target": "flink",
     "prompt": "Convert to Apache Flink SQL with 5-minute tumbling window:\nSELECT user_id, count(*) as event_count FROM clickstream WHERE event_time >= CURRENT_DATE - 1 GROUP BY user_id;",
     "expect": [r"TUMBLE\(TABLE clickstream, DESCRIPTOR\(event_time\), INTERVAL '5' MINUTE\)", r"WATERMARK FOR event_time"]},
    {"id": "HO2", "set": "held-out", "name": "Flink hop, new table, unseen intervals", "target": "flink",
     "prompt": "Requirement: Convert this batch aggregation into an Apache Flink sliding (hopping) window of 30 MINUTE sliding every 10 MINUTE with a watermark delay of 15 SECOND.\n\n"
               "Batch SQL:\nSELECT meter_id, SUM(kwh) AS total_kwh, AVG(kwh) AS avg_kwh\nFROM energy_readings\nWHERE reading_time >= CURRENT_DATE - 1\nGROUP BY meter_id;",
     "expect": [r"HOP\(TABLE energy_readings, DESCRIPTOR\(reading_time\), INTERVAL '10' MINUTE, INTERVAL '30' MINUTE\)", r"INTERVAL '15' SECOND"]},
    {"id": "HO3", "set": "held-out", "name": "Flink dedup, new table", "target": "flink",
     "prompt": "Requirement: Convert this batch deduplication logic to Apache Flink SQL to retain the latest record per shipment_id.\n\n"
               "Batch SQL:\nSELECT shipment_id, status, updated_at\nFROM (\n    SELECT shipment_id, status, updated_at,\n           ROW_NUMBER() OVER (PARTITION BY shipment_id ORDER BY updated_at DESC) AS rk\n    FROM shipment_status\n) t\nWHERE rk = 1;",
     "expect": [r"PARTITION BY shipment_id ORDER BY updated_at DESC", r"WATERMARK FOR updated_at"]},
    {"id": "HO4", "set": "held-out", "name": "Flink temporal join, new tables", "target": "flink",
     "prompt": "Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join.\n\n"
               "Batch SQL:\nSELECT s.rental_id, s.duration_min, d.city, d.capacity\nFROM bike_rentals s\nJOIN dim_stations d ON s.station_id = d.station_id\nWHERE s.rental_time >= CURRENT_DATE - 1;",
     "expect": [r"FOR SYSTEM_TIME AS OF s\.rental_time", r"PRIMARY KEY \(station_id\) NOT ENFORCED"]},
    {"id": "HO5", "set": "held-out", "name": "PySpark window, lowercase one-line SQL", "target": "pyspark",
     "prompt": "Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 20 minute tumbling window and 45 second watermark.\n\n"
               "Batch SQL:\nselect meter_id, sum(kwh) as total_kwh, max(kwh) as peak_kwh from energy_readings where reading_time >= current_date - 1 group by meter_id;",
     "expect": [r"withWatermark\('reading_time', '45 seconds?'\)", r"window\('reading_time', '20 minutes?'\)"]},
    {"id": "HO6", "set": "held-out", "name": "PySpark stream-stream, new tables + gap", "target": "pyspark",
     "prompt": "Requirement: Convert this batch inner join into a PySpark Stream-to-Stream join with 2 minute watermark constraints. Match checkouts events that occur within 30 minutes after the cart_events event.\n\n"
               "Batch SQL:\nSELECT c.session_id, c.item_count, k.order_value\nFROM cart_events c\nJOIN checkouts k\n  ON c.session_id = k.session_id\n"
               "WHERE c.cart_time >= CURRENT_DATE - 1\n  AND k.checkout_time >= CURRENT_DATE - 1;",
     "expect": [r"\.alias\('c'\)", r"\.alias\('k'\)", r"interval 30 minutes"],
     "reject": [r"spark\.read\.table"]},
    {"id": "HO7", "set": "held-out", "name": "PySpark stream-stream, no time columns given", "target": "pyspark",
     "prompt": "Requirement: Convert this batch inner join between batch_payments and metadata table into a PySpark Stream-to-Stream inner join with 2-minute watermark constraints.\n\n"
               "Batch SQL:\nSELECT o.account_id, o.amount, s.status\nFROM batch_payments o\nJOIN stream_status_events s ON o.account_id = s.account_id;",
     "expect": [r"\.alias\('o'\)", r"\.alias\('s'\)", r"withWatermark\(.*withWatermark\("],
     "reject": [r"spark\.read\.table"]},
    {"id": "HO9", "set": "held-out", "name": "PySpark stream-stream, profile-like table, no time columns", "target": "pyspark",
     "prompt": "Requirement: Turn this join into a PySpark Structured Streaming job where orders and customer_profiles are both consumed from Kafka as streams, with a 1 minute watermark on each side.\n\n"
               "Batch SQL:\nSELECT o.order_id, o.order_total, p.loyalty_tier\nFROM orders o\nJOIN customer_profiles p ON o.customer_id = p.customer_id;",
     "expect": [r"\.alias\('o'\)", r"\.alias\('p'\)", r"withWatermark\(.*withWatermark\("],
     "reject": [r"spark\.read\.table"]},
    {"id": "HO10", "set": "held-out", "name": "PySpark stream-stream, 'lookup table' wording, no time columns", "target": "pyspark",
     "prompt": "Requirement: Convert this batch inner join between parcel_scans and the carrier lookup table into a PySpark Stream-to-Stream inner join with 30 second watermark constraints.\n\n"
               "Batch SQL:\nSELECT x.parcel_id, x.scan_location, c.carrier_name\nFROM parcel_scans x\nJOIN carrier_updates c ON x.parcel_id = c.parcel_id;",
     "expect": [r"\.alias\('x'\)", r"\.alias\('c'\)", r"'30 seconds?'", r"withWatermark\(.*withWatermark\("],
     "reject": [r"spark\.read\.table"]},
    {"id": "HO11", "set": "held-out", "name": "Flink temporal join, no time columns", "target": "flink",
     "prompt": "Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join.\n\n"
               "Batch SQL:\nSELECT e.reading_id, e.kwh, m.tariff\nFROM meter_events e\nJOIN dim_meters m ON e.meter_id = m.meter_id;",
     "expect": [r"FOR SYSTEM_TIME AS OF e\.\w+", r"PRIMARY KEY \(meter_id\) NOT ENFORCED"]},
    {"id": "HO12", "set": "held-out", "name": "PySpark stream-stream, informal wording, no time columns", "target": "pyspark",
     "prompt": "Our crash analytics need to run continuously. Join the two event feeds below in PySpark Structured Streaming and tolerate up to 2 minutes of late data on each.\n\n"
               "Batch SQL:\nSELECT s.session_id, s.app_version, c.crash_type\nFROM app_sessions s\nJOIN crash_reports c ON s.session_id = c.session_id;",
     "expect": [r"\.alias\('s'\)", r"\.alias\('c'\)", r"'2 minutes?'", r"withWatermark\(.*withWatermark\("],
     "reject": [r"spark\.read\.table"]},
    {"id": "HO13", "set": "held-out", "name": "Flink tumble, informal wording, no 'Batch SQL' header", "target": "flink",
     "prompt": "We want this dashboard query to update continuously. Use Flink SQL with 15-minute tumbling windows and accept events that are up to 30 seconds late.\n\n"
               "SELECT store_id, SUM(sale_amount) AS revenue, COUNT(*) AS sales\nFROM pos_sales\nWHERE sold_at >= CURRENT_DATE - 1\nGROUP BY store_id;",
     "expect": [r"TUMBLE\(TABLE pos_sales, DESCRIPTOR\(sold_at\), INTERVAL '15' MINUTE\)", r"WATERMARK FOR sold_at AS sold_at - INTERVAL '30' SECOND"]},
    {"id": "HO8", "set": "held-out", "name": "PySpark stream-static LEFT JOIN, new tables", "target": "pyspark",
     "prompt": "Requirement: Convert this batch enrichment query into PySpark Structured Streaming by joining the live stream with a static dimension table.\n\n"
               "Batch SQL:\nSELECT r.ride_id, r.fare, z.borough\nFROM rides r\nLEFT JOIN dim_zones z ON r.zone_id = z.zone_id;",
     "tables": {"dim_zones": "zone_id STRING, borough STRING, zone_name STRING"},
     "expect": [r"spark\.read\.table\('dim_zones'\)", r"'left_outer'|'left'"]},
]


THINK_BLOCK = re.compile(r"^\s*<think>.*?</think>\s*", re.S)


def strip_think(case, text):
    """Drop a leading <think>...</think> block (the web app strips it too) and warn: thinking should be off."""
    stripped = THINK_BLOCK.sub("", text, count=1)
    if stripped != text:
        print(f"[warn] {case['id']}: output started with a <think> block; is thinking really off?", flush=True)
    return stripped


def messages_for(case):
    return [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": case["prompt"]}]


def generate_all(model_id, adapter, max_tokens, no_thinking):
    from mlx_lm import generate, load
    from mlx_lm.sample_utils import make_sampler

    model, tokenizer = load(model_id, adapter_path=adapter)
    sampler = make_sampler(temp=0.0)
    template_kwargs = {"enable_thinking": False} if no_thinking else {}
    outputs = []
    for case in CASES:
        prompt = tokenizer.apply_chat_template(messages_for(case), tokenize=False, add_generation_prompt=True,
                                               **template_kwargs)
        start = time.time()
        text = generate(model, tokenizer, prompt=prompt, max_tokens=max_tokens, sampler=sampler, verbose=False)
        elapsed = time.time() - start
        n_tokens = len(tokenizer.encode(text))
        outputs.append({"output": strip_think(case, text), "elapsed": elapsed, "tokens": n_tokens})
        print(f"[gen] {case['id']:<4} {n_tokens:4d} tok {elapsed:6.1f}s  {case['name']}", flush=True)
    return outputs


def generate_api(url, model, max_tokens, no_thinking):
    """Generate through an OpenAI-compatible server (oMLX), so the score covers exactly what is served."""
    outputs = []
    for case in CASES:
        payload = {"model": model, "messages": messages_for(case), "temperature": 0.0,
                   "max_tokens": max_tokens, "stream": False}
        if no_thinking:
            payload["chat_template_kwargs"] = {"enable_thinking": False}
        req = urllib.request.Request(f"{url.rstrip('/')}/v1/chat/completions", data=json.dumps(payload).encode(),
                                     headers={"Content-Type": "application/json"})
        start = time.time()
        with urllib.request.urlopen(req, timeout=900) as r:
            body = json.load(r)
        elapsed = time.time() - start
        text = body["choices"][0]["message"].get("content") or ""
        n_tokens = (body.get("usage") or {}).get("completion_tokens", 0)
        outputs.append({"output": strip_think(case, text), "elapsed": elapsed, "tokens": n_tokens})
        print(f"[gen] {case['id']:<4} {n_tokens:4d} tok {elapsed:6.1f}s  {case['name']}", flush=True)
    return outputs


def validate(outputs):
    cases = [{"id": c["id"], "target": c["target"], "output": o["output"], "tables": c.get("tables", {})}
             for c, o in zip(CASES, outputs)]
    with tempfile.TemporaryDirectory() as tmp:
        src, dst = Path(tmp) / "cases.json", Path(tmp) / "results.json"
        src.write_text(json.dumps(cases))
        subprocess.run([str(ROOT / ".venv-validate/bin/python"), str(ROOT / "validate_streaming.py"), str(src), str(dst)],
                       check=True, stderr=subprocess.DEVNULL)
        return {r["id"]: r for r in json.loads(dst.read_text())}


def check_expect(case, output):
    flat = re.sub(r"\s+", " ", output)
    missing = [p for p in case["expect"] if not re.search(p, flat, re.I)]
    return missing + [f"NOT {p}" for p in case.get("reject", []) if re.search(p, flat, re.I)]


def n_checks(case):
    return len(case["expect"]) + len(case.get("reject", []))


def write_report(path, source, rows):
    passed = sum(r["pass"] for r in rows)
    lines = [
        "# Batch-to-Streaming Model Benchmark Report\n",
        f"- **Timestamp:** `{datetime.now():%Y-%m-%d %H:%M:%S}`",
        *source,
        "- **Validation:** Flink SQL planned by Apache Flink 1.20 (`EXPLAIN`), PySpark executed on local Spark (see `validate_streaming.py`)",
        f"- **Overall Score:** **{passed}/{len(rows)} ({passed / len(rows):.0%})**",
    ]
    for subset in dict.fromkeys(r["case"]["set"] for r in rows):
        sub = [r for r in rows if r["case"]["set"] == subset]
        lines.append(f"  - {subset}: {sum(r['pass'] for r in sub)}/{len(sub)}")
    lines += ["", "## Summary", "", "| ID | Set | Case | Runs in Flink/Spark | Semantic checks | Result | Tokens | Time |", "|---|---|---|---|---|---|---|---|"]
    for r in rows:
        c = r["case"]
        lines.append(f"| {c['id']} | {c['set']} | {c['name']} | {'✅' if r['valid'] else '❌'} | "
                     f"{n_checks(c) - len(r['missing'])}/{n_checks(c)} | {'✅ PASS' if r['pass'] else '❌ FAIL'} | "
                     f"{r['tokens']} | {r['elapsed']:.1f}s |")
    lines += ["", "---", "", "## Detailed Results", ""]
    for r in rows:
        c = r["case"]
        lines.append(f"### {c['id']}: {c['name']} ({'✅ PASS' if r['pass'] else '❌ FAIL'})\n")
        if r["error"]:
            lines.append(f"- **Validation error:** `{r['error']}`")
        if r["missing"]:
            lines.append("- **Failed checks:** " + ", ".join(f"`{m}`" for m in r["missing"]))
        lines += ["", "**Prompt:**", "", "```text", c["prompt"], "```", "", "**Output:**", "", r["output"].strip(), "", "---", ""]
    Path(path).write_text("\n".join(lines))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default="mlx-community/Qwen2.5-Coder-7B-Instruct-4bit")
    ap.add_argument("--adapter", help="LoRA adapter folder (in-process generation)")
    ap.add_argument("--api-url", help="generate through this OpenAI-compatible server instead, e.g. http://127.0.0.1:8080")
    ap.add_argument("--api-model", help="model name or alias on --api-url")
    ap.add_argument("--no-thinking", action="store_true", help="enable_thinking=False in the chat template (Qwen 3.5)")
    ap.add_argument("--report", required=True)
    ap.add_argument("--max-tokens", type=int, default=1024)
    ap.add_argument("--from-outputs", action="store_true", help="re-validate the saved generations instead of generating")
    ap.add_argument("--suite", choices=["core", "np"], default="core",
                    help="core = the 20-case deploy gate (default); np = new-pattern suite in benchmark_np.py")
    ap.add_argument("--reference", action="store_true", help="score the suite's hand-written reference answers (np only)")
    args = ap.parse_args()
    global CASES
    if args.suite == "np":
        from benchmark_np import CASES as NP_CASES
        CASES = NP_CASES
    if args.reference and args.suite != "np":
        ap.error("--reference needs --suite np")
    if args.api_url and not args.api_model:
        ap.error("--api-url needs --api-model")
    if not (args.api_url or args.adapter or args.from_outputs or args.reference):
        ap.error("give --adapter, --api-url, --from-outputs or --reference")

    if args.reference:
        source = ["- **Answers:** hand-written references (`benchmark_np_reference.py`)"]
    elif args.api_url:
        source = [f"- **Served Model:** `{args.api_model}` at `{args.api_url}` (OpenAI API)"]
    else:
        source = [f"- **Base Model:** `{args.model}`", f"- **LoRA Adapter:** `{args.adapter}`"]
    source.append(f"- **Suite:** `{args.suite}` ({len(CASES)} cases)")
    if args.no_thinking:
        source.append("- **Chat template:** `enable_thinking=False`")

    outputs_path = Path(args.report).with_suffix(".outputs.json")
    if args.reference:
        from benchmark_np_reference import REFERENCE
        outputs = [{"output": REFERENCE[c["id"]], "elapsed": 0.0, "tokens": 0} for c in CASES]
    elif args.from_outputs:
        outputs = json.loads(outputs_path.read_text())
    elif args.api_url:
        outputs = generate_api(args.api_url, args.api_model, args.max_tokens, args.no_thinking)
        outputs_path.write_text(json.dumps(outputs, indent=2))
    else:
        outputs = generate_all(args.model, args.adapter, args.max_tokens, args.no_thinking)
        outputs_path.write_text(json.dumps(outputs, indent=2))
    results = validate(outputs)
    rows = []
    for case, out in zip(CASES, outputs):
        res = results[case["id"]]
        missing = check_expect(case, out["output"])
        rows.append({"case": case, **out, "valid": res["valid"], "error": res["error"], "missing": missing,
                     "pass": res["valid"] and not missing})
        print(f"[{'PASS' if rows[-1]['pass'] else 'FAIL'}] {case['id']:<4} valid={res['valid']!s:<5} "
              f"checks={n_checks(case) - len(missing)}/{n_checks(case)}  {res['error'] or ''}"[:220])
    write_report(args.report, source, rows)
    print(f"\nScore: {sum(r['pass'] for r in rows)}/{len(rows)}  -> {args.report}")


if __name__ == "__main__":
    main()

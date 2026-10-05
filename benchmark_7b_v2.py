import subprocess
import time
from datetime import datetime

SYSTEM_PROMPT = """<|im_start|>system
You are a Senior Data Engineer specializing in converting batch ETL workloads into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming).<|im_end|>"""

BENCHMARK_SUITE = [
    {
        "id": "PATTERN_1",
        "name": "Flink: Tumbling Window (Table TVF)",
        "prompt": f"""{SYSTEM_PROMPT}
<|im_start|>user
Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 10 MINUTE and handle late arrivals with a 1 MINUTE watermark.

Batch SQL:
SELECT merchant_id, COUNT(*) AS tx_cnt, SUM(amount) AS total_val
FROM transactions_raw
WHERE tx_time >= CURRENT_DATE - 1
GROUP BY merchant_id;<|im_end|>
<|im_start|>assistant
""",
        "required_keywords": ["WATERMARK FOR", "TABLE(", "TUMBLE(", "DESCRIPTOR(", "window_start", "window_end"]
    },
    {
        "id": "PATTERN_2",
        "name": "Flink: Hopping / Sliding Window",
        "prompt": f"""{SYSTEM_PROMPT}
<|im_start|>user
Requirement: Convert this batch aggregation into an Apache Flink sliding (hopping) window of 1 HOUR sliding every 5 MINUTE with a watermark delay of 2 MINUTE.

Batch SQL:
SELECT device_id, AVG(temperature) AS avg_temp, MAX(temperature) AS max_temp
FROM iot_telemetry
WHERE recorded_at >= CURRENT_DATE - 1
GROUP BY device_id;<|im_end|>
<|im_start|>assistant
""",
        "required_keywords": ["WATERMARK FOR", "TABLE(", "HOP(", "DESCRIPTOR(", "window_start", "window_end"]
    },
    {
        "id": "PATTERN_3",
        "name": "Flink: Event-Time Deduplication (Top-1)",
        "prompt": f"""{SYSTEM_PROMPT}
<|im_start|>user
Requirement: Convert this batch deduplication logic to Apache Flink SQL to retain the latest record per user_id.

Batch SQL:
SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_time DESC) AS rk
    FROM clickstream
) WHERE rk = 1;<|im_end|>
<|im_start|>assistant
""",
        "required_keywords": ["ROW_NUMBER()", "PARTITION BY", "ORDER BY", "DESC", "= 1"]
    },
    {
        "id": "PATTERN_4",
        "name": "Flink: Temporal Table Enrichment Join",
        "prompt": f"""{SYSTEM_PROMPT}
<|im_start|>user
Requirement: Convert this batch enrichment query into an Apache Flink Temporal Table Join.

Batch SQL:
SELECT s.order_id, s.order_total, d.tier, d.country
FROM orders s
JOIN dim_users d ON s.customer_id = d.user_id;<|im_end|>
<|im_start|>assistant
""",
        "required_keywords": ["WATERMARK FOR", "FOR SYSTEM_TIME AS OF"]
    },
    {
        "id": "PATTERN_5",
        "name": "PySpark: Streaming Window Aggregation",
        "prompt": f"""{SYSTEM_PROMPT}
<|im_start|>user
Requirement: Convert this batch aggregation into PySpark Structured Streaming with a 15 minute tumbling window and 2 minute watermark.

Batch SQL:
SELECT account_id, COUNT(*) AS total_count, AVG(duration_sec) AS avg_val
FROM user_activity
WHERE created_at >= CURRENT_DATE - 1
GROUP BY account_id;<|im_end|>
<|im_start|>assistant
""",
        "required_keywords": ["readStream", "withWatermark", "groupBy", "window(", "writeStream", "checkpointLocation"]
    },
    {
        "id": "PATTERN_6",
        "name": "PySpark: Stream-to-Stream Join (Dual Watermark)",
        "prompt": f"""{SYSTEM_PROMPT}
<|im_start|>user
Requirement: Convert this batch inner join into a PySpark Stream-to-Stream join with 1 minute watermark constraints.

Batch SQL:
SELECT a.account_id, a.amount, b.status
FROM transactions a
JOIN stream_status_events b ON a.account_id = b.account_id;<|im_end|>
<|im_start|>assistant
""",
        "required_keywords": ["withWatermark", "join(", "expr(", "interval", "inner"]
    }
]

def save_markdown_report(model_id, adapter_path, results, report_path="benchmark_report.md"):
    total_tests = len(results)
    passed_tests = sum(1 for r in results if r["status"] == "PASSED")
    pass_rate = (passed_tests / total_tests) * 100
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    md = []
    md.append("# Batch-to-Streaming Model Benchmark Report\n")
    md.append(f"- **Timestamp:** `{timestamp}`")
    md.append(f"- **Base Model:** `{model_id}`")
    md.append(f"- **LoRA Adapter:** `{adapter_path}`")
    md.append(f"- **Overall Score:** **{passed_tests}/{total_tests} ({pass_rate:.1f}%)**\n")
    
    # 1. Summary Table
    md.append("## Summary\n")
    md.append("| ID | Pattern Name | Status | Elapsed | Missing Keywords |")
    md.append("|---|---|---|---|---|")
    for r in results:
        status_badge = "✅ PASS" if r["status"] == "PASSED" else "❌ FAIL"
        missing_str = ", ".join(f"`{k}`" for k in r["missing"]) if r["missing"] else "-"
        md.append(f"| {r['id']} | {r['name']} | {status_badge} | {r['elapsed']} | {missing_str} |")
    md.append("\n---\n")

    # 2. Detailed Test Case Sections
    md.append("## Detailed Results\n")
    for r in results:
        status_badge = "✅ PASSED" if r["status"] == "PASSED" else "❌ FAILED"
        md.append(f"### {r['id']}: {r['name']} ({status_badge})\n")
        md.append(f"- **Execution Time:** {r['elapsed']}")
        md.append(f"- **Required Keywords:** {', '.join(f'`{k}`' for k in r['required_keywords'])}")
        if r["missing"]:
            md.append(f"- **Missing:** {', '.join(f'`{k}`' for k in r['missing'])}")
        md.append("\n**Generated Output:**\n")
        md.append(r["output"].strip())
        md.append("\n---\n")

    with open(report_path, "w", encoding="utf-8") as f:
        f.write("\n".join(md))
    
    print(f"\n[INFO] Benchmark report successfully saved to: {report_path}")

def run_benchmark():
    model_id = "mlx-community/Qwen2.5-Coder-7B-Instruct-4bit"
    adapter_path = "./adapters_7b_v2"
    
    print("=" * 80)
    print(f"BENCHMARK RUNNER: {model_id} + {adapter_path}")
    print("=" * 80)
    
    results = []
    
    for idx, test in enumerate(BENCHMARK_SUITE, start=1):
        print(f"\n[{idx}/6] Testing: {test['name']} ({test['id']})")
        print("-" * 60)
        
        cmd = [
            "mlx_lm.generate",
            "--model", model_id,
            "--adapter-path", adapter_path,
            "--max-tokens", "512",
            "--temp", "0.2",
            "--ignore-chat-template",
            "--prompt", test["prompt"]
        ]
        
        start_time = time.time()
        res = subprocess.run(cmd, capture_output=True, text=True)
        elapsed = time.time() - start_time
        
        output = res.stdout
        print(output.strip())
        
        # ตรวจสอบ Keyword ทางไวยากรณ์
        missing = [kw for kw in test["required_keywords"] if kw.lower() not in output.lower()]
        status = "PASSED" if not missing else "FAILED"
        
        results.append({
            "id": test["id"],
            "name": test["name"],
            "required_keywords": test["required_keywords"],
            "missing": missing,
            "status": status,
            "elapsed": f"{elapsed:.2f}s",
            "output": output
        })
        
        print(f"\n--> Result Check: {status} " + (f"(Missing: {missing})" if missing else ""))
        print("=" * 60)

    # พิมพ์สรุปทาง Terminal
    print("\n" + "#" * 80)
    print("FINAL BENCHMARK SUMMARY REPORT")
    print("#" * 80)
    for r in results:
        print(f"[{r['status'][:4]}] {r['id']:<10} | {r['name']:<42} | Time: {r['elapsed']}")
    print("#" * 80)

    # บันทึกไฟล์ Markdown
    save_markdown_report(model_id, adapter_path, results)

if __name__ == "__main__":
    run_benchmark()

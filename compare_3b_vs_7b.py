import subprocess
import time

# ชุดทดสอบ 2 สถานการณ์:
# Case 1: โจทย์ Flink แบบ Prompt สั้น (ที่ 3B เคยหลุดไปตอบไวยากรณ์ Spark) เพื่อดู Generalization ของ 7B
# Case 2: โจทย์ PySpark Stream-to-Stream Join พร้อม Watermark constraint
TEST_CASES = [
    {
        "title": "Test Case 1: Flink SQL (Short/Loose Prompt Test)",
        "prompt": """<|im_start|>system
You are a Senior Data Engineer specializing in converting batch ETL workloads into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming).<|im_end|>
<|im_start|>user
Convert to Apache Flink SQL with 5-minute tumbling window:
SELECT user_id, count(*) as event_count FROM clickstream WHERE event_time >= CURRENT_DATE - 1 GROUP BY user_id;<|im_end|>
<|im_start|>assistant
"""
    },
    {
        "title": "Test Case 2: PySpark Stream-Stream Join with Watermarks",
        "prompt": """<|im_start|>system
You are a Senior Data Engineer specializing in converting batch ETL workloads into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming).<|im_end|>
<|im_start|>user
Requirement: Convert this batch inner join between batch_payments and metadata table into a PySpark Stream-to-Stream inner join with 2-minute watermark constraints.

Batch SQL:
SELECT o.account_id, o.amount, s.status
FROM batch_payments o
JOIN stream_status_events s ON o.account_id = s.account_id;<|im_end|>
<|im_start|>assistant
"""
    }
]

MODELS = [
    {
        "label": "Model 3B (fp16 Base + adapters_3b)",
        "model_id": "Qwen/Qwen2.5-Coder-3B-Instruct",
        "adapter_path": "./adapters_3b"
    },
    {
        "label": "Model 7B (4-bit Base + adapters_7b)",
        "model_id": "mlx-community/Qwen2.5-Coder-7B-Instruct-4bit",
        "adapter_path": "./adapters_7b"
    }
]

def run_inference(model_id, adapter_path, prompt):
    cmd = [
        "mlx_lm.generate",
        "--model", model_id,
        "--adapter-path", adapter_path,
        "--max-tokens", "512",
        "--temp", "0.2",
        "--ignore-chat-template",
        "--prompt", prompt
    ]
    start = time.time()
    res = subprocess.run(cmd, capture_output=True, text=True)
    elapsed = time.time() - start
    return res.stdout, elapsed

for idx, tc in enumerate(TEST_CASES, start=1):
    print("\n" + "#" * 70)
    print(f"## {tc['title']}")
    print("#" * 70)
    
    for m in MODELS:
        print(f"\n>>> Running: {m['label']} ...")
        output, duration = run_inference(m["model_id"], m["adapter_path"], tc["prompt"])
        
        print("-" * 50)
        print(f"Result from {m['label']} (Elapsed: {duration:.2f}s):")
        print("-" * 50)
        print(output.strip())
        print("=" * 50)

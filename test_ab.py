import subprocess

PROMPT = """<|im_start|>system
You are a Senior Data Engineer specializing in converting batch ETL workloads into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming).<|im_end|>
<|im_start|>user
Requirement: Convert this batch SQL to Apache Flink SQL using a tumbling window of 15 MINUTE and handle out-of-order data with a watermark of 2 MINUTE.

Batch SQL:
SELECT device_id, COUNT(*) AS event_count, AVG(temperature) AS avg_temp
FROM sensor_raw_data
WHERE recorded_at >= CURRENT_DATE - 1
GROUP BY device_id;<|im_end|>
<|im_start|>assistant
"""

def run_generate(use_adapter=False):
    cmd = [
        "mlx_lm.generate",
        "--model", "Qwen/Qwen2.5-Coder-3B-Instruct",
        "--max-tokens", "512",
        "--temp", "0.2",
        "--ignore-chat-template",
        "--prompt", PROMPT
    ]
    if use_adapter:
        cmd.extend(["--adapter-path", "./adapters_3b"])
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    return result.stdout

print("=" * 30 + " [A] BASE MODEL " + "=" * 30)
print(run_generate(use_adapter=False))

print("\n" + "=" * 26 + " [B] FINE-TUNED MODEL " + "=" * 26)
print(run_generate(use_adapter=True))

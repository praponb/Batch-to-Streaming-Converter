import subprocess

PROMPT = """<|im_start|>system
You are a Senior Data Engineer specializing in converting batch ETL workloads into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming).<|im_end|>
<|im_start|>user
Requirement: Convert this batch inner join between batch_payments and metadata table into a PySpark Stream-to-Stream inner join with watermark constraints.

Batch SQL:
SELECT o.account_id, o.amount, s.status
FROM batch_payments o
JOIN stream_status_events s ON o.account_id = s.account_id;<|im_end|>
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

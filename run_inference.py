from mlx_lm import load, generate
from mlx_lm.sample_utils import make_sampler

# 1. โหลดโมเดลที่ Fuse เรียบร้อยแล้ว
model_path = "./batch2streaming-3b-fused"
model, tokenizer = load(model_path)

# 2. จัดรูปแบบ Prompt ด้วย ChatML Template
# หมายเหตุ: ระบุคอลัมน์เวลา (txn_time) ชัดเจนใน Batch SQL เพื่อให้ Flink นำไปทำ Event-time Watermark
messages = [
    {
        "role": "system",
        "content": "You are a Senior Data Engineer specializing in converting batch ETL workloads into real-time streaming architectures (Apache Flink SQL and PySpark Structured Streaming)."
    },
    {
        "role": "user",
        "content": """Requirement: Convert this batch SQL to Apache Flink SQL with a 10-minute tumbling window and 1-minute watermark.

Batch SQL:
SELECT merchant_id, COUNT(*) AS tx_count, SUM(amount) AS total_volume
FROM transactions_raw
WHERE txn_time >= CURRENT_DATE - 1
GROUP BY merchant_id;"""
    }
]

prompt = tokenizer.apply_chat_template(
    messages, 
    tokenize=False, 
    add_generation_prompt=True
)

# 3. กำหนด Sampler (Temperature 0.2 เพื่อความแม่นยำของไวยากรณ์โค้ด)
sampler = make_sampler(temp=0.2)

# 4. สั่ง Generate คำตอบ
response = generate(
    model, 
    tokenizer, 
    prompt=prompt, 
    max_tokens=512, 
    sampler=sampler,
    verbose=False
)

print(response)

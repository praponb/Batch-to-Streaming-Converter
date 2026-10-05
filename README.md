# Batch-to-Streaming Converter (MLX)

![Platform](https://img.shields.io/badge/platform-Apple%20Silicon-black?logo=apple)
![Framework](https://img.shields.io/badge/framework-MLX-blue)
![Python](https://img.shields.io/badge/python-3.11%2B-3776AB?logo=python&logoColor=white)
![License](https://img.shields.io/badge/license-Apache%202.0-green)

A specialized LLM fine-tuning and inference pipeline optimized for Apple Silicon (MLX). This project trains lightweight, high-performance code models to automatically convert legacy batch SQL / batch ETL queries into production-grade real-time streaming pipelines targeting **Apache Flink SQL** and **PySpark Structured Streaming**.

## Table of Contents

- [Overview](#overview)
- [Supported Streaming Patterns](#supported-streaming-patterns)
- [Project Structure](#project-structure)
- [Setup & Installation](#setup--installation)
- [Training (QLoRA via MLX)](#training-qlora-via-mlx)
- [Evaluation & Benchmarking](#evaluation--benchmarking)
- [Deployment & Serving](#deployment--serving)
- [Web App (batch2stream.praponb.com)](#web-app-batch2streampraponbcom)
- [Hardware Benchmarks](#hardware-benchmarks)
- [License](#license)

## Overview

General-purpose foundation models frequently produce invalid streaming code—hallucinating watermark definitions, mixing Spark and Flink window constructs, or generating stream joins that cause infinite state retention.

This repository fine-tunes **Qwen 2.5 Coder** (3B / 7B 4-bit) using QLoRA on Apple MLX to enforce strict streaming semantics:

- **Event-Time Watermarks** — `WATERMARK FOR` declared in `CREATE TABLE` DDL (the only place Flink accepts it), with a sensible default when the prompt doesn't specify a delay.
- **Modern Flink TVFs** — Standard Table-Valued Functions (`TABLE(TUMBLE(...))`, `TABLE(HOP(...))`) with system-generated window attributes.
- **State Management** — Time-bounded interval constraints on PySpark stream-to-stream joins to prevent memory exhaustion.
- **Runnable Output** — Every generated pattern is checked by running it through real Apache Flink and Apache Spark planners (`validate_streaming.py`).

## Supported Streaming Patterns

| Framework | Pattern | Architectural Key Elements |
|---|---|---|
| Apache Flink SQL | Tumbling Window | Kafka `CREATE TABLE` with `WATERMARK FOR ...`, `TABLE(TUMBLE(...))`, `DESCRIPTOR(...)`, `window_start`, `window_end` |
| Apache Flink SQL | Hopping (Sliding) Window | `TABLE(HOP(...))`, slide and window size interval definitions |
| Apache Flink SQL | Deduplication / Top-1 | `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ... DESC)` filtered by `row_num = 1` |
| Apache Flink SQL | Temporal Table Join | Versioned `upsert-kafka` dimension (`PRIMARY KEY` + watermark), `FOR SYSTEM_TIME AS OF` enrichment |
| PySpark Streaming | Window Aggregations | Kafka `readStream` + `from_json`, `withWatermark`, `groupBy(window(...))`, `checkpointLocation` |
| PySpark Streaming | Stream-to-Stream Join | Dual `withWatermark`, aliased streams, bounded `expr("... interval ...")` join conditions |
| PySpark Streaming | Stream-to-Static Join | `spark.read.table(...)` lookups, join type preserved from the batch query (`inner` / `left_outer`) |

## Project Structure

```text
batch2streaming-mlx/
├── data/                         # Initial prototype dataset (train.jsonl, valid.jsonl)
├── data_2k_curated/              # v2 dataset (first 2k rows of data_10k); has the Flink/PySpark bugs fixed in v3
├── data_10k/                     # v2 full synthetic dataset (same bugs)
├── data_v3/                      # v3 dataset: 9,000 train / 500 valid / 500 test, validated syntax
├── data_v4/                      # v4 dataset: v3 + prompts without time columns, dimension-like stream names
├── data_v5/                      # v5 dataset: v4 + varied/unusual column names, more joins without time columns
├── data_v6/                      # v6 dataset: v5 + many more prompt phrasings and layouts
├── adapters_3b/                  # LoRA adapters for Qwen2.5-Coder-3B
├── adapters_7b/                  # LoRA adapters for Qwen2.5-Coder-7B-Instruct-4bit (trained on data/)
├── adapters_7b_v2/               # LoRA adapters for Qwen2.5-Coder-7B-Instruct-4bit (trained on data_2k_curated/)
├── adapters_7b_v3/               # LoRA adapters for Qwen2.5-Coder-7B-Instruct-4bit (trained on data_v3/)
├── adapters_7b_v4/               # Experimental: v3 continued on data_v4 (fixes HO7, but regresses on some column names)
├── adapters_7b_v5/               # LoRA adapters trained from scratch on data_v5/
├── adapters_7b_v6/               # LoRA adapters trained from scratch on data_v6/ — served by the web app (as GGUF Q8_0 on Ubuntu)
├── batch2streaming-3b-fused/     # Merged Hugging Face format model directory
├── batch2streaming-3b.gguf       # GGUF (q8_0) export of the fused 3B model for Ollama
├── llama.cpp/                    # llama.cpp checkout used for GGUF conversion (also copied to the Ubuntu server for llama-quantize)
├── prepare_dataset.py            # Initial prototype dataset generator (creates data/; legacy, has the v2 bugs)
├── generate_dataset_10k.py       # Multi-pattern synthetic data generator (creates data_v6/)
├── lora_config_7b_v3.yaml        # Training config for adapters_7b_v3
├── lora_config_7b_v4.yaml        # Training config for adapters_7b_v4 (resumes from v3)
├── lora_config_7b_v5.yaml        # Training config for adapters_7b_v5
├── lora_config_7b_v6.yaml        # Training config for adapters_7b_v6
├── validate_streaming.py         # Runs generated code through real Flink 1.20 / Spark planners (.venv-validate)
├── benchmark.py                  # Validated benchmark: in-distribution + held-out prompts
├── test_ab.py                    # Base vs fine-tuned 3B comparison (Flink tumbling window)
├── test_ab_pyspark.py            # Base vs fine-tuned 3B comparison (PySpark stream-stream join)
├── compare_3b_vs_7b.py           # A/B evaluation between 3B and 7B models
├── benchmark_7b_v2.py            # Legacy keyword-only test suite
├── run_inference.py              # Standalone Python inference script using mlx-lm
├── Modelfile                     # Ollama model definition file
├── benchmark_report.md           # Legacy keyword-only report for v2 (6/6, but none of the code runs)
├── benchmark_report_v3.md        # Validated benchmark report for v3 (15/18)
├── benchmark_report_v4.md        # Validated benchmark report for v4 (15/18)
├── benchmark_report_v5.md        # Validated benchmark report for v5 (17/20)
├── benchmark_report_v6.md        # Validated benchmark report for v6 (19/20)
├── benchmark_report_v6_ubuntu_q8.md  # v6 as GGUF Q8_0 on Ollama (Ubuntu CPU), the served build (19/20)
├── benchmark_report_v6_ubuntu_q4.md  # v6 as GGUF Q4_K_M (18/20: HO6 regression, not deployed)
├── benchmark_report_v2_validated.md  # Same validated benchmark for v2 (0/15)
├── webapp/                       # Web UI + API for batch2stream.praponb.com
│   └── ubuntu/                   # Ubuntu deployment (Ollama Modelfile, systemd units, install/cutover scripts)
├── CLAUDE.md                     # Operating guide: environments, retraining workflow, deployment, gotchas
├── WORKLOG.md                    # History of changes, results per model version, open items
└── README.md
```

Model weights are not stored in git (see `.gitignore`): the adapter folders only contain their `adapter_config.json`, and `batch2streaming-3b-fused/`, `batch2streaming-3b.gguf`, `ckpt_eval/` and `llama.cpp/` are local-only. The live **v6 adapter** is attached to the [`v6` GitHub Release](../../releases/tag/v6).

## Setup & Installation

### 1. Environment Preparation

Use Python 3.11+ inside an isolated virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install mlx-lm transformers huggingface-hub
```

### 2. Download the Trained Adapter (optional)

To use the trained v6 model without retraining, download it from the GitHub Release:

```bash
gh release download v6 --pattern 'adapters_7b_v6.zip'
unzip -o adapters_7b_v6.zip
```

### 3. Generate Training Datasets

Generate the multi-pattern dataset (creates `./data_v6` with `train.jsonl`, `valid.jsonl` and `test.jsonl`; seeded, so it is reproducible). `data_v3`–`data_v5` were produced by earlier versions of this script:

```bash
python3 generate_dataset_10k.py
```

### 4. Validation Environment (optional)

`validate_streaming.py` needs Java 17 and a separate Python 3.11 environment with PyFlink and PySpark. Apache Beam (a PyFlink dependency) has no arm64 wheel for this version, so it is built from source:

```bash
brew install openjdk@17
uv venv .venv-validate --python 3.11
VIRTUAL_ENV=.venv-validate uv pip install 'setuptools<81' wheel 'cython<3' 'numpy<1.25' 'grpcio-tools<1.55'
VIRTUAL_ENV=.venv-validate uv pip install --no-build-isolation-package apache-beam 'apache-flink==1.20.*' pyspark
```

## Training (QLoRA via MLX)

### 7B Model v6 (Recommended for 16GB RAM)

Train `Qwen2.5-Coder-7B-Instruct-4bit` from scratch on `data_v6` (LoRA rank 16 on 16 layers, prompt masking, cosine LR schedule, gradient checkpointing, 800 iterations):

```bash
mlx_lm.lora --config lora_config_7b_v6.yaml
```

On a MacBook Air M2 (16GB) this runs at about 55 tok/s, roughly 6.5 s per iteration (about 1 hour 25 minutes). Stop the web app's model server first, since both won't fit in memory.

### 7B Model v3 / v4 / v5 (Previous)

- `lora_config_7b_v3.yaml` trains on `data_v3` (the published `adapters_7b_v3` is the iteration 800 checkpoint of a 1,000-iteration run that was stopped at iteration 980).
- `lora_config_7b_v4.yaml` continues v3 for 400 iterations on `data_v4`. It fixed the stream-join failures but started writing `kafka` in place of unfamiliar column names, which is why v5 adds varied column names and retrains from scratch.
- `lora_config_7b_v5.yaml` trains from scratch on `data_v5`. v6 uses the same settings on `data_v6`, which adds many more prompt phrasings and layouts.

### 7B Model v2 (Previous)

```bash
mlx_lm.lora \
  --model mlx-community/Qwen2.5-Coder-7B-Instruct-4bit \
  --train \
  --data ./data_2k_curated \
  --batch-size 1 \
  --num-layers 8 \
  --max-seq-length 1024 \
  --grad-checkpoint \
  --iters 600 \
  --learning-rate 1e-4 \
  --steps-per-eval 50 \
  --save-every 100 \
  --adapter-path ./adapters_7b_v2
```

### 3B Model (Baseline)

```bash
mlx_lm.lora \
  --model Qwen/Qwen2.5-Coder-3B-Instruct \
  --train \
  --data ./data \
  --batch-size 2 \
  --num-layers 8 \
  --max-seq-length 1536 \
  --iters 300 \
  --learning-rate 1e-4 \
  --adapter-path ./adapters_3b
```

## Evaluation & Benchmarking

### 1. A/B Model Comparison

Run comparative generation between 3B and 7B adapters:

```bash
python3 compare_3b_vs_7b.py
```

### 2. Validated Benchmark

Generate code for 20 prompts (7 in-distribution, 13 held-out with unseen tables, intervals and phrasing), run each answer through real Flink / Spark planners, and apply per-case semantic checks (required and forbidden patterns):

```bash
python3 benchmark.py --adapter ./adapters_7b_v3 --report benchmark_report_v3.md
```

| Adapter | In-distribution | Held-out | Total | Failures |
|---|---|---|---|---|
| `adapters_7b_v2` | 0/7 | 0/8 | **0/15** (first 15 cases) | everything |
| `adapters_7b_v3` | 7/7 | 8/11 | **15/18** (first 18 cases) | HO7, HO9, HO10: stream-to-stream joins without time columns |
| `adapters_7b_v4` | 7/7 | 8/11 | **15/18** (first 18 cases) | HO2, HO5: writes `kafka` instead of column `kwh`; HO9 |
| `adapters_7b_v5` | 7/7 | 10/13 | **17/20** | HO9; HO12, HO13: ignores watermarks stated in informal wording |
| `adapters_7b_v6` | 7/7 | 12/13 | **19/20** | HO9: declares `event_time` in only one of the two schemas |

v2's Flink answers fail to parse (`WATERMARK` inside `CREATE VIEW`), and its PySpark answers reference columns that Kafka never provides. v3 turns stream-to-stream prompts without time columns into stream-to-static joins or invents time columns. v4 fixes most of those but corrupts an unfamiliar column name. v5 fixes both, and v6 (served by the web app) also follows requirements written in informal wording. Held-out names and phrases (such as `kwh`, `meter_id`, `customer_profiles`, "consumed from Kafka") are kept out of the training data so these cases stay unseen.

### 3. Legacy Keyword Benchmark

`benchmark_7b_v2.py` only checks that keywords appear in the output, so it reports 6/6 for v2 even though none of that code runs:

```bash
python3 benchmark_7b_v2.py
```

## Deployment & Serving

### 1. Fuse LoRA Weights

Merge adapter weights into the base architecture for standalone execution:

```bash
mlx_lm.fuse \
  --model Qwen/Qwen2.5-Coder-3B-Instruct \
  --adapter-path ./adapters_3b \
  --save-path ./batch2streaming-3b-fused
```

### 2. Standalone Python Inference

Execute predictions directly using Apple Silicon GPU acceleration:

```bash
python3 run_inference.py
```

### 3. Export to Ollama (GGUF)

Convert the merged weights to GGUF format using an isolated conversion environment:

```bash
# Setup dedicated conversion environment
python3 -m venv .venv-gguf
source .venv-gguf/bin/activate
pip install torch gguf sentencepiece transformers numpy

# Clone llama.cpp and convert
git clone https://github.com/ggerganov/llama.cpp.git
python3 llama.cpp/convert_hf_to_gguf.py ./batch2streaming-3b-fused \
  --outfile ./batch2streaming-3b.gguf \
  --outtype q8_0

deactivate
source .venv/bin/activate
```

Create and run the model in Ollama:

```bash
ollama create batch2streaming -f Modelfile
ollama run batch2streaming
```

Query the local HTTP API:

```bash
curl http://localhost:11434/api/generate -d '{
  "model": "batch2streaming",
  "prompt": "Convert to Apache Flink SQL with 5-minute tumbling window: SELECT user_id, count(*) as event_count FROM clickstream WHERE event_time >= CURRENT_DATE - 1 GROUP BY user_id;",
  "stream": false
}'
```

## Web App (batch2stream.praponb.com)

A private web UI for the 7B v6 model. It runs on an Ubuntu server (CPU only) behind a Cloudflare Tunnel and is protected by Cloudflare Access. For serving, `adapters_7b_v6` is merged into the base model and converted to a GGUF Q8_0 file for Ollama. That build scores the same 19/20 on `benchmark.py` as the MLX adapter.

```text
Browser ──> Cloudflare Access (email OTP) ──> Tunnel batch2stream ──> Ubuntu 127.0.0.1:8100  FastAPI (UI + /api)
                                                                              │
                                                                              └──> 127.0.0.1:11434  Ollama  batch2stream:v6-q8 (GGUF Q8_0)
```

| File | Purpose |
|---|---|
| `webapp/app.py` | FastAPI app: serves the UI, `GET /api/patterns`, `GET /api/health`, and `POST /api/convert` (streams SSE; one generation at a time) |
| `webapp/prompts.py` | System prompt and per-pattern requirement templates matching `generate_dataset_10k.py` |
| `webapp/static/index.html` | Single-page UI (target, pattern, window/watermark options, streaming highlighted output) |
| `webapp/run_model.sh` / `webapp/run_web.sh` | Start the model server (port 8080) and web app (port 8100), localhost only |
| `webapp/launchd/*.plist` | LaunchAgents that keep both services running on a Mac (local / rollback) |
| `webapp/ubuntu/` | Ubuntu deployment: Ollama `Modelfile`, systemd units for the web app and tunnel connector, `install.sh` (run with sudo on the server), `cutover_mac.sh` |

### Run locally

```bash
pip install -r webapp/requirements.txt
./webapp/run_model.sh                                    # terminal 1
B2S_REQUIRE_ACCESS=0 ./webapp/run_web.sh                 # terminal 2, then open http://127.0.0.1:8100
```

`/api/*` and `/` return `403` unless the `Cf-Access-Authenticated-User-Email` header (added by Cloudflare Access) is present. Set `B2S_REQUIRE_ACCESS=0` to skip this check for local testing.

### Run as services (Ubuntu)

```bash
# 1. on the Mac: fuse + convert (see CLAUDE.md "Deploying a new adapter to Ubuntu"), copy webapp/ and the GGUF to ~/batch2stream
# 2. on the server
cd ~/batch2stream/model && ollama create batch2stream:v6-q8 -f Modelfile
sudo ~/batch2stream/webapp/ubuntu/install.sh      # batch2stream-web + cloudflared-batch2stream systemd units
journalctl -u batch2stream-web -f
```

The `batch2stream` tunnel runs as its own `cloudflared-batch2stream` service. It is separate from any other tunnel on the server. Run only one connector for it at a time.

### Run as services (Mac, MLX)

```bash
cp webapp/launchd/com.praponb.batch2stream-*.plist ~/Library/LaunchAgents/
launchctl load ~/Library/LaunchAgents/com.praponb.batch2stream-model.plist
launchctl load ~/Library/LaunchAgents/com.praponb.batch2stream-web.plist
tail -f ~/Library/Logs/batch2stream-*.log
```

## Hardware Benchmarks

| Model Profile | Quantization | Task | Peak Memory | Generation Speed | Platform |
|---|---|---|---|---|---|
| Qwen 2.5 Coder 3B | FP16 | LoRA Training (BS=2) | ~6.5 GB | ~13.6 tok/s | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B | 4-bit | QLoRA Training (BS=1) | ~10.2 GB | ~19.8 tok/s | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B | 4-bit | Inference (Batch=1) | ~4.8 GB | ~20.2 tok/s | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B (v3) | 4-bit | QLoRA Training (BS=1, 16 layers, rank 16) | — | ~45–55 tok/s (training) | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B (v6) | 4-bit | Inference via web app | — | ~15 tok/s | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B (v6) | GGUF Q8_0 (Ollama) | Inference via web app | ~8.5 GB | ~2.4 tok/s | Ryzen 5 PRO 3400G, CPU only (Ubuntu) |

## License

This project is licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).

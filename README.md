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
├── data_v8/                      # Current dataset (v8): data_v7 + session windows, window Top-N, interval joins, non-windowed aggregation,
│                                 #   PySpark session/sliding windows and dedup, LEFT/multi-dimension joins, filters/HAVING/CASE WHEN/COUNT(DISTINCT)
├── data_v7/                      # Previous dataset (v7, used by r3 and v7); data_v3–data_v6 are in git history
├── adapters_7b_v7/               # LoRA adapters trained from scratch on data_v7/ — live 2026-11-30 16:09–22:31 (oMLX alias b2s-v7, unpinned)
├── adapters_q38_9b_r3/           # Qwen3.8-9B distill LoRA on data_v7, tuning round 3 — live 2026-11-30 22:31 to 2026-12-01 10:24 (b2s-q38-r3, rollback)
├── adapters_q38_9b_v8/           # Qwen3.8-9B distill LoRA on data_v8 — live since 2026-12-01 10:24 (oMLX alias b2s-q38-v8)
├── generate_dataset_10k.py       # Multi-pattern synthetic data generator (creates data_v8/)
├── lora_config_7b_v7.yaml        # Training config for adapters_7b_v7 (Qwen2.5-Coder-7B on data_v7)
├── lora_config_q38_9b_r3.yaml    # Training config for r3 (Qwen3.8-9B distill, round 3: lr 5e-5 + dropout 0.05); the retired 9B configs are in git history
├── lora_config_q38_9b_v8.yaml    # Training config for the live adapter (r3 settings on data_v8, 1000 iterations)
├── validate_streaming.py         # Runs generated code through real Flink 1.20 / Spark planners (.venv-validate)
├── benchmark.py                  # Validated benchmark: --suite core (in-distribution + held-out, the deploy gate) or --suite np
├── benchmark_np.py               # New-pattern suite (20 cases); benchmark_np_reference.py holds hand-written answers (20/20)
├── benchmark_report_q38_9b_v8.md       # Live model (Qwen3.8-9B v8), in-process: core 20/20
├── benchmark_report_q38_9b_v8_omlx.md  # Live model served by oMLX: core 20/20
├── benchmark_report_np_q38_9b_v8*.md   # Live model on the new-pattern suite: 17/20 in-process, 18/20 via oMLX
├── benchmark_report_np_q38_r3_omlx.md  # r3 on the new-pattern suite via oMLX: 3/20
├── benchmark_report_q38_9b_r3.md     # Rollback model (Qwen3.8-9B r3), in-process (20/20)
├── benchmark_report_q38_9b_r3_omlx.md  # Rollback model served by oMLX on the Mac mini (20/20)
├── benchmark_report_v7.md            # Rollback model (v7), in-process (20/20)
├── benchmark_report_b2s-v7_omlx.md    # Rollback model served by oMLX (20/20); older reports are in git history
├── webapp/                       # Web UI + API for batch2stream.praponb.com
│   ├── macmini/                  # Mac mini: setup, cutover, oMLX model registry, deploy and training scripts
│   ├── launchd/                  # LaunchAgents for oMLX (model) and the web app
│   └── ubuntu/                   # Only the shared tunnel config (the Ubuntu deployment was removed on 2026-12-01; it is in git history)
├── macmini-m6-migration.md       # Mac mini migration plan and results
├── PENDING.md                    # Checklist of open items
├── after-reboot.md               # Steps after the Mac mini reboots: FileVault and keychain unlock, health checks
├── model-comparison-and-pending.md  # Link to the model comparison doc + the open PENDING items
├── CLAUDE.md                     # Operating guide: environments, retraining workflow, deployment, gotchas
├── WORKLOG.md                    # History of changes, results per model version, open items
└── README.md
```

Only the live and rollback adapter folders are in the repo; the retired ones (v1–v6, `v6_m6` and the losing 9B candidates) were moved out on 2026-12-01 (their `adapter_config.json` files are in git history, and each `lora_config_*.yaml` keeps its settings). Model weights are not stored in git (see `.gitignore`): the adapter folders only contain their `adapter_config.json`, and `ckpt_eval/` and `models/` (oMLX symlinks) are local-only. The live **Qwen3.8-9B v8 adapter** is not published yet (its weights are only on the Mac mini). The rollback **r3 adapter** is attached to the [`q38-r3` GitHub Release](../../releases/tag/q38-r3), and the older v7 adapter is on the [`v7`](../../releases/tag/v7) release. Training checkpoints other than each folder's final `adapters.safetensors` were deleted on 2026-12-01.

The v1/v2 prototype files (the `data/`, `data_10k/` and `data_2k_curated/` datasets, `prepare_dataset.py`, the A/B and keyword test scripts, `run_inference.py`, the root `Modelfile` and the fused 3B / GGUF export) were removed on 2026-10-12 because they carried the bugs fixed in v3. They are still in git history (commit `f57d405`).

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

To use a trained model without retraining, download its adapter from a GitHub Release (the live v8 adapter is not published yet; `q38-r3` is the rollback). Its base is a local 4-bit conversion of the community `empero-ai/Qwen3.8-9B-Distill`:

```bash
gh release download q38-r3 --pattern 'adapters_q38_9b_r3.zip'
unzip -o adapters_q38_9b_r3.zip
mlx_lm.convert --hf-path empero-ai/Qwen3.8-9B-Distill --mlx-path ~/mlx-models/Qwen3.8-9B-Distill-MLX-4bit -q --q-bits 4 --q-group-size 64
```

The previous Qwen2.5-Coder-7B adapter (v7, 20/20) is on the `v7` release (`adapters_7b_v7.zip`).

### 3. Generate Training Datasets

Generate the multi-pattern dataset (creates `./data_v7` with `train.jsonl`, `valid.jsonl` and `test.jsonl`; seeded, so it is reproducible). `data_v3`–`data_v6` came from earlier versions of this script; they were removed from the working tree on 2026-12-01 and can be restored from git history, e.g. `git checkout 427ec1a -- data_v6`:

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

### 7B Model v7

Train `Qwen2.5-Coder-7B-Instruct-4bit` from scratch on `data_v7` (LoRA rank 16 on 16 layers, prompt masking, cosine LR schedule, gradient checkpointing, 800 iterations). The live Qwen3.8-9B model uses `lora_config_q38_9b_v8.yaml` (r3's settings on `data_v8`, 1000 iterations; see `CLAUDE.md` for its base model):

```bash
mlx_lm.lora --config lora_config_7b_v7.yaml
```

On a MacBook Air M2 (16GB) this runs at about 55 tok/s, roughly 6.5 s per iteration (about 1 hour 25 minutes). Stop the web app's model server first, since both won't fit in memory.

### 7B Model v3–v6 (Previous)

- v3 trained on `data_v3` (the published `adapters_7b_v3` was the iteration 800 checkpoint of a 1,000-iteration run stopped at iteration 980).
- v4 continued v3 for 400 iterations on `data_v4`. It fixed the stream-join failures but started writing `kafka` in place of unfamiliar column names, which is why v5 added varied column names and retrained from scratch.
- v5 trained from scratch on `data_v5`; v6 used the same settings on `data_v6`, which adds many more prompt phrasings and layouts.
- Their configs (`lora_config_7b_v3.yaml`–`lora_config_7b_v6.yaml`) and datasets were removed on 2026-12-01 and stay in git history: `git checkout 427ec1a -- lora_config_7b_v6.yaml data_v6`.

### 7B v2 and 3B (Prototypes)

`adapters_7b_v2` (8 layers, 600 iterations on `data_2k_curated`) and `adapters_3b` (`Qwen/Qwen2.5-Coder-3B-Instruct`, 300 iterations on the prototype `data/`) were early prototypes. Their datasets and adapter folders have since been removed; the adapters' `adapter_config.json` files are in git history.

## Evaluation & Benchmarking

### Validated Benchmark

Generate code for 20 prompts (7 in-distribution, 13 held-out with unseen tables, intervals and phrasing), run each answer through real Flink / Spark planners, and apply per-case semantic checks (required and forbidden patterns):

```bash
python3 benchmark.py --adapter ./adapters_7b_v7 --report benchmark_report_v7.md
```

| Adapter | In-distribution | Held-out | Total | Failures |
|---|---|---|---|---|
| `adapters_7b_v2` | 0/7 | 0/8 | **0/15** (first 15 cases) | everything |
| `adapters_7b_v3` | 7/7 | 8/11 | **15/18** (first 18 cases) | HO7, HO9, HO10: stream-to-stream joins without time columns |
| `adapters_7b_v4` | 7/7 | 8/11 | **15/18** (first 18 cases) | HO2, HO5: writes `kafka` instead of column `kwh`; HO9 |
| `adapters_7b_v5` | 7/7 | 10/13 | **17/20** | HO9; HO12, HO13: ignores watermarks stated in informal wording |
| `adapters_7b_v6` | 7/7 | 12/13 | **19/20** | HO9: declares `event_time` in only one of the two schemas |
| `adapters_7b_v7` | 7/7 | 13/13 | **20/20** | none (iteration-600 checkpoint also 20/20) |
| `adapters_q35_9b_v7` (Qwen3.5-9B) | 7/7 | 12/13 | **19/20** | HO9 |
| `adapters_q38_9b_v7` (community Qwen3.8-9B distill) | 7/7 | 11/13 | **18/20** | HO4: writes `rent_time` instead of column `rental_time`; HO9 |
| `adapters_q38_9b_r1` (Qwen3.8-9B, all 32 layers) | 7/7 | 8/13 | **15/20** | HO2, HO7, HO9, HO10, HO11 |
| `adapters_q38_9b_r2` (Qwen3.8-9B, learning rate 5e-5) | 7/7 | 12/13 | **19/20** | HO9 |
| `adapters_q38_9b_r3` (rollback; r2 + LoRA dropout 0.05) | 7/7 | 13/13 | **20/20** | none (iteration-600 checkpoint 19/20: HO9) |
| `adapters_q38_9b_v8` (live; r3 settings on data_v8, 1000 iterations) | 7/7 | 13/13 | **20/20** | none (iteration-800 checkpoint 19/20: HO12) |

New-pattern suite (`--suite np`, 11 Flink + 9 PySpark shapes that data_v7 never shows): r3 **3/20** through oMLX (drops HAVING/WHERE filters, forces session/sliding windows into tumbling ones); v8 **17/20** in-process and **18/20** through oMLX (fails NF6: an interval join written as a temporal join; NS5: `countDistinct` on a stream; in-process also NS4, a syntax slip).

v2's Flink answers fail to parse (`WATERMARK` inside `CREATE VIEW`), and its PySpark answers reference columns that Kafka never provides. v3 turns stream-to-stream prompts without time columns into stream-to-static joins or invents time columns. v4 fixes most of those but corrupts an unfamiliar column name. v5 fixes both, and v6 also follows requirements written in informal wording. v7 (served by the web app since 2026-11-30) is trained on `data_v7`, which varies the stream-join SELECT, and fixes HO9. On the same data, the larger Qwen3.5-9B and the community Qwen3.8-9B distill (`empero-ai/Qwen3.8-9B-Distill`) did not beat it with the 7B's settings. Three tuning rounds on the Qwen3.8-9B distill (one change each) reached 20/20 with a halved learning rate plus LoRA dropout 0.05; that model (r3) was served from 2026-11-30 22:31. A new-pattern suite then showed r3 dropping business logic outside its 7 trained patterns (3/20), so `data_v8` adds those patterns; v8 keeps 20/20 on the core suite, reaches 17–18/20 on the new one, and is served since 2026-12-01 10:24. Held-out names and phrases (such as `kwh`, `meter_id`, `customer_profiles`, "consumed from Kafka") are kept out of the training data so these cases stay unseen.

Only the reports for the live model and the rollback are kept in the repo. The others (v2–v6, the 9B candidates, rounds 1–2, the Ubuntu GGUF runs and the old keyword-only `benchmark_report.md`) were removed on 2026-12-01 and stay in git history: `git checkout 77ebf69 -- benchmark_report_v6.md`.

## Deployment & Serving

The model is served by **[oMLX](https://github.com/jundot/omlx)** on a Mac mini M6 (32 GB): the 4-bit base model with the LoRA adapter applied **unmerged**, the same math as `mlx_lm` training and benchmarking. No merge, GGUF or quantization step is needed. Each served model is an alias (`b2s-q38-v8`, live) registered with `webapp/macmini/omlx_settings.py`. A new adapter is deployed with `webapp/macmini/deploy_model.sh`, which registers it, benchmarks it through the oMLX API and then switches the web app. See "Serving" and "Retraining workflow" in `CLAUDE.md`.

From 2026-10-05 to 2026-11-30 the model was served as GGUF Q8_0 through Ollama on an Ubuntu CPU server (2.4 tok/s). That procedure is in git history.

## Web App (batch2stream.praponb.com)

A private web UI for the live model. It runs on the Mac mini behind a Cloudflare Tunnel and is protected by Cloudflare Access.

```text
Browser ──> Cloudflare Access (email OTP) ──> Tunnel batch2stream ──> Mac mini 127.0.0.1:8100  FastAPI (UI + /api)
                                                                                │
                                                                                └──> 127.0.0.1:8080  oMLX  b2s-q38-v8 (4-bit base + adapters_q38_9b_v8)
```

| File | Purpose |
|---|---|
| `webapp/app.py` | FastAPI app: serves the UI, `GET /api/patterns`, `GET /api/health`, and `POST /api/convert` (streams SSE; one generation at a time; strips `<think>` blocks; passes model errors to the page) |
| `webapp/prompts.py` | System prompt and per-pattern requirement templates matching `generate_dataset_10k.py` |
| `webapp/static/index.html` | Single-page UI (target, pattern, window/watermark options, streaming highlighted output) |
| `webapp/run_model.sh` / `webapp/run_web.sh` | Start oMLX (port 8080) and the web app (port 8100), localhost only |
| `webapp/serving.env` | Which oMLX alias the web app uses (`B2S_MODEL_NAME`), chat template options, timeout |
| `webapp/launchd/*.plist` | LaunchAgents that keep both services running |
| `webapp/macmini/` | Setup, cutover, `omlx_settings.py`, `deploy_model.sh`, training pipelines, tunnel LaunchDaemon (see its README) |

### Run locally

```bash
./webapp/run_model.sh                                    # terminal 1 (needs .venv-omlx; see webapp/macmini/setup.sh)
B2S_REQUIRE_ACCESS=0 ./webapp/run_web.sh                 # terminal 2, then open http://127.0.0.1:8100
```

`/api/*` and `/` return `403` unless the `Cf-Access-Authenticated-User-Email` header (added by Cloudflare Access) is present. Set `B2S_REQUIRE_ACCESS=0` to skip this check for local testing.

### Run as services (Mac mini)

`webapp/macmini/setup.sh` installs everything, and `webapp/macmini/cutover.sh` starts the services and the tunnel connector:

```bash
launchctl list | grep batch2stream                       # model (oMLX) + web
tail -f ~/Library/Logs/batch2stream-*.log
```

The `batch2stream` tunnel runs as its own LaunchDaemon (`com.praponb.cloudflared-batch2stream`) with the config in `webapp/ubuntu/cloudflared-batch2stream.yml`. Run only one connector for it at a time, or several with identical configs.

## Hardware Benchmarks

| Model Profile | Quantization | Task | Peak Memory | Generation Speed | Platform |
|---|---|---|---|---|---|
| Qwen 2.5 Coder 3B | FP16 | LoRA Training (BS=2) | ~6.5 GB | ~13.6 tok/s | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B | 4-bit | QLoRA Training (BS=1) | ~10.2 GB | ~19.8 tok/s | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B | 4-bit | Inference (Batch=1) | ~4.8 GB | ~20.2 tok/s | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B (v3) | 4-bit | QLoRA Training (BS=1, 16 layers, rank 16) | — | ~45–55 tok/s (training) | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B (v6) | 4-bit | Inference via web app | — | ~15 tok/s | MacBook Air M2 (16GB) |
| Qwen 2.5 Coder 7B (v6) | GGUF Q8_0 (Ollama) | Inference via web app | ~8.5 GB | ~2.4 tok/s | Ryzen 5 PRO 3400G, CPU only (Ubuntu) |
| Qwen 2.5 Coder 7B (v6) | 4-bit + unmerged LoRA (oMLX) | Inference via web app | — | ~35 tok/s | Mac mini M6 (32GB) |
| Qwen 2.5 Coder 7B (v7) | 4-bit + unmerged LoRA (oMLX) | Inference via web app | — | ~35 tok/s | Mac mini M6 (32GB) |
| Qwen 2.5 Coder 7B | 4-bit | QLoRA Training (BS=1, 16 layers, rank 16) | — | ~280 tok/s, ~1.1 s/iteration (800 in 15 min) | Mac mini M6 (32GB) |
| Qwen 3.5 9B / Qwen3.8-9B distill | 4-bit | QLoRA Training (BS=1, 16 layers, rank 16) | — | ~55 tok/s, ~6.3 s/iteration (800 in ~84 min) | Mac mini M6 (32GB) |
| Qwen 3.8 27B | 4-bit | Inference (Batch=1), base model | ~15.6 GB | ~9.7 tok/s | Mac mini M6 (32GB) |
| Qwen 3.8 27B | 4-bit | QLoRA Training (BS=1) | out of Metal memory, even with 8 layers | — | Mac mini M6 (32GB) |

## License

This project is licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).

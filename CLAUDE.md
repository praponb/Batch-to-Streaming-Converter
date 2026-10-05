# CLAUDE.md

Operating guide for this repo. History and results are in `WORKLOG.md`; user-facing docs are in `README.md`.

**What it is:** QLoRA fine-tuning of `mlx-community/Qwen2.5-Coder-7B-Instruct-4bit` on a MacBook Air M2 (16 GB) to convert batch SQL into Apache Flink SQL and PySpark Structured Streaming. The live model is served privately at https://batch2stream.praponb.com.

## Current state (2026-10-05)

- **Live adapter:** `adapters_7b_v6`, which scores 19/20 on `benchmark.py`. Its weights are not in git; they're on the GitHub Release `v6`.
- **Git:** remote `github.com/praponb/Batch-to-Streaming-Converter` (private). The working branch is `b_pbv_main`; `main` holds the initial commit.
- **Open items:** see "Open items" in `WORKLOG.md`.

## Environments

| Env | Python | Contents | Used for |
|---|---|---|---|
| `.venv` | 3.14 | mlx 0.32.3, mlx_lm 0.32.0, fastapi, uvicorn, httpx | generation, training, benchmark, web app |
| `.venv-validate` | 3.11 (uv) | apache-flink 1.20.5, pyspark 4.2, Java 17 at `/opt/homebrew/opt/openjdk@17` | `validate_streaming.py` only (build steps in README) |
| `.venv-gguf` | — | torch, gguf | llama.cpp GGUF conversion (3B / Ollama only) |

Run model commands with `HF_HUB_OFFLINE=1`; the base model is already in `~/.cache/huggingface`.

## Retraining workflow

1. **Data.** Edit `generate_dataset_10k.py`, bump `OUT_DIR` to `./data_vN`, and run `.venv/bin/python generate_dataset_10k.py`. The script is seeded, so output is deterministic.
2. **Validate a sample.** Build `[{"id","target":"flink"|"pyspark","output":<answer>,"tables":{dim: schema}}]` from the answers in `data_vN/train.jsonl`, then run `.venv-validate/bin/python validate_streaming.py cases.json out.json`. Every sampled answer must be valid. Stream-static cases need `tables` built from `DIM_TABLES`.
3. **Keep held-out cases unseen.** Names and phrases used by `benchmark.py`'s `HO*` cases must not appear in training data (e.g. `kwh`, `meter_id`, `energy_readings`, `customer_profiles`, `parcel_scans`, `app_sessions`, `pos_sales`, `sold_at`, "consumed from Kafka", "on each side"). Grep `data_vN` for them before training. If a fix needs a held-out case's style, add a *new* held-out case instead.
4. **Config.** Copy the previous `lora_config_7b_v*.yaml` to `lora_config_7b_vN.yaml` and change `data` and `adapter_path`. Train from scratch: resuming from an older adapter (v4) caused regressions.
5. **Stop the model server first.** 16 GB can't hold training and serving at once: `launchctl unload ~/Library/LaunchAgents/com.praponb.batch2stream-model.plist`.
6. **Run long jobs detached with `nohup`.** Claude Code background tasks are killed after 2 hours (that cut v3 off at iteration 980). Use a pipeline script like the one below and watch its log.
7. **Compare on the same suite.** If `benchmark.py` gained cases, re-run the live adapter too. Deploy only if the new adapter scores higher **and** has no regressions. Also benchmark the iteration-600 checkpoint as a stability check.
8. **Deploy.** Change the adapter name in `webapp/run_model.sh` and `webapp/static/index.html`, unload and reload the model LaunchAgent, then run all 7 web app examples through `/api/convert` and validate the outputs.

**Timings:** about 6.3–7 s per iteration (800 iterations ≈ 1 h 25 min), and about 8 min per 20-case benchmark run.

```zsh
#!/bin/zsh
# pipeline.sh: nohup ./pipeline.sh > vN_pipeline.log 2>&1 &
cd /Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx || exit 1
export HF_HUB_OFFLINE=1
restart_site() { launchctl load ~/Library/LaunchAgents/com.praponb.batch2stream-model.plist 2>/dev/null; echo "SITE restarted $(date +%H:%M)"; }
echo "STAGE train_vN $(date +%H:%M)"
.venv/bin/mlx_lm.lora --config lora_config_7b_vN.yaml > train_7b_vN.log 2>&1 || { echo "PIPELINE FAILED train"; restart_site; exit 1; }
echo "STAGE bench_vN $(date +%H:%M)"
.venv/bin/python benchmark.py --adapter ./adapters_7b_vN --report benchmark_report_vN.md 2>&1 | grep -v Warning
mkdir -p ckpt_eval/vN_600 && cp adapters_7b_vN/adapter_config.json ckpt_eval/vN_600/ \
  && cp adapters_7b_vN/0000600_adapters.safetensors ckpt_eval/vN_600/adapters.safetensors
.venv/bin/python benchmark.py --adapter ./ckpt_eval/vN_600 --report ckpt_eval/report_vN_600.md 2>&1 | grep -v Warning
restart_site   # the site comes back on the previous adapter; switch only if vN wins
echo "PIPELINE DONE $(date +%H:%M)"
```

`benchmark.py --from-outputs` re-validates saved generations (`<report>.outputs.json`) without running the model.

## Web app and infrastructure

- **Services** (LaunchAgents with `RunAtLoad` and `KeepAlive`; source plists in `webapp/launchd/`):
  - `com.praponb.batch2stream-model`: `webapp/run_model.sh`, which runs `mlx_lm.server` on 127.0.0.1:8080
  - `com.praponb.batch2stream-web`: `webapp/run_web.sh`, which runs uvicorn `webapp.app:app` on 127.0.0.1:8100
  - Logs are in `~/Library/Logs/batch2stream-*.log`.
- **Tunnel:** Cloudflare Tunnel `batch2stream`, with config in `~/.cloudflared/config.yml` (only the `batch2stream.praponb.com → localhost:8100` rule). It runs as the system LaunchDaemon `com.cloudflare.cloudflared`; restarting it needs sudo, so the user runs `sudo launchctl kickstart -k system/com.cloudflare.cloudflared` in Terminal.
- **Never attach this Mac to `inventory-tunnel`.** That tunnel belongs to a Linux machine that serves `inventory.praponb.com`. A second connector with a different config made requests land on the wrong machine (404s).
- **Access control:** Cloudflare Access (email one-time PIN) protects the hostname. `webapp/app.py` also returns 403 when the `Cf-Access-Authenticated-User-Email` header is missing; set `B2S_REQUIRE_ACCESS=0` for local testing.
- **Prompts:** `webapp/prompts.py` templates must stay in the generator's canonical format (`Requirement: …\n\nBatch SQL:\n…`).

## After a reboot, check

```zsh
launchctl list | grep batch2stream                 # both agents listed, with PIDs
pgrep -fl cloudflared                              # tunnel daemon running
curl -s -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health   # {"model":"ok",...}
curl -s -o /dev/null -w '%{http_code}\n' https://batch2stream.praponb.com/          # 302 (Access login)
```

The model server reports healthy before the model finishes loading, so the first conversion after boot is slow.

## Gotchas

- The `mlx_lm.generate` CLI wraps `--prompt` in the chat template. Prompts that are already ChatML need `--ignore-chat-template`; the legacy scripts already pass it.
- `validate_streaming.py` sets `PYSPARK_PYTHON` to its own interpreter. Without that, Spark workers start the system Python 3.14 and fail.
- Flink HOP windows need the size to be a whole multiple of the slide.
- Flink `WATERMARK FOR` is only valid inside `CREATE TABLE`. That was the core bug in the v1/v2 data.
- Existing code comments are in Thai; match that style when editing the generator.

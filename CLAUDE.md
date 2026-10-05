# CLAUDE.md

Operating guide for this repo. History and results are in `WORKLOG.md`; user-facing docs are in `README.md`.

**What it is:** QLoRA fine-tuning of `mlx-community/Qwen2.5-Coder-7B-Instruct-4bit` on a MacBook Air M2 (16 GB) to convert batch SQL into Apache Flink SQL and PySpark Structured Streaming. The live model is served privately at https://batch2stream.praponb.com from an Ubuntu server (192.168.1.49), on CPU via Ollama.

## Current state (2026-10-05)

- **Live adapter:** `adapters_7b_v6`, which scores 19/20 on `benchmark.py`. Its weights are not in git; they're on the GitHub Release `v6`.
- **Live serving:** Ollama model `batch2stream:v6-q8` (v6 merged into the base and quantized to GGUF Q8_0) on the Ubuntu server, which also scores 19/20 (`benchmark_report_v6_ubuntu_q8.md`). Cut over from the Mac on 2026-10-05 and verified: the tunnel has a single `linux_amd64` connector. The Mac LaunchAgents and the Mac tunnel daemon are unloaded (`-w`), so the Mac is for training only.
- **Git:** remote `github.com/praponb/Batch-to-Streaming-Converter` (private). The working branch is `b_pbv_main`; `main` holds the initial commit.
- **Open items:** see "Open items" in `WORKLOG.md`.

## Environments

| Env | Python | Contents | Used for |
|---|---|---|---|
| `.venv` | 3.14 | mlx 0.32.3, mlx_lm 0.32.0, fastapi, uvicorn, httpx | generation, training, benchmark, web app |
| `.venv-validate` | 3.11 (uv) | apache-flink 1.20.5, pyspark 4.2, Java 17 at `/opt/homebrew/opt/openjdk@17` | `validate_streaming.py` only (build steps in README) |
| `.venv-gguf` | — | torch, gguf | llama.cpp `convert_hf_to_gguf.py` (Ubuntu deploy) |

Run model commands with `HF_HUB_OFFLINE=1`; the base model is already in `~/.cache/huggingface`.

## Retraining workflow

1. **Data.** Edit `generate_dataset_10k.py`, bump `OUT_DIR` to `./data_vN`, and run `.venv/bin/python generate_dataset_10k.py`. The script is seeded, so output is deterministic.
2. **Validate a sample.** Build `[{"id","target":"flink"|"pyspark","output":<answer>,"tables":{dim: schema}}]` from the answers in `data_vN/train.jsonl`, then run `.venv-validate/bin/python validate_streaming.py cases.json out.json`. Every sampled answer must be valid. Stream-static cases need `tables` built from `DIM_TABLES`.
3. **Keep held-out cases unseen.** Names and phrases used by `benchmark.py`'s `HO*` cases must not appear in training data (e.g. `kwh`, `meter_id`, `energy_readings`, `customer_profiles`, `parcel_scans`, `app_sessions`, `pos_sales`, `sold_at`, "consumed from Kafka", "on each side"). Grep `data_vN` for them before training. If a fix needs a held-out case's style, add a *new* held-out case instead.
4. **Config.** Copy the previous `lora_config_7b_v*.yaml` to `lora_config_7b_vN.yaml` and change `data` and `adapter_path`. Train from scratch: resuming from an older adapter (v4) caused regressions.
5. **Make sure no local model server is running.** 16 GB can't hold training and serving at once. Since the Ubuntu cutover the Mac model agent stays unloaded (`launchctl list | grep batch2stream` shows nothing).
6. **Run long jobs detached with `nohup`.** Claude Code background tasks are killed after 2 hours (that cut v3 off at iteration 980). Use a pipeline script like the one below and watch its log.
7. **Compare on the same suite.** If `benchmark.py` gained cases, re-run the live adapter too. Deploy only if the new adapter scores higher **and** has no regressions. Also benchmark the iteration-600 checkpoint as a stability check.
8. **Deploy to Ubuntu.** See "Deploying a new adapter to Ubuntu" below. Update the adapter name in `webapp/static/index.html` (and `webapp/run_model.sh` for local MLX runs), then run all 7 web app examples through `/api/convert` and validate the outputs.

**Timings:** about 6.3–7 s per iteration (800 iterations ≈ 1 h 25 min), and about 8 min per 20-case benchmark run.

```zsh
#!/bin/zsh
# pipeline.sh: nohup ./pipeline.sh > vN_pipeline.log 2>&1 &
cd /Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx || exit 1
export HF_HUB_OFFLINE=1
echo "STAGE train_vN $(date +%H:%M)"
.venv/bin/mlx_lm.lora --config lora_config_7b_vN.yaml > train_7b_vN.log 2>&1 || { echo "PIPELINE FAILED train"; exit 1; }
echo "STAGE bench_vN $(date +%H:%M)"
.venv/bin/python benchmark.py --adapter ./adapters_7b_vN --report benchmark_report_vN.md 2>&1 | grep -v Warning
mkdir -p ckpt_eval/vN_600 && cp adapters_7b_vN/adapter_config.json ckpt_eval/vN_600/ \
  && cp adapters_7b_vN/0000600_adapters.safetensors ckpt_eval/vN_600/adapters.safetensors
.venv/bin/python benchmark.py --adapter ./ckpt_eval/vN_600 --report ckpt_eval/report_vN_600.md 2>&1 | grep -v Warning
echo "PIPELINE DONE $(date +%H:%M)"
```

`benchmark.py --from-outputs` re-validates saved generations (`<report>.outputs.json`) without running the model.

## Web app and infrastructure

The site runs on the Ubuntu server `prapon@192.168.1.49` (HP EliteDesk, Ryzen 5 3400G, 13 GB RAM, CPU only). Key-based SSH works from this Mac. `sudo` there needs the user's password, so the user runs sudo steps (`ssh -t prapon@192.168.1.49 'sudo …'`).

- **Layout on the server:** `~/batch2stream/` holds `webapp/` (rsynced from this repo, without `launchd/` and `run_*.sh`), `.venv` (fastapi, uvicorn, httpx), `model/` (`b2s-7b-v6-Q8_0.gguf`, the f16 GGUF and the `Modelfile`), `llama.cpp/` (source plus a CPU build of `llama-quantize`; `cmake` comes from `.venv-build`, a pip venv, because there's no sudo), and `secrets/` (tunnel credentials).
- **Services** (system units, source files in `webapp/ubuntu/`; `webapp/ubuntu/install.sh` installs them):
  - `ollama.service` (already on the machine, shared with the `sql2pyspark:*` models) serves `batch2stream:v6-q8` on 127.0.0.1:11434.
  - `batch2stream-web.service`: uvicorn `webapp.app:app` on 127.0.0.1:8100, with `B2S_MODEL_URL`, `B2S_MODEL_NAME`, `B2S_MODEL_HEALTH_PATH=/api/version` and `B2S_READ_TIMEOUT=300` pointing it at Ollama. Logs: `journalctl -u batch2stream-web`.
  - `cloudflared-batch2stream.service`: the `batch2stream` tunnel connector, with config in `/etc/cloudflared-batch2stream/`.
- **Two tunnels on one machine. Keep them separate.** This server is also the `inventory-tunnel` machine (`cloudflared.service`, `/etc/cloudflared/config.yml`, serving `inventory.praponb.com` and `sql2pyspark.praponb.com`). Never edit that config or service for batch2stream. And never run a `batch2stream` connector on the Mac at the same time with a different config: two connectors with different configs caused the earlier 404s.
- **Speed:** about 2.4 tok/s generation, so a typical conversion takes 2–3.5 min. Q8_0 + the `sql2pyspark` Q4 model (≈ 8.5 + 4.7 GB) don't both fit in RAM, so Ollama swaps them, and the first request after a swap takes another 10–20 s. `app.py` sends an SSE `: keepalive` every 15 s so Cloudflare doesn't drop slow streams (524 after ~100 s of silence).
- **Access control:** Cloudflare Access (email one-time PIN) protects the hostname. `webapp/app.py` also returns 403 when the `Cf-Access-Authenticated-User-Email` header is missing; set `B2S_REQUIRE_ACCESS=0` for local testing.
- **Prompts:** `webapp/prompts.py` templates must stay in the generator's canonical format (`Requirement: …\n\nBatch SQL:\n…`).
- **Mac (local / rollback):** `webapp/launchd/` plists and `webapp/run_model.sh` / `run_web.sh` still run the MLX version locally (`mlx_lm.server` on 8080, uvicorn on 8100). The rollback steps are at the top of `webapp/ubuntu/cutover_mac.sh`.

### Deploying a new adapter to Ubuntu

```zsh
S=/tmp/b2s-vN && mkdir -p $S        # ~30 GB of temporary files
HF_HUB_OFFLINE=1 .venv/bin/mlx_lm.fuse --model mlx-community/Qwen2.5-Coder-7B-Instruct-4bit \
  --adapter-path ./adapters_7b_vN --save-path $S/fused --dequantize
.venv-gguf/bin/python llama.cpp/convert_hf_to_gguf.py $S/fused --outfile $S/b2s-7b-vN-f16.gguf --outtype f16
rsync -a --partial $S/b2s-7b-vN-f16.gguf prapon@192.168.1.49:batch2stream/model/      # 15 GB, ~25 min over the LAN
ssh prapon@192.168.1.49 'cd ~/batch2stream/model && ../llama.cpp/build/bin/llama-quantize b2s-7b-vN-f16.gguf b2s-7b-vN-Q8_0.gguf Q8_0 8'
# update FROM in webapp/ubuntu/Modelfile and B2S_MODEL_NAME in webapp/ubuntu/batch2stream-web.service, rsync webapp/, then:
ssh prapon@192.168.1.49 'cd ~/batch2stream/model && cp ../webapp/ubuntu/Modelfile . && ollama create batch2stream:vN-q8 -f Modelfile'
```

Benchmark the Ollama model before switching. Generate with the 20 `benchmark.py` prompts against Ollama `/api/chat` (temperature 0, `num_predict` 1024, through `ssh -L 11500:127.0.0.1:11434`), save them as `<report>.outputs.json`, then run `benchmark.py --from-outputs`. That takes about 50 minutes. Then the user runs `ssh -t prapon@192.168.1.49 'sudo cp ~/batch2stream/webapp/ubuntu/batch2stream-web.service /etc/systemd/system/ && sudo systemctl daemon-reload && sudo systemctl restart batch2stream-web'`.

## After a reboot, check

```zsh
ssh prapon@192.168.1.49 'systemctl is-active ollama batch2stream-web cloudflared-batch2stream cloudflared'   # 4× active
ssh prapon@192.168.1.49 "curl -s -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health"  # {"model":"ok",...}
cloudflared tunnel info batch2stream               # exactly one connector, linux_amd64
curl -s -o /dev/null -w '%{http_code}\n' https://batch2stream.praponb.com/          # 302 (Access login)
```

Ollama loads the model on the first request, so the first conversion after boot takes another 10–20 s.

## Gotchas

- The `mlx_lm.generate` CLI wraps `--prompt` in the chat template. Prompts that are already ChatML need `--ignore-chat-template`; the legacy scripts already pass it.
- `validate_streaming.py` sets `PYSPARK_PYTHON` to its own interpreter. Without that, Spark workers start the system Python 3.14 and fail.
- Flink HOP windows need the size to be a whole multiple of the slide.
- Flink `WATERMARK FOR` is only valid inside `CREATE TABLE`. That was the core bug in the v1/v2 data.
- Existing code comments are in Thai; match that style when editing the generator.
- **Quantize to Q8_0 for Ubuntu, not Q4/Q6.** With v6, GGUF Q4_K_M (18/20) and Q6_K both dropped the explicit "within 30 minutes" bound in HO6 and fell back to 1 hour. Q8_0 matched MLX (19/20).
- Ollama 0.34 `ollama create -q` only quantizes safetensors imports, not GGUF, so quantize GGUF with `llama-quantize`. Merge with `mlx_lm.fuse --dequantize`: the adapter was trained against the 4-bit base, so dequantizing that base stays closer than merging into the original bf16 weights.
- The Ollama `Modelfile` uses an explicit ChatML `TEMPLATE` that matches Qwen2.5's chat template. Don't set a default `SYSTEM`: the web app always sends its own.

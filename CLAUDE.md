# CLAUDE.md

Operating guide for this repo. History and results are in `WORKLOG.md`; user-facing docs are in `README.md`; the checklist is in `PENDING.md`.

**The project was closed on 2026-12-01.** The site keeps serving v8; the repo and the mini were trimmed to what serves v8 and what reproduces it. Files removed at the close (older models' configs, reports and logs, `data_v7`, migration plans and one-off scripts) are in git history: `git show 47c8907:<path>`. Don't start training or benchmark jobs without a new request from the user.

**What it is:** QLoRA fine-tuning (live: the community Qwen3.8-9B distill; before that `mlx-community/Qwen2.5-Coder-7B-Instruct-4bit`) to convert batch SQL into Apache Flink SQL and PySpark Structured Streaming. The live model is served privately at https://batch2stream.praponb.com from a **Mac mini M6 (32 GB)** with **oMLX**. The same machine trains models.

## Current state (2026-12-01)

- **Live model (since 2026-12-01 10:24 Bangkok):** oMLX alias `b2s-q38-v8` = the local 4-bit `~/mlx-models/Qwen3.8-9B-Distill-MLX-4bit` + `adapters_q38_9b_v8` (thinking off), applied unmerged. Trained on `data_v8` (data_v7 + 6 new patterns + business filters / HAVING / CASE WHEN / COUNT(DISTINCT)), r3 settings with 1000 iterations. Core suite 20/20 in-process and through oMLX; new-pattern suite (`--suite np`) 17/20 in-process, 18/20 through oMLX (r3: 3/20); 7/7 web examples at 31.2 tok/s. Its iteration-800 checkpoint is 19/20 core (HO12). The adapter weights aren't in git; they're on the GitHub Release `q38-v8` (SHA-256 `27f17bdb…`).
- **Only v8 is registered in oMLX** (since 2026-12-01 10:37). Older adapters are kept only as GitHub Releases: `q38-r3` (core 20/20, np 3/20; same base) and `v7` (Qwen2.5-Coder-7B, base `mlx-community/Qwen2.5-Coder-7B-Instruct-4bit`, still in the shared HF cache).
- **Rollback to r3:** `gh release download q38-r3 --pattern 'adapters_q38_9b_r3.zip' && unzip -o adapters_q38_9b_r3.zip`, then `b2s_service.sh model-stop`, `.venv/bin/python webapp/macmini/omlx_settings.py add --base ~/mlx-models/Qwen3.8-9B-Distill-MLX-4bit --adapter ./adapters_q38_9b_r3 --alias b2s-q38-r3 --pin --no-thinking`, `model-start`, send a test prompt, set `B2S_MODEL_NAME=b2s-q38-r3` in `webapp/serving.env` and run `b2s_service.sh web-restart`. Keep at most two pinned models.
- **oMLX memory guard:** the prefill ceiling is pinned at 14 GB. Three pinned models (v6 + v7 + the 9B, 13.55 GB) made oMLX reject **every** prompt with `prefill_memory_exceeded`, including the live one. Keep at most two pinned models, and after any `omlx_settings.py add --pin` send a test prompt to the live alias.
- **Host:** Mac mini `praponb@192.168.1.50` (`ssh b2s-mini` from the MacBook). Cut over from Ubuntu on 2026-11-30 08:34 Bangkok. The tunnel has one `darwin_arm64` connector.
- **No Ubuntu fallback any more (removed 2026-12-01):** the Ollama model `batch2stream:v6-q8` and `~/batch2stream/` are deleted on Ubuntu. Its `batch2stream-web` / `cloudflared-batch2stream` units and `/etc/cloudflared-batch2stream` are removed too. Rollback is only on the mini (see above).
- **Git:** remote `github.com/praponb/Batch-to-Streaming-Converter` (private). Only `main` remains (the working branch `b_pbv_main` was deleted at the close); work on a new branch and merge through a PR.
- **Open items:** `PENDING.md`.

## Where to work

Develop on the **Mac mini**, in the live checkout `~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx`. Connect from the MacBook:

```zsh
ssh -t b2s-mini
tmux new -A -s b2s                                                  # reattach if the session exists
security unlock-keychain ~/Library/Keychains/login.keychain-db       # once per boot, so claude and gh can use the keychain
cd ~/GitHub/Batch-to-Streaming-Converter && claude                   # start in the parent folder: the project memory is keyed to it
```

Rules, because the dev box is also the live server:
- An edit goes live only when its service restarts (`./webapp/macmini/b2s_service.sh web-restart`, or `deploy_model.sh` for models). Test web changes on port 8101 first. Use `git worktree add ../b2s-dev <branch>` for bigger refactors.
- Train only with the model agent unloaded (see "Memory" below).
- Don't `git pull` changes to a `train_*.sh` script while it runs: zsh reads scripts as it goes.
- Never touch the sql2pyspark, metalsql or Ollama services.
- sudo steps go to the user.
- Commit and push only when the user asks.

The project was removed from the MacBook on 2026-11-30 (decision D5 changed from "after 2 weeks" to "now"). The MacBook is only an SSH client (`ssh b2s-mini`, `ssh b2s-mini-unlock`).

## Machines

| Machine | Role | Notes |
|---|---|---|
| Mac mini M6, 32 GB, macOS 27 (`b2s-mini`, 192.168.1.50) | Serving + training | Also runs the user's **sql2pyspark** and **metalsql** sites (Ollama `sql2pyspark:*`, LaunchDaemons `com.praponb.{ollama,sql2pyspark,metalsql,cloudflared-sql2pyspark,cloudflared-metalsql}`). **Never touch those.** FileVault is on: after a reboot, unlock with `ssh b2s-mini-unlock` from the MacBook. That does **not** log `praponb` in, which is why batch2stream runs as LaunchDaemons. |
| MacBook Air M2, 16 GB | Former dev/training machine | SSH to LAN hosts needs `ProxyCommand nc %h %p` (macOS quirk). Its old tunnel daemon (`/Library/LaunchDaemons/com.cloudflare.cloudflared.plist`) was deleted on 2026-12-01; no cloudflare daemon is left on it. The mini can't SSH to it. |
| Ubuntu server (`prapon@192.168.1.49`) | inventory, other projects (no batch2stream since 2026-12-01) | Its `cloudflared.service` is the inventory tunnel: never edit it for batch2stream. |

`sudo` needs the user's password on every machine. Bundle sudo steps into one script per machine; the user runs it in their own Terminal, and Claude verifies over SSH.

Over SSH, the mini's login keychain is locked and `PATH` lacks `/opt/homebrew/bin`. Scripts set `PATH` themselves. `gh` keeps its token in the login keychain (since 2026-12-01), so after a reboot unlock the keychain before `gh` or `git push`.

## Environments (on the mini)

| Env | Python | Contents | Used for |
|---|---|---|---|
| `.venv` | 3.14 | mlx 0.32.5, mlx-lm 0.32.2 (supports `qwen3_5`), fastapi, uvicorn, httpx | training, in-process benchmark, web app |
| `.venv-validate` | 3.11 (uv) | apache-flink 1.20, pyspark 4.3, apache-beam 2.48, Java 17 at `/opt/homebrew/opt/openjdk@17` | `validate_streaming.py` only. **Deleted at the close (1 GB); recreate it with step 3 of `webapp/macmini/setup.sh` before benchmarking.** |
| `.venv-omlx` | 3.13 (uv) | oMLX 0.8.4 from the sha-pinned release wheel (native kernels included) | serving (`webapp/run_model.sh`) |

Run model commands with `HF_HUB_OFFLINE=1`. The base models are in `~/.cache/huggingface`: `mlx-community/Qwen2.5-Coder-7B-Instruct-4bit` and `mlx-community/Qwen3.5-9B-MLX-4bit`. The live base is the local folder `~/mlx-models/Qwen3.8-9B-Distill-MLX-4bit` (a 4-bit conversion of `empero-ai/Qwen3.8-9B-Distill`: `mlx_lm.convert --hf-path empero-ai/Qwen3.8-9B-Distill --mlx-path ~/mlx-models/Qwen3.8-9B-Distill-MLX-4bit -q --q-bits 4 --q-group-size 64`; the 19 GB bf16 source was deleted on 2026-12-01, so re-converting downloads it again); `omlx_settings.py add --base` also accepts such a folder. **Never run `hf cache prune`:** the cache is shared with sql2pyspark and metalsql, and its unreferenced blobs (Qwen3.5-35B-A3B, about 20 GB) are theirs. Remove only a named repo with `hf cache rm model/<repo>`. Don't use `mlx-community/Qwen3.5-9B-4bit`, which was built from the Base model.

## Serving (oMLX)

- **Services are LaunchDaemons that run as `praponb`** (since 2026-11-30 09:52; installed by `sudo webapp/macmini/install_daemons.sh`), so they start as soon as the disk is unlocked, with no login. Control them **without sudo** through `webapp/macmini/b2s_service.sh status|model-stop|model-start|model-restart|web-restart`. The model daemon stays alive only while `~/.b2s/model-off` is absent: `model-stop` creates the flag and kills oMLX, and `model-start` removes it so launchd starts oMLX again.
- `com.praponb.batch2stream-model` → `webapp/run_model.sh` → `omlx serve --model-dir ./models` on 127.0.0.1:8080. `/health` returns 503 until pinned models have loaded (a few seconds).
- `models/<base>-<alias>` are symlinks to the base models in the HF cache. `~/.omlx/model_settings.json` gives each one its alias, `lora_adapter`, `is_pinned` and thinking setting. Manage them **only** with `webapp/macmini/omlx_settings.py add|remove|list`, and only while oMLX is stopped. oMLX also lists every model in the HF cache; only the pinned aliases are loaded at start.
- `com.praponb.batch2stream-web` → `webapp/run_web.sh` → uvicorn `webapp.app:app` on 127.0.0.1:8100. It reads `webapp/serving.env`: `B2S_MODEL_NAME` (the oMLX alias to use), `B2S_CHAT_TEMPLATE_KWARGS` (`enable_thinking: false` for Qwen 3.5) and `B2S_READ_TIMEOUT`.
- `com.praponb.cloudflared-batch2stream` (**LaunchDaemon**, runs as root) runs the `batch2stream` tunnel with `/etc/cloudflared-batch2stream/config.yml`. That file is identical to `webapp/macmini/cloudflared-batch2stream.yml` (installed with `webapp/macmini/com.praponb.cloudflared-batch2stream.plist`). Running `cloudflared tunnel run batch2stream` without `--config` would pick up a `config.yml` and cause 404s.
- Logs: `~/Library/Logs/batch2stream-{model,web}.log` and `/Library/Logs/cloudflared-batch2stream.log`.
- Speed: about 31 tok/s for the 9B, so a typical conversion takes 8–16 s (Ubuntu CPU managed 2.4 tok/s).
- Access control: Cloudflare Access (email one-time PIN) protects the hostname. `webapp/app.py` also returns 403 when `Cf-Access-Authenticated-User-Email` is missing; set `B2S_REQUIRE_ACCESS=0` for local testing (for example on port 8101).
- `app.py` sends an SSE `: keepalive` every 15 s, strips a leading `<think>…</think>` and passes oMLX's in-stream `{"error": …}` chunks to the page.
- Prompts: `webapp/prompts.py` templates must stay in the generator's canonical format (`Requirement: …\n\nBatch SQL:\n…`).

**Memory:** oMLX (v6) + Ollama's `sql2pyspark:latest` (5.7 GB, loaded on demand) + training a 9B model **does not fit**: Metal runs out of memory, training dies and conversions fail. Training alongside oMLX alone fits. Ollama can load its model at any time, so **always train with the model agent unloaded** (`UNLOAD_MODEL=1` with `train_q38_round.sh`), which takes batch2stream offline for the run.

## Retraining workflow

1. **Data.** Edit `generate_dataset_10k.py`, bump `OUT_DIR` to `./data_vN`, and run `.venv/bin/python generate_dataset_10k.py`. It's seeded, so the output is deterministic.
2. **Validate a sample.** Build `[{"id","target":"flink"|"pyspark","output":<answer>,"tables":{dim: schema}}]` from the answers in `data_vN/train.jsonl`, then run `.venv-validate/bin/python validate_streaming.py cases.json out.json` (recreate `.venv-validate` first, see Environments). Every sampled answer must be valid. Stream-static cases need `tables` built from `DIM_TABLES`.
3. **Keep held-out cases unseen.** Names and phrases used by `benchmark.py`'s `HO*` cases must not appear in training data (e.g. `kwh`, `meter_id`, `energy_readings`, `customer_profiles`, `parcel_scans`, `app_sessions`, `pos_sales`, `sold_at`, "consumed from Kafka", "on each side"). The same goes for every table/column name in `benchmark_np.py` and for the answers in `benchmark_np_reference.py`. Grep `data_vN` for them before training. If a fix needs a held-out case's style, add a *new* held-out case instead.
4. **Config.** Copy the previous `lora_config_*.yaml` and change `data` and `adapter_path` (and `model` for another base). Train from scratch: resuming from an older adapter (v4) caused regressions.
5. **Run detached, with the site offline.** Claude Code background tasks are killed after 2 hours, so use `nohup`. Use `webapp/macmini/train_q38_round.sh <tag>` with `UNLOAD_MODEL=1` (smoke test, training, both suites for the final adapter and the iteration-(iters−200) checkpoint, a summary; it always reloads the model agent on exit). Tell the user about the downtime first, and check that no GUI app with a local LLM (Bionic, LM Studio) is running: one crashed the first v8 run with a Metal out-of-memory error.
6. **Compare on the same suite.** If `benchmark.py` gained cases, re-run the live adapter too. **Deploy gate:** deploy only if the new adapter scores higher **and** fails nothing the live one passes, on both suites (`core` and `np`). Also check the iteration-(iters−200) checkpoint for stability. `train_q38_round.sh` benchmarks both suites for the final adapter and that checkpoint.
7. **Deploy:** `webapp/macmini/deploy_model.sh <base> <adapter> <alias> [--no-thinking]`.
   - It registers the alias and restarts oMLX (~1 min offline).
   - It benchmarks the alias through the oMLX API (`benchmark_report_<alias>_omlx.md`). That run must pass the gate too.
   - It then asks before switching `B2S_MODEL_NAME` in `webapp/serving.env` and restarting the web app.
   - Update the model name in `webapp/static/index.html`, then run all 7 web examples through `/api/convert` and validate them.
   - Rollback: set `B2S_MODEL_NAME` back and run `./webapp/macmini/b2s_service.sh web-restart`.

**Timings on the M6** (the M2 took 6.3–7 s per iteration and ~8 min per benchmark):
- Benchmark through oMLX: about 4 min.
- Qwen2.5-7B training (healthy GPU, measured 2026-11-30): about 280 tok/s, 1.1 s per iteration, so 800 iterations take about 15 min. An in-process benchmark takes about 5 min.
- Qwen3.5-9B and the Qwen3.8-9B distill: about 55 tok/s, 6.3 s per iteration, 800 iterations in about 84 min (the Gated DeltaNet layers are slower to train). An in-process benchmark of a 9B takes about 5 min. A full `train_q38_round.sh` round (smoke + train + two benchmarks) takes about 1 h 40 min.
- Qwen3.8-27B (4-bit, 16 GB): inference 9.7 tok/s; training runs out of Metal memory even with 8 LoRA layers and nothing else loaded (the GPU limit is 25 GB of 32). Don't retry it on this machine.

mlx-lm 0.32 prints training progress as a table (iteration, loss, tok/s, tokens) instead of the old `Iter N:` lines, so grep for `save` or the iteration number, not `Iter`.

`benchmark.py` modes:
- in-process: `--adapter … [--model …] [--no-thinking]`
- against a server: `--api-url http://127.0.0.1:8080 --api-model <alias> [--no-thinking]`
- re-validate saved generations: `--from-outputs <report>.md` (reads `<report>.outputs.json`)
- `--suite core` (default, 20 cases: 7 in-distribution + 13 held-out) or `--suite np` (20 new-pattern cases in `benchmark_np.py`: session windows, window Top-N, HAVING, CASE WHEN, COUNT(DISTINCT), interval joins, CTE filters, non-windowed aggregation, multi-dimension/LEFT joins, sliding windows, dedup). Reports for `np` are named `benchmark_report_np_*.md`.
- `--suite np --reference`: scores the hand-written answers in `benchmark_np_reference.py` (must stay 20/20; proves each case is passable).

## After a reboot (Mac mini)

Follow [`after-reboot.md`](after-reboot.md): FileVault unlock (`ssh b2s-mini-unlock`), a new tmux session, `security unlock-keychain` (Claude Code and the `gh` token need it), then the service, GPU, tunnel and site checks.

## Gotchas

- The `mlx_lm.generate` CLI wraps `--prompt` in the chat template. Prompts that are already ChatML need `--ignore-chat-template`.
- `validate_streaming.py` sets `PYSPARK_PYTHON` to its own interpreter. Without that, Spark workers start the system Python and fail. A Java stack trace from `PythonAccumulatorV2` at shutdown is harmless; read the results JSON.
- Flink HOP windows need the size to be a whole multiple of the slide.
- Flink `WATERMARK FOR` is only valid inside `CREATE TABLE`. That was the core bug in the v1/v2 data.
- Existing code comments are in Thai; match that style when editing the generator and scripts.
- Qwen 3.5: serve and benchmark with thinking off (`--no-thinking`, `B2S_CHAT_TEMPLATE_KWARGS`). The template then emits an empty `<think>\n\n</think>\n\n`, which mlx-lm training also renders, so `data_v7` needs no change. oMLX treats `Qwen3.5-9B-MLX-4bit` as a VLM. Its LoRA loader handles that (`language_model`), but check the first deploy.
- **Start long jobs at normal priority:** `zsh -o no_bg_nice -c 'UNLOAD_MODEL=1 nohup ./webapp/macmini/train_q38_round.sh v9 > train_q38_9b_v9_all.log 2>&1 &'`. zsh's `BG_NICE` otherwise runs `&` jobs at nice 5, and only root can raise the priority back. Add `caffeinate -dimsu -w <pid>`.
- **GPU slowdown (2026-11-30, cause unknown):** training started at about 170 tok/s, fell to about 30 within 10 min and stayed there after a restart. Serving dropped from 35 to 5.4 tok/s, and a 4096³ fp16 matmul (`gpu_probe_mm.py`) gave 2.4 TFLOPS. No other process was using the GPU, and the driver's `Device Utilization %` reads 0 even under load, so don't trust it. Measure with the matmul probe before and during long jobs.
- **Qwen3.8 (2026-11-30):** there is no official Qwen3.8 model small enough to train here (official sizes: 27B, Flash-Next at 111 GB in 4-bit, 2.4T). "Qwen3.8-9B" is `empero-ai/Qwen3.8-9B-Distill`, a community SFT of Qwen3.5-9B with the same architecture and an identical chat template, so `data_v7` and the Qwen 3.5 thinking-off settings apply unchanged. It ships as one bf16 `model.safetensors` (no index) with vision and MTP weights, which `mlx_lm.convert` drops. On `data_v7` with the 7B settings it scored 18/20 (HO4 corrupts `rental_time`, HO9). Tuning rounds (`train_q38_round.sh rN`, one change each, from scratch): r1 all 32 layers 15/20; r2 16 layers + learning rate 5e-5 19/20 (HO9); **r3 = r2 + LoRA dropout 0.05: 20/20**, deployed. Training all 32 layers costs ~10.7 s per iteration (143 min) and over-fits.
- `deploy_model.sh` asks with `read -q`, which needs a terminal. In a session without one, run its steps by hand (model-stop, `omlx_settings.py add`, model-start, API benchmark, edit `serving.env`, web-restart).
- If you ever serve from GGUF again (Ubuntu fallback): quantize to **Q8_0**, not Q4/Q6. With v6, Q4_K_M (18/20) and Q6_K both dropped HO6's explicit "within 30 minutes" bound. The old GGUF and Ollama procedure is in git history (`CLAUDE.md` before 2026-11-30).

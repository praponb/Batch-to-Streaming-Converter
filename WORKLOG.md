# Work Log

## 2026-10-04 to 2026-10-05

### 1. Documentation and project review
- Reformatted `README.md` into proper Markdown and added the missing files to the project tree.
- Reviewed the whole project. The main findings were:
  - the training data taught invalid Flink syntax (`WATERMARK FOR` inside `CREATE TEMPORARY VIEW`)
  - the PySpark answers couldn't run (unaliased stream joins, the Kafka-only `subscribe` option used on other sources, no JSON parsing)
  - the eval scripts wrapped prompts in the chat template twice
  - the keyword-only benchmark was optimistic
  - the deployed Ollama model was the weak 3B one

### 2. Web app: batch2stream.praponb.com
- Built `webapp/`: a FastAPI app with a streaming SSE API and a single-page UI, in front of `mlx_lm.server` with the 7B adapter. Generation is limited to one request at a time. The app runs as two LaunchAgents.
- Protected it with Cloudflare Access (email one-time PIN), plus a header check in `app.py`.
- Tunnel issues and their fixes:
  - The `cloudflared` LaunchDaemon was **disabled** in launchd. Fixed with `sudo launchctl enable` + `bootstrap`.
  - Adding this Mac to `inventory-tunnel` made it a second connector next to a Linux machine, and requests returned 404. Fixed by creating a **dedicated `batch2stream` tunnel** and moving the DNS record to it. `inventory-tunnel` is back to its single Linux connector.

### 3. Validation and benchmark tooling
- `validate_streaming.py` runs generated code through real planners:
  - **Flink 1.20:** DDL with the connectors swapped to `datagen`, then `EXPLAIN`.
  - **Spark 4.2:** Kafka swapped to the `rate` source, sinks swapped to `noop`, and the query actually started.
- `benchmark.py` checks generations against the validator and per-case required/forbidden patterns, on in-distribution and held-out prompts. The suite grew from 15 to 18 to 20 cases.
- Fixed the double chat-template wrap in `test_ab.py`, `test_ab_pyspark.py`, `compare_3b_vs_7b.py` and `benchmark_7b_v2.py` by adding `--ignore-chat-template`.

### 4. Data and model iterations

| Version | Data change | Training | Result | Outcome |
|---|---|---|---|---|
| v2 | (original) | 600 iters, 8 layers, r8 | 0/15 validated (6/6 on the old keyword test) | replaced |
| v3 | Valid Flink DDL + Kafka WITH, versioned temporal-join dim, PySpark `from_json` + aliases + join type preserved, time columns in join prompts, 12 domains, seeded | 1000 iters (cut at 980 by the 2 h task limit; used iteration 800), 16 layers, r16, prompt masking, cosine LR | 14/15, later 15/18 | live on 10-05 until v5 |
| v4 | + prompts without time columns (`event_time` convention), dimension-like stream names, `batch_` prefix | resumed from v3, 400 iters | 15/18: fixed HO7/HO10 but wrote `kafka` instead of `kwh` (HO2/HO5) | not deployed |
| v5 | + varied/unusual column names (`kw_load`, `kcal_burned`, …), 45% of stream joins without time columns | from scratch, 800 iters | 17/18, later 17/20 | live until v6 |
| v6 | + many prompt phrasings and layouts (no prefix, SQL first, fenced SQL) | from scratch, 800 iters | **19/20** (iteration 600 also 19/20) | **live** |

Held-out names and phrases are deliberately kept out of the training data (list in `CLAUDE.md`).

### 5. GitHub
- Created the private repo `praponb/Batch-to-Streaming-Converter` with `batch2streaming-mlx/` as the repo root. Model weights, virtual environments and `llama.cpp` are excluded via `.gitignore`.
- Release `v6` holds `adapters_7b_v6.zip` (81.5 MB, checksum verified).
- Created the working branch `b_pbv_main` from `main`.

### 6. Moved the site to the Ubuntu server (192.168.1.49, CPU only)
- MLX doesn't run on that machine, so v6 had to be converted for Ollama. Steps: `mlx_lm.fuse --dequantize`, then `convert_hf_to_gguf.py` to f16, then on the server `llama-quantize` (built there, with `cmake` from pip) and `ollama create`. Ollama 0.34 can't quantize GGUF imports.
- Quantization levels on the 20-case suite. Q4_K_M scored **18/20**: HO6 regressed, falling back to a 1-hour join bound instead of the requested 30 minutes. Q6_K also failed HO6. **Q8_0 scored 19/20**, failing the same HO9 as MLX. Q8_0 is deployed as `batch2stream:v6-q8` (`benchmark_report_v6_ubuntu_q8.md`, `benchmark_report_v6_ubuntu_q4.md`).
- Speed on the server: Q4 ≈ 4 tok/s, Q8 ≈ 2.4 tok/s (about 2–3.5 min per conversion), against about 15 tok/s on the M2.
- `webapp/app.py` changes, env-driven so the Mac's defaults don't change: `B2S_MODEL_NAME` (Ollama requires a model name), `B2S_MODEL_HEALTH_PATH` (Ollama has no `/health`) and `B2S_READ_TIMEOUT`. It also sends an SSE keepalive every 15 s so long CPU generations and queued requests don't hit Cloudflare's 524.
- The server is also the `inventory-tunnel` machine. batch2stream gets its own `cloudflared-batch2stream.service` and `/etc/cloudflared-batch2stream/`, and the inventory `cloudflared.service` config is untouched. Cutover: `webapp/ubuntu/install.sh` (sudo on the server), then `webapp/ubuntu/cutover_mac.sh` (sudo on the Mac). The second script stops the Mac connector and both Mac LaunchAgents.
- Before the cutover, all 7 web app examples went through the server's `/api/convert` (Q8_0, about 100–200 s each) and **7/7 were valid** in `validate_streaming.py`.
- **Cut over on 2026-10-05 at 17:33 and verified.** All four server services are active, and the two new ones are enabled. `cloudflared tunnel info batch2stream` shows a single `linux_amd64` connector (cloudflared 2026.9.3). The Mac has no `cloudflared` process and no batch2stream agents. `batch2stream.praponb.com` returns 302 (Access). `inventory.praponb.com` (200) and `sql2pyspark.praponb.com` (302) are unaffected.

## 2026-10-12

- Planned the move to a Mac mini (see Open items) and added `webapp/macmini/`: `prepare_transfer.sh`, `setup.sh`, `cutover.sh`, a tunnel LaunchDaemon and a README with the phases.
- Cleanup: deleted the untracked `batch2streaming-3b-fused/` (5.8 GB), `batch2streaming-3b.gguf` (3.1 GB), `__pycache__/` and `spark-warehouse/`. Removed the v1/v2 prototype files from git (`prepare_dataset.py`, `run_inference.py`, `test_ab.py`, `test_ab_pyspark.py`, `compare_3b_vs_7b.py`, `benchmark_7b_v2.py`, the root `Modelfile`, and `data/`, `data_10k/`, `data_2k_curated/`). They're still in git history at `f57d405`. Kept the old adapters and `ckpt_eval/`.

## 2026-10-13

- Committed `PENDING.md` (the prioritized checklist) and pushed it (`ab6665c`). No other changes. Work is paused until the Mac mini arrives (by 2026-10-25). Resume with the two decisions and Phase 1 in `PENDING.md`.

## 2026-10-22

- The Mac mini's arrival moved to 2026-11-01.
- Prepared v7 data for HO9. In v6 every stream-join example selected `a.key, a.value, b.value`, so the model learned a fixed key + value + time schema; with HO9's non-key `o.order_id` it dropped `event_time` from one side. `gen_pyspark_stream_stream_join` now picks the SELECT shape at random: a non-key row ID (from the new `JOIN_ROW_IDS`), sometimes without the join key, and extra columns on either side. Each side's schema is always the key + the selected columns + the time column. The other generators and the pattern weights are unchanged.
- `data_v7` (seed 42): 1,547 stream-join examples, 888 of them in a shape v6 never saw, and 114 matching HO9's exact shape (no time columns, key not selected). The held-out grep is clean (`batch_payments` comes from the `batch_` prefix, as in v6). A 230-case sample (170 stream joins, 150 of them in the new shapes, plus 10 from each other pattern) is 230/230 valid in `validate_streaming.py`.
- `lora_config_7b_v7.yaml` is the v6 config with only `data` and `adapter_path` changed. Training waits for the Mac mini.
- Added `webapp/macmini/train_v6_v7.sh`: retrains v6 as `adapters_7b_v6_m6`, stops if it fails a case v6 passed on the M2, then trains and benchmarks v7 (final and iteration 600) and prints a summary. `UNLOAD_MODEL=1` unloads the model agent during training and reloads it on any exit. Its control flow was tested on the M2 with stub training and benchmark commands; it hasn't trained for real yet.
- Saved the M2's exact `.venv` and `.venv-validate` package versions in `webapp/macmini/m2-versions/` (mlx 0.32.3, mlx-lm 0.32.0, transformers 5.18.0, pyspark 4.2.0, apache-flink 1.20.5; all installed before v6 was trained). `setup.sh` still installs the latest mlx; these are the fallback if v6 doesn't reproduce.

## 2026-11-30: migration to the Mac mini M6 (oMLX)

All times are Bangkok time. Everything ran over SSH from the MacBook.

- **Plan and code (commit `d0a55f1`).** Serve with oMLX 0.8.4: the 4-bit base model plus the LoRA adapter applied unmerged, managed through per-model aliases in `~/.omlx/model_settings.json`. New pieces:
  - `omlx_settings.py`, `deploy_model.sh`, `serving.env`
  - `benchmark.py --api-url/--api-model/--no-thinking`
  - in `app.py`: `chat_template_kwargs` and `<think>` stripping
  - the Qwen3.5-9B candidate (`lora_config_q35_9b_v7.yaml`, `train_q35_v7.sh`)
- **Phase 1 (05:55–05:58), `setup.sh`.** `.venv` (mlx 0.32.5, mlx-lm 0.32.2), `.venv-validate` (pyspark 4.3.0), `.venv-omlx` (sha-pinned wheel, all native kernels), both base models, the `b2s-v6` alias, `pmset`. FileVault stays on; a new `ssh b2s-mini-unlock` alias handles the pre-boot unlock.
- **Phase 2 (07:12–08:32).**
  - v6 through oMLX: **19/20, only HO9**. All 20 outputs are byte-identical to the MacBook's MLX run. About 35 tok/s; the benchmark generates in about 4 min.
  - The 7 web examples were all valid.
  - Memory test: oMLX + training a Qwen3.5-9B + Ollama's `sql2pyspark:latest` (5.7 GB) ran **out of Metal memory**. Training died, and 5 conversions failed while oMLX recovered by itself. Without the Ollama model, everything passed. Decision: always train with the model agent unloaded.
  - Found and fixed a web app bug: oMLX's in-stream `{"error": …}` chunk was ignored, so the page showed "done" with empty output.
  - Reboot test: unlocking the disk over SSH logs `praponb` in, and the LaunchAgents came back within a minute.
- **Phase 3 (08:34), `cutover.sh`.** Fixed it first so it puts Homebrew on `PATH` when run over SSH. Result: one `darwin_arm64` connector, the site returns 302, Ubuntu's batch2stream units are disabled, inventory still returns 200. A real conversion through Access took 9.6 s for 210 tokens (Ubuntu took 2–3 min).
- **Clean-up.**
  - Retired `line-bot.praponb.com` and deleted its DNS record.
  - Renamed the mini's stale `~/.cloudflared/config.yml` (the old MacBook config with a line-bot route) to `config.yml.m2-old`.
  - Deleted `llama.cpp/` and `.venv-gguf` from the MacBook.
  - Rewrote `CLAUDE.md` and `README.md` for the Mac mini.
- **Phase 4 (from 08:43), `train_all.sh`.** Site offline: v6 reproduction, v7, then Qwen3.5-9B. Qwen2.5-7B trains at about 2.5 s per iteration (6.5 on the M2). Stopped at 09:23 by a GPU slowdown (see `PENDING.md`); the 2.5 s figure was measured on the slow GPU.

### Afternoon: Phase 4, Qwen3.8 and the v7 deploy

- **Qwen3.8-27B (11:55–12:08).** The only Qwen3.8 size that could fit (official sizes: 27B, Flash-Next at 111 GB in 4-bit, 2.4T). `mlx-community/Qwen3.8-27B-4bit` (16 GB) as a base model, thinking off: 9.7 tok/s (v6: 35) and 15.6 GB peak, so about 31 s for a 300-token answer. Training ran **out of Metal memory** with the 9B settings (at step 6, 18 tok/s), and again with 8 LoRA layers on the 40 longest `data_v7` examples (at step 1), with oMLX stopped and Ollama empty. Dropped; download deleted. The site was offline 12:03:37–12:06:16 and 12:06:59–12:07:51 for these tests.
- **Phase 4 restarted (12:08–14:28),** `train_all.sh` at nice 0 with the GPU at 19 TFLOPS. Qwen2.5-7B trained at about 280 tok/s (1.1 s per iteration, 15 min per run); Qwen3.5-9B at a steady 55 tok/s (about 6.3 s per iteration, 83 min).
- **Qwen3.8-9B (14:28–16:04).** There is no official Qwen3.8-9B. The model of that name is `empero-ai/Qwen3.8-9B-Distill`, a community SFT of Qwen3.5-9B on Qwen3.8-2.4T traces (Apache-2.0) with an identical chat template. `train_q38_9b_v7.sh` converted it to MLX 4-bit (group 64, like `mlx-community/Qwen3.5-9B-MLX-4bit`; 4.7 GB) and trained it with the Qwen3.5-9B v7 settings (same speed). The user's rule: deploy it if it scores 20/20.
- **Results** (all on `data_v7` except v6; 20-case validated suite):

| Adapter | Score | Fails | Iteration 600 |
|---|---|---|---|
| `adapters_7b_v6_m6` (v6 retrained on the M6) | 19/20 | HO9 | — |
| **`adapters_7b_v7`** | **20/20** | — | 20/20 |
| `adapters_q35_9b_v7` (Qwen3.5-9B) | 19/20 | HO9 | 19/20 (HO9) |
| `adapters_q38_9b_v7` (Qwen3.8-9B distill) | 18/20 | HO4 (`rent_time` for `rental_time`), HO9 | 17/20 (HO4, HO7, HO9) |

- **v7 deployed (16:05–16:09).** Registered as the pinned alias `b2s-v7` (oMLX offline 16:05:15–16:05:19), benchmarked through oMLX: **20/20** at 34.5 tok/s (`benchmark_report_b2s-v7_omlx.md`). `B2S_MODEL_NAME=b2s-v7` from 16:09:30. The 7 web examples through `/api/convert` (6–13 s each, 35 tok/s) are **7/7 valid**. `b2s-v6` stays registered for rollback. Adapter published as the GitHub Release `v7`. `deploy_model.sh`'s `read -q` prompts need a terminal, so its steps were run by hand.

### Evening: Qwen3.8-9B tuning rounds and the r3 deploy

- **Goal:** improve the Qwen3.8-9B distill (18/20) with three runs from scratch, each changing one setting based on the previous result; deploy one only if it scores 20/20 in-process, through oMLX and on the 7 web examples. `webapp/macmini/train_q38_round.sh <tag>` runs one round (smoke, training, benchmark of the final adapter and of iteration 600) with the site offline.

| Round | Change (vs the previous best) | Time (Bangkok) | Score | Fails | Iteration 600 |
|---|---|---|---|---|---|
| `q38_9b_v7` | 7B settings: 16 layers, lr 1e-4, dropout 0 | 14:28–16:04 | 18/20 | HO4, HO9 | 17/20 |
| `q38_9b_r1` | all 32 layers | 16:35–19:08 | 15/20 | HO2, HO7, HO9, HO10, HO11 | 17/20 |
| `q38_9b_r2` | back to 16 layers; lr 5e-5 (schedule 5e-5 → 5e-6) | 19:09–20:46 | 19/20 | HO9 | 18/20 (HO6, HO9) |
| **`q38_9b_r3`** | r2 + LoRA dropout 0.05 | 20:47–22:24 | **20/20** | — | 19/20 (HO9) |

- r1 trained at about 10.7 s per iteration (143 min) and over-fit the held-out cases. Halving the learning rate gave the biggest gain; HO9 (`event_time` used in the time-bounded join but missing from the `orders` schema) failed in every Qwen run until r3 added dropout.
- **oMLX memory guard incident (22:25, about 1 min):** registering `b2s-q38-r3` as a third pinned model (next to v6 and v7, 13.55 GB in total) exceeded oMLX's 14 GB prefill ceiling, so every prompt, including the live v7's, returned `prefill_memory_exceeded`. Fixed by unpinning `b2s-v6` (it still loads on demand).
- **r3 deployed (22:25–22:31).** Through oMLX: **20/20** (`benchmark_report_q38_9b_r3_omlx.md`). `B2S_MODEL_NAME=b2s-q38-r3` from 22:31; the 7 web examples are **7/7 valid** at 31.2 tok/s (7.6–15.1 s each; v7: 35 tok/s). `b2s-v7` stays pinned for rollback. Adapter published as the GitHub Release `q38-r3`.

## 2026-12-01: new-pattern benchmark and the v8 deploy

- **Why:** the core suite only covers the 7 patterns in `data_v7`, where r3 is 20/20. A new suite (`benchmark.py --suite np`, cases in `benchmark_np.py`) tests 20 SQL shapes with no training examples. Every case is validated by Flink/Spark and passes with hand-written answers (`--reference`, 20/20). **r3 scored 3/20 through oMLX.** The worst failures run fine but are wrong: HAVING and extra WHERE filters silently disappear (NF3, NF11, NS4, NS9). Session and sliding windows became tumbling ones, and the rest was invalid code (made-up functions, `countDistinct` on a stream, missing columns).
- **data_v8** (`generate_dataset_10k.py`): the 7 old generators (re-weighted) plus Flink session windows, window Top-N, interval joins (inner and LEFT), non-windowed aggregation, PySpark session windows and dedup (`dropDuplicatesWithinWatermark`). The old aggregation patterns gain optional extras: business filters (sometimes in a CTE), HAVING, CASE WHEN counts, COUNT(DISTINCT) (`approx_count_distinct` in PySpark) and a second group key. Temporal and stream-static joins gain LEFT and two-dimension variants; PySpark windows gain sliding windows; stream-stream joins gain LEFT OUTER. Checks: 325 sampled answers valid; all 598 HAVING clauses and 588 filters in the answers are kept; no `benchmark_np.py` names in the data; max 765 tokens.
- **Training** (`lora_config_q38_9b_v8.yaml`: r3's settings, iterations 800 → 1000 for 13 patterns; `train_q38_round.sh` now also runs the np suite): the first run crashed at iteration 791 (07:40, `kIOGPUCommandBufferCallbackErrorOutOfMemory`) 30 s after the GUI app Bionic (LM Studio-based) started a local LLM worker; the site came back on r3 via the script's trap. The rerun (08:04–10:15, about 6.5 s per iteration, val loss 0.010 → 0.002) finished cleanly with Bionic closed.

| Candidate | Core (in-process) | np (in-process) | Through oMLX |
|---|---|---|---|
| r3 (live until 10:24) | 20/20 | — | core 20/20, np 3/20 |
| **v8 final** | **20/20** | **17/20** (NF6, NS4, NS5) | **core 20/20, np 18/20** (NF6, NS5) |
| v8 iteration 800 | 19/20 (HO12) | 18/20 | — |

- **Deploy gate** (user's rule for this round): core 20/20 with no regressions, np ≥ 10/20 and still passing r3's NF4/NF5/NF10, then oMLX and 7/7 web examples. The final adapter passed; the iteration-800 checkpoint failed core (HO12).
- **Deployed 10:24:** `b2s-q38-v8` pinned, `b2s-q38-r3` kept pinned as rollback, `b2s-v7` unpinned (still registered) so that only two models are pinned (14 GB guard). The 7 web examples are 7/7 valid at 31.2 tok/s. The adapter is published as the GitHub Release `q38-v8`.

## 2026-12-01: project closed

The user closed the project. The site keeps serving v8; everything else was removed.

- **oMLX (10:37 Bangkok, 5 s offline):** `b2s-q38-r3` and `b2s-v7` unregistered; only `b2s-q38-v8` is pinned. Rollback to r3 now means downloading Release `q38-r3` and registering it again (steps in `CLAUDE.md`).
- **Mac mini (about 2.6 GB freed):** `~/b2s-archive/` (12 retired adapters, including the **only copy of the v6 weights**; the user's choice), `~/b2s-archive-m2/`, `.venv-validate/` (recreate with `webapp/macmini/setup.sh` step 3), the `adapters_q38_9b_v8` checkpoint files (iterations 200–1000; `adapters.safetensors` stays), `adapters_7b_v7/`, `adapters_q38_9b_r3/`, `ckpt_eval/`, `__pycache__/`, the old LaunchAgents in `~/Library/LaunchAgents.disabled/` and `~/.cloudflared/config.yml.m2-old`. Kept: `.venv`, `.venv-omlx`, the base model in `~/mlx-models/`, the three LaunchDaemons, the shared HF cache.
- **Repo trimmed to a final record:** removed the migration and dev plans (`dev-on-macmini-plan.md`, `macmini-m6-migration.md`, `model-comparison-and-pending.md`, `webapp/macmini/README.md`), the one-off scripts (`cutover.sh`, `train_all.sh`, `train_v6_v7.sh`, `train_q35_v7.sh`, `train_q38_9b_v7.sh`), and the v7/r3 configs, adapter configs, training logs and reports, plus `data_v7/`. The r3 new-pattern report stays as the 3/20 baseline. The tunnel config moved to `webapp/macmini/cloudflared-batch2stream.yml`; `setup.sh` now rebuilds the v8 setup (Release `q38-v8` adapter, base-model conversion, alias registration). Everything removed is in git history at `47c8907`.
- **GitHub:** Releases `q38-v8`, `q38-r3` and `v7` and all tags stay; branch `b_pbv_main` deleted after the final merge, so only `main` remains.

## Open items

The prioritized checklist is in `PENDING.md`.

- ~~**HO9**~~ **fixed by v7** and by the live Qwen3.8-9B r3: a stream-to-stream join that selects a non-key column with no time columns. v6, Qwen3.5-9B and the earlier Qwen3.8-9B runs still fail it.
- The v1 adapters (`adapters_3b`, `adapters_7b`) and `adapters_7b_v2` still carry the original v1/v2 bugs. They're kept for reference only.
- The current `generate_dataset_10k.py` produces `data_v8`; older datasets are in git history (see `PENDING.md`).
- Before making the repo public, replace `batch2stream.praponb.com` (README, `CLAUDE.md`) and `/Users/praponb` (launchd plists, `CLAUDE.md`, `webapp/macmini/`) with placeholders.

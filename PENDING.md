# Pending items

Status as of 2026-12-01. **batch2stream.praponb.com is served from the Mac mini with oMLX** (cutover 2026-11-30 08:34 Bangkok). **The Qwen3.8-9B distill v8 adapter is live** (`b2s-q38-v8`: core 20/20, new-pattern suite 18/20 through oMLX) since 2026-12-01 10:24; r3 (`b2s-q38-r3`, core 20/20, new-pattern 3/20) is pinned for rollback, and v7 (`b2s-v7`) is registered but unpinned. Migration details are in [`macmini-m6-migration.md`](macmini-m6-migration.md), scripts in [`webapp/macmini/`](webapp/macmini/README.md), and history in [`WORKLOG.md`](WORKLOG.md).

## ⚠️ GPU slowdown on the Mac mini (found 2026-11-30 09:20)
0. [x] **Fixed by the 09:39 reboot:** matmul back to 19.3 TFLOPS and serving at 35 tok/s. Cause unknown (a GPU state since the 07:58 reboot, or heat). Before long jobs, run `gpu_probe_mm.py` (about 19 TFLOPS is healthy). Original finding: the GPU ran several times slower than it should (matmul 2.4 TFLOPS; serving 5.4 tok/s, down from 35; training down from about 170 to 30 tok/s). Phase 4 was stopped at 09:23 and the site is back on v6. A probe logs GPU speed every 5 min to `~/b2s-gpu-probe.log` on the mini. Next: check the mini's ventilation and temperature, reboot (needs the FileVault unlock), re-run `gpu_probe_mm.py`, then restart Phase 4 with `zsh -o no_bg_nice`.

## Training on the Mac mini (Phase 4, done 2026-11-30 16:09)
1. [x] `train_all.sh` (12:08–14:28): v6 reproduction 19/20, **v7 20/20** (iteration 600 also 20/20), Qwen3.5-9B 19/20. Then `train_q38_9b_v7.sh` (14:28–16:04): community Qwen3.8-9B distill 18/20. Qwen3.8-27B can't be trained on 32 GB. Details in `WORKLOG.md`.
2. [x] v7 passed the gate in-process and through oMLX (20/20), went live at 16:09, and the 7 web examples are 7/7 valid. Release `v7` published.
2b. [x] Three Qwen3.8-9B tuning rounds (16:35–22:24, `train_q38_round.sh`): r1 15/20, r2 19/20, **r3 20/20** (in-process and through oMLX), 7/7 web examples; live as `b2s-q38-r3` at 22:31. `b2s-v6` unpinned. Release `q38-r3` published.
3. [x] M6 timings recorded in `CLAUDE.md`.
3a. [x] **Decided 2026-12-01:** keep `b2s-v7` pinned as the instant rollback next to the live `b2s-q38-r3` (about 9 GB together, within the guard). Unpin it only if memory gets tight for the other sites. Keep **at most two pinned models**: the oMLX prefill ceiling is 14 GB, and three pinned (13.55 GB) made it reject every prompt. (`b2s-v6` was removed on 2026-12-01.)
3b. [x] Disk clean-up (2026-12-01): see "Done on 2026-12-01" below. `mlx-community/Qwen3.5-9B-MLX-4bit` stays: it shares its files with `Qwen3.5-9B-4bit`, which another project uses, so removing it frees nothing. **Keep `~/mlx-models/Qwen3.8-9B-Distill-MLX-4bit`: it is the live base model.**

## Boot without login (done 2026-11-30 09:52)
- [x] batch2stream runs as LaunchDaemons (`install_daemons.sh`, `b2s_service.sh`), because the SSH unlock doesn't log in.
- [x] Reboot test with only `ssh b2s-mini-unlock` passed (reboot 09:55, unlock about 10:04): with no login (`/dev/console` = root), all services and the tunnel came back by themselves, and the GPU read 19.3 TFLOPS.

## Phase 5 clean-up
4. [x] **Done 2026-12-01 (user ran it, verified over SSH):** `sudo bash ~/remove_b2s_fallback.sh` removed the two disabled units (`batch2stream-web`, `cloudflared-batch2stream`) and `/etc/cloudflared-batch2stream`; it leaves `/etc/cloudflared` (inventory) alone. Already done on 2026-12-01: `ollama rm batch2stream:v6-q8`, `~/batch2stream/` deleted (23 GB), `webapp/ubuntu/` trimmed to `cloudflared-batch2stream.yml`.
5. [x] Deleted 2026-12-01: `~/b2s-macmini-transfer` (1.9 GB) on the mini (the MacBook copy goes with the project removal on 2026-11-30). Everything in it is installed (tunnel credentials in `~/.cloudflared/` and `/etc/cloudflared-batch2stream/`, old adapters and `ckpt_eval/` in the repo, checksums checked on 2026-11-30), and the folder holds a spare copy of the tunnel credentials.
6. [x] Done 2026-12-01: the `gh` token is in the login keychain (`gh auth status` shows `(keyring)`; `hosts.yml` holds no token), and the mini is renamed from `PraponBs-Mac-Mini-M6` to `mac-mini-m6` (ComputerName "Mac mini M6"; Bonjour `mac-mini-m6.local`). SSH uses the IP, so nothing else changed.

## Develop on the Mac mini
7. [x] [`dev-on-macmini-plan.md`](dev-on-macmini-plan.md) (D1–D5 approved 2026-11-30): all steps done by 2026-12-01. Claude Code runs logged in on the mini, and the Phase 4 work, the Qwen3.8 rounds and the deploys all ran there.

## Low priority
12. [ ] **Before making the repo public:** replace `batch2stream.praponb.com` (README, `CLAUDE.md`) and `/Users/praponb` (launchd plists, `CLAUDE.md`, `webapp/macmini/` scripts) with placeholders.
13. **Known limits, nothing to do:**
    - `data_v3` to `data_v5` can't be regenerated; they were removed from the working tree on 2026-12-01 but stay in git history (`git checkout 427ec1a -- data_v5`).
    - The current `generate_dataset_10k.py` produces `data_v8`. `data_v7` is regenerated only by the generator version before the v8 change (`git show c7b8062:batch2streaming-mlx/generate_dataset_10k.py`), and it stays in the repo as files.
15. [ ] **Publish the v8 adapter:** its weights (`adapters_q38_9b_v8/adapters.safetensors`, 87 MB) exist only on the mini. Zip it and attach it to a GitHub Release (`q38-v8`), like `q38-r3`. The step 200–800 checkpoints in that folder (about 430 MB) can be deleted afterwards.
16. [ ] **Optional, next data round:** v8 still fails NF6 (writes an interval join as a temporal join when the right side sounds like a status/receipt table) and NS5 (uses `countDistinct` on a stream for an hourly window) on the new-pattern suite. A future `data_v9` could add more interval-join wording variants and more PySpark `COUNT(DISTINCT)` examples. Keep `benchmark_np.py` names and answers out of the data.
14. [ ] **Optional, no deadline:** decide whether to delete `~/b2s-archive/adapters/` on the mini (910 MB). It holds the 12 retired adapter folders (v1–v6, `v6_m6`, `q35_9b_v7`, `q38_9b_v7`, `q38_9b_r1`, `q38_9b_r2`), moved there on 2026-12-01, including the **only copy of the v6 weights**. Kept for now by the user's choice. Delete with `rm -rf ~/b2s-archive/adapters` once v6 and the old candidates are no longer wanted; it can't be undone.

## Done on 2026-12-01 (new-pattern suite and v8)
- New benchmark suite `--suite np` (`benchmark_np.py`, 20 cases; hand-written answers in `benchmark_np_reference.py` score 20/20). r3 scored **3/20**: it silently dropped HAVING/WHERE filters and forced session/sliding windows into tumbling ones (PR #15).
- `data_v8`: 6 new generators (Flink session window, window Top-N, interval join, non-windowed aggregation; PySpark session window, dedup) plus sliding PySpark windows, LEFT/two-dimension joins, and business filters / HAVING / CASE WHEN / COUNT(DISTINCT) / CTE / a second group key on the aggregations. 325 sampled answers (25 per pattern) are valid in Flink/Spark; no benchmark names leak.
- Round `v8` (`train_q38_round.sh v8`, r3 settings, 1000 iterations): the first run died at iteration 791 (07:40, Metal out of memory, 30 s after the Bionic app loaded a local LLM); the rerun ran 08:04–10:15 with Bionic closed. Final adapter: core **20/20**, np **17/20**; iteration 800: core 19/20 (HO12), np 18/20.
- **Deployed 10:15–10:24:** `b2s-q38-v8` registered pinned, `b2s-v7` unpinned (oMLX offline 6 s); through oMLX core **20/20**, np **18/20**; `B2S_MODEL_NAME=b2s-q38-v8` at 10:24:43; 7 web examples **7/7 valid** at 31.2 tok/s.

## Done on 2026-12-01 (clean-up)
- Mac mini, about 47 GB freed: the bf16 `empero-ai/Qwen3.8-9B-Distill` source (19.3 GB, `hf cache rm`); leftover Qwen3.8-27B files in the HF cache's shared store (16.1 GB); the step 200–800 checkpoints in every `adapters_*` folder (4.5 GB; each final `adapters.safetensors` stays); the checkpoint copies in `ckpt_eval/` (1.0 GB; reports stay); `~/b2s-macmini-transfer` (1.9 GB); `~/GitHub/Batch-to-Streaming-Converter.zip` (4.3 GB, a 2026-11-05 snapshot); smoke logs.
- Not touched: the other projects' models in the HF cache, including the unreferenced Qwen3.5-35B-A3B blobs (about 20 GB). Never run `hf cache prune`.
- oMLX: `b2s-v6` alias removed; `b2s-q38-r3` (live) and `b2s-v7` (rollback) stay pinned.
- Ubuntu: `batch2stream:v6-q8` and `~/batch2stream/` (23 GB) deleted; the sudo part is item 4.
- Project folders: the 12 retired adapter folders moved to `~/b2s-archive/adapters/`; `data_v3`–`data_v6` removed from the repo (in git history); empty checkpoint folders in `ckpt_eval/` removed (reports kept). Added `after-reboot.md`.
- Training configs: `lora_config_7b_v3.yaml`–`lora_config_7b_v6.yaml` and the retired 9B configs (`q35_9b_v7`, `q38_9b_v7`, `q38_9b_r1`, `q38_9b_r2`) removed (in git history: `git checkout d08ecc1 -- <file>`); `lora_config_7b_v7.yaml` (rollback) and `lora_config_q38_9b_r3.yaml` (live) stay. `~/b2s-archive/adapters/` is kept for now (the only copy of the v6 weights).
- Logs: only `train_7b_v7.log` (rollback) and `train_q38_9b_r3.log` / `train_q38_9b_r3_all.log` (live) are kept; the other 16 training and pipeline logs are in git history (`git checkout d08ecc1 -- <file>`), and the local logs in `ckpt_eval/` are deleted.
- Benchmark reports: only the live (r3) and rollback (v7) reports are kept, in-process and oMLX; the other 27 files are in git history (`git checkout 77ebf69 -- <file>`).
- GitHub: release `v6` deleted (the `v6` tag stays); `webapp/macmini/m2-versions/`, `webapp/macmini/prepare_transfer.sh` and all of `webapp/ubuntu/` except `cloudflared-batch2stream.yml` removed from the repo; smoke logs ignored.

## Done on 2026-11-30 (migration day)
- Phase 1: `setup.sh` on the mini (05:55–05:58 Bangkok), with oMLX 0.8.4, both base models and the `b2s-v6` alias. `pmset` set. FileVault stays **on**: unlock with `ssh b2s-mini-unlock`.
- Phase 2: v6 through oMLX scored 19/20 (only HO9), with outputs identical to the MacBook's. The 7 web examples were all valid. The memory test fails when Ollama's sql2pyspark model is loaded, so training always runs with the site offline. The reboot test passed.
- Phase 3: cutover at 08:34. One `darwin_arm64` connector; Ubuntu's batch2stream units are disabled.
- `line-bot.praponb.com` retired: DNS record deleted (to recreate: `cloudflared tunnel route dns <tunnel> line-bot.praponb.com`, plus a route in the tunnel config).
- `llama.cpp/` and `.venv-gguf` deleted from the MacBook, and the mini's copy of `llama.cpp/` (634 MB) too.
- Docs: `CLAUDE.md` and `README.md` rewritten for the Mac mini and oMLX.
- Closed by the migration: slow serving on the Ubuntu CPU (2.4 → about 35 tok/s), and Ubuntu's Ollama swapping between batch2stream and sql2pyspark.

## Done on 2026-10-12
- Mac mini migration plan and scripts (commits `2066ecd`, `b015a21`).
- `prepare_transfer.sh` run. The `v6` release check passed, and `~/b2s-macmini-transfer` (1.9 GB) is ready.
- Cleanup: the old 3B fused model and GGUF (8.9 GB) deleted, and the v1/v2 scripts and datasets removed from git (commit `54f062e`).

## Done on 2026-10-13
- `PENDING.md` committed and pushed (`ab6665c`). Nothing else is in progress.

## Done on 2026-11-30
- Migration plan revised for oMLX, Qwen 3.5 and a terminal-only setup (`macmini-m6-migration.md`).
- oMLX serving: `webapp/run_model.sh`, `webapp/serving.env`, `webapp/macmini/omlx_settings.py`, `webapp/macmini/deploy_model.sh`, oMLX install in `setup.sh`. The web app passes `chat_template_kwargs` and strips `<think>` blocks.
- `benchmark.py --api-url/--api-model` (benchmark what oMLX serves) and `--no-thinking`.
- Qwen 3.5: `lora_config_q35_9b_v7.yaml` and `webapp/macmini/train_q35_v7.sh`. The chat template was checked: `data_v7` trains in the same format that serving uses with thinking off.

## Done on 2026-10-22
- v7 data for HO9: `generate_dataset_10k.py` now varies the stream-join SELECT, `data_v7/` is generated, and `lora_config_7b_v7.yaml` is written. Not trained yet; that waits for the mini.
- `webapp/macmini/train_v6_v7.sh` (v6 reproduction + v7 training in one `nohup` job) and `webapp/macmini/m2-versions/` (the M2's exact package versions, a fallback if v6 doesn't reproduce).

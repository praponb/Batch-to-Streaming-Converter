# Pending items

Status as of 2026-11-30. **batch2stream.praponb.com is served from the Mac mini with oMLX** (cutover at 08:34 Bangkok). Phase 4 training is running. Migration details are in [`macmini-m6-migration.md`](macmini-m6-migration.md), scripts in [`webapp/macmini/`](webapp/macmini/README.md), and history in [`WORKLOG.md`](WORKLOG.md).

## Training on the Mac mini (Phase 4, running since 2026-11-30 08:43)
1. [ ] `webapp/macmini/train_all.sh` (site offline for the run): v6 reproduction (`adapters_7b_v6_m6`), v7 (`adapters_7b_v7`, fix for HO9), and the Qwen3.5-9B candidate (`adapters_q35_9b_v7`), each benchmarked with its iteration-600 checkpoint.
2. [ ] Apply the deploy gate to the summaries. If a candidate passes the gate in-process and again through oMLX, deploy it with `webapp/macmini/deploy_model.sh` (the user pre-approved this on 2026-11-30). If both pass, take the higher score; on a tie, v7.
3. [ ] Record the M6 timings for Qwen3.5-9B in `CLAUDE.md`.

## Phase 5 clean-up
4. [ ] **About 2026-12-07:** remove the Ubuntu fallback (`ollama rm batch2stream:v6-q8`, delete `~/batch2stream/`, about 25 GB). Afterwards, `webapp/ubuntu/` only needs `cloudflared-batch2stream.yml` (the shared tunnel config).
5. [ ] Optional: rename the mini (`PraponBs-Mac-Mini-M6`), and move its `gh` token from `~/.config/gh/hosts.yml` into the keychain (`gh auth login` at the mini's screen).

## Develop on the Mac mini
6. [ ] Review [`dev-on-macmini-plan.md`](dev-on-macmini-plan.md) (draft: decisions D1–D5), then run it after Phase 4.

## Low priority
12. [ ] **Before making the repo public:** replace `batch2stream.praponb.com` (README, `CLAUDE.md`) and `/Users/praponb` (launchd plists, `CLAUDE.md`, `webapp/macmini/` scripts) with placeholders.
13. **Known limits, nothing to do:**
    - `data_v3` to `data_v5` can't be regenerated, but the files are kept.
    - The old adapters (`adapters_3b`, `adapters_7b`, `adapters_7b_v2`) still have the v1/v2 bugs. They're kept for reference only.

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

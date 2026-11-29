# Pending items

Status as of 2026-11-30. The plan now serves with **oMLX**, adds a **Qwen3.5-9B** candidate, and runs the whole migration from the terminal (only macOS Setup Assistant needs a screen). The code changes for it are done. Resume with items 1–3 when the Mac mini is set up. The v7 data is already prepared (item 9). Migration details are in [`macmini-m6-migration.md`](macmini-m6-migration.md), scripts in [`webapp/macmini/`](webapp/macmini/README.md), and history in [`WORKLOG.md`](WORKLOG.md).

## Decide before setup day
1. [ ] **FileVault:** on (someone unlocks the disk by hand after a reboot or power cut) or off with automatic login (the site comes back by itself; recommended).
2. [ ] **`line-bot.praponb.com`:** restore it on the Mac mini or retire it. It has returned 404 since the Ubuntu cutover on 2026-10-05.

## Mac mini migration (when it arrives)
3. [ ] **Phase 1, setup:** Setup Assistant + turn on SSH at the screen, then over SSH: macOS settings, Homebrew, `gh` login from the MacBook's token, `rsync` `~/b2s-macmini-transfer` across, clone the repo, run `webapp/macmini/setup.sh` (installs oMLX 0.8.4 and registers `b2s-v6`).
4. [ ] **Phase 2, verify:** v6 served by oMLX (`benchmark.py --api-url … --api-model b2s-v6`) must score 19/20 with only HO9 failing. All 7 web examples must pass. Run the memory test with training and serving at the same time.
5. [ ] **Phase 3, cutover:** `webapp/macmini/cutover.sh`.
6. [ ] **Phase 5, about a week later:** update `CLAUDE.md`, `README.md` and `WORKLOG.md` for the new setup. Remove `llama.cpp/` and `.venv-gguf` from the MacBook. Remove the batch2stream model from Ubuntu.

## Training on the Mac mini (after the migration)
7. [ ] Re-measure training and benchmark timings on the M6.
8. [ ] Retrain v6 on the mini (`--adapter-path ./adapters_7b_v6_m6`) and check it still scores 19/20.
9. [ ] **v7 to fix HO9**, the stream-to-stream join that selects a non-key column with no time columns. The data is ready (2026-10-22): `data_v7/` and `lora_config_7b_v7.yaml`. What's left: on the mini, run `nohup ./webapp/macmini/train_v6_v7.sh > train_v6_v7.log 2>&1 &` (covers items 8 and 9), then apply the deploy gate to its summary.
9b. [ ] **Qwen3.5-9B candidate** on the same data (`lora_config_q35_9b_v7.yaml`): after item 9, run `nohup ./webapp/macmini/train_q35_v7.sh > train_q35_v7.log 2>&1 &`. Deploy the better of v7 and Qwen 3.5 only if it passes the gate, with `webapp/macmini/deploy_model.sh`.

## Fixed by the migration (no model work needed)
10. [ ] Slow serving on the Ubuntu CPU (about 2.4 tok/s).
11. [ ] Ubuntu's Ollama swapping memory between batch2stream and the `sql2pyspark` models.

## Low priority
12. [ ] **Before making the repo public:** replace `batch2stream.praponb.com` (README, `CLAUDE.md`) and `/Users/praponb` (launchd plists, `CLAUDE.md`, `webapp/macmini/` scripts) with placeholders.
13. **Known limits, nothing to do:**
    - `data_v3` to `data_v5` can't be regenerated, but the files are kept.
    - The old adapters (`adapters_3b`, `adapters_7b`, `adapters_7b_v2`) still have the v1/v2 bugs. They're kept for reference only.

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

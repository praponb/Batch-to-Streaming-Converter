# Migration: Ubuntu → Mac mini (M6, 32 GB)

The Mac mini becomes the serving **and** training host. It serves with **oMLX**: the 4-bit base model with the LoRA adapter applied unmerged, which is the same math as the `mlx_lm.server` setup that scored 19/20. No GGUF and no merge are needed. Everything after macOS Setup Assistant runs from the terminal over SSH. The Ubuntu server goes back to `inventory` and `sql2pyspark` only.

**The full plan, with the commands for each phase, is in [`../../macmini-m6-migration.md`](../../macmini-m6-migration.md).** This file lists the scripts.

| File | Runs on | What it does |
|---|---|---|
| `prepare_transfer.sh` | MacBook M2 | Phase 0: collects tunnel credentials, `cert.pem`, old adapters and `ckpt_eval/` into `~/b2s-macmini-transfer`. Copy it across with `rsync` over SSH, never git or cloud. Verifies the `v6` release matches the live adapter. |
| `setup.sh` | Mac mini | Phase 1: Homebrew packages, `.venv`, `.venv-validate`, `.venv-omlx` (oMLX wheel pinned by sha256, native kernels and flags checked), v6 adapter from the release, both base models, the `b2s-v6` alias, LaunchAgents (not loaded), `pmset`. Safe to re-run. |
| `cutover.sh` | Mac mini | Phase 3: starts oMLX and the web app, adds the Mac mini connector, then asks before it disables batch2stream on Ubuntu. Rollback is at the top of the file. |
| `com.praponb.cloudflared-batch2stream.plist` | Mac mini | LaunchDaemon for the tunnel connector. It reads `/etc/cloudflared-batch2stream/config.yml`, which `cutover.sh` installs from `webapp/ubuntu/cloudflared-batch2stream.yml`, so both hosts run the identical config. |
| `omlx_settings.py` | Mac mini | Registers the models oMLX serves: `models/<base>-<alias>` (symlink to the base model in the HF cache) plus its entry in `~/.omlx/model_settings.json` (alias, adapter, pinned, thinking). `add`, `remove`, `list`. Run it while oMLX is stopped. |
| `deploy_model.sh` | Mac mini | Deploys an adapter that passed the gate: registers its alias and restarts oMLX (~1 min offline), benchmarks it through the oMLX API, then asks before switching `B2S_MODEL_NAME` in `webapp/serving.env`. |
| `train_v6_v7.sh` | Mac mini | Phase 4a: retrains v6 as `adapters_7b_v6_m6` and stops if it fails a case that v6 passed on the M2; then trains v7 from `data_v7`, benchmarks it and its iteration-600 checkpoint, and prints a summary. Deploys nothing. Run with `nohup`; `UNLOAD_MODEL=1` takes the model agent down during training and always reloads it. |
| `train_q35_v7.sh` | Mac mini | Phase 4b: smoke test, then trains Qwen3.5-9B on `data_v7` (`lora_config_q35_9b_v7.yaml`), benchmarks it and its iteration-600 checkpoint with thinking off, and prints a summary against v6 and v7. Same `nohup` / `UNLOAD_MODEL` usage. |
| `m2-versions/` | Mac mini | Exact package versions of `.venv` and `.venv-validate` on the M2 that produced v6's 19/20. Install from them only if v6 doesn't reproduce with the latest mlx (commands at the top of each file). |

Related files outside this folder: `webapp/run_model.sh` (starts oMLX on 127.0.0.1:8080), `webapp/run_web.sh` and `webapp/serving.env` (the alias the web app uses), and `benchmark.py --api-url` (benchmarks what oMLX serves).

## Open decisions

- **FileVault:** on (someone unlocks the disk after a reboot before the site returns) or off with automatic login (the site returns by itself; recommended). See Phase 1 step 4 of the plan.
- **`line-bot.praponb.com`:** it has returned 404 since the 2026-10-05 cutover because the shared config has no route for it. To restore it, add the route to `webapp/ubuntu/cloudflared-batch2stream.yml` and run the service on the Mac mini. The M2's tunnel daemon (`/Library/LaunchDaemons/com.cloudflare.cloudflared.plist`) must stay unloaded: its `~/.cloudflared/config.yml` uses the same tunnel with a **different** config.

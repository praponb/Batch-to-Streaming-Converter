# Migration: Ubuntu → Mac mini (M6, 32 GB)

The Mac mini becomes the serving **and** training host. It serves `adapters_7b_v6` with MLX (`mlx_lm.server`), the same setup that scored 19/20, so no GGUF conversion is needed. The Ubuntu server goes back to `inventory` and `sql2pyspark` only, which closes the "slow CPU serving" and "shared Ollama RAM" open items. Training (~10.2 GB peak on the M2) plus serving (~4.8 GB) should fit in 32 GB, so retrains may no longer take the site offline. Phase 2 measures this.

| File | Runs on | Phase |
|---|---|---|
| `prepare_transfer.sh` | MacBook M2 | 0: collects tunnel credentials, `cert.pem`, old adapters and `ckpt_eval/` into `~/b2s-macmini-transfer` (move by AirDrop/USB, never git). Verifies the `v6` release matches the live adapter. |
| `setup.sh` | Mac mini | 1: Homebrew packages, `.venv`, `.venv-validate`, v6 adapter from the release, base model, LaunchAgents (not loaded), `pmset`. Safe to re-run. |
| `cutover.sh` | Mac mini | 3: starts model and web, adds the Mac mini connector, then disables batch2stream on Ubuntu. Rollback is at the top of the file. |
| `com.praponb.cloudflared-batch2stream.plist` | Mac mini | LaunchDaemon for the tunnel connector. It reads `/etc/cloudflared-batch2stream/config.yml`, which `cutover.sh` installs from `webapp/ubuntu/cloudflared-batch2stream.yml`, so both hosts run the identical config. |
| `train_v6_v7.sh` | Mac mini | After Phase 2: retrains v6 as `adapters_7b_v6_m6` and stops if it fails a case that v6 passed on the M2; then trains v7 from `data_v7`, benchmarks it and its iteration-600 checkpoint, and prints a score summary. Deploys nothing. Run with `nohup`; `UNLOAD_MODEL=1` takes the model agent down during training and always reloads it. Safe to re-run. |
| `m2-versions/` | Mac mini | Exact package versions of `.venv` and `.venv-validate` on the M2 that produced v6's 19/20. Install from them only if v6 doesn't reproduce with the latest mlx (commands at the top of each file). |

## Phase 1: setup (site stays on Ubuntu)

At the keyboard: update macOS, sign in as user `praponb`, use wired Ethernet, reserve a fixed IP in the router, and enable System Settings → General → Sharing → Remote Login. Add the M2's SSH key to `~/.ssh/authorized_keys`, and add the mini's key to Ubuntu (`ssh-copy-id prapon@192.168.1.49`), because `cutover.sh` uses SSH. Then follow the header of `setup.sh`.

**Not decided yet: FileVault.** With FileVault on, someone has to unlock the disk after a reboot or power cut before anything starts. With FileVault off and automatic login, the site comes back by itself. `setup.sh` doesn't change it. The model and web services are LaunchAgents, so they need a logged-in session either way.

## Phase 2: verify (gate before cutover)

```zsh
cd ~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
# 1. Benchmark: must be 19/20 and fail only HO9 (new mlx/chip can change outputs)
HF_HUB_OFFLINE=1 .venv/bin/python benchmark.py --adapter ./adapters_7b_v6 --report benchmark_report_v6_macmini.md

# 2. Web app on localhost (no tunnel yet)
launchctl load -w ~/Library/LaunchAgents/com.praponb.batch2stream-{model,web}.plist
curl -s -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health     # {"model":"ok",...}
B2S_REQUIRE_ACCESS=0 .venv/bin/uvicorn webapp.app:app --port 8101   # browser: http://127.0.0.1:8101
#    Run all 7 examples, then check the outputs with validate_streaming.py: must be 7/7. Note tok/s.

# 3. Can training run next to serving? 20 iterations into a throwaway folder, while a conversion runs
HF_HUB_OFFLINE=1 .venv/bin/mlx_lm.lora --config lora_config_7b_v6.yaml --iters 20 \
  --adapter-path /tmp/b2s-memtest     # watch "Peak mem" and Activity Monitor → Memory Pressure
```

Keep `--adapter-path` in step 3, or the test overwrites `adapters_7b_v6`.

## Phase 3: cutover

`./webapp/macmini/cutover.sh`. Both connectors run for a short time with the identical config. The script asks before it disables batch2stream on Ubuntu, and it never touches Ubuntu's `ollama` or `cloudflared.service` (inventory-tunnel). Ubuntu keeps `batch2stream:v6-q8` for rollback.

## Phase 4: about a week later

- Update `CLAUDE.md` (host, after-reboot checks, step 5 of the retraining workflow), `WORKLOG.md` and `README.md`.
- When Ubuntu is no longer needed as a fallback: `ollama rm batch2stream:v6-q8` and delete `~/batch2stream/model/` there (~25 GB).
- The M2's tunnel daemon (`/Library/LaunchDaemons/com.cloudflare.cloudflared.plist`) must stay unloaded. Its `~/.cloudflared/config.yml` uses the same tunnel but a **different** config (it also routes `line-bot.praponb.com`).

**Not decided yet: `line-bot.praponb.com`.** It has returned 404 since the 2026-10-05 cutover because the Ubuntu config has no route for it. To restore it, add the route to `webapp/ubuntu/cloudflared-batch2stream.yml` (the shared config) and run the service on the Mac mini.

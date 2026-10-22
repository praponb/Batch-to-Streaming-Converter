# Mac mini M6 migration

Plan for moving batch2stream to a Mac mini (M6, 32 GB, arriving on 2026-11-01). The Mac mini becomes the host for **serving and training**. The scripts and their exact commands are in [`webapp/macmini/README.md`](webapp/macmini/README.md). This document covers the why, the checklist, and how training works once the mini is in place.

## Target state

| | Today | After migration |
|---|---|---|
| Serving | Ubuntu (192.168.1.49), Ollama `batch2stream:v6-q8`, CPU, ~2.4 tok/s | Mac mini, `mlx_lm.server` + `adapters_7b_v6`, GPU (M2 was ~15 tok/s) |
| Training | MacBook Air M2 16 GB (no serving alongside: 16 GB holds only one) | Mac mini 32 GB, ideally while the site keeps serving |
| Deploying a new adapter | fuse → GGUF f16 → 15 GB rsync → Q8_0 → `ollama create` → 50 min benchmark | point `run_model.sh` at the new adapter and restart one LaunchAgent |
| Ubuntu | batch2stream + inventory + sql2pyspark | inventory + sql2pyspark only (standby for rollback during Phase 4) |
| MacBook M2 | training | dev only |

This also closes two open items without retraining: slow CPU serving and Q8_0 swapping with `sql2pyspark` in Ubuntu's 13 GB.

## Checklist

### Phase 0: before the mini arrives (done 2026-10-12)
- [x] Scripts in `webapp/macmini/` (commit `2066ecd`).
- [x] Removed v1/v2 prototype files (commit `54f062e`).
- [x] `prepare_transfer.sh` copied tunnel credentials, `cert.pem`, old adapters and `ckpt_eval/` to `~/b2s-macmini-transfer` (1.9 GB).
- [x] `prepare_transfer.sh` release check passed: the `v6` zip matches its sha256 and `adapters_7b_v6/adapters.safetensors`.
- [ ] Decide on FileVault: on (someone unlocks the disk after a reboot or power cut before the site returns) or off with automatic login (the site returns by itself).
- [ ] Decide on `line-bot.praponb.com`: restore or retire. It has returned 404 since the 2026-10-05 Ubuntu cutover.

### Phase 1: setup day (site stays on Ubuntu)
- [ ] macOS update, user `praponb`, wired Ethernet, reserved IP, Remote Login on, SSH keys both ways (M2 → mini, mini → Ubuntu).
- [ ] Clone to `~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx` on `b_pbv_main`. Copy `~/b2s-macmini-transfer` across by AirDrop/USB.
- [ ] `./webapp/macmini/setup.sh`

### Phase 2: verify (gate before cutover)
- [ ] `benchmark.py` on v6 scores **19/20 and fails only HO9**. A newer mlx or the new chip can change outputs. If the score differs, stop and compare `benchmark_report_v6_macmini.outputs.json` with `benchmark_report_v6.outputs.json` before going further.
- [ ] 7/7 web app examples valid in `validate_streaming.py`. Record tok/s.
- [ ] 20-iteration training test while serving: record peak memory and memory pressure. The result decides the training mode below.

### Phase 3: cutover (~15 min, no downtime)
- [ ] `./webapp/macmini/cutover.sh` (asks before it disables batch2stream on Ubuntu).
- [ ] One `darwin_arm64` connector, the site returns 302, a real conversion works through Access, and `inventory.praponb.com` still returns 200.

### Phase 4: about a week later
- [ ] Update `CLAUDE.md`: header, Current state, Environments (mlx versions on the mini), retraining workflow (the section below replaces steps 5 and 8), after-reboot checks (below), and Ubuntu as standby.
- [ ] Update `README.md` (web app section, hardware table) and `WORKLOG.md`.
- [ ] Remove `llama.cpp/` and `.venv-gguf` from the M2. On Ubuntu: `ollama rm batch2stream:v6-q8` and delete `~/batch2stream/model/` (~25 GB).
- [ ] Keep the M2's `/Library/LaunchDaemons/com.cloudflare.cloudflared.plist` unloaded. Its config is different from the shared one.

## Training on the Mac mini

The workflow in `CLAUDE.md` stays the same (data → validate a sample → held-out grep → config → `nohup` pipeline → compare → deploy). These parts change:

**1. Re-measure first.** The M2 numbers (6.3–7 s per iteration, about 1 h 25 min for 800 iterations, about 8 min per benchmark) don't carry over. Take the new ones from the Phase 2 training test and the first full run, and update the Timings line in `CLAUDE.md`.

`webapp/macmini/train_v6_v7.sh` runs points 2, 3 (with `UNLOAD_MODEL=1`), 5 and 6 below in one `nohup` job.

**2. Reproduce v6 before v7 (recommended).** Train `lora_config_7b_v6.yaml` into `adapters_7b_v6_m6` (pass `--adapter-path`; never overwrite `adapters_7b_v6`) and benchmark it. If it scores 19/20, the new mlx and hardware train the same way, and any v7 change can be put down to the data. If it doesn't, that's a toolchain difference to understand before v7. The M2's exact package versions are in `webapp/macmini/m2-versions/` for that comparison.

**3. Training mode, decided by the Phase 2 memory test.** On the M2, training peaked at about 10.2 GB and serving uses about 4.8 GB, so together they should fit in 32 GB.
- **Memory pressure stays green: train while serving.** Conversions get slower during training because both share the GPU, but the site stays up. Avoid running a benchmark at the same time as training, because each loads its own copy of the model.
- **Pressure turns yellow or red: unload the model agent during training** (`launchctl unload ~/Library/LaunchAgents/com.praponb.batch2stream-model.plist`). The site is offline during that time, as it was on the M2, so confirm with the user first. Have the pipeline load it again at the end, including when training fails.

**4. Keep the settings until v7 is settled.** 32 GB allows a larger `batch_size`, more LoRA layers or a longer `max_seq_length`, but changing them at the same time as the data makes the results impossible to compare. Change data first, then try hyperparameters as a separate experiment.

**5. Detached runs still apply.** Claude Code background tasks are killed after 2 hours, so start the pipeline with `nohup`. The `CLAUDE.md` pipeline script works unchanged because the repo path is the same.

**6. Deploy gate, unchanged.** Deploy only if the new adapter scores higher **and** has no regressions on the same suite. Also benchmark the iteration-600 checkpoint. There's no quantization step anymore: the benchmarked MLX adapter is exactly what gets served.

**7. Deploying an adapter on the mini:**
```zsh
# 1. Point the model server at the new adapter (also update the name in webapp/static/index.html)
sed -i '' 's|--adapter-path ./adapters_7b_v6|--adapter-path ./adapters_7b_vN|' webapp/run_model.sh
# 2. Restart the model agent (~30 s while the model loads; the web app reports "offline" meanwhile)
launchctl kickstart -k gui/$(id -u)/com.praponb.batch2stream-model
# 3. Check
curl -s -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health   # {"model":"ok",...}
```
Then run the 7 web app examples, publish the adapter as a GitHub Release `vN` (zip with sha256, like `v6`), and commit. Rollback means putting `adapters_7b_v6` back in `run_model.sh` and kickstarting again.

**8. Next training job: v7 for HO9** (the stream-to-stream join that selects a non-key column without time columns). The data is ready: `data_v7/` (stream-join examples with varied SELECT columns) and `lora_config_7b_v7.yaml`, both from 2026-10-22. Train from scratch with the pipeline. See `WORKLOG.md`.

## After a reboot, check (Mac mini)

```zsh
launchctl list | grep batch2stream                                                   # model + web, PID present
sudo launchctl list | grep cloudflared-batch2stream                                   # tunnel daemon
curl -s -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health      # {"model":"ok",...}
cloudflared tunnel info batch2stream                                                  # exactly one connector, darwin_arm64
curl -s -o /dev/null -w '%{http_code}\n' https://batch2stream.praponb.com/           # 302 (Access login)
```

The model and web services are LaunchAgents, so they only start once `praponb` is logged in (automatic login, or a FileVault unlock at the keyboard).

## Rollback

Until Phase 4 removes the Q8 model, Ubuntu can take the site back in a few minutes. The steps are at the top of `webapp/macmini/cutover.sh`: re-enable `batch2stream-web` and `cloudflared-batch2stream` on Ubuntu, unload the mini's tunnel daemon, and check that `cloudflared tunnel info batch2stream` shows one `linux_amd64` connector.

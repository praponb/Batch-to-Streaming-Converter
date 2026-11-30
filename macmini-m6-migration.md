# Mac mini M6 migration (terminal-only, oMLX, Qwen 3.5)

Plan for moving batch2stream to a Mac mini (M6, 32 GB). Revised on 2026-11-29/30: serving moves to **oMLX** instead of `mlx_lm.server`, **Qwen3.5-9B** is the next base model to try, and every step after the first boot runs in Terminal. The scripts are in [`webapp/macmini/`](webapp/macmini/README.md). The plan before this revision (`mlx_lm.server` + adapter) is in git history at `4872bdc`.

## Requirements this plan follows

1. The project runs on the Mac mini M6 (32 GB), for both serving and training.
2. Serving uses **oMLX**.
3. The model moves to **Qwen 3.5** once a Qwen 3.5 adapter beats the live model (the [deploy gate](#deploy-gate)).
4. The migration is done **from the terminal only**.
5. The site never goes down without warning. Ubuntu stays live until the mini passes every gate, and stays available for rollback for a week after.

## Can it all be done from the terminal?

**Yes, except the first 10 minutes.** macOS Setup Assistant (language, network, creating the user account) runs only on the mini's own screen, so connect a monitor and keyboard once. After that, every step runs from the MacBook over SSH.

| Step | Terminal command | Notes |
|---|---|---|
| First boot, create user `praponb` | none (Setup Assistant) | The only screen step. Skip Apple ID and Siri. |
| Turn on SSH | `sudo launchctl load -w /System/Library/LaunchDaemons/ssh.plist` | Typed once in Terminal on the mini. Fallback: `sudo systemsetup -setremotelogin on`. If both fail, use System Settings → General → Sharing → Remote Login. |
| macOS updates | `softwareupdate -l`, `sudo softwareupdate -i -a -R` | |
| Hostname | `scutil --set` | |
| Fixed IP | not needed | The Cloudflare tunnel is outbound-only, and SSH can use `b2s-mini.local`. |
| FileVault | `fdesetup status`, `ssh b2s-mini-unlock` | Decided 2026-11-30: stays **on**. After a reboot, unlock the disk over pre-boot SSH. See [Phase 1](#phase-1-setup-site-stays-on-ubuntu-15-h) step 4 and the Phase 2 reboot test. |
| Homebrew | `NONINTERACTIVE=1` installer | Installs the Command Line Tools (and git) too. |
| GitHub login | `gh auth token \| ssh b2s-mini gh auth login --with-token` | Reuses the MacBook's login with no browser. The token only travels over SSH on your LAN. |
| Move credentials | `rsync` over SSH | Replaces AirDrop/USB. Never git or cloud. |
| oMLX | `setup.sh`: pinned wheel from the GitHub Release, checked by sha256, into `.venv-omlx` | The wheel ships the native kernels Qwen 3.5 needs prebuilt, so no Xcode, no DMG and no app bundle. |
| Models | `hf download` | |
| Services | `launchctl` | Same LaunchAgents as before. |
| Tunnel cutover | `cutover.sh` | Uses the transferred tunnel credentials, so no browser login. |

## Target state

| | Today | After migration |
|---|---|---|
| Serving | Ubuntu, Ollama `batch2stream:v6-q8`, CPU, ~2.4 tok/s | Mac mini, **oMLX** 0.8.4: 4-bit base + `adapters_7b_v6` applied unmerged, on GPU |
| Training | MacBook Air M2 16 GB, site must be offline | Mac mini 32 GB, ideally while the site stays up |
| Deploying a model | fuse → GGUF → 15 GB rsync → Q8_0 → `ollama create` → 50 min benchmark | `deploy_model.sh`: register the adapter in oMLX → benchmark through the oMLX API → confirm → switch the web app |
| Rollback between models | rebuild the old GGUF | one line in `webapp/serving.env` + restart the web agent (~2 s) |
| Ubuntu | batch2stream + inventory + sql2pyspark | inventory + sql2pyspark only, standby for rollback for a week |
| MacBook M2 | training | development only |

### How serving works with oMLX

- **The adapter is served unmerged.** oMLX 0.8.4 has a per-model `lora_adapter` setting. It reads mlx-lm adapters and wraps each projection as base(x) + LoRA(x) on top of the 4-bit base, without merging into the quantized weights. That is the same math as `mlx_lm.server --adapter-path`, which scored 19/20 on the M2. So there's no fuse or quantize step, and it uses less memory than a merged 8-bit model. (The oMLX README doesn't mention this; it's in the source: `omlx/lora_adapters.py`, `ModelSettings.lora_adapter`.)
- **Each served model is an alias.** `webapp/macmini/omlx_settings.py` creates `models/<base>-<alias>`, a symlink to the base model in the HF cache, and writes its settings to `~/.omlx/model_settings.json`: API alias (`b2s-v6`), adapter path, pinned (preloaded and kept loaded), and `enable_thinking: false` for Qwen 3.5. Several aliases can share one base, so a candidate can be benchmarked through oMLX while the live alias keeps serving.
- **Same port, same LaunchAgent.** oMLX listens on 127.0.0.1:**8080** through `webapp/run_model.sh` and `com.praponb.batch2stream-model`, as `mlx_lm.server` did. `cutover.sh` and the after-reboot checks still work. oMLX's `/health` returns 503 until the pinned models have loaded.
- **`webapp/serving.env`** holds what the web app sends: `B2S_MODEL_NAME` (the alias), `B2S_CHAT_TEMPLATE_KWARGS={"enable_thinking": false}` (ignored by Qwen2.5's template, needed for Qwen 3.5) and `B2S_READ_TIMEOUT`. As a safeguard, `app.py` also strips a leading `<think>…</think>` block from the stream.
- **oMLX flags** (`run_model.sh`): `--headless`, `--max-concurrent-requests 2`, `--memory-guard-gb 14` (oMLX's own memory ceiling, leaving room for training; override with `B2S_OMLX_MEMORY_GB`), and `--no-cache` (no SSD prefix cache: prompts are short and unique, and switching adapters can't then reuse a stale cache).
- **oMLX version: 0.8.4** (released 2026-11-26), pinned by sha256 in `setup.sh`. It lives in its own `.venv-omlx` (Python 3.13), because oMLX pins its own `mlx` 0.32.5 and an `mlx-lm` commit. `.venv` keeps the latest `mlx-lm` for training. `setup.sh` checks that all native kernels load and that `omlx serve` has the flags `run_model.sh` uses.
- **The gate tests what's served.** `benchmark.py --api-url http://127.0.0.1:8080 --api-model <alias>` generates through oMLX, then validates as usual.

### What changes for Qwen 3.5

- **This is a retrain, not a conversion.** The v6/v7 adapters only work with Qwen2.5-Coder-7B. `lora_config_q35_9b_v7.yaml` trains `mlx-community/Qwen3.5-9B-MLX-4bit` from scratch on `data_v7/` with the same settings as v7, so the comparison is fair.
- **Model choice: 9B.** 35B-A3B leaves too little memory to train next to serving, and 4B is likely weaker than the current 7B. The 9B has 32 layers (3 Gated DeltaNet linear-attention layers to every full-attention layer). `num_layers: 16` puts LoRA on the last 16, as v7 does on 16 of 28.
- **The data can stay as it is (checked 2026-11-30).** `data_v7` uses the `messages` format, and `mlx_lm.lora` renders every answer as `<think>\n\n</think>\n\n` + answer. That matches the serving prompt with `enable_thinking=false` exactly. The prompt mask stops a few tokens before that empty think block, so it gets trained too, which only teaches the model to leave it empty.
- **Thinking stays off everywhere:** `benchmark.py --no-thinking`, `enable_thinking: false` in the oMLX alias settings, `B2S_CHAT_TEMPLATE_KWARGS`, and `<think>` stripping in the web app and benchmark (the benchmark prints a warning if it ever happens).
- **Tooling:** the local `mlx_lm` 0.32.0 already has the `qwen3_5` model code, and `setup.sh` stops if the mini's version doesn't. `train_q35_v7.sh` begins with a 20-iteration smoke test.

## Phase 0: on the MacBook

- [x] `prepare_transfer.sh` filled `~/b2s-macmini-transfer` (tunnel credentials, `cert.pem`, old adapters, `ckpt_eval/`) and checked the `v6` release (2026-10-12).
- [x] Code changes for oMLX and Qwen 3.5 (2026-11-30): `webapp/run_model.sh`, `webapp/run_web.sh`, `webapp/serving.env`, `webapp/app.py`, `benchmark.py`, `webapp/macmini/{setup,cutover,deploy_model,train_q35_v7}.sh`, `webapp/macmini/omlx_settings.py`, `lora_config_q35_9b_v7.yaml`, `.gitignore`.
- [ ] Re-run `./webapp/macmini/prepare_transfer.sh` if anything in the transfer folder changed.

## Phase 1: setup (site stays on Ubuntu, ~1.5 h)

**1. At the mini's screen, once (~10 min):** complete Setup Assistant with user `praponb`, plug in Ethernet, open Terminal and run:
```zsh
sudo launchctl load -w /System/Library/LaunchDaemons/ssh.plist
```

**2. From the MacBook, connect over SSH:**
```zsh
ssh-copy-id praponb@<name>.local          # the computer name shown in Setup Assistant
cat >> ~/.ssh/config <<'EOF'
Host b2s-mini
  HostName b2s-mini.local
  User praponb
EOF
```

**3. On the mini (`ssh praponb@<name>.local`): base system.**
```zsh
sudo scutil --set ComputerName b2s-mini; sudo scutil --set LocalHostName b2s-mini; sudo scutil --set HostName b2s-mini
softwareupdate -l && sudo softwareupdate -i -a -R             # reboots if needed; reconnect with: ssh b2s-mini
NONINTERACTIVE=1 /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
echo 'eval "$(/opt/homebrew/bin/brew shellenv)"' >> ~/.zprofile && eval "$(/opt/homebrew/bin/brew shellenv)"
brew install gh
ssh-keygen -t ed25519 -N '' -f ~/.ssh/id_ed25519 && ssh-copy-id prapon@192.168.1.49   # cutover.sh uses SSH to Ubuntu
```

**4. FileVault: stays on (decided 2026-11-30).** After every reboot or power cut, the site stays down until someone unlocks the disk. From the MacBook, run `ssh b2s-mini-unlock` and enter the mini's password. That alias in `~/.ssh/config` uses the pre-boot host key in `~/.ssh/known_hosts_macmini_preboot` and the IP 192.168.1.50, because mDNS isn't up before boot. The mini's other services (Ollama, sql2pyspark, metalsql) are LaunchDaemons with `UserName praponb`, so they start once the disk is unlocked. batch2stream's model and web services are LaunchAgents, so they need `praponb` logged in. The Phase 2 reboot test checks that an SSH unlock also does that login.

**5. From the MacBook: GitHub login and credentials.** No browser and no AirDrop.
```zsh
gh auth token | ssh b2s-mini '/opt/homebrew/bin/gh auth login --with-token'
rsync -a ~/b2s-macmini-transfer/ b2s-mini:b2s-macmini-transfer/
```

**6. On the mini: clone the repo and run setup.**
```zsh
gh repo clone praponb/Batch-to-Streaming-Converter ~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx -- -b b_pbv_main
cd ~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
./webapp/macmini/setup.sh
```
`setup.sh` installs the brew packages, `.venv`, `.venv-validate` and `.venv-omlx` (with the oMLX checks), the v6 adapter from the release, both base models (Qwen2.5 4 GB, Qwen3.5-9B 6 GB), the tunnel credentials, the `b2s-v6` alias, the LaunchAgents (not loaded yet) and `pmset`. It's safe to re-run.

## Phase 2: verify (gate before cutover, ~1.5 h)

```zsh
cd ~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
launchctl load -w ~/Library/LaunchAgents/com.praponb.batch2stream-{model,web}.plist
curl -s 127.0.0.1:8080/health                                                     # 200 once b2s-v6 has loaded
curl -s 127.0.0.1:8080/v1/models                                                  # lists b2s-v6
grep -iE 'lora|adapter' ~/Library/Logs/batch2stream-model.log | tail -3           # adapter applied, no "refused"
curl -s -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health  # {"model":"ok",...}
```
- [x] **Benchmark through oMLX:** `.venv/bin/python benchmark.py --api-url http://127.0.0.1:8080 --api-model b2s-v6 --no-thinking --report benchmark_report_v6_omlx.md` must score **19/20, failing only HO9**.
  - If it doesn't: compare `benchmark_report_v6_omlx.outputs.json` with `benchmark_report_v6.outputs.json`. Then run the in-process benchmark (`benchmark.py --adapter ./adapters_7b_v6 --report benchmark_report_v6_macmini.md`). It tells you whether the cause is oMLX or the new mlx and chip. As a fallback, serve with `mlx_lm.server` and the adapter (`git show 4872bdc:batch2streaming-mlx/webapp/run_model.sh`) and come back to oMLX later.
- [x] **Web examples:** with `B2S_REQUIRE_ACCESS=0 B2S_MODEL_NAME=b2s-v6 .venv/bin/uvicorn webapp.app:app --port 8101`, run all 7 examples. They must be 7/7 valid in `validate_streaming.py`. Record tok/s.
- [x] **Memory test:** while a conversion runs, train 20 iterations on Qwen 3.5 (the heavier of the two training jobs):
  ```zsh
  HF_HUB_OFFLINE=1 .venv/bin/mlx_lm.lora --config lora_config_q35_9b_v7.yaml --iters 20 --adapter-path /tmp/b2s-memtest
  memory_pressure | tail -1          # also: vm_stat; "Peak mem" in the training output
  ```
  If memory stays healthy, the mini can train while serving. If not, run training with `UNLOAD_MODEL=1`, which takes the site offline for the run, so confirm with the user first.
**Results 2026-11-30 (07:12–07:31 Bangkok):**
- Benchmark through oMLX: **19/20, only HO9 fails**. All 20 outputs are identical to the M2's `benchmark_report_v6.outputs.json`. About 35 tok/s; generation takes about 4 min.
- Web examples through `/api/convert` on 8100: **7/7 valid**, 35 tok/s, no `<think>` in the output.
- Memory test: **fails when Ollama's `sql2pyspark:latest` (5.7 GB) is loaded.** With that model, oMLX, conversions and Qwen3.5-9B training all running, Metal ran out of memory at the first training step. Training stopped, 5 conversions failed, and oMLX recovered by itself. **Passes without the Ollama model:** 20 iterations finished, all 28 conversions succeeded (20–35 tok/s while training), and nothing more went to swap. Ollama loads its model whenever someone uses sql2pyspark, so a long training run alongside serving isn't safe. See Phase 4.
- Reboot test, **corrected at 09:45**: the first test (reboot at 07:58) looked like a pass, but the login at 08:30 came from a Screen Sharing session, not from the SSH unlock. A second reboot at 09:39 with only `ssh b2s-mini-unlock` left the mini at the login window (`/dev/console` = root), so the batch2stream LaunchAgents didn't start and the site was down until 09:46. Fix: batch2stream now runs as **LaunchDaemons** that run as `praponb` (`install_daemons.sh`, 09:52), like the mini's other services, and is controlled without sudo by `b2s_service.sh`. Re-test at 09:55: after only `ssh b2s-mini-unlock`, with no login, everything came back by itself (oMLX was up at 10:04:17, a few seconds after the unlock).
- Fixed in `webapp/app.py`: oMLX reports a failure inside the stream as a `{"error": …}` chunk, and the page now shows it as an error. Before, it showed "done" with empty output.

- [x] **Reboot test (FileVault on).** It takes the mini's sql2pyspark and metalsql sites down for a few minutes, so pick a quiet time. Both password steps are typed by the user:
  ```zsh
  ssh -t b2s-mini 'sudo shutdown -r now'
  ssh b2s-mini-unlock                     # ~1 min later: pre-boot SSH, enter the password to unlock the disk
  ssh b2s-mini 'stat -f %Su /dev/console; launchctl list | grep batch2stream'   # praponb, model + web with PIDs
  ```
  Then run "After a reboot, check" (the tunnel lines only after cutover). If `/dev/console` shows `root` (the login window) and the batch2stream agents aren't running, the SSH unlock doesn't log `praponb` in. In that case, convert `com.praponb.batch2stream-{model,web}` to LaunchDaemons with `UserName praponb`, as the mini's other services already are. That also means the scripts that run `launchctl … gui/$(id -u)` (`deploy_model.sh`, `UNLOAD_MODEL=1`, `cutover.sh`) need `sudo launchctl … system/`.

## Phase 3: cutover (~15 min, no downtime)

- [x] `./webapp/macmini/cutover.sh`. It starts the services, waits up to 5 min for health, adds the mini's tunnel connector, then **asks** before it disables batch2stream on Ubuntu. It never touches Ubuntu's `ollama` or `cloudflared.service` (inventory-tunnel).
- **Done 2026-11-30 08:34 Bangkok.** One `darwin_arm64` connector (4 edge connections, no errors), the site returns 302 to Access, Ubuntu's `batch2stream-web` and `cloudflared-batch2stream` are inactive and disabled, Ubuntu's `ollama` and `cloudflared` are still active, and inventory returns 200. The mini's unused `~/.cloudflared/config.yml` (the old divergent MacBook config) was renamed to `config.yml.m2-old`.
- [x] Check: `cloudflared tunnel info batch2stream` shows exactly one `darwin_arm64` connector, the site returns 302, a real conversion works through Access, and `inventory.praponb.com` still returns 200.

## Phase 4: training on the mini (after cutover)

Start each job with `nohup` (Claude Code background tasks stop after 2 h). The memory test failed with Ollama's sql2pyspark model loaded (see the Phase 2 results). Either run with `UNLOAD_MODEL=1`, which takes batch2stream offline for the whole run, so confirm with the user first, or train while sql2pyspark is idle and accept the risk that a sql2pyspark request during the run makes training (and conversions) fail. Re-measure the timings on the first run and update `CLAUDE.md`.

**4a. v6 reproduction + v7 on Qwen2.5 (~3 h):**
```zsh
nohup ./webapp/macmini/train_v6_v7.sh > train_v6_v7.log 2>&1 &
```
This proves the new mlx and chip train the same way as the M2, and produces v7 (the HO9 fix) as the Qwen2.5 candidate.

**4b. Qwen3.5-9B on the same data (~2–3 h, after 4a):**
```zsh
nohup ./webapp/macmini/train_q35_v7.sh > train_q35_v7.log 2>&1 &
```
It runs a 20-iteration smoke test, trains `adapters_q35_9b_v7`, benchmarks it and its iteration-600 checkpoint with thinking off, and prints a summary against v6 and v7.

### Deploy gate

Deploy a new model only if it **beats the live model (v6 19/20) on the same 20 tests with no regressions**. Between v7 and the Qwen 3.5 model, pick the higher score. On a tie, keep Qwen2.5 v7 (smaller and faster).

### Deploying a model on oMLX

```zsh
./webapp/macmini/deploy_model.sh mlx-community/Qwen2.5-Coder-7B-Instruct-4bit ./adapters_7b_v7 b2s-v7
# or
./webapp/macmini/deploy_model.sh mlx-community/Qwen3.5-9B-MLX-4bit ./adapters_q35_9b_v7 b2s-q35-v7 --no-thinking
```
The script asks before each step:
1. Register the new alias and restart oMLX. The site is offline for about a minute while the pinned models load.
2. Benchmark the new alias through the oMLX API (~10 min). Meanwhile the site keeps serving the old alias. The score must match the in-process report for the same adapter.
3. Switch `B2S_MODEL_NAME` in `webapp/serving.env` and restart the web agent (~2 s).

Then run the 7 web examples, update the model name in `webapp/static/index.html`, publish the adapter as a GitHub Release (zip with sha256), and commit `serving.env`. **Rollback:** set `B2S_MODEL_NAME` back to the old alias and run `launchctl kickstart -k gui/$(id -u)/com.praponb.batch2stream-web`. Keep the old alias registered until the new one has run for a week, then remove it with `omlx_settings.py remove --alias <old>`.

## Phase 5: about a week later

- [x] Update `CLAUDE.md` (host, oMLX, environments with `.venv-omlx`, retraining and deploy steps, after-reboot checks), `README.md` and `WORKLOG.md` (2026-11-30; Phase 4 results added when training finishes).
- [ ] On Ubuntu: `ollama rm batch2stream:v6-q8` and delete `~/batch2stream/model/` (~25 GB).
- [x] On the MacBook: remove `llama.cpp/` and `.venv-gguf` (done 2026-11-30). Keep `/Library/LaunchDaemons/com.cloudflare.cloudflared.plist` **unloaded**; its config is different from the shared one.
- [x] `line-bot.praponb.com`: retired on 2026-11-30, and its DNS record deleted.

## After a reboot, check (Mac mini)

```zsh
launchctl list | grep batch2stream                                                   # model (oMLX) + web, PID present
sudo launchctl list | grep cloudflared-batch2stream                                   # tunnel daemon
curl -s -o /dev/null -w '%{http_code}\n' 127.0.0.1:8080/health                        # 200 (503 while preloading)
curl -s -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health      # {"model":"ok",...}
cloudflared tunnel info batch2stream                                                  # exactly one connector, darwin_arm64
curl -s -o /dev/null -w '%{http_code}\n' https://batch2stream.praponb.com/           # 302 (Access login)
```

## Rollback

- **Model:** switch `B2S_MODEL_NAME` back (see above).
- **Host, until Phase 5:** Ubuntu can take the site back in a few minutes. The steps are at the top of `webapp/macmini/cutover.sh`: re-enable `batch2stream-web` and `cloudflared-batch2stream` on Ubuntu, unload the mini's tunnel daemon, and check for one `linux_amd64` connector.

## Time estimate

| Step | Time |
|---|---|
| Phase 1, setup (mostly downloads and the Beam build) | ~1.5 h |
| Phase 2, verify | ~1.5 h |
| Phase 3, cutover | ~15 min |
| Phase 4a, v6 + v7 training | ~3 h, unattended (to be re-measured on the M6) |
| Phase 4b, Qwen 3.5 training | ~2–3 h, unattended |

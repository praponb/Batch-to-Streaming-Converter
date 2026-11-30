# Restarting the Mac mini (`mac-mini-m6`)

## Planned restart: skip the unlock

For a restart you plan, run this on the mini instead of a normal restart:

```zsh
sudo fdesetup authrestart    # reboots and unlocks FileVault once by itself; the site comes back with no manual step
```

Then start at step 2 when you want to work on the mini. After an unplanned reboot or a power cut, or after a shutdown (press the power button first), start at step 1.

## After a reboot

What to run after the Mac mini restarts, in order. The sites come back by themselves once the disk is unlocked (step 1). Steps 2–3 are only for working on the mini (Claude Code, `gh`, `git push`), and step 4 checks that everything is healthy.

### 1. Unlock the disk (FileVault), from the MacBook

```zsh
ssh b2s-mini-unlock          # enter the mini's password at the FileVault prompt
```

FileVault stays on, so after a reboot the mini waits at the pre-boot unlock. This step does **not** log `praponb` in. The services are LaunchDaemons, so batch2stream, sql2pyspark and metalsql all start by themselves once the disk is unlocked. Wait 1–2 minutes before step 4.

### 2. Open the work session, from the MacBook

```zsh
ssh -t b2s-mini
tmux new -A -s b2s           # a reboot ends the old tmux session; this starts a new one
```

### 3. Unlock the login keychain, inside tmux on the mini

```zsh
security unlock-keychain ~/Library/Keychains/login.keychain-db    # the mini's password
/opt/homebrew/bin/gh auth status                                  # expect: Logged in to github.com account praponb (keyring)
```

Needed once per boot. Claude Code's login and the `gh` token (used by `git push`) are in the login keychain, which stays locked in SSH sessions until this command runs. tmux keeps it unlocked for as long as the session lives.

### 4. Check the services, inside tmux on the mini

```zsh
cd ~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
./webapp/macmini/b2s_service.sh status          # both running, model-off flag absent, oMLX /health 200, web "model":"ok"
.venv/bin/python gpu_probe_mm.py                # about 19 TFLOPS on a healthy GPU
/opt/homebrew/bin/cloudflared tunnel info batch2stream    # exactly one connector, darwin_arm64
curl -s -o /dev/null -w '%{http_code}\n' https://batch2stream.praponb.com/    # 302 (the Cloudflare Access login)
```

If the model shows as down, run `./webapp/macmini/b2s_service.sh model-start`. If the GPU probe is far below 19 TFLOPS, don't start training (see "GPU slowdown" in `CLAUDE.md`).

### 5. Start Claude Code, inside tmux on the mini

```zsh
cd ~/GitHub/Batch-to-Streaming-Converter && claude     # start in the parent folder: the project memory is keyed to it
```

Never restart or edit the sql2pyspark, metalsql or Ollama services as part of this check.

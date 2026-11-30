# Plan: develop on the Mac mini instead of the MacBook

Drafted 2026-11-30 09:05 Bangkok; decisions D1–D5 approved at 09:10 (all as recommended). Starts **after** Phase 4 (training) and Phase 5 (docs and clean-up) of [`macmini-m6-migration.md`](macmini-m6-migration.md) are finished.

## Goal

All work on batch2stream happens on the Mac mini: Claude Code sessions, editing, training, benchmarks, deploys and git. The MacBook becomes a terminal you connect from, and later just a backup.

The mini is also the **live server** for batch2stream, sql2pyspark and metalsql, so the plan includes rules that keep development from breaking them.

## What's already true (checked 2026-11-30)

| Item | MacBook M2 | Mac mini | Action |
|---|---|---|---|
| Repo `b_pbv_main` | clean, nothing unpushed | same commit, plus untracked Phase 4 outputs (reports, logs, `adapters_7b_v6_m6/`) | commit the reports once you approve |
| Path | `/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx` | identical | none. The same path means the same Claude Code project memory folder |
| `data_v*`, configs, scripts | in git | in git | none |
| Adapters, `ckpt_eval/` | local (gitignored) | v6 from the release + old ones from the transfer, plus new Phase 4 adapters | none. The mini is the newer copy |
| Environments | `.venv`, `.venv-validate` (`.venv-gguf` removed) | `.venv`, `.venv-validate`, `.venv-omlx` | none |
| Claude Code | 2.1.332 | 2.1.332, same global `CLAUDE.md` and `settings.json` | none |
| Claude Code login | works | **`loggedIn: false` over SSH** (login keychain locked in SSH sessions) | Step 2 |
| Claude memory for this project | current (6 files) | **stale copies from October**, plus 3 files only on the mini (`feedback-sudo-steps`, `feedback-autonomous-long-jobs`, `user-homelab`) under the `…-batch2streaming-mlx` key | Step 3: merge |
| git push to GitHub | works | works (`gh` credential helper; token in the login keychain since 2026-12-01, so unlock the keychain after a reboot) | done |
| SSH to Ubuntu | works | works (key) | none |
| tmux | — | not installed | Step 1 |
| Timezone | Bangkok | Bangkok | none |

## How you'll work on the mini

**Recommended: from the MacBook, `ssh b2s-mini`, then a tmux session running `claude`.**
- It's terminal-only, like the rest of the migration.
- The session keeps running if the MacBook sleeps or Wi-Fi drops. Reconnect with `tmux attach -t b2s`.
- Long jobs no longer depend on the MacBook staying awake.

Other options:
- Sit at the mini itself (keyboard and monitor).
- macOS Screen Sharing, which is already on (`screensharingd` is running).

## Cut-over steps (about 30 min, no downtime for any site)

**0. Preconditions.**
- Phase 4 and Phase 5 are done.
- On the MacBook, `git status` is clean and `git log origin/b_pbv_main..` is empty.
- No job is running on the MacBook.

**1. Tools on the mini.**
```zsh
ssh b2s-mini 'brew install tmux'
```

**2. Claude Code login over SSH.** Pick one (decision D2):
- **(Recommended) Unlock the keychain once per boot**, inside tmux. Claude Code then reads its normal login, and tmux keeps the unlocked session for as long as it lives:
  ```zsh
  ssh -t b2s-mini
  tmux new -s b2s
  security unlock-keychain ~/Library/Keychains/login.keychain-db    # mini password
  cd ~/GitHub/Batch-to-Streaming-Converter && claude
  ```
  If `claude` still isn't logged in, run `/login` once. It prints a URL you open on the MacBook, then you paste the code back.
- Alternatively, use a long-lived token: run `claude setup-token` and put `CLAUDE_CODE_OAUTH_TOKEN=…` in `~/.zshenv` (chmod 600). No unlock is needed, but it's a secret in a plain file, like the `gh` token.

**3. Merge Claude memory (I do this over SSH).**
- Back up the mini's two project folders: `~/.claude/projects/-Users-praponb-GitHub-Batch-to-Streaming-Converter{,-batch2streaming-mlx}` → `….bak-<date>`.
- `rsync` the MacBook's memory folder over the mini's `…-Batch-to-Streaming-Converter/memory/`. The MacBook copy is newer.
- Merge the 3 files that exist only on the mini into that folder: update `user-homelab` (the mini is now the dev and serving host, and sql2pyspark has moved to the mini), and add all 3 to `MEMORY.md`.
- Optionally copy this conversation's transcript, so `claude --resume` on the mini can open it.

**4. Repo on the mini.**
- Commit the Phase 4 reports, after you approve.
- `git pull`, then confirm `git status` is clean apart from logs and adapters.

**5. Smoke test on the mini (in tmux).**
- Start `claude` in `~/GitHub/Batch-to-Streaming-Converter`. Ask "what's live and what's pending?": it should answer from memory (v6 via oMLX on the mini, Phase 4 results).
- Run `.venv/bin/python benchmark.py --from-outputs benchmark_report_v6_omlx.md`. It should score 19/20.
- Make a trivial branch commit and push it, then delete the branch. This proves git push works.

**6. Docs.**
- `CLAUDE.md`: add "Where to work: on the Mac mini, in tmux", plus the working rules below.
- Memory: in `user-profile`, change the dev machine from the MacBook M2 to the Mac mini.

**7. MacBook becomes a backup.**
- Keep its checkout for 2 weeks without touching it (rollback = `git pull` there and keep working).
- After that, optionally free about 11 GB: `batch2streaming-mlx/.venv*`, `adapters_*`, `ckpt_eval/`, and `~/.cache/huggingface` (6.1 GB) if no other project uses it.
- Keep its `~/.ssh/config` entries (`b2s-mini`, `b2s-mini-unlock`).

## Working rules on the mini (the dev box is also the live server)

1. **One checkout, the live one** (decision D3). The LaunchAgents, `train_*.sh`, `deploy_model.sh` and the adapters all use `~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx`.
   - A code edit goes live only when you restart a service: `launchctl kickstart -k gui/$(id -u)/com.praponb.batch2stream-web` for the web app, or `deploy_model.sh` for models.
   - Test web changes on a second port first: `B2S_REQUIRE_ACCESS=0 .venv/bin/uvicorn webapp.app:app --port 8101`.
   - For bigger refactors, use a `git worktree add ../b2s-dev <branch>` and leave the live checkout alone.
2. **Training always runs with batch2stream offline**: `train_all.sh` or `UNLOAD_MODEL=1`. Training with Ollama's sql2pyspark model and oMLX both loaded runs out of memory (Phase 2 memory test). Prefer evenings.
3. **Benchmarks** can run alongside serving (in-process 4-bit 7B plus oMLX plus Ollama fits). Benchmarking a 9B candidate is lighter than training it, but avoid it while sql2pyspark is in active use.
4. **Never touch** the sql2pyspark, metalsql or Ollama LaunchDaemons, their tunnels, or `~/.cloudflared/{sql2pyspark,metalsql}-config.yml`.
5. **sudo stays with you**: Claude bundles sudo steps into one script per machine and you run it.
6. **Git** (decision D4): commit and push only when you ask, as stated in the mini's memory note from October. This session committed after each step because you asked me to commit the plan and its follow-ups.

## Rollback

Nothing on the MacBook is deleted for 2 weeks. To go back: on the MacBook, `cd …/batch2streaming-mlx && git pull`, then continue there. The live site isn't affected either way; it runs on the mini.

## Decisions (approved 2026-11-30, all as recommended)

- **D1 Access:** SSH plus tmux from the MacBook.
- **D2 Claude login over SSH:** unlock the keychain once per boot inside tmux.
- **D3 Checkout:** single live checkout with the working rules above; a worktree for bigger refactors.
- **D4 Git:** commit and push only when the user asks.
- **D5 MacBook clean-up:** changed on 2026-11-30 to **now**: the user removes the project from the MacBook after checking that every file is on the mini.

## Progress

- [x] Step 1: tmux 3.8 installed on the mini (2026-11-30).
- [x] Step 3: memory merged. The MacBook copy plus the 3 notes from the mini (updated) are synced to the mini's `…-Batch-to-Streaming-Converter/memory/`. The old `…-batch2streaming-mlx` key now holds only a pointer, and both old folders are backed up as `*.bak-20261130`.
- [x] Step 6 (part): `CLAUDE.md` "Where to work" and the memory note `user-profile` updated.
- [x] Step 2: Claude Code runs logged in on the mini (checked 2026-12-01).
- [x] Step 4: Phase 4 reports committed (PR #3, 2026-11-30).
- [x] Step 5: covered by real use on 2026-11-30/12-01: training, benchmarks, deploys, the 7 web examples and git/gh from the mini.
- [x] Step 7: MacBook clean-up. Checked on 2026-11-30: no unpushed commits, tags, stashes, hooks or LFS files; 58 ignored files (2.3 GB) identical on the mini; old logs and the subfolder-key memory archived in `~/b2s-archive-m2/` on the mini. The user deletes the MacBook copy (list in the chat on 2026-11-30).

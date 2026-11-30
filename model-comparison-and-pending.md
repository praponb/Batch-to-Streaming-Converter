# Model comparison and pending items

Status as of 2026-12-01 00:15 Bangkok (after the clean-up). The live model is the Qwen3.8-9B distill with the round 3 adapter (`b2s-q38-r3`, 20/20), live since 22:31. v7 (`b2s-v7`, Qwen2.5-Coder-7B, 20/20) is pinned for rollback.

## Model comparison

The comparison of all trained models (scores chart, failed cases, round 3 vs v7, what the runs showed) is in the doc **Batch2stream model comparison**:

https://claude.ai/artifact/SChaaS7XejBoa6iMFTxrg7#044d79b4-dc22

The doc is private until it is shared from its Share menu.

## Pending items

The open items from [`PENDING.md`](PENDING.md), with their numbers there. `PENDING.md` stays the master checklist.

### Models and oMLX
- [ ] **3a. About 2026-12-07:** if r3 has had no problems, decide whether to keep `b2s-v7` pinned (rollback) or unpin it. Keep **at most two pinned models**: the oMLX prefill ceiling is 14 GB, and three pinned (13.55 GB) made it reject every prompt.

### Phase 5 clean-up
- [ ] **4. On Ubuntu, run yourself:** `sudo bash ~/remove_b2s_fallback.sh` removes the two disabled batch2stream units and `/etc/cloudflared-batch2stream` (the rest of the fallback was removed on 2026-12-01).
- [ ] **6. Optional:** rename the mini (`PraponBs-Mac-Mini-M6`), and move its `gh` token from `~/.config/gh/hosts.yml` into the keychain (`gh auth login` at the mini's screen).

### Develop on the Mac mini
- [ ] **7.** [`dev-on-macmini-plan.md`](dev-on-macmini-plan.md): remaining steps are 2 (keychain + `claude` login in tmux) and 5 (smoke test after Phase 4).

### Low priority
- [ ] **12. Before making the repo public:** replace `batch2stream.praponb.com` (README, `CLAUDE.md`) and `/Users/praponb` (launchd plists, `CLAUDE.md`, `webapp/macmini/` scripts) with placeholders.

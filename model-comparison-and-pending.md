# Model comparison and pending items

Status as of 2026-12-01 01:10 Bangkok. Items 12 and 14 (both low priority) are still open. The live model is the Qwen3.8-9B distill with the round 3 adapter (`b2s-q38-r3`, 20/20), live since 22:31. v7 (`b2s-v7`, Qwen2.5-Coder-7B, 20/20) is pinned for rollback.

## Model comparison

The comparison of all trained models (scores chart, failed cases, round 3 vs v7, what the runs showed) is in the doc **Batch2stream model comparison**:

https://claude.ai/artifact/SChaaS7XejBoa6iMFTxrg7#044d79b4-dc22

The doc is private until it is shared from its Share menu.

## Pending items

The open items from [`PENDING.md`](PENDING.md), with their numbers there. `PENDING.md` stays the master checklist.

### Low priority
- [ ] **12. Before making the repo public:** replace `batch2stream.praponb.com` (README, `CLAUDE.md`) and `/Users/praponb` (launchd plists, `CLAUDE.md`, `webapp/macmini/` scripts) with placeholders.
- [ ] **14. Optional, no deadline:** decide whether to delete `~/b2s-archive/adapters/` on the mini (910 MB): the retired adapters, including the only copy of the v6 weights. Kept for now.

## After a reboot

The commands to run after the Mac mini restarts are in [`after-reboot.md`](after-reboot.md).

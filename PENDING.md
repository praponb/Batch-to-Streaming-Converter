# Pending items

**The project was closed on 2026-12-01.** batch2stream.praponb.com keeps serving the Qwen3.8-9B distill **v8** adapter (`b2s-q38-v8`: core 20/20, new-pattern suite 18/20 through oMLX) from the Mac mini with oMLX. It is the only model registered. The older adapters are on GitHub Releases (`q38-r3`, `v7`); `CLAUDE.md` has the rollback steps. The full history, including every finished item that used to be listed here, is in [`WORKLOG.md`](WORKLOG.md) and in git history (this file before the close: `git show 47c8907:PENDING.md`).

## Open (all optional)
12. [ ] **Before making the repo public:** replace `batch2stream.praponb.com` (README, `CLAUDE.md`) and `/Users/praponb` (launchd plists, `CLAUDE.md`, `webapp/macmini/` scripts) with placeholders.
16. [ ] **Next data round, if the project restarts:** v8 still fails NF6 (writes an interval join as a temporal join when the right side sounds like a status/receipt table) and NS5 (uses `countDistinct` on a stream for an hourly window) on the new-pattern suite. A `data_v9` could add more interval-join wording variants and more PySpark `COUNT(DISTINCT)` examples. Keep `benchmark_np.py` names and answers out of the data, and recreate `.venv-validate` first (`webapp/macmini/setup.sh` step 3).

## Known limits
- `data_v3`–`data_v7` are in git history only (`data_v3`–`data_v6`: `git checkout 427ec1a -- <dir>`; `data_v7`: `git checkout 47c8907 -- data_v7`). The current generator produces `data_v8`; `data_v7` came from the generator version at `c7b8062`.
- The v6 adapter weights no longer exist anywhere (its local archive was deleted at the close, by the user's choice). v7, r3 and v8 are on GitHub Releases.

## Done at the close (2026-12-01)
- 14. `~/b2s-archive/` (retired adapters, 910 MB) deleted. 15. v8 published as Release `q38-v8` (SHA-256 `27f17bdb…`, verified by download).
- oMLX: `b2s-q38-r3` and `b2s-v7` unregistered; only `b2s-q38-v8` is pinned.
- Mac mini: about 2.6 GB of leftovers deleted (see `WORKLOG.md`).
- Repo: trimmed to the files that serve v8 and reproduce it; branch `b_pbv_main` deleted after the final merge.

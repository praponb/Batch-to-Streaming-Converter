#!/bin/zsh
# Serve the models in ./models with oMLX (OpenAI-compatible) on localhost:8080.
# Each folder in models/ is a symlink to a base model in the HF cache; its LoRA adapter, API alias and
# thinking setting live in ~/.omlx/model_settings.json (written by webapp/macmini/omlx_settings.py).
# The adapter is applied unmerged on top of the 4-bit base, the same math as mlx_lm.server --adapter-path.
# Before oMLX (until 2026-11): mlx_lm.server + --adapter-path ./adapters_7b_v6 (see git history).
cd "$(dirname "$0")/.." || exit 1
export HF_HUB_OFFLINE=1
exec .venv-omlx/bin/omlx serve \
  --model-dir ./models \
  --host 127.0.0.1 \
  --port 8080 \
  --headless \
  --max-concurrent-requests 2 \
  --memory-guard-gb "${B2S_OMLX_MEMORY_GB:-14}" \
  --no-cache

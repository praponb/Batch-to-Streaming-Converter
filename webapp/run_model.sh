#!/bin/zsh
# Serve Qwen2.5-Coder-7B-Instruct-4bit + adapters_7b_v6 via mlx_lm's OpenAI-compatible server (localhost only).
cd "$(dirname "$0")/.." || exit 1
export HF_HUB_OFFLINE=1
exec .venv/bin/mlx_lm.server \
  --model mlx-community/Qwen2.5-Coder-7B-Instruct-4bit \
  --adapter-path ./adapters_7b_v6 \
  --host 127.0.0.1 \
  --port 8080 \
  --temp 0.2 \
  --max-tokens 768

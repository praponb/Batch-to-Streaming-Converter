#!/bin/zsh
# Serve the web UI + /api on localhost:8100 (exposed through the Cloudflare Tunnel).
# Model name and template settings for oMLX come from webapp/serving.env.
cd "$(dirname "$0")/.." || exit 1
set -a; source webapp/serving.env; set +a
exec .venv/bin/uvicorn webapp.app:app --host 127.0.0.1 --port 8100

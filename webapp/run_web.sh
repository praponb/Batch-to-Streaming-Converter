#!/bin/zsh
# Serve the web UI + /api on localhost:8100 (exposed through the Cloudflare Tunnel).
cd "$(dirname "$0")/.." || exit 1
exec .venv/bin/uvicorn webapp.app:app --host 127.0.0.1 --port 8100

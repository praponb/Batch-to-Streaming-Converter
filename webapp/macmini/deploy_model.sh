#!/bin/zsh
# Deploy โมเดลใหม่บน oMLX — รันบน Mac mini หลังผ่าน deploy gate แล้วเท่านั้น
# (คะแนน benchmark แบบ in-process สูงกว่าตัวที่เสิร์ฟอยู่ และไม่พลาดเคสที่ตัวนั้นผ่าน)
#
#   ./webapp/macmini/deploy_model.sh <base HF repo> <adapter dir> <alias> [--no-thinking]
#   ./webapp/macmini/deploy_model.sh mlx-community/Qwen2.5-Coder-7B-Instruct-4bit ./adapters_7b_v7 b2s-v7
#   ./webapp/macmini/deploy_model.sh mlx-community/Qwen3.5-9B-MLX-4bit ./adapters_q35_9b_v7 b2s-q35-v7 --no-thinking
#
# ขั้นตอน:
#   1. ลงทะเบียน alias ใหม่ใน oMLX (omlx_settings.py) แล้ว restart oMLX — เว็บ offline ~30–60 วินาทีตอนโหลดโมเดล
#   2. benchmark ผ่าน oMLX API (ตัวที่เสิร์ฟจริง) ~10 นาที — ระหว่างนี้เว็บยังใช้ alias เดิม
#   3. ถามก่อนสลับเว็บไป alias ใหม่ (แก้ webapp/serving.env + restart web ~2 วินาที)
# ย้อนกลับ: แก้ B2S_MODEL_NAME ใน webapp/serving.env กลับเป็น alias เดิม แล้ว
#   launchctl kickstart -k gui/$(id -u)/com.praponb.batch2stream-web
set -euo pipefail
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
MODEL_PLIST=$HOME/Library/LaunchAgents/com.praponb.batch2stream-model.plist
cd $REPO

(( $# >= 3 )) || { sed -n '4,7p' $0; exit 1; }
BASE=$1 ADAPTER=$2 ALIAS=$3
THINK=(); [[ ${4:-} == --no-thinking ]] && THINK=(--no-thinking)
LIVE=$(sed -n 's/^B2S_MODEL_NAME=//p' webapp/serving.env)
[[ $ALIAS != "$LIVE" ]] || { echo "$ALIAS is already live"; exit 1; }
REPORT=benchmark_report_${ALIAS}_omlx.md
export HF_HUB_OFFLINE=1

read -q "?Restart oMLX to add $ALIAS? The site is offline for about a minute. [y/N] " || { echo; exit 1; }
echo

# 1) ลงทะเบียน (pin ไว้ด้วย จะได้โหลดตั้งแต่ start และไม่ถูก unload)
launchctl bootout gui/$(id -u) $MODEL_PLIST 2>/dev/null || true
trap 'launchctl bootstrap gui/$(id -u) $MODEL_PLIST 2>/dev/null || true' EXIT   # load กลับเสมอ แม้สคริปต์ล้มเหลว
.venv/bin/python webapp/macmini/omlx_settings.py add --base $BASE --adapter $ADAPTER --alias $ALIAS --pin $THINK
launchctl bootstrap gui/$(id -u) $MODEL_PLIST
trap - EXIT
echo "waiting for oMLX to preload the pinned models..."
for _ in {1..150}; do
  curl -sf 127.0.0.1:8080/health > /dev/null && break
  sleep 2
done
curl -sf 127.0.0.1:8080/v1/models | grep -q "\"$ALIAS\"" \
  || { echo "oMLX does not list $ALIAS; see ~/Library/Logs/batch2stream-model.log"; exit 1; }
echo "oMLX is up with $ALIAS; the site serves $LIVE again"

# 2) benchmark ตัวที่เสิร์ฟจริง (adapter + oMLX kernels + chat template)
.venv/bin/python benchmark.py --api-url http://127.0.0.1:8080 --api-model $ALIAS --no-thinking --report $REPORT 2>&1 | grep -v Warning
echo
grep -E 'Overall Score|in-dist:|held-out:' $REPORT
echo "Failed cases: $(grep -E '^\| .*❌ FAIL' $REPORT | cut -d'|' -f2 | tr -d ' ' | tr '\n' ' ')"
echo "Compare with the in-process report of the same adapter: the scores should match."

# 3) สลับเว็บ
read -q "?Switch the site from $LIVE to $ALIAS? [y/N] " || { echo; echo "Not switched. The site still serves $LIVE."; exit 0; }
echo
sed -i '' "s/^B2S_MODEL_NAME=.*/B2S_MODEL_NAME=$ALIAS/" webapp/serving.env
launchctl kickstart -k gui/$(id -u)/com.praponb.batch2stream-web
sleep 3
curl -sf -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health | grep '"model":"ok"' \
  || echo "WARNING: web health is not ok; roll back (see the top of this script)"
cat <<EOF
Switched to $ALIAS. Next:
  - run the 7 web examples and validate them (validate_streaming.py)
  - update the model name in webapp/static/index.html, publish the adapter as a GitHub Release, commit serving.env
  - keep $LIVE registered for rollback; later: .venv/bin/python webapp/macmini/omlx_settings.py remove --alias $LIVE
EOF

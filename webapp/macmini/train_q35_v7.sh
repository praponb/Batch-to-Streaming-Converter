#!/bin/zsh
# เทรน Qwen3.5-9B บน data_v7 (ตั้งค่าเดียวกับ v7) บน Mac mini — ไม่ deploy อะไร
# รันหลัง train_v6_v7.sh เสร็จ (ต้องมี benchmark_report_v7.md ไว้เทียบ) และไม่รันพร้อมกับมัน
#   1. smoke test 20 iterations (ล้มเร็วถ้า mlx-lm/โมเดลมีปัญหา)
#   2. เทรน adapters_q35_9b_v7 แล้ว benchmark (thinking ปิด) ทั้งตัวสุดท้ายและ checkpoint iteration 600
#   3. สรุปคะแนนเทียบ v6 (live) และ v7 — deploy เฉพาะเมื่อผ่าน deploy gate (ดู macmini-m6-migration.md)
#
#   nohup ./webapp/macmini/train_q35_v7.sh > train_q35_v7.log 2>&1 &
# ถ้า memory test ใน Phase 2 ขึ้นเหลือง/แดง (เว็บ offline ตลอดการรัน — ถาม user ก่อน):
#   UNLOAD_MODEL=1 nohup ./webapp/macmini/train_q35_v7.sh > train_q35_v7.log 2>&1 &
# รันซ้ำได้: ข้ามขั้นที่มีผลแล้ว
set -uo pipefail
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
MODEL_PLIST=$HOME/Library/LaunchAgents/com.praponb.batch2stream-model.plist
CONFIG=lora_config_q35_9b_v7.yaml
BASE=mlx-community/Qwen3.5-9B-MLX-4bit
ADAPTER=./adapters_q35_9b_v7
cd $REPO || exit 1
export HF_HUB_OFFLINE=1

fail() { echo "PIPELINE FAILED $1 $(date +%H:%M)"; exit 1; }
fails() { grep -E '^\| .*❌ FAIL' $1 | cut -d'|' -f2 | tr -d ' ' | tr '\n' ' '; }
score() { grep -oE '[0-9]+/[0-9]+ \([0-9]+%\)' $1 | head -1; }

bench() {
  if [[ -f $2 ]]; then echo "skip bench: $2 exists"; return; fi
  echo "STAGE bench $1 $(date +%H:%M)"
  .venv/bin/python benchmark.py --model $BASE --no-thinking --adapter $1 --report $2 2>&1 | grep -v Warning
  (( pipestatus[1] == 0 )) || fail "bench $1"
}

if [[ ${UNLOAD_MODEL:-0} == 1 ]]; then
  launchctl bootout gui/$(id -u) $MODEL_PLIST 2>/dev/null
  trap 'launchctl bootstrap gui/$(id -u) $MODEL_PLIST && echo "model agent loaded again $(date +%H:%M)" \
    || echo "WARNING: model agent did not load, the site is still offline. Run: launchctl bootstrap gui/$(id -u) $MODEL_PLIST"' EXIT
  echo "model agent unloaded: the site is offline until this script ends"
fi

# 1) smoke test
if [[ ! -f $ADAPTER/0000800_adapters.safetensors ]]; then
  echo "STAGE smoke $(date +%H:%M)"
  rm -rf /tmp/b2s-q35-smoke
  .venv/bin/mlx_lm.lora --config $CONFIG --iters 20 --steps-per-eval 20 --adapter-path /tmp/b2s-q35-smoke \
    > train_q35_9b_v7_smoke.log 2>&1 || fail "smoke test (see train_q35_9b_v7_smoke.log)"
  grep -E 'Peak mem|Iter 20' train_q35_9b_v7_smoke.log | tail -2
  rm -rf /tmp/b2s-q35-smoke
fi

# 2) เทรนเต็ม + benchmark
if [[ -f $ADAPTER/0000800_adapters.safetensors ]]; then
  echo "skip train: $ADAPTER done"
else
  echo "STAGE train $ADAPTER $(date +%H:%M)"
  .venv/bin/mlx_lm.lora --config $CONFIG > train_q35_9b_v7.log 2>&1 || fail "train (see train_q35_9b_v7.log)"
fi
bench $ADAPTER benchmark_report_q35_9b_v7.md
mkdir -p ckpt_eval/q35_9b_v7_600 && cp $ADAPTER/adapter_config.json ckpt_eval/q35_9b_v7_600/ \
  && cp $ADAPTER/0000600_adapters.safetensors ckpt_eval/q35_9b_v7_600/adapters.safetensors || fail "copy checkpoint 600"
bench ./ckpt_eval/q35_9b_v7_600 ckpt_eval/report_q35_9b_v7_600.md

# 3) สรุป
echo
echo "== Summary (deploy only if it scores higher than the live model and fails nothing the live model passes)"
for r in benchmark_report_v6.md benchmark_report_v7.md benchmark_report_q35_9b_v7.md ckpt_eval/report_q35_9b_v7_600.md; do
  [[ -f $r ]] && printf '%-36s %-12s fails: %s\n' $r "$(score $r)" "$(fails $r)"
done
echo "PIPELINE DONE $(date +%H:%M)"

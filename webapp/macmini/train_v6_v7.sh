#!/bin/zsh
# เทรนบน Mac mini หลัง Phase 2 ผ่าน — ไม่ deploy อะไร
#   1. เทรน v6 ซ้ำเป็น adapters_7b_v6_m6 แล้ว benchmark: ต้องไม่พลาดเคสที่ v6 บน M2 ผ่าน (M2 พลาดแค่ HO9)
#      ถ้าพลาดเพิ่ม = mlx/ชิปใหม่ให้ผลต่างจาก M2 → หยุดก่อนเทรน v7 (เทียบ outputs.json หรือใช้ m2-versions/)
#   2. เทรน v7 จาก data_v7 แล้ว benchmark ทั้งตัวสุดท้ายและ checkpoint iteration 600
#   3. สรุปคะแนนเทียบกัน — deploy v7 เฉพาะเมื่อคะแนนสูงกว่า v6 และไม่พลาดเคสที่ v6 ผ่าน
#
# รันแบบ detached (background task ของ Claude Code ถูก kill หลัง 2 ชม.):
#   nohup ./webapp/macmini/train_v6_v7.sh > train_v6_v7.log 2>&1 &
# ถ้า memory test ใน Phase 2 ขึ้นเหลือง/แดง ให้ปิด model agent ระหว่างเทรน (เว็บ offline ตลอดการรัน — ถาม user ก่อน):
#   UNLOAD_MODEL=1 nohup ./webapp/macmini/train_v6_v7.sh > train_v6_v7.log 2>&1 &
# รันซ้ำได้: ข้ามขั้นที่มีผลแล้ว (ลบ report หรือ adapter ของขั้นนั้นถ้าต้องการรันใหม่)
set -uo pipefail
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
MODEL_PLIST=$HOME/Library/LaunchAgents/com.praponb.batch2stream-model.plist
cd $REPO || exit 1
export HF_HUB_OFFLINE=1

fail() { echo "PIPELINE FAILED $1 $(date +%H:%M)"; exit 1; }

# รหัสเคสที่ FAIL ในตาราง Summary ของ report และคะแนนรวม
fails() { grep -E '^\| .*❌ FAIL' $1 | cut -d'|' -f2 | tr -d ' ' | tr '\n' ' '; }
score() { grep -oE '[0-9]+/[0-9]+ \([0-9]+%\)' $1 | head -1; }

# train <config> <adapter_dir> <log> — ถือว่าเทรนเสร็จเมื่อมี checkpoint iteration 800 (iters ใน config)
train() {
  if [[ -f $2/0000800_adapters.safetensors ]]; then echo "skip train: $2 done"; return; fi
  echo "STAGE train $2 $(date +%H:%M)"
  .venv/bin/mlx_lm.lora --config $1 --adapter-path $2 > $3 2>&1 || fail "train $2 (see $3)"
}

# bench <adapter_dir> <report>
bench() {
  if [[ -f $2 ]]; then echo "skip bench: $2 exists"; return; fi
  echo "STAGE bench $1 $(date +%H:%M)"
  .venv/bin/python benchmark.py --adapter $1 --report $2 2>&1 | grep -v Warning
  (( pipestatus[1] == 0 )) || fail "bench $1"
}

if [[ ${UNLOAD_MODEL:-0} == 1 ]]; then
  # bootout/bootstrap ของ gui domain ใช้ได้แม้รันผ่าน ssh; load กลับเสมอตอนจบ แม้สคริปต์ล้มเหลว
  launchctl bootout gui/$(id -u) $MODEL_PLIST 2>/dev/null
  trap 'launchctl bootstrap gui/$(id -u) $MODEL_PLIST && echo "model agent loaded again $(date +%H:%M)" \
    || echo "WARNING: model agent did not load, the site is still offline. Run: launchctl bootstrap gui/$(id -u) $MODEL_PLIST"' EXIT
  echo "model agent unloaded: the site is offline until this script ends"
fi

# 1) v6 ซ้ำบน mini — ห้ามเขียนทับ adapters_7b_v6 (ตัวที่เสิร์ฟอยู่)
train lora_config_7b_v6.yaml ./adapters_7b_v6_m6 train_7b_v6_m6.log
bench ./adapters_7b_v6_m6 benchmark_report_v6_m6.md
REF=($(fails benchmark_report_v6.md))
NEW=($(fails benchmark_report_v6_m6.md))
for id in $NEW; do
  (( ${REF[(Ie)$id]} )) || fail "v6_m6 fails $id, which v6 on the M2 passed (M2 failed only: $REF). Compare benchmark_report_v6_m6.outputs.json with benchmark_report_v6.outputs.json before training v7"
done
echo "v6 reproduced on the mini: $(score benchmark_report_v6_m6.md), fails: ${NEW:-none}"

# 2) v7 จาก data_v7 + checkpoint iteration 600 เป็น stability check
train lora_config_7b_v7.yaml ./adapters_7b_v7 train_7b_v7.log
bench ./adapters_7b_v7 benchmark_report_v7.md
mkdir -p ckpt_eval/v7_600 && cp adapters_7b_v7/adapter_config.json ckpt_eval/v7_600/ \
  && cp adapters_7b_v7/0000600_adapters.safetensors ckpt_eval/v7_600/adapters.safetensors || fail "copy v7 checkpoint 600"
bench ./ckpt_eval/v7_600 ckpt_eval/report_v7_600.md

# 3) สรุป
echo
echo "== Summary (deploy v7 only if it scores higher than v6 and fails nothing v6 passes)"
for r in benchmark_report_v6.md benchmark_report_v6_m6.md benchmark_report_v7.md ckpt_eval/report_v7_600.md; do
  printf '%-30s %-12s fails: %s\n' $r "$(score $r)" "$(fails $r)"
done
echo "PIPELINE DONE $(date +%H:%M)"

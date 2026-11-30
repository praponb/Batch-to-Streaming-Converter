#!/bin/zsh
# Phase 4 ในรอบ offline เดียว: หยุด oMLX (เว็บ offline) → train_v6_v7.sh → train_q35_v7.sh → load กลับเสมอ
# ใช้เมื่อ Ollama ของ sql2pyspark อาจโหลดโมเดลระหว่างเทรน (memory test ใน Phase 2 ล้มเมื่อรันพร้อม oMLX) — ถาม user ก่อน
#   zsh -o no_bg_nice -c 'nohup ./webapp/macmini/train_all.sh > train_all.log 2>&1 &'   (no_bg_nice: ไม่ให้ zsh ลด priority เป็น nice 5)
# train_q35_v7.sh รันต่อแม้ train_v6_v7.sh ล้ม (เช่น v6 ไม่ reproduce) เพื่อใช้รอบ offline ให้คุ้ม — ดูผลใน log ทั้งสองส่วน
# รันซ้ำได้: ทั้งสองสคริปต์ข้ามขั้นที่มีผลแล้ว
set -u
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
cd $REPO || exit 1

./webapp/macmini/b2s_service.sh model-stop || exit 1
trap './webapp/macmini/b2s_service.sh model-start && echo "model back $(date +%H:%M)" \
  || echo "WARNING: the model did not come back, the site is still offline. Run: ./webapp/macmini/b2s_service.sh model-start"' EXIT
echo "model stopped $(date +%H:%M): the site is offline until this script ends"

echo "===== train_v6_v7.sh $(date +%H:%M)"
UNLOAD_MODEL=0 ./webapp/macmini/train_v6_v7.sh; V67=$?
echo "===== train_q35_v7.sh $(date +%H:%M)"
UNLOAD_MODEL=0 ./webapp/macmini/train_q35_v7.sh; Q35=$?
echo "===== ALL DONE $(date +%H:%M) train_v6_v7=$V67 train_q35_v7=$Q35"

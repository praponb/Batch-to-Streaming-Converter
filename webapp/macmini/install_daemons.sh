#!/bin/zsh
# ติดตั้ง batch2stream (model + web) เป็น LaunchDaemons ที่รันเป็น praponb — start ทันทีที่ปลดล็อก FileVault
# (ssh b2s-mini-unlock ไม่ได้ login ให้ จึงใช้ LaunchAgents ไม่ได้) แบบเดียวกับ ollama/sql2pyspark/metalsql บนเครื่องนี้
#
#   ssh -t b2s-mini 'sudo ~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx/webapp/macmini/install_daemons.sh'
#
# เว็บ offline ~1 นาที (รวมทดสอบ stop/start ผ่าน b2s_service.sh) — รันซ้ำได้
# ย้อนกลับ: sudo launchctl bootout system/com.praponb.batch2stream-{model,web}; sudo rm /Library/LaunchDaemons/com.praponb.batch2stream-*.plist
#          แล้วย้าย ~/Library/LaunchAgents.disabled/com.praponb.batch2stream-*.plist กลับไป ~/Library/LaunchAgents/
set -euo pipefail
[[ $EUID == 0 ]] || { echo "run with sudo"; exit 1; }
U=praponb
UID_U=$(id -u $U)
HOME_U=/Users/$U
REPO=$HOME_U/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
SVC=$REPO/webapp/macmini/b2s_service.sh
as_u() { sudo -u $U HOME=$HOME_U "$@"; }

echo "== 1) LaunchAgents เดิม: bootout (ถ้า load อยู่) แล้วย้ายไป ~/Library/LaunchAgents.disabled/"
install -d -o $U -g staff $HOME_U/Library/LaunchAgents.disabled
for a in model web; do
  launchctl bootout gui/$UID_U/com.praponb.batch2stream-$a 2>/dev/null || true
  f=$HOME_U/Library/LaunchAgents/com.praponb.batch2stream-$a.plist
  [[ -f $f ]] && mv $f $HOME_U/Library/LaunchAgents.disabled/ || true
done

echo "== 2) หยุด process ที่ start เองด้วย nohup (ถ้ามี)"
pkill -u $U -x omlx-server || true
pkill -u $U -f 'uvicorn webapp.app:app --host 127.0.0.1 --port 8100' || true
sleep 3

echo "== 3) LaunchDaemons"
install -d -o $U -g staff $HOME_U/.b2s
rm -f $HOME_U/.b2s/model-off
for a in model web; do
  launchctl bootout system/com.praponb.batch2stream-$a 2>/dev/null || true
  install -m 644 -o root -g wheel $REPO/webapp/launchd/com.praponb.batch2stream-$a.plist /Library/LaunchDaemons/
  launchctl bootstrap system /Library/LaunchDaemons/com.praponb.batch2stream-$a.plist
done

echo "== 4) ตรวจ: start, stop/start ผ่าน flag (ไม่ใช้ sudo), restart web"
as_u $SVC model-start
as_u $SVC model-stop
sleep 5
pgrep -qx omlx-server && { echo "FAIL: oMLX came back while the model-off flag exists"; exit 1; }
as_u $SVC model-start
as_u $SVC web-restart
as_u $SVC status
echo "OK: batch2stream runs as LaunchDaemons"

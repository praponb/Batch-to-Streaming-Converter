#!/bin/zsh
# ย้าย batch2stream.praponb.com จาก Ubuntu มา Mac mini — รันบน Mac mini (ไม่ต้อง sudo ทั้งสคริปต์ จะถาม sudo เอง)
# ต้องมีก่อน: setup.sh ทำงานแล้ว และ benchmark v6 บน Mac mini ได้ 19/20 (เหลือ HO9 อย่างเดียว)
# config ของ tunnel ใช้ไฟล์เดียวกับ Ubuntu (webapp/ubuntu/cloudflared-batch2stream.yml) จึงรัน 2 connector พร้อมกันได้ชั่วคราว
# — 404 ครั้งก่อนเกิดจาก config ไม่เหมือนกัน
#
# ย้อนกลับ: ssh -t prapon@192.168.1.49 'sudo systemctl enable --now batch2stream-web cloudflared-batch2stream'
#          sudo launchctl unload -w /Library/LaunchDaemons/com.praponb.cloudflared-batch2stream.plist
#          cloudflared tunnel info batch2stream     # ต้องเหลือ connector เดียว (linux_amd64)
set -e
export PATH=/opt/homebrew/bin:$PATH   # ssh b2s-mini '...' ไม่โหลด .zprofile จึงไม่มี brew ใน PATH (cloudflared)
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
TUNNEL_ID=0644141d-f671-490f-a0f9-4f34fe6fe69f
CREDS=$HOME/.cloudflared/$TUNNEL_ID.json
UBUNTU=prapon@192.168.1.49

[[ -f $CREDS ]] || { echo "ไม่พบ $CREDS (คัดลอกจาก b2s-macmini-transfer/)"; exit 1; }

# 1) model (oMLX) + web (LaunchAgents) — เช็ค health ก่อนเปิด tunnel
# oMLX ตอบ /health 503 จนกว่าโมเดลที่ pin ไว้จะโหลดเสร็จ จึงรอได้ถึง 5 นาที
launchctl load -w ~/Library/LaunchAgents/com.praponb.batch2stream-model.plist 2>/dev/null || true
launchctl load -w ~/Library/LaunchAgents/com.praponb.batch2stream-web.plist 2>/dev/null || true
echo "รอโมเดลโหลด..."
for _ in {1..150}; do
  curl -sf -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health | grep -q '"model":"ok"' && break
  sleep 2
done
curl -sf -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health | grep '"model":"ok"' \
  || { echo "health ไม่ผ่าน — ดู ~/Library/Logs/batch2stream-*.log"; exit 1; }

# 2) connector บน Mac mini (LaunchDaemon) — Ubuntu ยังเสิร์ฟอยู่ จึงไม่มี downtime
sudo install -d -m 755 /etc/cloudflared-batch2stream
sudo install -m 644 $REPO/webapp/ubuntu/cloudflared-batch2stream.yml /etc/cloudflared-batch2stream/config.yml
sudo install -m 600 $CREDS /etc/cloudflared-batch2stream/
sudo install -m 644 $REPO/webapp/macmini/com.praponb.cloudflared-batch2stream.plist /Library/LaunchDaemons/
sudo launchctl load -w /Library/LaunchDaemons/com.praponb.cloudflared-batch2stream.plist
sleep 10
cloudflared tunnel info batch2stream     # ตอนนี้ต้องมี 2 connector: darwin_arm64 + linux_amd64
read -q "?มีทั้ง darwin_arm64 และ linux_amd64 ใช่ไหม? ปิดฝั่ง Ubuntu ต่อ [y/N] " || { echo; echo "หยุดไว้ก่อน (ยังมี 2 connector)"; exit 1; }
echo

# 3) ปิด batch2stream บน Ubuntu (ถามรหัส sudo ของ Ubuntu) — ไม่แตะ ollama และ cloudflared.service (inventory-tunnel)
# เก็บโมเดล batch2stream:v6-q8 ไว้สำหรับย้อนกลับ
ssh -t $UBUNTU 'sudo systemctl disable --now cloudflared-batch2stream batch2stream-web'
sleep 5
cloudflared tunnel info batch2stream     # ต้องเหลือ connector เดียว (darwin_arm64)
curl -s -o /dev/null -w 'public: %{http_code}\n' https://batch2stream.praponb.com/   # 302 (Access login)
ssh $UBUNTU 'systemctl is-active ollama cloudflared'                                # inventory ยังต้อง active
curl -s -o /dev/null -w 'inventory: %{http_code}\n' https://inventory.praponb.com/  # 200

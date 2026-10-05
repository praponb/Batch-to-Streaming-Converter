#!/bin/zsh
# ย้าย batch2stream.praponb.com จาก Mac ไป Ubuntu — รันบน Mac หลังจาก install.sh บน Ubuntu ทำงานแล้ว
# (ระหว่างที่มี 2 connector ทั้งสองฝั่งเสิร์ฟ v6 ได้ จึงไม่มี downtime; ปิดฝั่ง Mac ทิ้งเพื่อให้เหลือ connector เดียว)
# ย้อนกลับ: sudo launchctl load -w /Library/LaunchDaemons/com.cloudflare.cloudflared.plist
#          launchctl load -w ~/Library/LaunchAgents/com.praponb.batch2stream-{model,web}.plist
#          แล้ว ssh prapon@192.168.1.49 'sudo systemctl disable --now cloudflared-batch2stream'
set -e
sudo launchctl unload -w /Library/LaunchDaemons/com.cloudflare.cloudflared.plist
launchctl unload -w ~/Library/LaunchAgents/com.praponb.batch2stream-web.plist
launchctl unload -w ~/Library/LaunchAgents/com.praponb.batch2stream-model.plist
sleep 5
cloudflared tunnel info batch2stream     # ต้องเหลือ connector เดียว (ARCHITECTURE linux_amd64)
curl -s -o /dev/null -w 'public: %{http_code}\n' https://batch2stream.praponb.com/   # 302 (Access login)

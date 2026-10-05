#!/bin/bash
# ติดตั้งบน Ubuntu (192.168.1.49): sudo ~/batch2stream/webapp/ubuntu/install.sh
# ต้องมีก่อน: ~/batch2stream/{webapp,.venv}, โมเดล Ollama batch2stream:v6-q4, credentials ของ tunnel ใน ~/batch2stream/secrets/
# ไม่แตะ cloudflared.service (inventory-tunnel) — batch2stream ใช้ service แยก
set -euo pipefail
B2S=/home/prapon/batch2stream
TUNNEL_ID=0644141d-f671-490f-a0f9-4f34fe6fe69f

install -m 644 "$B2S/webapp/ubuntu/batch2stream-web.service" /etc/systemd/system/
install -m 644 "$B2S/webapp/ubuntu/cloudflared-batch2stream.service" /etc/systemd/system/
install -d -m 755 /etc/cloudflared-batch2stream
install -m 644 "$B2S/webapp/ubuntu/cloudflared-batch2stream.yml" /etc/cloudflared-batch2stream/config.yml
install -m 600 "$B2S/secrets/$TUNNEL_ID.json" /etc/cloudflared-batch2stream/
systemctl daemon-reload

systemctl enable --now batch2stream-web
for _ in $(seq 20); do
  curl -sf -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health && break
  sleep 1
done
echo

systemctl enable --now cloudflared-batch2stream
sleep 5
systemctl --no-pager --lines=5 status cloudflared-batch2stream

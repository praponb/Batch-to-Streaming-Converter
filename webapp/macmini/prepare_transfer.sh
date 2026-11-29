#!/bin/zsh
# Phase 0 — รันบน MacBook M2: รวมของที่ไม่อยู่ใน git ไว้ที่ ~/b2s-macmini-transfer แล้วย้ายไป Mac mini ด้วย rsync ผ่าน ssh (ห้ามผ่าน git/cloud)
# ห้ามใส่โฟลเดอร์นี้ใน git หรือ cloud: มี credentials ของ tunnel
# ไม่เอา config.yml ของ M2 ไปด้วย (มี route line-bot ที่ Ubuntu ไม่มี) — Mac mini ใช้ config เดียวกับ Ubuntu
# release v6 ดาวน์โหลดช้า (~80 KB/s ⇒ ~17 นาที)
set -euo pipefail
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
XFER=$HOME/b2s-macmini-transfer
TUNNEL_ID=0644141d-f671-490f-a0f9-4f34fe6fe69f
ZIP_SHA=07f12cea2cba728cfc8cf47d7497bb79193ade0096b0da478a8cc10b17c6dc72
cd $REPO

# 1) credentials ของ tunnel batch2stream + cert.pem (ใช้กับ cloudflared tunnel info)
mkdir -p $XFER/cloudflared $XFER/extras
chmod 700 $XFER
install -m 600 ~/.cloudflared/$TUNNEL_ID.json ~/.cloudflared/cert.pem $XFER/cloudflared/

# 2) adapter รุ่นเก่า + checkpoint (ไม่อยู่ใน git และไม่อยู่ใน release) — ไม่จำเป็นต่อการเสิร์ฟ v6
rsync -a adapters_7b adapters_3b adapters_7b_v2 adapters_7b_v3 adapters_7b_v4 adapters_7b_v5 ckpt_eval $XFER/extras/

# 3) เช็คว่า release v6 ดาวน์โหลดได้และตรงกับ adapter ที่ใช้อยู่
T=$(mktemp -d)
gh release download v6 -R praponb/Batch-to-Streaming-Converter -p adapters_7b_v6.zip -D $T
echo "$ZIP_SHA  $T/adapters_7b_v6.zip" | shasum -a 256 -c
unzip -q $T/adapters_7b_v6.zip -d $T/x
REL=$(find $T/x -name adapters.safetensors -not -path '*/__MACOSX/*' | head -1)
[[ $(shasum -a 256 < $REL) == $(shasum -a 256 < adapters_7b_v6/adapters.safetensors) ]] \
  && echo "release v6: ตรงกับ adapters_7b_v6/adapters.safetensors" \
  || { echo "release v6 ไม่ตรงกับ adapter ที่ใช้อยู่!"; exit 1; }
rm -rf $T

du -sh $XFER
echo "ย้ายไป Mac mini: rsync -a $XFER/ b2s-mini:b2s-macmini-transfer/"

#!/bin/zsh
# Phase 1 — ติดตั้ง batch2stream บน Mac mini (ยังไม่เปิด tunnel, เว็บยังเสิร์ฟจาก Ubuntu) — รันซ้ำได้
# ก่อนรัน:
#   1. ติดตั้ง Homebrew, แล้ว brew install gh && gh auth login
#   2. gh repo clone praponb/Batch-to-Streaming-Converter ~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx -- -b b_pbv_main
#      (ใช้ user praponb และ path นี้ เพราะ plist ใน webapp/launchd/ อ้าง path นี้ตรง ๆ)
#   3. คัดลอก b2s-macmini-transfer/ (จาก prepare_transfer.sh บน M2) มาไว้ที่ ~/b2s-macmini-transfer
# ไม่ต้อง sudo ทั้งสคริปต์ (pmset จะถาม sudo เอง)
set -euo pipefail
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
XFER=$HOME/b2s-macmini-transfer
BASE=mlx-community/Qwen2.5-Coder-7B-Instruct-4bit
ZIP_SHA=07f12cea2cba728cfc8cf47d7497bb79193ade0096b0da478a8cc10b17c6dc72

[[ -d $REPO/.git ]] || { echo "repo ต้องอยู่ที่ $REPO"; exit 1; }
[[ -d $XFER/cloudflared ]] || { echo "ไม่พบ $XFER/cloudflared (รัน prepare_transfer.sh บน M2 ก่อน)"; exit 1; }
cd $REPO

echo "== 1) Homebrew packages"
brew install python@3.14 uv openjdk@17 cloudflared gh

echo "== 2) .venv (mlx ล่าสุด — ชิป M6 อาจต้องใช้รุ่นใหม่กว่า 0.32 บน M2)"
[[ -x .venv/bin/python ]] || /opt/homebrew/bin/python3.14 -m venv .venv
.venv/bin/pip install -q --upgrade pip
.venv/bin/pip install -q mlx-lm transformers huggingface-hub -r webapp/requirements.txt
.venv/bin/pip freeze | grep -iE '^(mlx|mlx-lm|mlx-metal)=='

echo "== 3) .venv-validate (ขั้นตอนตาม README: apache-beam build จาก source)"
if [[ ! -x .venv-validate/bin/python ]]; then
  uv venv .venv-validate --python 3.11
  VIRTUAL_ENV=.venv-validate uv pip install 'setuptools<81' wheel 'cython<3' 'numpy<1.25' 'grpcio-tools<1.55'
  VIRTUAL_ENV=.venv-validate uv pip install --no-build-isolation-package apache-beam 'apache-flink==1.20.*' pyspark
fi

echo "== 4) adapters_7b_v6 จาก GitHub Release v6"
if [[ ! -f adapters_7b_v6/adapters.safetensors ]]; then
  T=$(mktemp -d)
  gh release download v6 -R praponb/Batch-to-Streaming-Converter -p adapters_7b_v6.zip -D $T
  echo "$ZIP_SHA  $T/adapters_7b_v6.zip" | shasum -a 256 -c
  unzip -q $T/adapters_7b_v6.zip -d $T/x
  SRC=$(dirname "$(find $T/x -name adapters.safetensors -not -path '*/__MACOSX/*' | head -1)")
  mkdir -p adapters_7b_v6 && cp $SRC/* adapters_7b_v6/
  rm -rf $T
fi

echo "== 5) base model $BASE (~4 GB)"
.venv/bin/hf download $BASE > /dev/null

echo "== 6) ของจาก M2: credentials ของ tunnel + adapter รุ่นเก่า/checkpoint"
mkdir -p ~/.cloudflared && chmod 700 ~/.cloudflared
install -m 600 $XFER/cloudflared/* ~/.cloudflared/
if [[ -d $XFER/extras ]]; then rsync -a $XFER/extras/ ./; fi

echo "== 7) LaunchAgents สำหรับ model + web (ติดตั้งไว้ แต่ยังไม่ load — load ตอน Phase 2 / cutover.sh)"
mkdir -p ~/Library/LaunchAgents
cp webapp/launchd/com.praponb.batch2stream-{model,web}.plist ~/Library/LaunchAgents/

echo "== 8) ไม่ sleep, เปิดเครื่องเองหลังไฟดับ"
sudo pmset -a sleep 0 disksleep 0 powernap 0 autorestart 1 womp 1
pmset -g | grep -E ' (sleep|autorestart|womp) '

cat <<'EOF'

เสร็จ Phase 1 — ต่อด้วย Phase 2 (ดู webapp/macmini/README.md):
  HF_HUB_OFFLINE=1 .venv/bin/python benchmark.py --adapter ./adapters_7b_v6 --report benchmark_report_v6_macmini.md
  ต้องได้ 19/20 และพลาดแค่ HO9 ก่อนจะรัน cutover.sh
EOF

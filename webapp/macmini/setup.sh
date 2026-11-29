#!/bin/zsh
# Phase 1 — ติดตั้ง batch2stream บน Mac mini (ยังไม่เปิด tunnel, เว็บยังเสิร์ฟจาก Ubuntu) — รันซ้ำได้
# ทำผ่าน terminal ทั้งหมด (ssh จาก MacBook) ดูขั้นตอนเต็มใน macmini-m6-migration.md Phase 1; ก่อนรัน:
#   1. ติดตั้ง Homebrew แล้ว brew install gh
#   2. จาก MacBook: gh auth token | ssh b2s-mini '/opt/homebrew/bin/gh auth login --with-token'
#   3. gh repo clone praponb/Batch-to-Streaming-Converter ~/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx -- -b b_pbv_main
#      (ใช้ user praponb และ path นี้ เพราะ plist ใน webapp/launchd/ อ้าง path นี้ตรง ๆ)
#   4. จาก MacBook: rsync -a ~/b2s-macmini-transfer/ b2s-mini:b2s-macmini-transfer/   (ห้ามผ่าน git/cloud)
# ไม่ต้อง sudo ทั้งสคริปต์ (pmset จะถาม sudo เอง)
set -euo pipefail
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
XFER=$HOME/b2s-macmini-transfer
BASE=mlx-community/Qwen2.5-Coder-7B-Instruct-4bit
BASE_Q35=mlx-community/Qwen3.5-9B-MLX-4bit
ZIP_SHA=07f12cea2cba728cfc8cf47d7497bb79193ade0096b0da478a8cc10b17c6dc72
# oMLX: wheel จาก GitHub Release มี native kernels (Qwen 3.5 ต้องใช้) build มาแล้ว — ไม่ต้องมี Xcode
# อัปเกรด: เปลี่ยน 3 ค่านี้ (sha256 ดูจาก: gh api repos/jundot/omlx/releases/tags/vX --jq '.assets[]|[.name,.digest]')
OMLX_VER=0.8.4
OMLX_WHL=omlx-0.8.4-cp313-cp313-macosx_15_0_universal2.whl
OMLX_SHA=42d5f45c21368d2d1edd5aa843407d545a4188f98dd601284dfe0edca768c230

[[ -d $REPO/.git ]] || { echo "repo ต้องอยู่ที่ $REPO"; exit 1; }
[[ -d $XFER/cloudflared ]] || { echo "ไม่พบ $XFER/cloudflared (รัน prepare_transfer.sh บน M2 แล้ว rsync มาก่อน)"; exit 1; }
cd $REPO

echo "== 1) Homebrew packages"
brew install python@3.14 uv openjdk@17 cloudflared gh

echo "== 2) .venv (mlx ล่าสุด — ชิป M6 อาจต้องใช้รุ่นใหม่กว่า 0.32 บน M2) สำหรับเทรน, benchmark, เว็บ"
[[ -x .venv/bin/python ]] || /opt/homebrew/bin/python3.14 -m venv .venv
.venv/bin/pip install -q --upgrade pip
.venv/bin/pip install -q mlx-lm transformers huggingface-hub -r webapp/requirements.txt
.venv/bin/pip freeze | grep -iE '^(mlx|mlx-lm|mlx-metal)=='
.venv/bin/python -c "import mlx_lm.models.qwen3_5" || { echo "mlx-lm นี้ยังไม่รองรับ Qwen 3.5"; exit 1; }

echo "== 3) .venv-validate (ขั้นตอนตาม README: apache-beam build จาก source)"
if [[ ! -x .venv-validate/bin/python ]]; then
  uv venv .venv-validate --python 3.11
  VIRTUAL_ENV=.venv-validate uv pip install 'setuptools<81' wheel 'cython<3' 'numpy<1.25' 'grpcio-tools<1.55'
  VIRTUAL_ENV=.venv-validate uv pip install --no-build-isolation-package apache-beam 'apache-flink==1.20.*' pyspark
fi

echo "== 4) .venv-omlx: oMLX $OMLX_VER (Python 3.13, แยกจาก .venv เพราะ oMLX pin mlx/mlx-lm ของตัวเอง)"
if [[ "$(.venv-omlx/bin/omlx --version 2>/dev/null)" != *$OMLX_VER* ]]; then
  T=$(mktemp -d)
  gh release download v$OMLX_VER -R jundot/omlx -p $OMLX_WHL -D $T
  echo "$OMLX_SHA  $T/$OMLX_WHL" | shasum -a 256 -c
  [[ -x .venv-omlx/bin/python ]] || uv venv .venv-omlx --python 3.13
  VIRTUAL_ENV=.venv-omlx uv pip install $T/$OMLX_WHL
  rm -rf $T
fi
.venv-omlx/bin/omlx --version
.venv-omlx/bin/python - <<'EOF'
from omlx.custom_kernels import native_kernel_status
missing = [k for k, v in native_kernel_status().items() if not v["available"]]
print("native kernels:", "all available" if not missing else f"MISSING {missing}")
if missing:
    raise SystemExit("Qwen 3.5 would fall back to slow paths; check the wheel matches this Python/macOS")
EOF
for flag in --model-dir --headless --max-concurrent-requests --memory-guard-gb --no-cache; do   # ที่ run_model.sh ใช้
  .venv-omlx/bin/omlx serve --help | grep -q -- $flag || { echo "omlx serve ไม่มี $flag — แก้ webapp/run_model.sh"; exit 1; }
done

echo "== 5) adapters_7b_v6 จาก GitHub Release v6"
if [[ ! -f adapters_7b_v6/adapters.safetensors ]]; then
  T=$(mktemp -d)
  gh release download v6 -R praponb/Batch-to-Streaming-Converter -p adapters_7b_v6.zip -D $T
  echo "$ZIP_SHA  $T/adapters_7b_v6.zip" | shasum -a 256 -c
  unzip -q $T/adapters_7b_v6.zip -d $T/x
  SRC=$(dirname "$(find $T/x -name adapters.safetensors -not -path '*/__MACOSX/*' | head -1)")
  mkdir -p adapters_7b_v6 && cp $SRC/* adapters_7b_v6/
  rm -rf $T
fi

echo "== 6) base models: $BASE (~4 GB), $BASE_Q35 (~6 GB, สำหรับเทรน Qwen 3.5)"
.venv/bin/hf download $BASE > /dev/null
.venv/bin/hf download $BASE_Q35 > /dev/null

echo "== 7) ของจาก M2: credentials ของ tunnel + adapter รุ่นเก่า/checkpoint"
mkdir -p ~/.cloudflared && chmod 700 ~/.cloudflared
install -m 600 $XFER/cloudflared/* ~/.cloudflared/
if [[ -d $XFER/extras ]]; then rsync -a $XFER/extras/ ./; fi

echo "== 8) โมเดลที่ oMLX เสิร์ฟ: b2s-v6 = $BASE + adapters_7b_v6 (pin ไว้ให้โหลดตั้งแต่ start)"
HF_HUB_OFFLINE=1 .venv/bin/python webapp/macmini/omlx_settings.py add --base $BASE --adapter ./adapters_7b_v6 --alias b2s-v6 --pin
grep -q '^B2S_MODEL_NAME=b2s-v6$' webapp/serving.env || echo "หมายเหตุ: webapp/serving.env ไม่ได้ชี้ไปที่ b2s-v6"

echo "== 9) LaunchAgents สำหรับ model (oMLX) + web (ติดตั้งไว้ แต่ยังไม่ load — load ตอน Phase 2 / cutover.sh)"
mkdir -p ~/Library/LaunchAgents
cp webapp/launchd/com.praponb.batch2stream-{model,web}.plist ~/Library/LaunchAgents/

echo "== 10) ไม่ sleep, เปิดเครื่องเองหลังไฟดับ"
sudo pmset -a sleep 0 disksleep 0 powernap 0 autorestart 1 womp 1
pmset -g | grep -E ' (sleep|autorestart|womp) '

cat <<'EOF'

เสร็จ Phase 1 — ต่อด้วย Phase 2 (ดู macmini-m6-migration.md):
  launchctl load -w ~/Library/LaunchAgents/com.praponb.batch2stream-{model,web}.plist
  .venv/bin/python benchmark.py --api-url http://127.0.0.1:8080 --api-model b2s-v6 --no-thinking --report benchmark_report_v6_omlx.md
  ต้องได้ 19/20 และพลาดแค่ HO9 ก่อนจะรัน cutover.sh
EOF

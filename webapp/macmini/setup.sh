#!/bin/zsh
# ติดตั้ง batch2stream (v8) บน Mac mini ใหม่ทั้งหมด — รันซ้ำได้ (ข้ามขั้นที่ทำแล้ว)
# ก่อนรัน:
#   1. ติดตั้ง Homebrew แล้ว brew install gh; gh auth login
#   2. gh repo clone praponb/Batch-to-Streaming-Converter ~/GitHub/Batch-to-Streaming-Converter
#      (ใช้ user praponb และ path นี้ เพราะ plist ใน webapp/launchd/ อ้าง path นี้ตรง ๆ)
#   3. credentials ของ tunnel batch2stream (<tunnel-id>.json) ต้องอยู่ใน ~/.cloudflared/ (ห้ามผ่าน git/cloud)
# ถ้าต้องการแค่ .venv-validate (สำหรับ benchmark/validate_streaming.py) ให้ดูขั้น 3 แล้วรันเฉพาะส่วนนั้น
# ไม่ต้อง sudo ทั้งสคริปต์ (pmset จะถาม sudo เอง)
set -euo pipefail
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
BASE=$HOME/mlx-models/Qwen3.8-9B-Distill-MLX-4bit
BASE_SRC=empero-ai/Qwen3.8-9B-Distill
ADAPTER=adapters_q38_9b_v8
ZIP_SHA=27f17bdb7be5a633f8be613080bb998cbc93e2e573f2163673c513f6a526aaf7
ALIAS=b2s-q38-v8
# oMLX: wheel จาก GitHub Release มี native kernels (Qwen 3.5 ต้องใช้) build มาแล้ว — ไม่ต้องมี Xcode
# อัปเกรด: เปลี่ยน 3 ค่านี้ (sha256 ดูจาก: gh api repos/jundot/omlx/releases/tags/vX --jq '.assets[]|[.name,.digest]')
OMLX_VER=0.8.4
OMLX_WHL=omlx-0.8.4-cp313-cp313-macosx_15_0_universal2.whl
OMLX_SHA=42d5f45c21368d2d1edd5aa843407d545a4188f98dd601284dfe0edca768c230

[[ -d $REPO/.git ]] || { echo "repo ต้องอยู่ที่ $REPO"; exit 1; }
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

echo "== 5) $ADAPTER จาก GitHub Release q38-v8"
if [[ ! -f $ADAPTER/adapters.safetensors ]]; then
  T=$(mktemp -d)
  gh release download q38-v8 -R praponb/Batch-to-Streaming-Converter -p $ADAPTER.zip -D $T
  echo "$ZIP_SHA  $T/$ADAPTER.zip" | shasum -a 256 -c
  unzip -q $T/$ADAPTER.zip -d $T/x
  SRC=$(dirname "$(find $T/x -name adapters.safetensors -not -path '*/__MACOSX/*' | head -1)")
  mkdir -p $ADAPTER && cp $SRC/adapters.safetensors $SRC/adapter_config.json $ADAPTER/
  rm -rf $T
fi

echo "== 6) base model: $BASE (แปลง $BASE_SRC เป็น 4-bit; โหลด bf16 ~19 GB ครั้งเดียว ลบ cache ได้หลังแปลง)"
if [[ ! -f $BASE/config.json ]]; then
  mkdir -p ${BASE:h}
  .venv/bin/mlx_lm.convert --hf-path $BASE_SRC --mlx-path $BASE -q --q-bits 4 --q-group-size 64
  echo "แปลงเสร็จ: ลบต้นฉบับ bf16 ได้ด้วย  .venv/bin/hf cache rm model/$BASE_SRC  (ห้าม hf cache prune)"
fi

echo "== 7) โมเดลที่ oMLX เสิร์ฟ: $ALIAS = $BASE + $ADAPTER (thinking off, pin ไว้ให้โหลดตั้งแต่ start)"
.venv/bin/python webapp/macmini/omlx_settings.py list | grep -q "^$ALIAS " \
  || HF_HUB_OFFLINE=1 .venv/bin/python webapp/macmini/omlx_settings.py add --base $BASE --adapter ./$ADAPTER --alias $ALIAS --pin --no-thinking
grep -q "^B2S_MODEL_NAME=$ALIAS\$" webapp/serving.env || echo "หมายเหตุ: webapp/serving.env ไม่ได้ชี้ไปที่ $ALIAS"

echo "== 8) tunnel credentials"
ls ~/.cloudflared/*.json >/dev/null 2>&1 || echo "หมายเหตุ: ยังไม่มี credentials ของ tunnel ใน ~/.cloudflared/"

echo "== 9) model (oMLX) + web + tunnel เป็น LaunchDaemons (start ตอนปลดล็อก FileVault โดยไม่ต้อง login): รันแยกด้วย sudo"
echo "   sudo ./webapp/macmini/install_daemons.sh   (+ tunnel: webapp/macmini/com.praponb.cloudflared-batch2stream.plist,"
echo "   config webapp/macmini/cloudflared-batch2stream.yml -> /etc/cloudflared-batch2stream/config.yml)"

echo "== 10) ไม่ sleep, เปิดเครื่องเองหลังไฟดับ"
sudo pmset -a sleep 0 disksleep 0 powernap 0 autorestart 1 womp 1
pmset -g | grep -E ' (sleep|autorestart|womp) '

cat <<'EOF'

เสร็จ — ต่อด้วย:
  sudo ./webapp/macmini/install_daemons.sh
  ./webapp/macmini/b2s_service.sh status
  .venv/bin/python benchmark.py --api-url http://127.0.0.1:8080 --api-model b2s-q38-v8 --no-thinking --report benchmark_report_q38_9b_v8_omlx.md
  ต้องได้ 20/20 (เท่ากับ report ใน repo) ก่อนเปิด tunnel
EOF

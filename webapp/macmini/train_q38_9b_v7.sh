#!/bin/zsh
# Qwen3.8-9B (community distill: empero-ai/Qwen3.8-9B-Distill = Qwen3.5-9B + SFT จาก Qwen3.8 2.4T) บน data_v7
# แปลงเป็น MLX 4-bit (group 64 แบบเดียวกับ mlx-community/Qwen3.5-9B-MLX-4bit) -> smoke -> train -> benchmark
# รันแบบ detached ให้ site offline:
#   zsh -o no_bg_nice -c 'UNLOAD_MODEL=1 nohup ./webapp/macmini/train_q38_9b_v7.sh > train_q38_9b_v7_all.log 2>&1 &'
set -uo pipefail
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
CONFIG=lora_config_q38_9b_v7.yaml
SRC=empero-ai/Qwen3.8-9B-Distill
BASE=$HOME/mlx-models/Qwen3.8-9B-Distill-MLX-4bit
ADAPTER=./adapters_q38_9b_v7
cd $REPO || exit 1
export HF_HUB_OFFLINE=1

fail() { echo "PIPELINE FAILED $1 $(date +%H:%M)"; exit 1; }
fails() { grep -E '^\| .*❌ FAIL' $1 | cut -d'|' -f2 | tr -d ' ' | tr '\n' ' '; }
score() { grep -oE '[0-9]+/[0-9]+ \([0-9]+%\)' $1 | head -1; }
bench() {
  if [[ -f $2 ]]; then echo "skip bench: $2 exists"; return; fi
  echo "STAGE bench $1 $(date +%H:%M)"
  .venv/bin/python benchmark.py --model $BASE --no-thinking --adapter $1 --report $2 2>&1 | grep -v Warning
  (( pipestatus[1] == 0 )) || fail "bench $1"
}

if [[ ${UNLOAD_MODEL:-0} == 1 ]]; then
  ./webapp/macmini/b2s_service.sh model-stop || exit 1
  trap './webapp/macmini/b2s_service.sh model-start && echo "model back $(date +%H:%M)" \
    || echo "WARNING: the model did not come back, the site is still offline. Run: ./webapp/macmini/b2s_service.sh model-start"' EXIT
  echo "the site is offline until this script ends"
fi

if [[ ! -f $BASE/config.json ]]; then
  echo "STAGE convert $SRC -> $BASE $(date +%H:%M)"
  mkdir -p ${BASE:h}
  .venv/bin/mlx_lm.convert --hf-path $SRC --mlx-path $BASE -q --q-bits 4 --q-group-size 64 2>&1 | grep -v Warning
  [[ -f $BASE/config.json ]] || fail "convert"
fi

if [[ ! -f $ADAPTER/0000800_adapters.safetensors ]]; then
  echo "STAGE smoke $(date +%H:%M)"
  rm -rf /tmp/b2s-q38-9b-smoke
  .venv/bin/mlx_lm.lora --config $CONFIG --iters 20 --steps-per-eval 20 --adapter-path /tmp/b2s-q38-9b-smoke \
    > train_q38_9b_v7_smoke.log 2>&1 || fail "smoke test (see train_q38_9b_v7_smoke.log)"
  sed 's/\x1b\[[0-9;]*m//g' train_q38_9b_v7_smoke.log | grep -E '^\s+20\s|Peak' | tail -2
  rm -rf /tmp/b2s-q38-9b-smoke
fi

if [[ -f $ADAPTER/0000800_adapters.safetensors ]]; then
  echo "skip train: $ADAPTER done"
else
  echo "STAGE train $ADAPTER $(date +%H:%M)"
  .venv/bin/mlx_lm.lora --config $CONFIG > train_q38_9b_v7.log 2>&1 || fail "train (see train_q38_9b_v7.log)"
fi

bench $ADAPTER benchmark_report_q38_9b_v7.md
mkdir -p ckpt_eval/q38_9b_v7_600 && cp $ADAPTER/adapter_config.json ckpt_eval/q38_9b_v7_600/ \
  && cp $ADAPTER/0000600_adapters.safetensors ckpt_eval/q38_9b_v7_600/adapters.safetensors || fail "copy checkpoint 600"
bench ./ckpt_eval/q38_9b_v7_600 ckpt_eval/report_q38_9b_v7_600.md

echo
echo "== Summary (deploy only if it scores higher than the live model and fails nothing the live model passes)"
for r in benchmark_report_v6.md benchmark_report_v7.md benchmark_report_q35_9b_v7.md ckpt_eval/report_q35_9b_v7_600.md \
         benchmark_report_q38_9b_v7.md ckpt_eval/report_q38_9b_v7_600.md; do
  [[ -f $r ]] && printf '%-36s %-12s fails: %s\n' $r "$(score $r)" "$(fails $r)"
done
echo "PIPELINE DONE $(date +%H:%M)"

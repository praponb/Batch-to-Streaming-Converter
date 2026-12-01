#!/bin/zsh
# รอบเทรน Qwen3.8-9B distill ทีละรอบ (เริ่มจากศูนย์ทุกรอบ เปลี่ยน setting ทีละอย่าง)
#   ./webapp/macmini/train_q38_round.sh r1      -> lora_config_q38_9b_r1.yaml, adapters_q38_9b_r1,
#                                                 benchmark_report_q38_9b_r1.md, ckpt_eval/report_q38_9b_r1_<iters-200>.md
#                                                 + the new-pattern suite: benchmark_report_np_q38_9b_r1.md, ckpt_eval/report_np_q38_9b_r1_<iters-200>.md
# ต้องมี ~/mlx-models/Qwen3.8-9B-Distill-MLX-4bit ก่อน (สร้างโดย webapp/macmini/setup.sh ขั้น 6) และ .venv-validate (ขั้น 3)
# รันแบบ detached ให้ site offline:
#   zsh -o no_bg_nice -c 'UNLOAD_MODEL=1 nohup ./webapp/macmini/train_q38_round.sh r1 > train_q38_9b_r1_all.log 2>&1 &'
set -uo pipefail
TAG=${1:?usage: train_q38_round.sh <tag>}
REPO=/Users/praponb/GitHub/Batch-to-Streaming-Converter/batch2streaming-mlx
CONFIG=lora_config_q38_9b_$TAG.yaml
BASE=$HOME/mlx-models/Qwen3.8-9B-Distill-MLX-4bit
ADAPTER=./adapters_q38_9b_$TAG
cd $REPO || exit 1
export HF_HUB_OFFLINE=1
[[ -f $CONFIG ]] || { echo "missing $CONFIG"; exit 1; }
[[ -f $BASE/config.json ]] || { echo "missing $BASE (run webapp/macmini/setup.sh step 6 first)"; exit 1; }
ITERS=$(sed -n 's/^iters: *//p' $CONFIG)
CKPT=$(printf '%07d' $(( ITERS - 200 )))

fail() { echo "PIPELINE FAILED $1 $(date +%H:%M)"; exit 1; }
fails() { grep -E '^\| .*❌ FAIL' $1 | cut -d'|' -f2 | tr -d ' ' | tr '\n' ' '; }
score() { grep -oE '[0-9]+/[0-9]+ \([0-9]+%\)' $1 | head -1; }
bench() {  # bench <adapter> <report> [suite]
  local suite=${3:-core}
  if [[ -f $2 ]]; then echo "skip bench: $2 exists"; return; fi
  echo "STAGE bench $suite $1 $(date +%H:%M)"
  .venv/bin/python benchmark.py --suite $suite --model $BASE --no-thinking --adapter $1 --report $2 2>&1 | grep -v Warning
  (( pipestatus[1] == 0 )) || fail "bench $suite $1"
}

if [[ ${UNLOAD_MODEL:-0} == 1 ]]; then
  ./webapp/macmini/b2s_service.sh model-stop || exit 1
  trap './webapp/macmini/b2s_service.sh model-start && echo "model back $(date +%H:%M)" \
    || echo "WARNING: the model did not come back, the site is still offline. Run: ./webapp/macmini/b2s_service.sh model-start"' EXIT
  echo "the site is offline until this script ends"
fi
echo "ROUND $TAG: $(grep -E '^(iters|num_layers|learning_rate|seed):|rank:|arguments:' $CONFIG | tr -s ' ' | tr '\n' ' ')"

FINAL=$ADAPTER/$(printf '%07d' $ITERS)_adapters.safetensors
if [[ ! -f $FINAL ]]; then
  echo "STAGE smoke $(date +%H:%M)"
  rm -rf /tmp/b2s-q38-$TAG-smoke
  .venv/bin/mlx_lm.lora --config $CONFIG --iters 20 --steps-per-eval 20 --adapter-path /tmp/b2s-q38-$TAG-smoke \
    > train_q38_9b_${TAG}_smoke.log 2>&1 || fail "smoke test (see train_q38_9b_${TAG}_smoke.log)"
  sed 's/\x1b\[[0-9;]*m//g' train_q38_9b_${TAG}_smoke.log | grep -E '^\s+20\s' | tail -1
  rm -rf /tmp/b2s-q38-$TAG-smoke
  echo "STAGE train $ADAPTER $(date +%H:%M)"
  .venv/bin/mlx_lm.lora --config $CONFIG > train_q38_9b_$TAG.log 2>&1 || fail "train (see train_q38_9b_$TAG.log)"
else
  echo "skip train: $ADAPTER done"
fi

bench $ADAPTER benchmark_report_q38_9b_$TAG.md
C=ckpt_eval/q38_9b_${TAG}_$(( ITERS - 200 ))
mkdir -p $C && cp $ADAPTER/adapter_config.json $C/ && cp $ADAPTER/${CKPT}_adapters.safetensors $C/adapters.safetensors \
  || fail "copy checkpoint $(( ITERS - 200 ))"
bench ./$C ckpt_eval/report_q38_9b_${TAG}_$(( ITERS - 200 )).md
bench $ADAPTER benchmark_report_np_q38_9b_$TAG.md np
bench ./$C ckpt_eval/report_np_q38_9b_${TAG}_$(( ITERS - 200 )).md np

echo
echo "== Summary (live: q38 v8, core 20/20, np 17/20 in-process)"
for r in benchmark_report_q38_9b_v8.md benchmark_report_np_q38_9b_v8.md \
         benchmark_report_q38_9b_$TAG.md ckpt_eval/report_q38_9b_${TAG}_$(( ITERS - 200 )).md \
         benchmark_report_np_q38_9b_$TAG.md ckpt_eval/report_np_q38_9b_${TAG}_$(( ITERS - 200 )).md; do
  [[ -f $r ]] && printf '%-48s %-12s fails: %s\n' $r "$(score $r)" "$(fails $r)"
done
echo "PIPELINE DONE $TAG $(date +%H:%M)"

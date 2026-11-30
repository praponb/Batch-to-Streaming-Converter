#!/bin/zsh
# ควบคุม batch2stream (LaunchDaemons ที่รันเป็น praponb) โดยไม่ต้อง sudo
#   model (oMLX): KeepAlive เฉพาะตอนที่ไม่มีไฟล์ ~/.b2s/model-off
#     stop  = สร้างไฟล์ flag แล้ว kill → launchd ไม่ start ใหม่
#     start = ลบไฟล์ flag → launchd start ให้เอง
#   web (uvicorn): KeepAlive เสมอ → restart = kill แล้ว launchd start ใหม่
#
#   ./webapp/macmini/b2s_service.sh status|model-stop|model-start|model-restart|web-restart
set -u
FLAG=/Users/praponb/.b2s/model-off
WEB_PATTERN='uvicorn webapp.app:app --host 127.0.0.1 --port 8100'

model_up()   { curl -sf 127.0.0.1:8080/health > /dev/null; }
web_ok()     { curl -sf -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health | grep -q '"model":"ok"'; }
wait_model() { for _ in {1..150}; do model_up && return 0; sleep 2; done; return 1; }   # pinned models โหลดเสร็จก่อน /health เป็น 200
wait_gone()  { for _ in {1..30}; do pgrep -qf "$1" || return 0; sleep 1; done; return 1; }

case ${1:-status} in
  status)
    for a in model web; do
      printf '%-28s %s\n' com.praponb.batch2stream-$a "$(launchctl print system/com.praponb.batch2stream-$a 2>/dev/null | grep -m2 -E '^\s+(state|pid) =' | xargs || echo 'not loaded')"
    done
    echo "model-off flag: $([[ -e $FLAG ]] && echo present || echo absent)"
    echo "oMLX /health: $(curl -s -o /dev/null -w '%{http_code}' 127.0.0.1:8080/health)"
    echo "web /api/health: $(curl -s -H 'Cf-Access-Authenticated-User-Email: check' 127.0.0.1:8100/api/health)"
    ;;
  model-stop)
    mkdir -p ${FLAG:h} && touch $FLAG
    pkill -x omlx-server
    wait_gone omlx-server && echo "model stopped (the site is offline)" || { echo "omlx-server is still running"; exit 1; }
    ;;
  model-start)
    rm -f $FLAG
    wait_model && echo "model up" || { echo "oMLX not healthy after 5 min: see ~/Library/Logs/batch2stream-model.log"; exit 1; }
    ;;
  model-restart)
    rm -f $FLAG
    pkill -x omlx-server; sleep 3
    wait_model && echo "model restarted" || { echo "oMLX not healthy after 5 min: see ~/Library/Logs/batch2stream-model.log"; exit 1; }
    ;;
  web-restart)
    pkill -f "$WEB_PATTERN"; sleep 4
    for _ in {1..15}; do web_ok && { echo "web restarted"; exit 0; }; sleep 2; done
    echo "web health is not ok: see ~/Library/Logs/batch2stream-web.log"; exit 1
    ;;
  *) sed -n '2,8p' $0; exit 1 ;;
esac

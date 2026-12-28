#!/usr/bin/env bash
# wacli sync --follow supervisor (single instance, auto-restart, logging).
#
# Usage:
#   wacli-sync-daemon.sh start     # background mein start (already chal raha ho to no-op)
#   wacli-sync-daemon.sh stop      # supervisor + sync child band karo
#   wacli-sync-daemon.sh restart
#   wacli-sync-daemon.sh status    # pid, child, heartbeat, lock, log tail (binary nahi chalata)
#   wacli-sync-daemon.sh health    # running sync ka transport probe (read-only, koi message nahi)
#   wacli-sync-daemon.sh logs      # log tail -f
#   wacli-sync-daemon.sh run       # foreground supervisor (debug / external supervisor ke liye)
#
# Env overrides: WACLI_BIN, WACLI_STORE_DIR, WACLI_SYNC_PRESENCE (normal|quiet),
#                WACLI_SYNC_STALE_THRESHOLD, WACLI_SYNC_MAX_RECONNECT,
#                WACLI_SYNC_STUCK_SECONDS, WACLI_SYNC_LOG
set -u

BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$BASE/../.." && pwd)"
BIN="${WACLI_BIN:-$REPO_DIR/wacli}"
[ -x "$BIN" ] || BIN="$(command -v wacli || echo "$BIN")"
STORE="${WACLI_STORE_DIR:-$HOME/.local/state/wacli}"
PRESENCE="${WACLI_SYNC_PRESENCE:-quiet}"
STALE="${WACLI_SYNC_STALE_THRESHOLD:-2m}"
# Reconnect deadline inside the child: after this long disconnected the
# child exits (reconnect_gave_up) and this supervisor fresh-starts it.
# 0 would retry forever in-process, which is how sync used to stay stuck.
MAX_RECONNECT="${WACLI_SYNC_MAX_RECONNECT:-2m}"
# Safety net: kill a child whose CONNECTED_STATE says disconnected for
# longer than this (child should have exited itself at MAX_RECONNECT), or
# whose state file stopped updating (process wedged). Seconds.
STUCK_SECONDS="${WACLI_SYNC_STUCK_SECONDS:-180}"
LOGDIR="$BASE/logs"
LOG="${WACLI_SYNC_LOG:-$LOGDIR/wacli-sync.log}"
PIDFILE="$LOGDIR/wacli-sync-daemon.pid"
LOCKFILE="$LOGDIR/wacli-sync-daemon.lock"

mkdir -p "$LOGDIR"
chmod 700 "$LOGDIR" 2>/dev/null || true

ts() { date '+%Y-%m-%dT%H:%M:%S%z'; }
log() { printf '%s [daemon] %s\n' "$(ts)" "$*" >>"$LOG"; }

supervisor_pid() {
  [ -f "$PIDFILE" ] || return 1
  local pid
  pid="$(cat "$PIDFILE" 2>/dev/null || true)"
  case "$pid" in ''|*[!0-9]*) return 1 ;; esac
  kill -0 "$pid" 2>/dev/null || return 1
  # PID reuse guard: command line mein yehi script + run hona chahiye.
  local cmd
  cmd="$(tr '\0' ' ' </proc/"$pid"/cmdline 2>/dev/null || true)"
  case "$cmd" in *wacli-sync-daemon.sh*run*) printf '%s\n' "$pid" ;; *) return 1 ;; esac
}

# Echoes a reason and returns 0 when the sync child looks stuck:
# CONNECTED_STATE (written every 15s by sync --follow) says disconnected
# past STUCK_SECONDS, stopped updating, or never appeared. HEARTBEAT is
# deliberately not used: it only moves on activity, so a quiet healthy
# session looks stale there.
child_stuck_reason() {
  local started="$1" now child_age state="" since="" updated="" field
  now="$(date +%s)"
  child_age=$(( now - started ))
  [ "$child_age" -lt "$STUCK_SECONDS" ] && return 1
  if [ -f "$STORE/CONNECTED_STATE" ]; then
    for field in $(cat "$STORE/CONNECTED_STATE" 2>/dev/null); do
      case "$field" in
        state=*) state="${field#state=}" ;;
        since=*) since="$(date -d "${field#since=}" +%s 2>/dev/null || echo 0)" ;;
        updated=*) updated="$(date -d "${field#updated=}" +%s 2>/dev/null || echo 0)" ;;
      esac
    done
  fi
  if [ -z "$state" ]; then
    echo "CONNECTED_STATE missing/unreadable after ${child_age}s"
    return 0
  fi
  if [ "$updated" -gt 0 ] && [ $(( now - updated )) -gt 90 ]; then
    echo "CONNECTED_STATE not updated for $(( now - updated ))s (state=$state)"
    return 0
  fi
  if [ "$state" = "disconnected" ] && [ "$since" -gt 0 ]; then
    # A since from before this child started belongs to the previous
    # process; count from child start in that case.
    local from="$since"
    [ "$from" -lt "$started" ] && from="$started"
    if [ $(( now - from )) -gt "$STUCK_SECONDS" ]; then
      echo "disconnected for $(( now - from ))s (threshold ${STUCK_SECONDS}s)"
      return 0
    fi
  fi
  return 1
}

rotate_log() {
  local size=0
  [ -f "$LOG" ] && size="$(stat -c%s "$LOG" 2>/dev/null || echo 0)"
  if [ "$size" -gt 10485760 ]; then
    mv -f "$LOG" "$LOG.1" 2>/dev/null || true
  fi
}

run_supervisor() {
  # Single-instance: flock poori supervisor life ke liye held rehta hai.
  exec 9>"$LOCKFILE"
  if ! flock -n 9; then
    echo "wacli-sync-daemon: already running (lock held: $LOCKFILE)" >&2
    exit 1
  fi
  printf '%s\n' "$$" >"$PIDFILE"
  chmod 600 "$PIDFILE" 2>/dev/null || true

  local child="" stopping=0 backoff=5 started elapsed rc
  trap 'stopping=1; [ -n "$child" ] && kill -TERM "$child" 2>/dev/null || true' TERM INT

  log "supervisor start pid=$$ bin=$BIN store=$STORE presence=$PRESENCE stale=$STALE max_reconnect=$MAX_RECONNECT stuck_seconds=$STUCK_SECONDS"
  while [ "$stopping" -eq 0 ]; do
    if [ -f "$STORE/SESSION_REVOKED" ]; then
      # Alert queue ka akela writer alert listener hai (marker dekh kar
      # dedupe ke saath "session band ho gaya hai, re-pair chahiye"
      # bhejta hai); daemon yahan sirf fail-loop rokta hai taake
      # duplicate alert na bane.
      log "SESSION_REVOKED marker maujood hai; supervisor ruk raha hai (re-pair ke baad start karein); alert listener queue se khabar dega"
      break
    fi
    if [ ! -x "$BIN" ]; then
      log "binary executable nahi: $BIN"
      break
    fi
    rotate_log
    started="$(date +%s)"
    # --max-reconnect: itni dair disconnected rehne par child khud exit
    # kar jata hai (reconnect_gave_up) taake yahan fresh start ho; pehle
    # 0 (unlimited) tha aur child andar hi atka rehta tha.
    # --events = NDJSON lifecycle log mein.
    # NOTE: koi --download-media nahi (default off), koi webhook nahi.
    "$BIN" --store "$STORE" --events sync --follow \
      --max-reconnect "$MAX_RECONNECT" \
      --stale-threshold "$STALE" \
      --presence-mode "$PRESENCE" >>"$LOG" 2>&1 &
    child=$!
    log "sync child start pid=$child"
    # Poll instead of a plain wait so a stuck-but-alive child (disconnected
    # past the threshold, or state file frozen) gets killed and
    # fresh-started instead of looking healthy forever.
    while kill -0 "$child" 2>/dev/null; do
      if [ "$stopping" -eq 0 ]; then
        local reason=""
        if reason="$(child_stuck_reason "$started")"; then
          log "sync child stuck ($reason); killing pid=$child for fresh restart"
          kill -TERM "$child" 2>/dev/null || true
          local i
          for i in $(seq 1 20); do
            kill -0 "$child" 2>/dev/null || break
            sleep 0.5
          done
          if kill -0 "$child" 2>/dev/null; then
            log "sync child pid=$child TERM par nahi ruka; SIGKILL"
            kill -KILL "$child" 2>/dev/null || true
          fi
          break
        fi
      fi
      sleep 5 &
      local poller=$!
      wait "$poller" 2>/dev/null || true
      kill "$poller" 2>/dev/null || true
    done
    wait "$child"
    rc=$?
    child=""
    elapsed=$(( $(date +%s) - started ))
    log "sync child exit rc=$rc ran=${elapsed}s"
    [ "$stopping" -ne 0 ] && break
    if [ "$elapsed" -ge 120 ]; then backoff=5; fi
    log "restart in ${backoff}s"
    # Interruptible sleep: TERM aaye to foran niklo.
    sleep "$backoff" &
    local sleeper=$!
    wait "$sleeper" 2>/dev/null || true
    kill "$sleeper" 2>/dev/null || true
    if [ "$backoff" -lt 300 ]; then
      backoff=$(( backoff * 2 ))
      [ "$backoff" -gt 300 ] && backoff=300
    fi
  done
  log "supervisor stop pid=$$"
  rm -f "$PIDFILE"
}

cmd_start() {
  local pid
  if pid="$(supervisor_pid)"; then
    echo "already running: supervisor pid=$pid"
    return 0
  fi
  rm -f "$PIDFILE"
  rotate_log
  setsid nohup "$BASE/wacli-sync-daemon.sh" run >>"$LOG" 2>&1 </dev/null &
  local launcher=$!
  # Supervisor ko pidfile likhne ka mauqa do, phir verify karo ke zinda hai.
  local i
  for i in 1 2 3 4 5 6 7 8 9 10; do
    sleep 0.5
    if pid="$(supervisor_pid)"; then
      echo "started: supervisor pid=$pid log=$LOG"
      return 0
    fi
    kill -0 "$launcher" 2>/dev/null || break
  done
  echo "start failed; log tail:" >&2
  tail -n 20 "$LOG" >&2 2>/dev/null || true
  return 1
}

cmd_stop() {
  local pid
  if ! pid="$(supervisor_pid)"; then
    echo "not running"
    rm -f "$PIDFILE"
    return 0
  fi
  kill -TERM "$pid"
  local i
  for i in $(seq 1 40); do
    kill -0 "$pid" 2>/dev/null || { echo "stopped: supervisor pid=$pid"; rm -f "$PIDFILE"; return 0; }
    sleep 0.5
  done
  echo "supervisor pid=$pid 20s mein nahi ruka; SIGKILL bhej raha hoon" >&2
  kill -KILL "$pid" 2>/dev/null || true
  rm -f "$PIDFILE"
}

cmd_status() {
  local pid
  if pid="$(supervisor_pid)"; then
    echo "supervisor: running pid=$pid"
    echo "sync child: $(pgrep -P "$pid" -a 2>/dev/null || echo 'none (restart backoff mein ho sakta hai)')"
  else
    echo "supervisor: NOT running"
  fi
  echo "bin:   $BIN"
  echo "store: $STORE"
  echo "log:   $LOG"
  [ -f "$STORE/HEARTBEAT" ] && echo "heartbeat: $(cat "$STORE/HEARTBEAT")"
  [ -f "$STORE/CONNECTED_STATE" ] && echo "connected_state: $(cat "$STORE/CONNECTED_STATE")"
  [ -f "$STORE/LOCK" ] && { echo "store LOCK:"; sed 's/^/  /' "$STORE/LOCK"; }
  [ -f "$STORE/SESSION_REVOKED" ] && echo "SESSION_REVOKED marker maujood hai"
  if [ -f "$LOG" ]; then
    echo "--- log tail ---"
    tail -n 15 "$LOG"
  fi
  supervisor_pid >/dev/null
}

case "${1:-status}" in
  run) run_supervisor ;;
  start) cmd_start ;;
  stop) cmd_stop ;;
  restart) cmd_stop; cmd_start ;;
  status) cmd_status ;;
  health)
    # Read-only transport probe running sync se; koi message/presence nahi bhejta.
    exec "$BIN" --read-only --json --store "$STORE" sync health
    ;;
  logs) tail -n 50 -f "$LOG" ;;
  *)
    echo "usage: $0 {start|stop|restart|status|health|logs|run}" >&2
    exit 2
    ;;
esac

#!/usr/bin/env bash
# WhatsApp alert queue hook: har poll mein wake (naya alert) ya silent.
#
# Alert gum honay walay raaste band (2026-12-28 HIGH fix):
# - Ack wake ke BAAD: pehle read phase alerts parhta hai lekin offset/
#   queue ko haath nahi lagata; wake kamyab ho tab ack phase consumed
#   hissa hatata hai. Wake fail ho to alert queue mein rehta hai, agli
#   poll dobara wake karti hai. Crash wake ke baad/ack se pehle ho to
#   wahi alert_id dobara wake hoga — payload mein alert_id/alert_ids
#   hain, agent duplicate pehchan le.
# - Offset corrupt/gayab ya size se bara (truncate ho gaya tha) ho to
#   offset 0 se parho, queued alerts skip kabhi nahi; pehle ack ho
#   chukay alert_id state mein dedupe ho jate hain.
# - Queue lock (queue.jsonl.lock, listener ke saath shared flock):
#   read/ack aur listener append ek doosray ke darmiyan nahi ghuste,
#   truncate race mein naya alert nahi urta. Wake lock ke baghair
#   hota hai, darmiyan mein aya naya alert ack ke baad tail mein
#   mehfooz rehta hai.
# - 50 se zyada alerts: pehle 50 full, baqi count+summary
#   (sender/preview/time/ids) — content chup chaap drop nahi hota.
# - Corrupt complete line consume hoti hai lekin corrupt_lines count
#   ke saath wake hota hai; partial line (newline nahi) agli poll ke
#   liye rehti hai.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

QUEUE="${WACLI_ALERT_QUEUE:-$HOME/workspace/whatsapp-agent/alerts/queue.jsonl}"
OFFSET_FILE="$HATCH_HOOK_STATE_DIR/queue-offset"
PENDING_FILE="$HATCH_HOOK_STATE_DIR/queue-pending.json"
DECISION_FILE="$HATCH_HOOK_STATE_DIR/.decision.json"
mkdir -p "$HATCH_HOOK_STATE_DIR"

# Ek hi hook instance ek waqt mein: do polls overlap hon to duplicate
# wake/ack race na ho. Lock process khatam honay par khud release.
exec 9>"$HATCH_HOOK_STATE_DIR/hook.lock"
if ! flock -n 9; then
  silent "doosri hook poll chal rahi hai" '{}'
  exit 0
fi

if [ ! -f "$QUEUE" ]; then
  silent "queue file nahi hai, koi naya message nahi" '{}'
  exit 0
fi

# Embedded python: phase=read (decision + pending likho, consume nahi)
# ya phase=ack (wake kamyab honay ke baad consumed hissa hatao).
run_phase() {
  python3 - "$1" "$QUEUE" "$OFFSET_FILE" "$PENDING_FILE" \
    "${HATCH_HOOK_DRY_RUN:-0}" <<'PY'
import fcntl, json, os, sys

phase, queue, offset_file, pending_file = sys.argv[1:5]
dry = sys.argv[5] == "1"
lock_path = queue + ".lock"
os.makedirs(os.path.dirname(queue), exist_ok=True)
lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
fcntl.flock(lock_fd, fcntl.LOCK_EX)


def load_state():
    """Offset state: naya JSON {offset,inode,acked} ya purana plain
    int. Corrupt/gayab ho to offset 0 — queued alert skip kabhi nahi,
    acked dedupe duplicate wake rokta hai."""
    try:
        raw = open(offset_file).read().strip()
    except OSError:
        return {"offset": 0, "inode": None, "acked": []}
    try:
        data = json.loads(raw)
        if isinstance(data, dict):
            return {"offset": int(data.get("offset") or 0),
                    "inode": data.get("inode"),
                    "acked": list(data.get("acked") or [])}
        return {"offset": int(data), "inode": None, "acked": []}
    except (ValueError, TypeError):
        return {"offset": 0, "inode": None, "acked": []}


def save_state(state):
    state["acked"] = state["acked"][-500:]
    tmp = offset_file + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, offset_file)


def consume(end, inode, state):
    """Queue ke pehle `end` bytes hatao, tail (darmiyan mein aye naye
    alerts) mehfooz rakho. Lock ke andar hai, listener append is
    darmiyan nahi ghus sakta. Previews plaintext pari na rahein, is
    liye ack shuda hissa file se nikal jata hai."""
    try:
        st = os.stat(queue)
    except OSError:
        state.update(offset=0, inode=None)
        return
    if st.st_ino != inode or st.st_size < end:
        # File badal gayi/truncate ho gayi: jo hai wo naya hai, offset
        # 0 se parha jayega, acked ids duplicate rokengi.
        state.update(offset=0, inode=st.st_ino)
        return
    with open(queue, "r+b") as f:
        f.seek(end)
        tail = f.read()
        f.seek(0)
        f.write(tail)
        f.truncate(len(tail))
    state.update(offset=0, inode=st.st_ino)


if phase == "ack":
    state = load_state()
    try:
        pending = json.load(open(pending_file))
    except (OSError, ValueError):
        pending = None
    if pending:
        consume(int(pending.get("end") or 0), pending.get("inode"), state)
        for alert_id in pending.get("ids") or []:
            if alert_id not in state["acked"]:
                state["acked"].append(alert_id)
        save_state(state)
        try:
            os.remove(pending_file)
        except OSError:
            pass
    sys.exit(0)

# --- phase=read ---
state = load_state()
st = os.stat(queue)
offset = state["offset"]
if state["inode"] is not None and state["inode"] != st.st_ino:
    offset = 0  # file replace ho gayi, purana offset bekaar
if offset < 0 or offset > st.st_size:
    offset = 0  # truncate ho gaya tha; naya content skip na ho
with open(queue, "rb") as f:
    f.seek(offset)
    data = f.read()
# Sirf mukammal lines; partial line agli poll ke liye chhor do.
last_nl = data.rfind(b"\n")
consumed = offset + last_nl + 1 if last_nl >= 0 else offset
acked = set(state["acked"])
alerts, ids, corrupt = [], [], 0
lines = (data[:last_nl + 1].decode("utf-8", "replace").splitlines()
         if last_nl >= 0 else [])
for line in lines:
    line = line.strip()
    if not line:
        continue
    try:
        a = json.loads(line)
        if not isinstance(a, dict):
            raise ValueError
    except ValueError:
        corrupt += 1
        continue
    alert_id = a.get("alert_id") or a.get("msg_id")
    if alert_id and alert_id in acked:
        continue  # pehle wake+ack ho chuka, duplicate nahi
    if alert_id:
        ids.append(alert_id)
    kind = a.get("type") or a.get("kind") or "message"
    mode = a.get("mode") or a.get("live_mode")
    alerts.append({"type": kind,
                   "kind": kind,
                   "alert_id": alert_id,
                   "sender": a.get("sender", "Unknown"),
                   "preview": a.get("preview", ""),
                   "previews": a.get("previews", []),
                   "count": a.get("count", 1),
                   "quoted": a.get("quoted"),
                   "time_pkt": a.get("time_pkt"),
                   "ts": a.get("ts"),
                   "group": a.get("group"),
                   "reasons": a.get("reasons", []),
                   "mention": a.get("mention", False),
                   "quote_reply": a.get("quote_reply", False),
                   "alert_text": a.get("alert_text"),
                   "msg_id": a.get("msg_id"),
                   "incoming_ts": a.get("incoming_ts") or a.get("ts"),
                   "live": a.get("live", False),
                   "live_window_active": a.get("live_window_active"),
                   "live_mode": a.get("live_mode") or mode,
                   "mode": mode,
                   "own_replied": a.get("own_replied", False),
                   "live_note": a.get("live_note"),
                   "seen_receipts": a.get("seen_receipts"),
                   "seen_failed": a.get("seen_failed", False),
                   "seen_pending": a.get("seen_pending", False),
                   "seen_verified": a.get("seen_verified")})
session_revoked = any(a["type"] == "session_revoked" for a in alerts)
seen_failed = any(a["type"] == "seen_failed" or a["seen_failed"]
                  for a in alerts)
messages = sum(1 for a in alerts if a["type"] != "session_revoked")
if session_revoked and messages:
    wake_text = ("WhatsApp session band ho gaya hai, re-pair chahiye; "
                 f"saath {messages} naya message alert bhi hai")
elif session_revoked:
    wake_text = "WhatsApp session band ho gaya hai, re-pair chahiye"
elif alerts:
    wake_text = f"WhatsApp par {len(alerts)} naya message aya hai"
else:
    wake_text = "WhatsApp alert queue mein corrupt line mili hai"
if seen_failed and alerts:
    wake_text += "; seen_failed alert bhi hai (blue ticks nahi gaye)"
if corrupt:
    wake_text += f"; {corrupt} corrupt queue line(s) skip huin"
full = alerts[:50]
more = alerts[50:]
decision = {"count": len(alerts), "alerts": full,
            "more": len(more),
            "more_summary": [
                {"sender": a["sender"], "preview": a["preview"],
                 "count": a["count"], "type": a["type"],
                 "time_pkt": a["time_pkt"], "alert_id": a["alert_id"],
                 "msg_id": a["msg_id"], "mode": a["mode"],
                 "seen_failed": a["seen_failed"]} for a in more],
            "alert_ids": ids,
            "corrupt_lines": corrupt,
            "wake_needed": bool(alerts or corrupt),
            "session_revoked": session_revoked,
            "seen_failed": seen_failed,
            "wake_text": wake_text}
if not dry:
    if decision["wake_needed"]:
        # Consume abhi nahi: pending likho, ack wake ke baad hoga.
        tmp = pending_file + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"end": consumed, "inode": st.st_ino, "ids": ids}, f)
        os.replace(tmp, pending_file)
    elif consumed > offset or offset:
        # Wake ki zaroorat nahi (sirf deduped/blank lines): chup chaap
        # consume kar do taake queue saaf rahe.
        consume(consumed, st.st_ino, state)
        save_state(state)
print(json.dumps(decision))
PY
}

run_phase read > "$DECISION_FILE"

if [ "$(jq -r '.wake_needed' "$DECISION_FILE")" = "true" ]; then
  if wake "$(jq -r '.wake_text' "$DECISION_FILE")" "$(cat "$DECISION_FILE")"; then
    # Ack sirf wake kamyab honay ke baad; dry-run mein state nahi badalta.
    if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
      run_phase ack
    fi
  else
    # Wake fail: alert queue mein mehfooz hai, agli poll dobara wake
    # karegi. Nonzero exit taake hook runtime error dekh sakay.
    echo "wake fail, alert queue mein rehne diya" >&2
    exit 1
  fi
else
  silent "koi naya WhatsApp message nahi" '{}'
fi

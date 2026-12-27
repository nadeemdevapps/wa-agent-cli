#!/usr/bin/env bash
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

QUEUE="$HOME/workspace/whatsapp-agent/alerts/queue.jsonl"
OFFSET_FILE="$HATCH_HOOK_STATE_DIR/queue-offset"

if [ ! -f "$QUEUE" ]; then
  silent "queue file nahi hai, koi naya message nahi" '{}'
  exit 0
fi

python3 - "$QUEUE" "$OFFSET_FILE" "${HATCH_HOOK_DRY_RUN:-0}" <<'PY' > "$HATCH_HOOK_STATE_DIR/.decision.json"
import json, os, sys
queue, offset_file, dry = sys.argv[1], sys.argv[2], sys.argv[3] == "1"
size = os.path.getsize(queue)
try:
    offset = int(open(offset_file).read().strip())
except Exception:
    offset = size  # offset gayab/corrupt: purani history dobara alert na ho
if offset > size:
    offset = size
alerts = []
with open(queue, "rb") as f:
    f.seek(offset)
    data = f.read()
# Sirf mukammal lines consume karo; partial line agli poll ke liye chhor do.
last_nl = data.rfind(b"\n")
consumed = offset + last_nl + 1 if last_nl >= 0 else offset
for line in data[:last_nl + 1].decode("utf-8", "replace").splitlines() if last_nl >= 0 else []:
    line = line.strip()
    if not line:
        continue
    try:
        a = json.loads(line)
    except ValueError:
        continue
    alerts.append({"type": a.get("type", "message"),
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
                   "live_mode": a.get("live_mode"),
                   "own_replied": a.get("own_replied", False),
                   "live_note": a.get("live_note"),
                   "seen_receipts": a.get("seen_receipts"),
                   "seen_failed": a.get("seen_failed", False)})
if not dry:
    os.makedirs(os.path.dirname(offset_file), exist_ok=True)
    # Queue truncate kar do taake previews plaintext pari na rahein,
    # lekin sirf tab jab darmiyan mein naya data na aya ho.
    if os.path.getsize(queue) == size and consumed == size:
        with open(queue, "w"):
            pass
        consumed = 0
    with open(offset_file, "w") as f:
        f.write(str(consumed))
session_revoked = any(a["type"] == "session_revoked" for a in alerts)
messages = sum(1 for a in alerts if a["type"] != "session_revoked")
if session_revoked and messages:
    wake_text = ("WhatsApp session band ho gaya hai, re-pair chahiye; "
                 f"saath {messages} naya message alert bhi hai")
elif session_revoked:
    wake_text = "WhatsApp session band ho gaya hai, re-pair chahiye"
else:
    wake_text = f"WhatsApp par {len(alerts)} naya message aya hai"
print(json.dumps({"count": len(alerts), "alerts": alerts[:20],
                  "more": max(0, len(alerts) - 20),
                  "session_revoked": session_revoked,
                  "wake_text": wake_text}))
PY

COUNT=$(jq -r '.count' "$HATCH_HOOK_STATE_DIR/.decision.json")
if [ "$COUNT" -gt 0 ]; then
  wake "$(jq -r '.wake_text' "$HATCH_HOOK_STATE_DIR/.decision.json")" "$(cat "$HATCH_HOOK_STATE_DIR/.decision.json")"
else
  silent "koi naya WhatsApp message nahi" '{}'
fi

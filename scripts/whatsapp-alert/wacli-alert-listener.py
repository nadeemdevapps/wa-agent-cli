#!/usr/bin/env python3
"""Real-time WhatsApp incoming-message alert listener (debounce ke saath).

Sync daemon ke NDJSON events mein message event nahi aata, is liye ye
listener wacli.db-wal ki tabdeeli (filesystem event, 0.5s check) par jaagta
hai, naye incoming DM messages ko per-chat pending batch mein rakhta hai,
aur debounce window ke baad alert queue (JSONL) mein daalta hai. Muse hook
queue ko utha kar owner ko main chat mein alert deta hai.

Debounce (owner approved, 2026-12-24):
- Aam chat 45s, important contact (Close Contact) 15s. Naya message timer reset
  karta hai, lekin pehle message se max 2 minute cap.
- Window ke doran owner khud reply kar de to alert cancel (khamoshi).
- Message window ke andar seen ho jaye to alert bilkul cancel
  (owner, 2026-12-24; purani "parh liya, reply pending" wording khatam).
- Quote-reply mein sirf asal reply text alert hota hai; quote (owner ka
  apna message) alag "quoted" field mein jata hai. DB ka display_text
  quote mila kar deta hai ("> quoted\nreply"), is liye text field asal hai.
- Alert mein message ka waqt (PKT) shamil hota hai.
- Ek chat ke kai messages ek hi batched alert mein jate hain.
- Pending batches state file mein rehte hain, restart par recover hote
  hain. State/queue mein phone number/JID NAHI — chat sirf hash se pehchani
  jati hai, sirf sender name + short preview rakha jata hai.

Rules: alert only, kisi ko auto-reply NAHI (Close Contact ko bhi nahi), chat
seen nahi hoti. Groups/newsletters/bot/status ignore, group sirf mention par.
"""
import hashlib
import json
import os
import sqlite3
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get("WACLI_DB", os.path.expanduser("~/.local/state/wacli/wacli.db"))
QUEUE = os.environ.get("WACLI_ALERT_QUEUE", os.path.join(BASE, "alerts", "queue.jsonl"))
STATE = os.environ.get("WACLI_ALERT_STATE", os.path.join(BASE, "alerts", "listener-state.json"))
LOG = os.environ.get("WACLI_ALERT_LOG", os.path.join(BASE, "logs", "wacli-alert-listener.log"))
OWN_JID_SUFFIX = os.environ.get("WACLI_OWN_JID", "")  # group mention check ke liye, optional
MAX_AGE_SECS = int(os.environ.get("WACLI_ALERT_MAX_AGE_HOURS", "12")) * 3600
DEBOUNCE_SECS = float(os.environ.get("WACLI_ALERT_DEBOUNCE_SECS", "45"))
IMPORTANT_DEBOUNCE_SECS = float(os.environ.get("WACLI_ALERT_IMPORTANT_DEBOUNCE_SECS", "15"))
MAX_DEBOUNCE_SECS = float(os.environ.get("WACLI_ALERT_MAX_DEBOUNCE_SECS", "120"))
IMPORTANT_NAMES = [s.strip() for s in
                   os.environ.get("WACLI_ALERT_IMPORTANT_NAMES", "🫠,Close Contact").split(",")
                   if s.strip()]


def log(msg):
    try:
        os.makedirs(os.path.dirname(LOG), exist_ok=True)
        with open(LOG, "a") as f:
            f.write(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {msg}\n")
    except OSError:
        pass


def chat_key(jid):
    return hashlib.sha256(jid.encode()).hexdigest()[:16]


def load_state(conn):
    try:
        with open(STATE) as f:
            state = json.load(f)
        state.setdefault("pending", {})
        return state
    except (OSError, ValueError):
        row = conn.execute("SELECT COALESCE(MAX(rowid),0) FROM messages").fetchone()
        state = {"watermark_rowid": row[0], "started_at": int(time.time()), "pending": {}}
        save_state(state)
        log(f"fresh state, watermark={row[0]} (purana backlog alert nahi hoga)")
        return state


def save_state(state):
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    tmp = STATE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, ensure_ascii=False)
    os.chmod(tmp, 0o600)
    os.replace(tmp, STATE)


def _clean(text):
    text = " ".join((text or "").split())
    return text[:120] + ("…" if len(text) > 120 else "")


def preview(row):
    """Asal reply text. display_text quote mila kar deta hai
    ("> owner ka message\nasal reply"), is liye text field pehle."""
    text = (row["text"] or row["media_caption"] or "").strip()
    if not text and row["media_type"]:
        return f"[{row['media_type']}]"
    if not text:
        disp = (row["display_text"] or "").strip()
        if disp.startswith(">") and "\n" in disp:
            disp = disp.rsplit("\n", 1)[1].strip()  # quote hatao, asal aakhri line
        text = disp
    if not text:
        mt = row["media_type"]
        text = f"[{mt}]" if mt else "[message]"
    return _clean(text)


def quoted_preview(row):
    """Quote kiya gaya (aam tor par owner ka apna) message, alag field."""
    disp = (row["display_text"] or "").strip()
    if row["quoted_msg_id"] and disp.startswith(">"):
        q = disp[1:].split("\n", 1)[0].strip()
        if q and q not in ("message", "(message)"):
            return _clean(q)
    return None


def time_pkt(ts):
    if not ts:
        return None
    try:
        from zoneinfo import ZoneInfo
        from datetime import datetime
        return datetime.fromtimestamp(ts, ZoneInfo("Asia/Karachi")).strftime("%H:%M PKT")
    except Exception:
        try:
            return time.strftime("%H:%M PKT", time.gmtime(ts + 5 * 3600))
        except Exception:
            return None


def mentioned(conn, chat_jid, msg_id):
    if not OWN_JID_SUFFIX:
        return False
    try:
        r = conn.execute(
            "SELECT jids FROM message_mentions WHERE chat_jid=? AND msg_id=?",
            (chat_jid, msg_id)).fetchone()
    except sqlite3.Error:
        return False
    return bool(r and OWN_JID_SUFFIX in (r[0] or ""))


def load_seen(state):
    if "_seen" in state:
        return
    seen = []
    try:
        with open(QUEUE) as f:
            for line in f.readlines()[-200:]:
                try:
                    seen.append(json.loads(line)["msg_id"])
                except (ValueError, KeyError):
                    pass
    except OSError:
        pass
    # Pending batches ke msg_id bhi duplicate na hon crash/restart ke baad.
    for p in state.get("pending", {}).values():
        seen.extend(p.get("msg_ids", []))
    state["_seen"] = seen


def is_important(sender, chat_name):
    hay = f"{sender} {chat_name or ''}"
    return any(name in hay for name in IMPORTANT_NAMES)


def scan(conn, state, now=None):
    """Naye messages pending batches mein daalo / reply par cancel karo."""
    now = time.time() if now is None else now
    load_seen(state)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        """SELECT rowid, chat_jid, chat_name, msg_id, sender_name, ts, from_me,
                  text, display_text, quoted_msg_id, media_type, media_caption, reaction_emoji,
                  revoked, deleted_for_me
           FROM messages
           WHERE rowid > ?
           ORDER BY rowid ASC LIMIT 500""",
        (state["watermark_rowid"],)).fetchall()
    if not rows:
        return 0
    pending = state.setdefault("pending", {})
    changed = 0
    for row in rows:
        jid = row["chat_jid"] or ""
        key = chat_key(jid)
        if row["from_me"]:
            # owner ka apna reply (reaction nahi) pending alert cancel karta hai.
            # Sirf asal reply cancel kare: edit/revoke/delete/reaction ya
            # backfill se aya purana apna message (ts purana) reply nahi.
            if key in pending and row["rowid"] > pending[key]["last_rowid"] \
                    and not row["reaction_emoji"] and not row["revoked"] \
                    and not row["deleted_for_me"] \
                    and (row["text"] or row["display_text"] or row["media_type"]) \
                    and (not row["ts"] or not pending[key]["ts"]
                         or row["ts"] >= pending[key]["ts"] - 5):
                log(f"pending alert cancel (reply ho gaya): {pending[key]['sender']}")
                del pending[key]
                changed += 1
            continue
        if jid.endswith(("@newsletter", "@bot", "@broadcast")):
            continue
        if row["reaction_emoji"]:
            continue  # reaction alert noise hai (display_text synthesize hota hai)
        if row["revoked"] or row["deleted_for_me"]:
            continue  # deleted message ka body alert na ho
        if row["ts"] and row["ts"] < now - MAX_AGE_SECS:
            continue  # history backfill purana message, naya nahi
        if row["msg_id"] in state.get("_seen", []):
            continue  # crash ke baad duplicate rokna
        is_group = jid.endswith("@g.us")
        if is_group and not mentioned(conn, jid, row["msg_id"]):
            continue
        sender = (row["sender_name"] or row["chat_name"] or "Unknown").strip() or "Unknown"
        if sum(ch.isdigit() for ch in sender) >= 7:
            sender = "Unknown"  # unsaved contact ka number naam ki jagah aa sakta hai
        important = is_important(sender, row["chat_name"])
        wait = IMPORTANT_DEBOUNCE_SECS if important else DEBOUNCE_SECS
        p = pending.get(key)
        if p is None:
            p = {"sender": sender,
                 "group": row["chat_name"] if is_group else None,
                 "previews": [], "quoted": None, "msg_ids": [], "count": 0,
                 "first_rowid": row["rowid"], "last_rowid": row["rowid"],
                 "first_seen_wall": now, "ts": row["ts"],
                 "important": important, "deadline": now + wait}
            pending[key] = p
        p["sender"] = sender
        p["previews"] = (p["previews"] + [preview(row)])[-5:]
        p["quoted"] = quoted_preview(row)
        p["msg_ids"] = (p["msg_ids"] + [row["msg_id"]])[-20:]
        p["count"] += 1
        p["last_rowid"] = row["rowid"]
        p["ts"] = row["ts"]
        # Timer reset, lekin pehle message se max cap.
        p["deadline"] = min(now + wait, p["first_seen_wall"] + MAX_DEBOUNCE_SECS)
        changed += 1
    state["watermark_rowid"] = rows[-1]["rowid"]
    state.pop("_seen", None)
    save_state(state)
    return changed


def resolve_jid(conn, key):
    """Hash se chat_jid wapas dhoondo (state mein number/JID store nahi hota)."""
    for (jid,) in conn.execute(
            "SELECT jid FROM chats UNION SELECT DISTINCT chat_jid FROM messages"):
        if jid and chat_key(jid) == key:
            return jid
    return None


def flush_due(conn, state, now=None):
    """Deadline guzre pending batches final check ke baad queue mein daalo."""
    now = time.time() if now is None else now
    pending = state.get("pending", {})
    due = [k for k, p in pending.items() if p["deadline"] <= now]
    if not due:
        return 0
    alerts = []
    for key in due:
        p = pending.pop(key)
        jid = resolve_jid(conn, key)
        if jid:
            replied = conn.execute(
                """SELECT 1 FROM messages WHERE chat_jid=? AND from_me=1
                   AND rowid>? AND (reaction_emoji IS NULL OR reaction_emoji='')
                   AND COALESCE(revoked,0)=0 AND COALESCE(deleted_for_me,0)=0
                   AND (text IS NOT NULL OR display_text IS NOT NULL
                        OR media_type IS NOT NULL)
                   AND (ts IS NULL OR ? IS NULL OR ts >= ? - 5)
                   LIMIT 1""", (jid, p["last_rowid"], p["ts"], p["ts"])).fetchone()
            if replied:
                log(f"alert cancel final check par (reply ho gaya): {p['sender']}")
                continue
            chat = conn.execute(
                "SELECT unread_count, read_through_rowid, unread, read_through_ts FROM chats WHERE jid=?",
                (jid,)).fetchone()
        else:
            chat = None
        # Seen sirf pakki nishani par: read-through last message ko cover
        # kare, ya unread_count aur manual-unread marker dono 0 hon aur
        # read-through kabhi set hua ho (warna count=0 history/delayed
        # delivery par bhi ho sakta hai jab parha nahi gaya).
        # Sirf pakki nishani: read-through is batch ko cover kare.
        # unread_count=0 akela kaafi nahi (delayed/history import par bhi
        # 0 ho sakta hai jab parha nahi gaya) — false-cancel ka risk.
        seen = bool(chat and ((chat[1] or 0) >= p["last_rowid"]
                              or (p["ts"] and (chat[3] or 0) >= p["ts"]
                                  and (chat[0] or 0) == 0)))
        if seen:
            # owner ne window ke andar parh liya: alert bilkul cancel.
            log(f"alert cancel (seen ho gaya): {p['sender']}")
            continue
        alerts.append({
            "ts": p["ts"],
            "time_pkt": time_pkt(p["ts"]),
            "sender": p["sender"],
            "preview": p["previews"][-1] if p["previews"] else "[message]",
            "previews": p["previews"],
            "quoted": p.get("quoted"),
            "count": p["count"],
            "seen": False,
            "group": p["group"],
            "msg_id": p["msg_ids"][-1] if p["msg_ids"] else None,
        })
    if alerts:
        os.makedirs(os.path.dirname(QUEUE), exist_ok=True)
        with open(QUEUE, "a") as f:
            for a in alerts:
                f.write(json.dumps(a, ensure_ascii=False) + "\n")
        os.chmod(QUEUE, 0o600)
        log(f"{len(alerts)} batched alert(s) queued")
    save_state(state)
    return len(alerts)


def wal_signature():
    sig = []
    for p in (DB + "-wal", DB):
        try:
            st = os.stat(p)
            sig.append((st.st_mtime_ns, st.st_size))
        except OSError:
            sig.append(None)
    return tuple(sig)


def main():
    once = "--once" in sys.argv
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=5)
    state = load_state(conn)
    max_rowid = conn.execute("SELECT COALESCE(MAX(rowid),0) FROM messages").fetchone()[0]
    if state["watermark_rowid"] > max_rowid:
        log(f"watermark {state['watermark_rowid']} > max {max_rowid}, reset")
        state["watermark_rowid"] = max_rowid
        save_state(state)
    log(f"listener start pid={os.getpid()} watermark={state['watermark_rowid']} "
        f"debounce={DEBOUNCE_SECS}s important={IMPORTANT_DEBOUNCE_SECS}s "
        f"pending_recovered={len(state.get('pending', {}))}")
    if once:
        scan(conn, state)
        print(f"queued={flush_due(conn, state)}")
        return
    sig = wal_signature()
    last_scan = 0.0
    while True:
        time.sleep(0.5)
        new_sig = wal_signature()
        # WAL tabdeeli = event. Safety: har 30s bina event ke bhi scan.
        if new_sig != sig or time.time() - last_scan > 30:
            sig = new_sig
            last_scan = time.time()
            try:
                scan(conn, state)
            except sqlite3.Error as e:
                log(f"scan error: {e}")
                time.sleep(2)
        try:
            flush_due(conn, state)
        except sqlite3.Error as e:
            log(f"flush error: {e}")


if __name__ == "__main__":
    main()

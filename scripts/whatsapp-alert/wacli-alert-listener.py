#!/usr/bin/env python3
"""Real-time WhatsApp incoming-message alert listener.

Sync daemon ke NDJSON events mein message event nahi aata, is liye ye
listener wacli.db-wal ki tabdeeli (filesystem event, 0.5s check) par jaagta
hai, naye incoming DM messages nikaal kar alert queue (JSONL) mein daalta
hai. Muse hook queue ko utha kar owner ko main chat mein alert deta hai.

Rules (owner, 2026-12-24):
- Alert only. Kisi ko auto-reply NAHI, Close Contact ko bhi nahi.
- Groups/newsletters/bot/status ignore, group sirf tab jab owner mention ho.
- Queue mein phone number/JID NAHI, sirf sender name + short preview.
"""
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


def log(msg):
    try:
        os.makedirs(os.path.dirname(LOG), exist_ok=True)
        with open(LOG, "a") as f:
            f.write(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {msg}\n")
    except OSError:
        pass


def load_state(conn):
    try:
        with open(STATE) as f:
            return json.load(f)
    except (OSError, ValueError):
        row = conn.execute("SELECT COALESCE(MAX(rowid),0) FROM messages").fetchone()
        state = {"watermark_rowid": row[0], "started_at": int(time.time())}
        save_state(state)
        log(f"fresh state, watermark={row[0]} (purana backlog alert nahi hoga)")
        return state


def save_state(state):
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    tmp = STATE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, STATE)


def preview(row):
    text = (row["display_text"] or row["text"] or row["media_caption"] or "").strip()
    if not text:
        mt = row["media_type"]
        text = f"[{mt}]" if mt else "[message]"
    text = " ".join(text.split())
    return text[:120] + ("…" if len(text) > 120 else "")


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
    state["_seen"] = seen


def scan(conn, state):
    load_seen(state)
    """Watermark se aage ke naye incoming messages queue mein daalo. Count return."""
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        """SELECT rowid, chat_jid, chat_name, msg_id, sender_name, ts, from_me,
                  text, display_text, media_type, media_caption, reaction_emoji
           FROM messages
           WHERE rowid > ?
           ORDER BY rowid ASC LIMIT 500""",
        (state["watermark_rowid"],)).fetchall()
    if not rows:
        return 0
    max_rowid = rows[-1]['rowid']
    alerts = []
    for row in rows:
        jid = row["chat_jid"] or ""
        if row['from_me']:
            continue
        if jid.endswith(("@newsletter", "@bot", "@broadcast")):
            continue
        if row["reaction_emoji"] and not (row["text"] or row["display_text"]):
            continue  # sirf reaction, alert noise hai
        if row["ts"] and row["ts"] < time.time() - MAX_AGE_SECS:
            continue  # history backfill purana message, naya nahi
        if row["msg_id"] in state.get("_seen", []):
            continue  # crash ke baad duplicate rokna
        is_group = jid.endswith("@g.us")
        if is_group and not mentioned(conn, jid, row["msg_id"]):
            continue
        sender = (row["sender_name"] or row["chat_name"] or "Unknown").strip() or "Unknown"
        if sum(ch.isdigit() for ch in sender) >= 7:
            sender = "Unknown"  # unsaved contact ka number naam ki jagah aa sakta hai
        alerts.append({
            "ts": row["ts"],
            "sender": sender,
            "preview": preview(row),
            "group": row["chat_name"] if is_group else None,
            "msg_id": row["msg_id"],
        })
    if alerts:
        os.makedirs(os.path.dirname(QUEUE), exist_ok=True)
        with open(QUEUE, "a") as f:
            for a in alerts:
                f.write(json.dumps(a, ensure_ascii=False) + "\n")
        os.chmod(QUEUE, 0o600)
    state["watermark_rowid"] = max_rowid
    state.pop("_seen", None)
    save_state(state)
    if alerts:
        log(f"{len(alerts)} alert(s) queued")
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
    log(f"listener start pid={os.getpid()} watermark={state['watermark_rowid']}")
    if once:
        n = scan(conn, state)
        print(f"queued={n}")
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


if __name__ == "__main__":
    main()

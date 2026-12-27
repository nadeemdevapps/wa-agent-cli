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

Group alert (2026-12-24): group ke aam messages alert NAHI hote, sirf
owner ko @mention ho ya us ke message par quote-reply ho tab alert aata
hai (debounce/batch/quote/seen-cancel/timestamp rules DM walay hi).
owner ka number/JID repo, config ya env mein plaintext KABHI nahi rakha
jata: apni identity runtime par session.db (whatsmeow_device) se derive
hoti hai, sirf memory mein rehti hai, log/state/queue mein nahi jati.
Mention preview mein "@<number>" bhi "@owner" se badal diya jata hai.

Session band alert (2026-12-24): session revoke/logout par wacli store
mein SESSION_REVOKED marker likhta hai. Listener marker dekh kar usi
queue mein ek hi alert daalta hai ("session band ho gaya hai, re-pair
chahiye"); marker ke content hash se dedupe hota hai, re-pair par marker
hatte hi dedupe reset ho jata hai taake agli dafa phir alert aye.

Rules: alert only, kisi ko auto-reply NAHI (Close Contact ko bhi nahi), chat
seen nahi hoti. Newsletters/bot/status ignore.

Live handling window (2026-12-28, owner approved fix): jab owner kisi
chat ke liye handling window de (`approval_queue.py live-on --chat X
--minutes N`), to `live-window.json` (0600, sirf chat naam + hash +
expiry + note; number/JID kabhi nahi) mein entry banti hai. Us chat ke
incoming par debounce ZERO hai: message DB mein aate hi listener usi
scan mein seen sab se pehle bhej kar (inotify wake, daemon delegate
socket seedha, subprocess sirf fallback) alert queue mein daal deta
hai (`live: true`). Wajah: Muse hook ka minimum poll 5s hai, agent
wake us se tez ho hi nahi sakta — seen is liye listener khud karta
hai (measured DB-insert se seen socket tak <1ms), aur agent reply
fast pipeline (typing 3-4s) se total 10-15s ke andar de. Window expiry
par khud khatam; aam chats ka 45/15s debounce waisa hi rehta hai.

Live alert seen par KABHI cancel nahi hota (2026-12-28 audit fix):
seen listener khud bhejta hai ya owner phone par kar deta hai, dono
surat mein alert queue hota hai taake agent ko message ka pata chale
(12 live seen mein sirf 1 alert wala bug yahi tha). Scan ke waqt live
tha to window expire/switch honay par bhi alert jata hai (note sirf
tab jab window ab bhi usi chat ki ho). owner khud reply kar de to
cancel ki jagah `live_observe` alert jata hai — agent context update
kare, jawab na de.

Observe mode (`live-on --mode observe`, default): seen foran waisa hi,
har incoming par `live_observe` alert, lekin agent sirf context ke
liye jaagta hai aur `live-reply` code mein refuse hota hai jab tak
owner "sambhal lo" keh kar mode reply par switch na kar de.
"""
import hashlib
import json
import os
import re
import select
import socket
import sqlite3
import struct
import subprocess
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get("WACLI_DB", os.path.expanduser("~/.local/state/wacli/wacli.db"))
QUEUE = os.environ.get("WACLI_ALERT_QUEUE", os.path.join(BASE, "alerts", "queue.jsonl"))
STATE = os.environ.get("WACLI_ALERT_STATE", os.path.join(BASE, "alerts", "listener-state.json"))
LOG = os.environ.get("WACLI_ALERT_LOG", os.path.join(BASE, "logs", "wacli-alert-listener.log"))
# Session store DB ke saath hi hota hai; path env se badla ja sakta hai,
# lekin identity (number/JID) kabhi env/config mein nahi di jati.
SESSION_DB = os.environ.get(
    "WACLI_SESSION_DB", os.path.join(os.path.dirname(DB), "session.db"))
SESSION_REVOKED_FILE = os.environ.get(
    "WACLI_SESSION_REVOKED_FILE",
    os.path.join(os.path.dirname(DB), "SESSION_REVOKED"))
MAX_AGE_SECS = int(os.environ.get("WACLI_ALERT_MAX_AGE_HOURS", "12")) * 3600
DEBOUNCE_SECS = float(os.environ.get("WACLI_ALERT_DEBOUNCE_SECS", "45"))
IMPORTANT_DEBOUNCE_SECS = float(os.environ.get("WACLI_ALERT_IMPORTANT_DEBOUNCE_SECS", "15"))
MAX_DEBOUNCE_SECS = float(os.environ.get("WACLI_ALERT_MAX_DEBOUNCE_SECS", "120"))
LIVE_FILE = os.environ.get("WACLI_LIVE_WINDOW_FILE",
                           os.path.join(BASE, "live-window.json"))
WACLI_BIN = os.environ.get("WACLI_BIN",
                           os.path.join(BASE, "wacli-call-test"))
# Sync daemon ka delegate socket (store dir mein .send.sock). Seen seedha
# yahan jata hai — subprocess spawn (~18ms) bhi nahi, measured ~1ms.
DELEGATE_SOCKET = os.environ.get(
    "WACLI_DELEGATE_SOCKET", os.path.join(os.path.dirname(DB), ".send.sock"))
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


_live_cache = {"mtime": None, "data": None}


def load_live_window(now=None):
    """Active live handling window ya None. File har scan stat hoti hai
    (mtime cache), expiry guzar jaye to window khatam samjho — file
    saaf karna CLI ka kaam hai, listener sirf ignore karta hai."""
    now = time.time() if now is None else now
    try:
        mtime = os.stat(LIVE_FILE).st_mtime_ns
    except OSError:
        _live_cache.update(mtime=None, data=None)
        return None
    if _live_cache["mtime"] != mtime:
        try:
            with open(LIVE_FILE) as f:
                _live_cache["data"] = json.load(f)
        except (OSError, ValueError):
            _live_cache["data"] = None
        _live_cache["mtime"] = mtime
    data = _live_cache["data"]
    if not isinstance(data, dict) or not data.get("chat_hash"):
        return None
    try:
        expires = float(data.get("expires_at") or 0)
        started = float(data.get("started_at") or 0)
    except (TypeError, ValueError):
        return None  # kharab live file listener na giraye
    cap = (started + 240 * 60) if started else (now + 240 * 60)
    data = dict(data)
    data["expires_at"] = min(expires, cap, now + 240 * 60)
    if data["expires_at"] <= now:
        return None
    # Mode normalize: purani file (mode nahi) reply thi, waisa hi rakho;
    # ghalat value bhi reply (seen/alert raasta mode se nahi rukta).
    if data.get("mode") not in ("observe", "reply"):
        data["mode"] = "reply"
    return data


def _seen_via_socket(jid, msg_id, timeout=8.0):
    """Daemon delegate socket par seedha mark-read request. Return
    receipts count, ya None agar daemon ne mana kiya. Connect hi na ho
    to ConnectionError uthata hai taake caller subprocess fallback le
    sakay (request daemon tak gaya hi nahi, duplicate ka sawal nahi)."""
    req = {"version": 1,
           "kind": "mark_read_through" if msg_id else "mark_read_receipts",
           "to": jid, "read": True, "receipts": True,
           "timeout_ms": int(timeout * 1000),
           "deadline_unix_ms": int((time.time() + timeout) * 1000)}
    if msg_id:
        req["through_message_id"] = msg_id
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect(DELEGATE_SOCKET)  # fail = daemon/socket nahi
    except OSError as e:
        sock.close()
        raise ConnectionError(str(e)) from e
    try:
        sock.sendall((json.dumps(req) + "\n").encode())
        data = b""
        while b"\n" not in data:
            chunk = sock.recv(65536)
            if not chunk:
                break
            data += chunk
    finally:
        sock.close()
    resp = json.loads(data.decode())
    if not resp.get("ok"):
        return None
    return int(resp.get("receipts") or 0)


def mark_seen_live(jid, msg_id, runner=None):
    """Live window mein seen foran: exact incoming tak read receipts.
    JID sirf memory/socket mein hai, log/queue mein kabhi nahi.
    Return (receipts_count ya None, latency_ms). receipts=0 ka matlab
    aam tor par ye hai ke chat pehle se read thi (phone par seen ho
    chuka tha ya unread_count pehle hi 0 tha) — sender ko blue ticks
    pehle hi mil chuke hote hain, ye failure nahi hai.

    Rasta: daemon delegate socket seedha (measured ~1ms, subprocess
    spawn ~18ms tha). Socket connect hi na ho to purana subprocess
    fallback, taake daemon socket band honay par bhi seen jaye."""
    t0 = time.time()
    if runner is None:
        try:
            receipts = _seen_via_socket(jid, msg_id)
            return receipts, int((time.time() - t0) * 1000)
        except ConnectionError:
            pass  # socket nahi mila, subprocess fallback neeche
        except (OSError, ValueError, AttributeError, TypeError):
            return None, int((time.time() - t0) * 1000)
    argv = [WACLI_BIN, "chats", "mark-read", "--chat", jid,
            "--receipts", "--json"]
    if msg_id:
        argv += ["--through-message-id", msg_id]
    try:
        if runner is not None:
            rc, out, _err = runner(argv)
        else:
            proc = subprocess.run(argv, capture_output=True, text=True,
                                  timeout=8)
            rc, out = proc.returncode, proc.stdout
    except (OSError, subprocess.TimeoutExpired):
        return None, int((time.time() - t0) * 1000)
    latency = int((time.time() - t0) * 1000)
    if rc != 0:
        return None, latency
    try:
        return int(json.loads(out).get("receipts", 0)), latency
    except (ValueError, AttributeError, TypeError):
        return None, latency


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


def normalize_jid(jid, default_domain=None):
    """JID ko user@domain par normalize karo (device ":4" hissa hata kar).
    Bare user ho to default_domain lagao. Khaali/ghalat par None."""
    jid = (jid or "").strip()
    if not jid:
        return None
    if "@" in jid:
        user, domain = jid.rsplit("@", 1)
    elif default_domain:
        user, domain = jid, default_domain
    else:
        return None
    user = user.split(":", 1)[0].strip()
    domain = domain.strip().lower()
    if not user or not domain:
        return None
    return f"{user}@{domain}"


_own_cache = {"ids": frozenset(), "at": 0.0, "source": None}


def _reset_own_cache():
    _own_cache.update(ids=frozenset(), at=0.0, source=None)


def _derive_own_ids(conn):
    """Apni identity (PN + LID JID) runtime par derive karo.

    Pehla source session.db ka whatsmeow_device row hai (paired device ki
    apni jid + lid) — yehi authoritative hai. Wo na mile to wacli.db ke
    recent from_me messages ke sender_jid se sab se aam PN/LID le lo.
    Values sirf memory mein rehti hain; log/state/queue mein kabhi nahi.
    """
    ids = set()
    try:
        sconn = sqlite3.connect(f"file:{SESSION_DB}?mode=ro", uri=True, timeout=2)
        try:
            row = sconn.execute(
                "SELECT jid, lid FROM whatsmeow_device LIMIT 1").fetchone()
        finally:
            sconn.close()
        if row:
            pn = normalize_jid(row[0], "s.whatsapp.net")
            lid = normalize_jid(row[1], "lid")
            ids.update(x for x in (pn, lid) if x)
            if ids:
                return frozenset(ids), "session.db"
    except sqlite3.Error:
        pass
    try:
        counts = {}
        for (sender_jid,) in conn.execute(
                """SELECT sender_jid FROM messages
                   WHERE from_me=1 AND sender_jid IS NOT NULL AND sender_jid<>''
                   ORDER BY rowid DESC LIMIT 2000"""):
            jid = normalize_jid(sender_jid)
            if jid and jid.rsplit("@", 1)[1] in ("s.whatsapp.net", "lid"):
                counts[jid] = counts.get(jid, 0) + 1
        for domain in ("s.whatsapp.net", "lid"):
            best = max((j for j in counts if j.endswith("@" + domain)),
                       key=lambda j: counts[j], default=None)
            if best:
                ids.add(best)
    except sqlite3.Error:
        pass
    return frozenset(ids), ("messages" if ids else None)


def own_ids(conn, now=None):
    """Cached own identity; khaali ho to har scan retry, warna 60s TTL
    (re-pair ke baad nayi identity khud pick ho jaye)."""
    now = time.time() if now is None else now
    if _own_cache["ids"] and now - _own_cache["at"] < 60:
        return _own_cache["ids"]
    ids, source = _derive_own_ids(conn)
    if ids != _own_cache["ids"]:
        # Sirf domains/count log hota hai, number/JID kabhi nahi.
        domains = sorted({j.rsplit("@", 1)[1] for j in ids})
        log(f"own identity derived source={source} domains={','.join(domains) or 'none'}")
    _own_cache.update(ids=ids, at=now, source=source)
    return ids


def scrub_mentions(text, own):
    """Preview se mention walay number hatao: apna "@<number>" "@owner"
    ban jata hai, kisi aur ka lamba "@<digits>" bhi queue/state mein
    plaintext nahi jata."""
    for jid in own:
        user = jid.split("@", 1)[0]
        if user:
            text = text.replace("@" + user, "@owner")
    return re.sub(r"@\d{7,}", "@…", text)


def preview(row, own=frozenset()):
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
    return _clean(scrub_mentions(text, own))


def quoted_preview(row, own=frozenset()):
    """Quote kiya gaya (aam tor par owner ka apna) message, alag field."""
    disp = (row["display_text"] or "").strip()
    if row["quoted_msg_id"] and disp.startswith(">"):
        q = disp[1:].split("\n", 1)[0].strip()
        if q and q not in ("message", "(message)"):
            return _clean(scrub_mentions(q, own))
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


def mentioned(conn, chat_jid, msg_id, own):
    """message_mentions ki JSON JID list mein apni PN/LID identity hai?
    Exact normalized match — substring/number guess nahi."""
    if not own:
        return False
    try:
        r = conn.execute(
            "SELECT jids FROM message_mentions WHERE chat_jid=? AND msg_id=?",
            (chat_jid, msg_id)).fetchone()
    except sqlite3.Error:
        return False
    if not r or not r[0]:
        return False
    try:
        jids = json.loads(r[0])
    except ValueError:
        jids = [r[0]]
    if not isinstance(jids, list):
        jids = [jids]
    return any(normalize_jid(j) in own for j in jids if isinstance(j, str))


def quote_reply_to_me(conn, row, own):
    """Quote-reply owner ke message par hai? Do nishaniyan, koi ek kaafi:
    quoted_sender_jid apni identity ho, ya quoted_msg_id usi chat mein
    owner ke apne (from_me) message se match kare (PN/LID farq se
    mehfooz, identity na mile tab bhi kaam karta hai)."""
    if not row["quoted_msg_id"]:
        return False
    if own and normalize_jid(row["quoted_sender_jid"]) in own:
        return True
    try:
        r = conn.execute(
            """SELECT 1 FROM messages
               WHERE chat_jid=? AND msg_id=? AND from_me=1 LIMIT 1""",
            (row["chat_jid"], row["quoted_msg_id"])).fetchone()
    except sqlite3.Error:
        return False
    return bool(r)


def group_alert_reasons(conn, row, own):
    """Group message alert ke qabil hai to wajah list, warna khaali."""
    reasons = []
    if mentioned(conn, row["chat_jid"], row["msg_id"], own):
        reasons.append("mention")
    if quote_reply_to_me(conn, row, own):
        reasons.append("quote_reply")
    return reasons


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


def scan(conn, state, now=None, seen_runner=None):
    """Naye messages pending batches mein daalo / reply par cancel karo.
    Live chat ka message milte hi seen SAB SE PEHLE jata hai — preview,
    state save aur flush ke checks us ke baad hain, seen un ka wait
    nahi karta."""
    now = time.time() if now is None else now
    load_seen(state)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        """SELECT rowid, chat_jid, chat_name, msg_id, sender_name, ts, from_me,
                  text, display_text, quoted_msg_id, quoted_sender_jid,
                  media_type, media_caption, reaction_emoji,
                  revoked, deleted_for_me
           FROM messages
           WHERE rowid > ?
           ORDER BY rowid ASC LIMIT 500""",
        (state["watermark_rowid"],)).fetchall()
    if not rows:
        return 0
    own = None  # lazy: sirf group/preview ko chahiye, seen ko nahi
    live_window = load_live_window(now)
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
                if pending[key].get("live"):
                    # Live: cancel nahi. owner khud reply kar chuka hai,
                    # agent ko live_observe alert se khabar mile taake
                    # context fresh rahe; jawab agent nahi dega.
                    pending[key]["own_replied"] = True
                    pending[key]["deadline"] = min(
                        pending[key]["deadline"], now)
                    log("live own-reply: observe alert jayega, "
                        f"cancel nahi: {pending[key]['sender']}")
                else:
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
        is_live = bool(live_window
                       and live_window.get("chat_hash") == key
                       and not is_group)
        seen_receipts = seen_latency_ms = None
        if is_live:
            # SEEN SAB SE PEHLE. Baqi sab (preview, batch, state save)
            # is ke baad hai.
            seen_receipts, seen_latency_ms = mark_seen_live(
                jid, row["msg_id"], runner=seen_runner)
            log(f"live seen receipts={seen_receipts} "
                f"latency_ms={seen_latency_ms}")
        reasons = []
        if is_group:
            if own is None:
                own = own_ids(conn, now)
            # Group ke aam messages alert nahi — sirf @mention ya
            # owner ke message par quote-reply.
            reasons = group_alert_reasons(conn, row, own)
            if not reasons:
                continue
        if own is None:
            own = own_ids(conn, now)
        sender = (row["sender_name"] or row["chat_name"] or "Unknown").strip() or "Unknown"
        if sum(ch.isdigit() for ch in sender) >= 7:
            sender = "Unknown"  # unsaved contact ka number naam ki jagah aa sakta hai
        important = is_important(sender, row["chat_name"])
        wait = 0.0 if is_live else (
            IMPORTANT_DEBOUNCE_SECS if important else DEBOUNCE_SECS)
        p = pending.get(key)
        if p is None:
            p = {"sender": sender,
                 "group": row["chat_name"] if is_group else None,
                 "reasons": [],
                 "previews": [], "quoted": None, "msg_ids": [], "count": 0,
                 "first_rowid": row["rowid"], "last_rowid": row["rowid"],
                 "first_seen_wall": now, "ts": row["ts"],
                 "important": important, "live": is_live,
                 "live_mode": live_window.get("mode") if is_live else None,
                 "own_replied": False,
                 "deadline": now + wait}
            pending[key] = p
        p["sender"] = sender
        p["reasons"] = sorted(set(p.get("reasons", [])) | set(reasons))
        p["previews"] = (p["previews"] + [preview(row, own)])[-5:]
        p["quoted"] = quoted_preview(row, own)
        p["msg_ids"] = (p["msg_ids"] + [row["msg_id"]])[-20:]
        p["count"] += 1
        p["last_rowid"] = row["rowid"]
        p["ts"] = row["ts"]
        p["live"] = bool(p.get("live") or is_live)
        if is_live:
            p["live_mode"] = live_window.get("mode")
        # Naya incoming aya hai: own-reply is se pehle wala tha, ab
        # aakhri incoming unanswered hai (observe sirf tab jab reply
        # aakhri incoming ke BAAD ho).
        p["own_replied"] = False
        if is_live and seen_receipts is not None:
            # Seen scan mein ja chuka; flush dobara nahi bhejega.
            p["seen_sent"] = True
            p["seen_receipts"] = seen_receipts
            p["seen_latency_ms"] = seen_latency_ms
        # Timer reset, lekin pehle message se max cap.
        p["deadline"] = min(now + wait, p["first_seen_wall"] + MAX_DEBOUNCE_SECS)
        changed += 1
    state["watermark_rowid"] = rows[-1]["rowid"]
    state.pop("_seen", None)
    save_state(state)
    return changed


_jid_cache = {}


def resolve_jid(conn, key):
    """Hash se chat_jid wapas dhoondo (state mein number/JID store nahi
    hota; cache sirf memory mein hai). Full UNION scan measured ~37ms
    tha — cache ke baad ye seen/flush ke raste mein nahi ata."""
    if key in _jid_cache:
        return _jid_cache[key]
    for (jid,) in conn.execute(
            "SELECT jid FROM chats UNION SELECT DISTINCT chat_jid FROM messages"):
        if jid and chat_key(jid) == key:
            _jid_cache[key] = jid
            return jid
    return None


def flush_due(conn, state, now=None, seen_runner=None):
    """Deadline guzre pending batches final check ke baad queue mein daalo."""
    now = time.time() if now is None else now
    pending = state.get("pending", {})
    # Message pending ho phir live-on ho jaye to deadline foran
    # recompute: zero-debounce usi waqt mile, purana 45/15s na lage.
    window = load_live_window(now)
    if window and window.get("chat_hash") in pending:
        p = pending[window["chat_hash"]]
        if not p.get("live"):
            p["live"] = True
            p["deadline"] = now
        # Mode switch (observe<->reply) pending par bhi lagu ho.
        p["live_mode"] = window.get("mode")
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
            if replied and not p.get("live"):
                log(f"alert cancel final check par (reply ho gaya): {p['sender']}")
                continue
            if replied:
                # Live: owner khud reply kar chuka — cancel ki jagah
                # live_observe alert, agent context update kare.
                p["own_replied"] = True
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
        window = load_live_window(now)
        # Scan-time live flag: window expire/switch ho jaye tab bhi
        # alert jata hai (agent ko khabar milna lazmi hai).
        was_live = bool(p.get("live"))
        # Hash match lazmi: window switch ho jaye to pehli chat ko
        # ghalat seen/note nahi jata.
        live = was_live and bool(
            window and window.get("chat_hash") == key)
        live_mode = (window.get("mode") if live and window
                     else p.get("live_mode")) if was_live else None
        own_replied = bool(p.get("own_replied"))
        observe = bool(was_live and (live_mode == "observe"
                                     or own_replied))
        seen_receipts = p.get("seen_receipts")
        seen_latency_ms = p.get("seen_latency_ms")
        if live and jid and not p.get("seen_sent"):
            # Seen scan mein nahi gaya tha (message pending tha, phir
            # live-on hua, ya scan wala seen fail hua): ab bhej do.
            # Seen-cancel yahan nahi lagta — seen hamari apni karwai hai.
            seen_receipts, seen_latency_ms = mark_seen_live(
                jid, p["msg_ids"][-1] if p["msg_ids"] else None,
                runner=seen_runner)
            log(f"live seen receipts={seen_receipts} "
                f"latency_ms={seen_latency_ms}")
        elif seen and not was_live:
            # owner ne window ke andar parh liya: aam chat ka alert
            # cancel. Live alert seen par kabhi cancel nahi — seen
            # listener ka apna ho ya phone ka, agent ko khabar milegi.
            log(f"alert cancel (seen ho gaya): {p['sender']}")
            continue
        reasons = p.get("reasons", [])
        if own_replied:
            alert_text = ("owner ne khud reply kar diya hai — sirf "
                          "context update karo, jawab na do.")
        elif observe:
            alert_text = ("Observe mode: sirf context ke liye parho, "
                          "jawab na do jab tak owner sambhalne ko na kahe.")
        else:
            alert_text = None
        alerts.append({
            "type": "live_observe" if observe else "message",
            "alert_text": alert_text,
            "ts": p["ts"],
            "time_pkt": time_pkt(p["ts"]),
            "sender": p["sender"],
            "preview": p["previews"][-1] if p["previews"] else "[message]",
            "previews": p["previews"],
            "quoted": p.get("quoted"),
            "count": p["count"],
            "seen": False,
            "group": p["group"],
            "reasons": reasons,
            "mention": "mention" in reasons,
            "quote_reply": "quote_reply" in reasons,
            "msg_id": p["msg_ids"][-1] if p["msg_ids"] else None,
            "live": was_live,
            "live_window_active": live,
            "live_mode": live_mode,
            "own_replied": own_replied,
            "live_note": window.get("note") if live and window else None,
            "seen_failed": bool(p.get("live") and seen_receipts is None),
            "seen_receipts": seen_receipts,
            "seen_latency_ms": seen_latency_ms,
            "incoming_ts": p["ts"],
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


def _append_queue(alert):
    os.makedirs(os.path.dirname(QUEUE), exist_ok=True)
    with open(QUEUE, "a") as f:
        f.write(json.dumps(alert, ensure_ascii=False) + "\n")
    os.chmod(QUEUE, 0o600)


def check_session_revoked(state, now=None):
    """SESSION_REVOKED marker par ek hi queue alert (dedupe hash se).

    wacli sync revoke/logout detect kar ke store mein marker likhta hai
    (reason + recorded_at) aur daemon ruk jata hai; ye check usi marker
    ko dekh kar maujooda hook/queue mechanism se owner ko khabar deta
    hai. Marker hata (re-pair ho gaya) to dedupe reset, taake agli
    revocation par phir alert aye. Return: alert queue hua ya nahi.
    """
    now = time.time() if now is None else now
    try:
        with open(SESSION_REVOKED_FILE, "rb") as f:
            content = f.read()
    except OSError:
        if state.pop("session_revoked_alerted_hash", None) is not None:
            save_state(state)
            log("session revoked marker hat gaya (re-pair?), dedupe reset")
        return False
    digest = hashlib.sha256(content).hexdigest()
    if state.get("session_revoked_alerted_hash") == digest:
        return False  # is revocation ka alert pehle ja chuka hai
    fields = {}
    for line in content.decode("utf-8", "replace").splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            fields[k.strip()] = v.strip()
    ts = int(now)
    recorded = fields.get("recorded_at", "")
    try:
        from datetime import datetime
        ts = int(datetime.fromisoformat(
            recorded.replace("Z", "+00:00")).timestamp())
    except (ValueError, OverflowError):
        pass
    text = "WhatsApp session band ho gaya hai, re-pair chahiye."
    _append_queue({
        "type": "session_revoked",
        "ts": ts,
        "time_pkt": time_pkt(ts),
        "sender": "WhatsApp session",
        "preview": text,
        "previews": [text],
        "alert_text": text,
        "quoted": None,
        "count": 1,
        "seen": False,
        "group": None,
        "reasons": ["session_revoked"],
        "reason": fields.get("reason") or "logged_out",
        "msg_id": f"session-revoked-{digest[:16]}",
    })
    state["session_revoked_alerted_hash"] = digest
    save_state(state)
    log("session revoked alert queued (re-pair chahiye)")
    return True


class EventWatcher:
    """inotify par DB/WAL + live-window tabdeeli ka foran pata.

    Purana tareeqa 0.5s poll tha: message DB mein land honay ke baad
    seen tak ausatan 250ms, worst 500ms sirf poll mein jata tha.
    inotify event millisecond mein jaagta hai. inotify na mile
    (non-Linux) to fd None rehta hai aur caller puranay poll par
    wapas jata hai — behavior waisa hi, sirf seen late."""

    # IN_MODIFY | IN_CREATE | IN_MOVED_TO | IN_DELETE | IN_ATTRIB
    _MASK = 0x0002 | 0x0100 | 0x0080 | 0x0200 | 0x0004

    def __init__(self):
        self.fd = None
        self._names = {os.path.basename(DB), os.path.basename(DB) + "-wal",
                       os.path.basename(DB) + "-shm",
                       os.path.basename(LIVE_FILE),
                       os.path.basename(SESSION_REVOKED_FILE)}
        try:
            import ctypes
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            fd = libc.inotify_init1(0o4000)  # IN_NONBLOCK
            if fd < 0:
                return
            for d in {os.path.dirname(DB) or ".",
                      os.path.dirname(LIVE_FILE) or "."}:
                libc.inotify_add_watch(fd, d.encode(), self._MASK)
            self.fd = fd
        except (OSError, AttributeError):
            self.fd = None

    def wait(self, timeout):
        """Relevant file change par True, timeout par False."""
        if self.fd is None:
            time.sleep(max(0.0, timeout))
            return False
        try:
            r, _, _ = select.select([self.fd], [], [], max(0.0, timeout))
        except (OSError, ValueError):
            time.sleep(max(0.0, timeout))
            return False
        if not r:
            return False
        hit = False
        try:
            data = os.read(self.fd, 65536)
        except OSError:
            return False
        # struct inotify_event {int wd; uint32 mask, cookie, len; char name[]}
        off = 0
        while off + 16 <= len(data):
            _wd, _mask, _cookie, nlen = struct.unpack_from("iIII", data, off)
            name = data[off + 16:off + 16 + nlen].split(b"\0")[0]
            if name.decode("utf-8", "replace") in self._names:
                hit = True
            off += 16 + nlen
        return hit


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
    # Group mention ke liye apni identity runtime par derive karo
    # (log mein sirf domains aate hain, number/JID kabhi nahi).
    own_ids(conn)
    log(f"listener start pid={os.getpid()} watermark={state['watermark_rowid']} "
        f"debounce={DEBOUNCE_SECS}s important={IMPORTANT_DEBOUNCE_SECS}s "
        f"pending_recovered={len(state.get('pending', {}))} "
        f"group_alert=mention+quote_reply session_revoked_alert=on")
    if once:
        scan(conn, state)
        queued = flush_due(conn, state)
        if check_session_revoked(state):
            queued += 1
        print(f"queued={queued}")
        return
    # Start par hi marker check: listener band tha aur session revoke
    # ho gaya to restart par alert mil jaye (dedupe state se).
    try:
        check_session_revoked(state)
    except OSError as e:
        log(f"session revoked check error: {e}")
    sig = wal_signature()
    last_scan = 0.0
    last_session_check = time.time()
    watcher = EventWatcher()
    log(f"event watcher inotify={'on' if watcher.fd is not None else 'off (poll fallback)'}")
    while True:
        # Agli deadline / session check / safety scan tak so jao;
        # DB/WAL ya live-window change inotify se foran jaga deta hai.
        now = time.time()
        deadlines = [p["deadline"] for p in state.get("pending", {}).values()]
        timeout = 30.0 - (now - last_scan) if last_scan else 0.0
        timeout = min(timeout, 2.0 - (now - last_session_check))
        if deadlines:
            timeout = min(timeout, min(deadlines) - now)
        if watcher.fd is None:
            timeout = min(timeout, 0.5)  # purana poll fallback
        watcher.wait(max(0.0, timeout))
        # Session revoke par WAL event zaroori nahi (daemon ruk jata
        # hai), is liye marker har 2s alag se check hota hai.
        if time.time() - last_session_check >= 2:
            last_session_check = time.time()
            try:
                check_session_revoked(state)
            except OSError as e:
                log(f"session revoked check error: {e}")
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

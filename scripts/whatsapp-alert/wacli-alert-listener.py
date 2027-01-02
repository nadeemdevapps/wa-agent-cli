#!/usr/bin/env python3
"""Real-time WhatsApp incoming-message alert listener (debounce ke saath).

Sync daemon ke NDJSON events mein message event nahi aata, is liye ye
listener wacli.db-wal ki tabdeeli (filesystem event, 0.5s check) par jaagta
hai, naye incoming DM messages ko per-chat pending batch mein rakhta hai,
aur debounce window ke baad alert queue (JSONL) mein daalta hai. the agent hook
queue ko utha kar owner ko main chat mein alert deta hai.

Debounce (owner-approved, 2026-12-24):
- Aam chat 45s, important contact (close contact) 15s. Naya message timer reset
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

Rules: alert only, kisi ko auto-reply NAHI (close contact ko bhi nahi), chat
seen nahi hoti. Newsletters/bot/status ignore.

Live handling window (2026-12-28, owner-approved fix): jab owner kisi
chat ke liye handling window de (`approval_queue.py live-on --chat X
--minutes N`), to `live-window.json` (0600, sirf chat naam + hash +
expiry + note; number/JID kabhi nahi) mein entry banti hai. Us chat ke
incoming par debounce ZERO hai: message DB mein aate hi listener usi
scan mein seen sab se pehle bhej kar (inotify wake, daemon delegate
socket seedha, subprocess sirf fallback) alert queue mein daal deta
hai (`live: true`). Wajah: the agent hook ka minimum poll 5s hai, agent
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

Reliability (2026-12-28 HIGH fixes): seen worker thread mein hai,
scan/alert kabhi seen ka wait nahi karte (flush grace 300ms, warna
seen_pending + seen_failed follow-up). receipts=0 DB read-state se
verify hota hai — cover ho to phone seen pehle (success), na ho to
retry + seen_failed + retry queue (expiry ke saath, sirf usi chat ki
live window par). Queue append lock ke saath atomic single write hai,
alert_id dedupe crash duplicate rokta hai, hook ack wake ke baad
karta hai. Heartbeat file + singleton flock bhi hai. Detail README
"Alert/seen reliability" mein.
"""
import fcntl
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
import threading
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
WACLI_BIN = os.environ.get(
    "WACLI_BIN",
    os.path.join(BASE, "..", "..", "wacli")
    if os.path.exists(os.path.join(BASE, "..", "..", "wacli"))
    else "wacli")
# Sync daemon ka delegate socket (store dir mein .send.sock). Seen seedha
# yahan jata hai — subprocess spawn (~18ms) bhi nahi, measured ~1ms.
DELEGATE_SOCKET = os.environ.get(
    "WACLI_DELEGATE_SOCKET", os.path.join(os.path.dirname(DB), ".send.sock"))
IMPORTANT_NAMES = [s.strip() for s in
                   os.environ.get("WACLI_ALERT_IMPORTANT_NAMES", "").split(",")
                   if s.strip()]
# Important pehchan ka pakka tareeka: tiers.json entry mein
# "important": true + "chat_hash" (chat ID ka one-way fingerprint).
# Saved naam badalne se ye nahi toot-ta; number/JID kahin record nahi
# hota. IMPORTANT_NAMES sirf purana naam-wala fallback hai.
TIERS_FILE = os.environ.get("WACLI_TIERS_FILE", "")
TIERS_CANDIDATES = [p for p in (
    TIERS_FILE,
    os.path.join(BASE, "tiers.json"),
    os.path.join(os.environ.get(
        "WHATSAPP_AGENT_STATE_DIR",
        os.path.expanduser("~/.local/state/whatsapp-agent")),
        "tiers.json")) if p]
# Seen kabhi alert/scan ko block na kare (2026-12-28 HIGH fix): seen
# alag worker thread mein jata hai, flush sirf chhoti grace wait karta
# hai taake aam case mein seen_receipts alert mein hi aa jaye. Socket
# timeout pehle 8s tha, ab 2s (measured roundtrip <1ms; network ack
# slow ho to job background mein rehta hai, alert late nahi hota).
SEEN_TIMEOUT_SECS = float(os.environ.get("WACLI_SEEN_TIMEOUT_SECS", "2"))
SEEN_GRACE_SECS = float(os.environ.get("WACLI_SEEN_GRACE_MS", "300")) / 1000.0
SEEN_RETRY_EXPIRY_SECS = float(
    os.environ.get("WACLI_SEEN_RETRY_EXPIRY_SECS", "1800"))
HEARTBEAT = os.environ.get(
    "WACLI_ALERT_HEARTBEAT",
    os.path.join(os.path.dirname(STATE), "listener-heartbeat.json"))
LOCK_FILE = os.environ.get(
    "WACLI_ALERT_LOCK",
    os.path.join(os.path.dirname(STATE), "listener.lock"))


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


def _seen_via_socket(jid, msg_id, timeout=None):
    timeout = SEEN_TIMEOUT_SECS if timeout is None else timeout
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
                                  timeout=SEEN_TIMEOUT_SECS + 1)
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


def verify_read_cover(jid, rowid, ts):
    """DB read-state is message ko cover karta hai? receipts=0 ka farq
    yahi hai: cover ho to phone par seen pehle ho chuka tha (daemon ko
    unread candidate mila hi nahi, blue ticks pehle ja chuke — success);
    cover na ho to seen asal mein nahi gaya (candidate miss/disconnect)
    — failure, retry chahiye. Daemon receipts>0 par read boundary
    return se pehle hi advance kar deta hai, aur receipts=0 par boundary
    chhoota hi nahi, is liye baad ka cover-check phone-seen ko sahi
    pehchanta hai. Apni ro connection: worker thread se bhi safe."""
    try:
        conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=2)
        try:
            chat = conn.execute(
                "SELECT unread_count, read_through_rowid, read_through_ts "
                "FROM chats WHERE jid=?", (jid,)).fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return False
    if not chat:
        return False
    return bool((rowid and (chat[1] or 0) >= rowid)
                or (ts and (chat[2] or 0) >= ts and (chat[0] or 0) == 0))


class SeenWorker:
    """Seen background thread: scan/alert kabhi seen ka wait nahi karte.

    Ek hi worker, jobs serial (seen order theek rehta hai). Queue mein
    para purana job usi chat ke naye message se coalesce ho jata hai —
    mark-read-through latest tak pehle walon ko bhi cover karta hai,
    burst mein har message ka alag seen nahi jata. Job result event se
    milta hai; flush sirf SEEN_GRACE_SECS tak wait karta hai, warna
    alert seen_pending ke saath jata hai aur failure baad mein
    follow-up alert + retry queue se agent tak pohanchta hai.
    JID sirf job ki memory mein hai, state/queue/log mein kabhi nahi."""

    def __init__(self):
        self._cond = threading.Condition()
        self._queue = []
        self._completed = []
        self._next_id = 0
        self._thread = None

    def enqueue(self, jid, msg_id, key, rowid=None, ts=None, runner=None,
                sender=None, live_mode=None, is_retry=False):
        with self._cond:
            for job in self._queue:
                if job["key"] == key and not job["started"]:
                    # Coalesce: latest message tak seen pehle walon ko
                    # bhi cover karega.
                    job.update(jid=jid, msg_id=msg_id, rowid=rowid, ts=ts,
                               runner=runner, sender=sender or job["sender"],
                               live_mode=live_mode or job["live_mode"])
                    return job
            self._next_id += 1
            job = {"id": self._next_id, "jid": jid, "msg_id": msg_id,
                   "key": key, "rowid": rowid, "ts": ts, "runner": runner,
                   "sender": sender, "live_mode": live_mode,
                   "is_retry": is_retry, "started": False,
                   "superseded": False, "alert_queued_with": None,
                   "event": threading.Event(), "result": None}
            self._queue.append(job)
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(
                    target=self._run, name="seen-worker", daemon=True)
                self._thread.start()
            self._cond.notify()
            return job

    def _attempt(self, job):
        """Ek seen koshish + receipts=0 verify. Return result dict."""
        receipts, latency = mark_seen_live(
            job["jid"], job["msg_id"], runner=job["runner"])
        if receipts:
            return {"ok": True, "receipts": receipts,
                    "latency_ms": latency, "verified": True,
                    "reason": None}
        if receipts == 0:
            if verify_read_cover(job["jid"], job["rowid"], job["ts"]):
                # Phone seen pehle: failure nahi.
                return {"ok": True, "receipts": 0, "latency_ms": latency,
                        "verified": True, "reason": "already_read"}
            return {"ok": False, "receipts": 0, "latency_ms": latency,
                    "verified": False, "reason": "receipts0_uncovered"}
        return {"ok": False, "receipts": None, "latency_ms": latency,
                "verified": False, "reason": "seen_error"}

    def _run(self):
        while True:
            with self._cond:
                while not self._queue:
                    self._cond.wait()
                job = self._queue.pop(0)
                job["started"] = True
            try:
                result = self._attempt(job)
                if not result["ok"]:
                    # Ek foran retry worker mein (transient socket/
                    # candidate race); main thread is ka wait nahi karta.
                    time.sleep(0.25)
                    result = self._attempt(job)
            except Exception as e:  # worker kabhi na mare
                log(f"seen worker error: {type(e).__name__}")
                result = {"ok": False, "receipts": None, "latency_ms": None,
                          "verified": False, "reason": "seen_error"}
            job["result"] = result
            log(f"live seen receipts={result['receipts']} "
                f"latency_ms={result['latency_ms']} ok={result['ok']}"
                + (f" reason={result['reason']}" if result["reason"] else ""))
            with self._cond:
                self._completed.append(job)
            job["event"].set()

    def drain_completed(self):
        with self._cond:
            done, self._completed = self._completed, []
            return done


_seen_worker = SeenWorker()
_seen_jobs = {}  # job_id -> job (runtime only, state mein nahi)


def enqueue_seen(jid, msg_id, key, rowid=None, ts=None, runner=None,
                 sender=None, live_mode=None, is_retry=False):
    job = _seen_worker.enqueue(jid, msg_id, key, rowid=rowid, ts=ts,
                               runner=runner, sender=sender,
                               live_mode=live_mode, is_retry=is_retry)
    _seen_jobs[job["id"]] = job
    return job


def _alert_id(kind, msg_id, count=1, ts=None):
    """Deterministic dedupe id: crash ke baad wahi alert dobara queue/
    wake ho to hook/agent is id se duplicate pehchan le."""
    raw = f"{kind}|{msg_id}|{count}|{ts}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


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
    # Runtime-only "_" keys (seen cache, scan cap flag) file mein nahi.
    data = {k: v for k, v in state.items() if not k.startswith("_")}
    with open(tmp, "w") as f:
        json.dump(data, f, ensure_ascii=False)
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
        tz = ZoneInfo(os.environ.get("WACLI_TIMEZONE", "Asia/Karachi"))
        return datetime.fromtimestamp(ts, tz).strftime("%H:%M %Z")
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
        # Binary read: crash ki partial line adhoori UTF-8 bhi ho sakti
        # hai, wo listener ko giraye nahi — corrupt line skip hoti hai,
        # us ka alert pending state se dobara queue ho jata hai.
        with open(QUEUE, "rb") as f:
            lines = f.read().decode("utf-8", "replace").splitlines()
        for line in lines[-200:]:
            try:
                seen.append(json.loads(line)["msg_id"])
            except (ValueError, KeyError, TypeError):
                pass
    except OSError:
        pass
    # Pending batches ke msg_id bhi duplicate na hon crash/restart ke baad.
    for p in state.get("pending", {}).values():
        seen.extend(p.get("msg_ids", []))
    state["_seen"] = seen


_important_cache = {"mtime": None, "hashes": set()}


def important_hashes():
    """tiers.json se important chats ke fingerprint (mtime cache).
    File na ho/kharab ho to khaali set — naam fallback phir bhi hai."""
    path = next((p for p in TIERS_CANDIDATES if os.path.exists(p)), None)
    if path is None:
        _important_cache.update(mtime=None, hashes=set())
        return set()
    try:
        mtime = (path, os.stat(path).st_mtime_ns)
    except OSError:
        _important_cache.update(mtime=None, hashes=set())
        return set()
    if _important_cache["mtime"] != mtime:
        try:
            with open(path) as fh:
                data = json.load(fh)
            hashes = {c["chat_hash"] for c in data.get("contacts", [])
                      if c.get("important") and c.get("chat_hash")}
        except (OSError, ValueError, AttributeError):
            hashes = set()
        _important_cache.update(mtime=mtime, hashes=hashes)
    return _important_cache["hashes"]


def is_important(sender, chat_name, key=""):
    if key and key in important_hashes():
        return True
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
    # 500-row cap hit ho to main loop foran dobara scan karega, agli
    # safety-scan (30s) ka intezar nahi — burst/backlog mein live
    # message cap ke peeche late na ho.
    state["_scan_capped"] = len(rows) >= 500
    if not rows:
        return 0
    own = None  # lazy: sirf group/preview ko chahiye, seen ko nahi
    live_window = load_live_window(now)
    pending = state.setdefault("pending", {})
    changed = 0
    # SEEN SAB SE PEHLE, lekin worker thread mein: live incoming ke
    # seen jobs poori batch processing (preview/group checks) se pehle
    # enqueue ho jate hain aur parallel chalte hain — scan/alert seen
    # ke network ack ka wait nahi karte. Burst mein jobs coalesce ho
    # kar latest message tak ek hi seen jata hai.
    seen_jobs = {}
    if live_window:
        seen_ids = set(state.get("_seen", []))
        candidates = []
        for row in rows:
            jid = row["chat_jid"] or ""
            if row["from_me"] or jid.endswith(
                    ("@g.us", "@newsletter", "@bot", "@broadcast")):
                continue
            if chat_key(jid) != live_window.get("chat_hash"):
                continue
            if row["reaction_emoji"] or row["revoked"] \
                    or row["deleted_for_me"]:
                continue
            if row["ts"] and row["ts"] < now - MAX_AGE_SECS:
                continue
            if row["msg_id"] in seen_ids:
                continue
            candidates.append(row)
        if candidates:
            # Burst coalesce scan par hi: sirf latest message tak ek
            # seen job, pehle walay usi se cover ho jate hain.
            last = candidates[-1]
            sender = (last["sender_name"] or last["chat_name"]
                      or "Unknown").strip() or "Unknown"
            if sum(ch.isdigit() for ch in sender) >= 7:
                sender = "Unknown"
            job = enqueue_seen(
                last["chat_jid"], last["msg_id"],
                live_window["chat_hash"], rowid=last["rowid"],
                ts=last["ts"], runner=seen_runner, sender=sender,
                live_mode=live_window.get("mode"))
            for row in candidates:
                seen_jobs[row["rowid"]] = job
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
        seen_job = seen_jobs.get(row["rowid"]) if is_live else None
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
        important = is_important(sender, row["chat_name"], key)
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
        if is_live and seen_job is not None:
            # Seen worker mein ja chuka; flush job result grace wait
            # se le ga, dobara seen nahi bhejega. Purana job supersede
            # ho gaya (naya seen usay cover karega).
            old_job = _seen_jobs.get(p.get("seen_job_id"))
            if old_job is not None and old_job is not seen_job:
                old_job["superseded"] = True
            p["seen_job_id"] = seen_job["id"]
            seen_job["sender"] = sender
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
    """Deadline guzre pending batches final check ke baad queue mein daalo.

    Seen alert ko block nahi karta: live seen worker thread mein pehle
    se chal raha hota hai, flush sirf SEEN_GRACE_SECS (default 300ms)
    tak result ka wait karta hai taake aam case mein seen_receipts/
    seen_failed alert mein hi aa jaye. Grace guzar jaye to alert
    seen_pending ke saath foran jata hai; baad ki failure follow-up
    seen_failed alert + retry queue se pohanchti hai (drain)."""
    now = time.time() if now is None else now
    # Mukammal seen jobs settle + due retries, chahe koi batch due na ho.
    settled = drain_seen_completions(state, now)
    settled = process_seen_retries(conn, state, now,
                                   seen_runner=seen_runner) or settled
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
        if settled:
            save_state(state)
        return 0
    # Live batch ka seen job na ho (message pending tha, phir live-on
    # hua; ya restart ke baad job registry khaali hai) to ab enqueue
    # karo — worker mein jayega, flush grace se zyada nahi rukega.
    # Hash match lazmi: window switch ho to pehli chat ko seen nahi.
    for key in due:
        p = pending[key]
        if p.get("live") and window \
                and window.get("chat_hash") == key \
                and p.get("seen_job_id") not in _seen_jobs \
                and not p.get("seen_sent"):
            jid = resolve_jid(conn, key)
            if jid:
                job = enqueue_seen(
                    jid, p["msg_ids"][-1] if p["msg_ids"] else None, key,
                    rowid=p["last_rowid"], ts=p["ts"], runner=seen_runner,
                    sender=p["sender"], live_mode=window.get("mode"))
                p["seen_job_id"] = job["id"]
    # Grace wait: saaray due live jobs ke liye ek hi deadline, taake
    # burst mein har batch alag grace na khaye.
    grace_deadline = time.time() + SEEN_GRACE_SECS
    for key in due:
        job = _seen_jobs.get(pending[key].get("seen_job_id"))
        if job is not None and not job["event"].is_set():
            job["event"].wait(max(0.0, grace_deadline - time.time()))
    drain_seen_completions(state, now)
    alerts = []
    alert_jobs = []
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
        live = was_live and bool(
            window and window.get("chat_hash") == key)
        live_mode = (window.get("mode") if live and window
                     else p.get("live_mode")) if was_live else None
        own_replied = bool(p.get("own_replied"))
        observe = bool(was_live and (live_mode == "observe"
                                     or own_replied))
        if seen and not was_live:
            # owner ne window ke andar parh liya: aam chat ka alert
            # cancel. Live alert seen par kabhi cancel nahi — seen
            # listener ka apna ho ya phone ka, agent ko khabar milegi.
            log(f"alert cancel (seen ho gaya): {p['sender']}")
            continue
        # Seen nateeja: job mukammal ho to receipts/failed pakka, warna
        # seen_pending (failure baad mein follow-up alert se ayegi).
        job = _seen_jobs.get(p.get("seen_job_id"))
        seen_receipts = p.get("seen_receipts")
        seen_latency_ms = p.get("seen_latency_ms")
        seen_failed = False
        seen_pending = False
        seen_verified = bool(p.get("seen_sent"))
        if was_live:
            if job is not None and job["event"].is_set():
                result = job["result"] or {}
                seen_receipts = result.get("receipts")
                seen_latency_ms = result.get("latency_ms")
                seen_failed = not result.get("ok")
                seen_verified = bool(result.get("verified"))
            elif job is not None:
                seen_pending = True
                job["sender"] = p["sender"]
                job["live_mode"] = live_mode
            elif not p.get("seen_sent"):
                # Seen gaya hi nahi (window expire/switch restart ke
                # baad, ya jid resolve nahi hua): flag pakka jaye aur
                # retry queue mein entry, taake window wapas aye to
                # seen ho jaye.
                seen_failed = True
                retries = state.setdefault("seen_retry", [])
                if not any(r.get("chat_hash") == key for r in retries):
                    retries.append({
                        "chat_hash": key,
                        "msg_id": p["msg_ids"][-1] if p["msg_ids"] else None,
                        "rowid": p["last_rowid"], "ts": p["ts"],
                        "attempts": 0, "next_at": now + 30,
                        "expires_at": now + SEEN_RETRY_EXPIRY_SECS,
                        "reason": "seen_not_sent", "sender": p["sender"],
                        "live_mode": live_mode, "in_flight": False})
        reasons = p.get("reasons", [])
        if own_replied:
            alert_text = ("owner ne khud reply kar diya hai — sirf "
                          "context update karo, jawab na do.")
        elif observe:
            alert_text = ("Observe mode: sirf context ke liye parho, "
                          "jawab na do jab tak owner sambhalne ko na kahe.")
        else:
            alert_text = None
        kind = "live_observe" if observe else "message"
        msg_id = p["msg_ids"][-1] if p["msg_ids"] else None
        alerts.append({
            "type": kind,
            "kind": kind,
            "alert_id": _alert_id(kind, msg_id, p["count"], p["ts"]),
            "alert_text": alert_text,
            "ts": p["ts"],
            "time_pkt": time_pkt(p["ts"]),
            "sender": p["sender"],
            "chat_hash": key,
            "preview": p["previews"][-1] if p["previews"] else "[message]",
            "previews": p["previews"],
            "quoted": p.get("quoted"),
            "count": p["count"],
            "seen": False,
            "group": p["group"],
            "reasons": reasons,
            "mention": "mention" in reasons,
            "quote_reply": "quote_reply" in reasons,
            "msg_id": msg_id,
            "live": was_live,
            "live_window_active": live,
            "live_mode": live_mode,
            # Approval side mode ko "mode" kehta hai; dono bhejo taake
            # jo side jo parhe, observe/reply pakka mile.
            "mode": live_mode,
            "own_replied": own_replied,
            "live_note": window.get("note") if live and window else None,
            "seen_failed": seen_failed,
            "seen_pending": seen_pending,
            "seen_receipts": seen_receipts,
            "seen_latency_ms": seen_latency_ms,
            "seen_verified": seen_verified,
            "incoming_ts": p["ts"],
        })
        alert_jobs.append((job, seen_pending))
    queued = 0
    if alerts:
        # Crash dedupe: pichli dafa append ho gaya tha lekin state save
        # se pehle crash ho gaya to wahi alert_id queue mein pehle se
        # hai — dobara na daalo.
        existing = _queue_existing_ids()
        fresh = [a for a in alerts if a["alert_id"] not in existing]
        if len(fresh) < len(alerts):
            log(f"{len(alerts) - len(fresh)} duplicate alert(s) dedupe "
                "(crash re-flush)")
        queued = _append_queue(fresh)
        if queued:
            log(f"{queued} batched alert(s) queued")
        for job, was_pending in alert_jobs:
            if job is not None:
                job["alert_queued_with"] = (
                    "unknown" if was_pending else "known")
                if not was_pending:
                    _seen_jobs.pop(job["id"], None)
    save_state(state)
    return queued


def _queue_lock():
    """Queue file ka flock (hook ke saath shared): hook consume/truncate
    aur listener append ek doosray ke darmiyan na ghusein — truncate
    race mein naya alert urnay wala raasta band. Lock sirf append/read
    ke chand microseconds ke liye hai, seen is se pehle ja chuka hota
    hai, latency par asar nahi."""
    os.makedirs(os.path.dirname(QUEUE), exist_ok=True)
    fd = os.open(QUEUE + ".lock", os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX)
    return fd


def _append_queue(alerts):
    """Alerts queue mein atomic append: saari lines ek hi write() mein,
    taake crash par adhoori line sirf aakhri ho sakay aur wo bhi agli
    append par newline se alag ho jaye (nayi line corrupt line se
    chipke nahi). Return: kitne alerts likhe."""
    if isinstance(alerts, dict):
        alerts = [alerts]
    if not alerts:
        return 0
    payload = "".join(json.dumps(a, ensure_ascii=False) + "\n"
                      for a in alerts).encode()
    lock_fd = _queue_lock()
    try:
        fd = os.open(QUEUE, os.O_CREAT | os.O_APPEND | os.O_RDWR, 0o600)
        try:
            size = os.fstat(fd).st_size
            if size:
                # Aakhri byte newline nahi = pichli crash ki partial
                # line; pehle newline daal kar use alag corrupt line
                # bana do, naya alert saaf line par jaye.
                last = os.pread(fd, 1, size - 1)
                if last != b"\n":
                    payload = b"\n" + payload
            os.write(fd, payload)
        finally:
            os.close(fd)
        try:
            os.chmod(QUEUE, 0o600)
        except OSError:
            pass
    finally:
        os.close(lock_fd)  # flock release
    return len(alerts)


def _queue_existing_ids():
    """Queue mein pehle se maujood alert_id/msg_id set (crash ke baad
    re-flush duplicate rokne ke liye). Corrupt/partial lines skip."""
    ids = set()
    lock_fd = _queue_lock()
    try:
        try:
            with open(QUEUE, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - 512 * 1024))
                data = f.read()
        except OSError:
            return ids
    finally:
        os.close(lock_fd)
    for line in data.decode("utf-8", "replace").splitlines():
        try:
            a = json.loads(line)
        except ValueError:
            continue
        if isinstance(a, dict):
            for k in ("alert_id", "msg_id"):
                if a.get(k):
                    ids.add(a[k])
    return ids


def drain_seen_completions(state, now=None):
    """Worker ke mukammal seen jobs main thread par settle karo:
    failure par retry queue entry (chat hash + msg_id, JID kabhi nahi,
    expiry ke saath) aur agar alert seen_pending ke saath ja chuka tha
    to seen_failed follow-up alert, taake flag agent tak lazmi
    pohanchay. Return: state badla ya nahi."""
    now = time.time() if now is None else now
    changed = False
    for job in _seen_worker.drain_completed():
        if job.get("drained"):
            continue
        job["drained"] = True
        # Registry se tab hatao jab alert ja chuka ho; warna pending
        # batch ko flush par job result chahiye hoga.
        if job["alert_queued_with"] is not None or job["superseded"]:
            _seen_jobs.pop(job["id"], None)
        result = job["result"] or {}
        retries = state.setdefault("seen_retry", [])
        if result.get("ok"):
            if job["is_retry"]:
                before = len(retries)
                retries[:] = [r for r in retries
                              if r.get("chat_hash") != job["key"]]
                changed = changed or len(retries) != before
                log("seen retry kamyab, queue se hata")
            continue
        if job["superseded"] and not job["is_retry"]:
            continue  # naya seen isay cover karega, alag retry nahi
        existing = next((r for r in retries
                         if r.get("chat_hash") == job["key"]), None)
        if existing is None:
            retries.append({
                "chat_hash": job["key"], "msg_id": job["msg_id"],
                "rowid": job["rowid"], "ts": job["ts"], "attempts": 0,
                "next_at": now + 30,
                "expires_at": now + SEEN_RETRY_EXPIRY_SECS,
                "reason": result.get("reason"),
                "sender": job["sender"], "live_mode": job["live_mode"],
                "in_flight": False})
        else:
            existing.update(msg_id=job["msg_id"], rowid=job["rowid"],
                             ts=job["ts"], reason=result.get("reason"),
                             in_flight=False)
            if job["is_retry"]:
                existing["attempts"] = existing.get("attempts", 0) + 1
                backoff = min(30 * (2 ** existing["attempts"]), 600)
                existing["next_at"] = now + backoff
        changed = True
        log(f"seen fail ({result.get('reason')}), retry queue mein dala")
        if job["alert_queued_with"] == "unknown":
            mode = job["live_mode"]
            text = ("Live seen nahi gaya (seen_failed) — sender ko blue "
                    "ticks nahi mile hongay; retry queue mein hai.")
            _append_queue({
                "type": "seen_failed", "kind": "seen_failed",
                "alert_id": _alert_id("seen_failed", job["msg_id"]),
                "alert_text": text, "ts": job["ts"],
                "time_pkt": time_pkt(job["ts"]),
                "sender": job["sender"] or "Unknown",
                "preview": text, "previews": [text], "quoted": None,
                "count": 1, "seen": False, "group": None, "reasons": [],
                "mention": False, "quote_reply": False,
                "msg_id": job["msg_id"], "live": True,
                "live_window_active": True, "live_mode": mode,
                "mode": mode, "own_replied": False, "live_note": None,
                "seen_failed": True, "seen_pending": False,
                "seen_receipts": result.get("receipts"),
                "seen_latency_ms": result.get("latency_ms"),
                "seen_verified": False, "incoming_ts": job["ts"]})
            log("seen_failed follow-up alert queued")
    return changed


def process_seen_retries(conn, state, now=None, seen_runner=None):
    """Due seen retries dobara bhejo — sirf tab jab live window ab bhi
    usi chat ki ho (window switch/expire ke baad ghalat chat par seen
    nahi jata; entry expiry par gir jati hai). Sync disconnect par
    failure wapas retry queue mein backoff ke saath jata hai, connected
    hotay hi agli koshish kamyab ho jati hai."""
    now = time.time() if now is None else now
    retries = state.get("seen_retry", [])
    if not retries:
        return False
    changed = False
    window = load_live_window(now)
    for entry in list(retries):
        if entry.get("expires_at", 0) <= now:
            retries.remove(entry)
            changed = True
            log("seen retry expiry, hata diya")
            continue
        if entry.get("in_flight") or entry.get("next_at", 0) > now:
            continue
        if not window or window.get("chat_hash") != entry["chat_hash"]:
            continue  # window is chat ki nahi; expiry tak intezar
        jid = resolve_jid(conn, entry["chat_hash"])
        if not jid:
            continue
        entry["in_flight"] = True
        changed = True
        enqueue_seen(jid, entry.get("msg_id"), entry["chat_hash"],
                     rowid=entry.get("rowid"), ts=entry.get("ts"),
                     runner=seen_runner, sender=entry.get("sender"),
                     live_mode=entry.get("live_mode") or window.get("mode"),
                     is_retry=True)
        log("seen retry bheja")
    return changed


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
    msg_id = f"session-revoked-{digest[:16]}"
    alert_id = _alert_id("session_revoked", msg_id, 1, ts)
    existing_ids = _queue_existing_ids()
    if alert_id in existing_ids or msg_id in existing_ids:
        # Crash append ke baad, state save se pehle hua tha: alert
        # queue mein pehle se hai, duplicate na daalo.
        state["session_revoked_alerted_hash"] = digest
        save_state(state)
        return False
    _append_queue({
        "type": "session_revoked",
        "kind": "session_revoked",
        "alert_id": alert_id,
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
        "msg_id": msg_id,
        "live": False,
        "live_mode": None,
        "mode": None,
        "seen_failed": False,
        "seen_pending": False,
        "incoming_ts": ts,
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


_heartbeat_last = 0.0


def write_heartbeat(state, force=False):
    """Har loop/scan par timestamp file: watchdog/coordinator is se
    pehchane ke listener zinda hai ya atak gaya (process maujood hona
    kaafi nahi). Throttle 1s; atomic replace; number/JID nahi."""
    global _heartbeat_last
    now = time.time()
    if not force and now - _heartbeat_last < 1.0:
        return
    _heartbeat_last = now
    try:
        os.makedirs(os.path.dirname(HEARTBEAT), exist_ok=True)
        tmp = HEARTBEAT + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"ts": now, "pid": os.getpid(),
                       "watermark_rowid": state.get("watermark_rowid"),
                       "pending": len(state.get("pending", {})),
                       "seen_retry": len(state.get("seen_retry", []))}, f)
        os.chmod(tmp, 0o600)
        os.replace(tmp, HEARTBEAT)
    except OSError:
        pass


_lock_fd = None


def acquire_singleton_lock():
    """Ek hi listener instance: flock non-blocking. Doosra instance
    (watchdog galti se dobara chala de) seen/alert duplicate na kare —
    lock na mile to False, caller exit kar de. Lock fd process ki
    zindagi bhar khula rehta hai; crash par OS khud release kar deta
    hai, stale lock ka masla nahi."""
    global _lock_fd
    os.makedirs(os.path.dirname(LOCK_FILE), exist_ok=True)
    fd = os.open(LOCK_FILE, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return False
    _lock_fd = fd
    return True


def main():
    once = "--once" in sys.argv
    if not acquire_singleton_lock():
        log("doosra listener instance pehle se chal raha hai, exit")
        print("already running (singleton lock)")
        sys.exit(3)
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
    write_heartbeat(state, force=True)
    if once:
        queued = 0
        while True:
            scan(conn, state)
            queued += flush_due(conn, state)
            if not state.get("_scan_capped"):
                break
        if check_session_revoked(state):
            queued += 1
        write_heartbeat(state, force=True)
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
                # 500-row cap hit ho to foran dobara scan (flush darmiyan
                # mein, taake live alert backlog ke peeche late na ho).
                while True:
                    scan(conn, state)
                    flush_due(conn, state)
                    write_heartbeat(state)
                    if not state.get("_scan_capped"):
                        break
            except sqlite3.Error as e:
                log(f"scan error: {e}")
                time.sleep(0.5)
        try:
            # flush seen completions drain + due seen retries bhi
            # karta hai; session check ki wajah se loop kam az kam
            # har 2s jaagta hai, retry/heartbeat usi cadence par hain.
            flush_due(conn, state)
        except sqlite3.Error as e:
            log(f"flush error: {e}")
        write_heartbeat(state)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""WhatsApp Level 2 approval queue: draft -> owner approve/edit/reject -> send.

Flow (simple pehle):
  1. Alert listener queue mein alert daalta hai, hook har 5s check kar ke
     main chat ke agent ko jagata hai. Hook khud draft NAHI bana sakta
     (wo sirf bash poll + wake hai) — draft main chat ka agent banata hai.
  2. Agent `tiers.json` se chat ka tier dekhta hai:
       approval_only : draft banta hai lekin har reply par owner ki
                       explicit approval lazmi; serious/emotional par
                       draft bhi owner ki hidayat ke baghair nahi.
       draft         : sirf tiers.json mein exact saved naam se listed
                       known contacts; draft banta hai, owner
                       approve/edit/reject karta hai.
       alert_only    : sirf alert, draft nahi (groups, unknown/business
                       sender, owner ke apne numbers). Yehi default hai.
  3. Draft is queue file (JSONL) mein pending record banta hai. owner
     main chat ya dashboard Space mein approve/edit/reject karta hai;
     approve par STRICT typing pipeline (`whatsapp-send.py --strict`:
     seen -> typing -> send -> paused; seen/typing fail = send nahi)
     se bheja jata hai. Bina approval kuch NAHI jata — auto-reply nahi.

Tier resolution (2026-12-27 dashboard hardening):
  chat_hash entry -> group check -> own-number (self) hard guard ->
  exact saved-naam entry -> unknown sender -> default (alert_only).
  Naam match EXACT hai (case/space normalize kar ke); generic alfaaz
  (Bhai/Mama/Ammi/Abu/Papa/Behen) alias ke tor par kabhi match nahi
  hote — ghalat shakhs ko approval_only/draft mein daalna sab se bara
  risk hai. Group message par sender ka naam kabhi tier nahi badalta.

Dashboard decision (`apply_decision`, listener isay call karta hai):
  revision match lazmi, decision ek hi dafa consume hota hai
  (id+revision; repeat = conflict, double-send kabhi nahi), send se
  pehle thread-freshness check (owner khud reply kar chuka ho ya naya
  incoming aa gaya ho to draft stale, send nahi), strict pipeline,
  phir thread mein sent bubbles verify. Timeout/verify-fail =
  failed/uncertain, auto-retry kabhi nahi. `sending` mein atka draft
  10 minute baad failed/uncertain surface hota hai.

Privacy: queue/tiers mein phone number ya JID kabhi record nahi hota.
Chat sirf naam aur (agar diya jaye) hash se pehchani jati hai — hash
listener wala hi hai: sha256(jid)[:16]. Send ke waqt recipient JID
wacli.db se naam/hash match kar ke sirf memory mein resolve hota hai,
queue/log/output mein nahi likha jata (pipeline output se bhi redact).
Terminal status par incoming preview scrub ho jata hai taake plaintext
pari na rahe.

Examples:
  approval_queue.py tier --chat "Close Contact"
  approval_queue.py add --chat "Ali" --incoming "kal milte hain?" \
      --draft "Theek hai" --draft "kal bata deta hu"
  approval_queue.py list
  approval_queue.py approve aq-abc123 --send
  approval_queue.py edit aq-abc123 --draft "kal pakka"
  approval_queue.py reject aq-abc123
  approval_queue.py send aq-abc123 --dry-run   # approved draft, kuch nahi jata

Live handling window (2026-12-28): owner kisi chat ki handling window
de to `live-on --chat X --minutes N [--note "..."]` chalao. Abhi live
mode sirf us chat ke liye hai jis ki tiers entry mein `live_allowed`
true ho (Close Contact); doosri chat/group/self/alert_only par `--force`
lazmi hai. Listener us chat par zero-debounce + foran seen karta hai.

Mode (default `observe` — owner aksar pehle bas parhwata hai, phir
"sambhal lo" kehta hai): observe mein seen foran, har incoming par
`live_observe` alert, agent sirf context ke liye jaagta hai aur
`live-reply` code mein refuse hota hai. owner "sambhal lo" kahe to
`live-mode reply` (ek command, expiry/note waisa hi), "bas parho"
kahe to `live-mode observe`. Reply mode mein agent
`live-reply --chat X --draft "..." --msg-id <id>` se jawab deta
hai — msg-id lazmi, stale/duplicate par fail-closed, draft/approval
nahi kyunke window hi authorisation hai. Adaptive delay: conversation
start par typing 1.4-2.2s (total ~15s tak), continuous conversation
(aakhri exchange LIVE_CONTINUOUS_WINDOW_SECS=600 ke andar) mein typing
0.45-0.8s pehla bubble, baad walay aur kam (total 3-6s target).
`live-off` / expiry par sab purani halat par wapas. Window file
live-window.json (0600) mein sirf chat naam + hash + expiry + note hai.
Observe guard HAR send raaste par hai (live-reply, CLI approve/send
--to override samet, dashboard decision, pipeline, whatsapp-send.py
direct): observe window wali chat ko message nahi jata jab tak
`--force-observe-override` na diya jaye (sirf owner ke kehne par;
use honay par stderr/history/JSON mein log hota hai; dashboard
payload se force kabhi nahi aata). Fail-closed: mode sirf exact
`reply` ho to reply, warna (missing/typo/corrupt) observe;
`started_at`/`expires_at` missing/ghalat ho to window expire samjho,
expiry started_at+240min par clamp hai — window hamesha on nahi rehti.
Freshness rowid-based hai jab msg_id/incoming rowid mile (same-second
naya message/own reply bhi stale); incoming edit/delete/revoke ho
gaya ho to bhi reply rukta hai.
Dashboard-excluded chat (tiers entry `dashboard_excluded`, Close Contact)
dashboard snapshot/decision mein kabhi nahi aati — main chat manage
karta hai; queue record mehfooz rehta hai.

Env: WACLI_APPROVAL_QUEUE, WACLI_TIERS_FILE, WACLI_DB, WHATSAPP_SEND_PY,
WACLI_LIVE_WINDOW_FILE, WACLI_LIVE_SENT_LOG, WACLI_ALERT_QUEUE,
LIVE_CONTINUOUS_WINDOW_SECS.
"""
from __future__ import annotations

import argparse
import collections
import contextlib
import fcntl
import hashlib
import json
import os
import secrets
import sqlite3
import string
import subprocess
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
QUEUE = Path(os.environ.get(
    "WACLI_APPROVAL_QUEUE",
    # Live copy whatsapp-agent/ mein hai; fork copy scripts/whatsapp-approval/
    # mein — dono jagah queue whatsapp-agent/approval-queue.jsonl par rakho
    # agar wo folder maujood ho, warna helper ke saath.
    str(BASE / "approval-queue.jsonl")
    if (BASE / "tiers.json").exists() or BASE.name == "whatsapp-agent"
    else str(BASE / ".." / ".." / ".." / "approval-queue.jsonl")))
TIERS_FILE = Path(os.environ.get(
    "WACLI_TIERS_FILE",
    str(BASE / "tiers.json") if (BASE / "tiers.json").exists()
    else str(BASE / ".." / ".." / ".." / "tiers.json")))
DB = Path(os.environ.get(
    "WACLI_DB", os.path.expanduser("~/.local/state/wacli/wacli.db")))
LIVE_FILE = Path(os.environ.get(
    "WACLI_LIVE_WINDOW_FILE",
    str(BASE / "live-window.json")
    if (BASE / "tiers.json").exists() or BASE.name == "whatsapp-agent"
    else str(BASE / ".." / ".." / ".." / "live-window.json")))

TIERS = ("approval_only", "draft", "alert_only")
STATUSES = ("pending", "approved", "sending", "sent", "rejected",
            "expired", "failed", "stale")
# Draft purana ho jaye to context badal chuka hota hai — stale draft
# bhejna risky hai, is liye expiry par draft khud expire ho jata hai.
DEFAULT_TTL_HOURS = {"approval_only": 6.0, "draft": 12.0, "alert_only": 0.0}
# Generic rishta-alfaaz alias ke tor par kabhi match nahi hote; exact
# saved naam (masalan "Dilawar Bhai") phir bhi match hota hai kyunke
# poora naam generic nahi hai.
GENERIC_ALIASES = {"bhai", "mama", "ammi", "abu", "papa", "behen"}
# owner ke apne numbers: hard guard, tiers.json mein entry ho ya na ho
# draft kabhi nahi banta. Baaki own numbers tiers.json mein
# {"tier": "alert_only", "self": true} entry se add hote hain.
SELF_NAMES = {"prime", "prime 🪼"}
STUCK_SENDING_SECS = 600       # sending is se purana = failed/uncertain
SEND_TIMEOUT_SECS = 240        # poora pipeline cap; timeout = uncertain
VERIFY_TIMEOUT_SECS = 30       # sent bubbles thread mein confirm karna
MAX_BUBBLES = 10
MAX_BUBBLE_CHARS = 4000
DECISIONS = ("approve", "reject", "edit_approve")
# Adaptive live delay thresholds (owner 2026-12-28): start par total
# 15s tak theek, continuous conversation mein total 3-6s. Seen hamesha
# listener foran bhejta hai; yahan sirf typing profile badalta hai.
LIVE_CONTINUOUS_WINDOW_SECS = int(os.environ.get(
    "LIVE_CONTINUOUS_WINDOW_SECS", "600"))
LIVE_PROFILES = {
    # mode: (min_typing, max_typing, chars_per_sec, bubble_gap,
    #        min_typing_next, max_typing_next)
    "start": (1.4, 2.2, 55, 0.2, 0.8, 1.3),
    # Continuous: owner ke apne bubble gaps median ~0s (ts resolution)
    # aur active reply median ~7s hai jis mein parhna/sochna shamil hai;
    # typing indicator wala hissa chhota rakho taake robotic na lage
    # lekin delay feel na ho (2026-12-28 shikayat).
    "continuous": (0.45, 0.8, 90, 0.08, 0.25, 0.45),
}
LIVE_SENT_LOG = Path(os.environ.get(
    "WACLI_LIVE_SENT_LOG", str(LIVE_FILE.parent / "live-sent-log.jsonl")))
ALERT_QUEUE = Path(os.environ.get(
    "WACLI_ALERT_QUEUE",
    str(BASE / "alerts" / "queue.jsonl")
    if (BASE / "tiers.json").exists() or BASE.name == "whatsapp-agent"
    else str(BASE / ".." / ".." / ".." / "alerts" / "queue.jsonl")))


def now_ts() -> int:
    return int(time.time())


def load_tiers(path: Path | None = None) -> dict:
    path = path or TIERS_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        data = {}
    # Fail-safe defaults: config missing/kharab ho to draft NAHI banta.
    data.setdefault("default_tier", "alert_only")
    data.setdefault("group_default_tier", "alert_only")
    data.setdefault("unknown_sender_tier", "alert_only")
    data.setdefault("contacts", [])
    return data


def _norm(s: str) -> str:
    return " ".join((s or "").casefold().split())


def _exact_match(candidate: str, name: str) -> bool:
    """Sirf exact saved-naam match (normalize kar ke). Substring ya
    whole-word partial match nahi — 'Sister' alias 'Sister 💕' se match
    nahi karega; saved naam badle to tiers.json update karo."""
    c, n = _norm(candidate), _norm(name)
    return bool(c) and c == n and c not in GENERIC_ALIASES


def resolve_tier(tiers: dict, chat_name: str, sender: str = "",
                 is_group: bool = False, chat_hash: str = "") -> dict:
    """Chat ka tier + wajah. Order: hash entry > group default > self
    hard guard > exact naam entry > unknown sender > default.

    Group check naam match se PEHLE hai: group mein sender ka naam
    Close Contact/Sister jaisa ho tab bhi alert_only. DM mein tier chat ke
    saved naam se banta hai; sender sirf tab dekha jata hai jab chat
    naam unknown ho (display-name impersonation se bachne ke liye)."""
    for c in tiers.get("contacts", []):
        if chat_hash and c.get("chat_hash") and c["chat_hash"] == chat_hash:
            return {"tier": c["tier"], "matched": c.get("name", chat_name),
                    "reason": "chat_hash"}
    if is_group:
        return {"tier": tiers["group_default_tier"], "matched": None,
                "reason": "group_default"}
    chat_known = _norm(chat_name) not in ("", "unknown")
    target = chat_name if chat_known else sender
    if _norm(target) in SELF_NAMES:
        return {"tier": "alert_only", "matched": target, "reason": "self"}
    for c in tiers.get("contacts", []):
        names = [c.get("name", "")] + list(c.get("aliases", []))
        if target and any(_exact_match(a, target) for a in names):
            if c.get("self"):
                return {"tier": "alert_only",
                        "matched": c.get("name", target), "reason": "self"}
            return {"tier": c["tier"], "matched": c.get("name", target),
                    "reason": "name"}
    if _norm(target) in ("", "unknown"):
        return {"tier": tiers["unknown_sender_tier"], "matched": None,
                "reason": "unknown_sender"}
    return {"tier": tiers["default_tier"], "matched": None,
            "reason": "default"}


def contact_entry(tiers: dict, chat_name: str,
                  chat_hash: str = "") -> dict | None:
    """Tiers entry exact naam/alias ya hash se (flags ke liye)."""
    for c in tiers.get("contacts", []):
        if chat_hash and c.get("chat_hash") and c["chat_hash"] == chat_hash:
            return c
    for c in tiers.get("contacts", []):
        names = [c.get("name", "")] + list(c.get("aliases", []))
        if chat_name and any(_exact_match(a, chat_name) for a in names):
            return c
    return None


def is_dashboard_excluded(chat_name: str, chat_hash: str = "",
                          tiers: dict | None = None) -> bool:
    """Dashboard se alag chat (Close Contact): main chat manage karta hai."""
    entry = contact_entry(tiers or load_tiers(), chat_name, chat_hash)
    return bool(entry and entry.get("dashboard_excluded"))


# ---------------------------------------------------------------- queue I/O

@contextlib.contextmanager
def queue_lock(queue: Path):
    queue.parent.mkdir(parents=True, exist_ok=True)
    lock_path = queue.with_suffix(queue.suffix + ".lock")
    with open(lock_path, "a+") as lf:
        os.chmod(lock_path, 0o600)
        fcntl.flock(lf, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lf, fcntl.LOCK_UN)


def load_queue(queue: Path) -> list[dict]:
    records = []
    try:
        lines = queue.read_text(encoding="utf-8").splitlines()
    except OSError:
        return records
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            records.append(json.loads(line))
        except ValueError:
            continue  # kharab line poori queue na giraye
    return records


def save_queue(queue: Path, records: list[dict]) -> None:
    queue.parent.mkdir(parents=True, exist_ok=True)
    tmp = queue.with_suffix(queue.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    os.chmod(tmp, 0o600)
    os.replace(tmp, queue)


def _event(rec: dict, event: str, detail: str = "") -> None:
    rec["updated_at"] = now_ts()
    rec.setdefault("history", []).append(
        {"ts": rec["updated_at"], "event": event,
         **({"detail": detail} if detail else {})})


def _scrub_terminal(rec: dict) -> None:
    """Terminal status par incoming preview hata do; sent draft audit ke
    liye rehta hai, rejected/expired/stale draft bhi scrub."""
    inc = rec.get("incoming") or {}
    inc["previews"] = []
    inc["quoted"] = None
    if rec["status"] in ("rejected", "expired", "stale"):
        rec["draft_bubbles"] = []


def recover_stuck_sending(records: list[dict],
                          now: int | None = None) -> int:
    """`sending` mein atka draft (process crash) failed/uncertain
    surface karo — auto-retry kabhi nahi, message gaya bhi ho sakta
    hai. owner thread dekh kar faisla kare."""
    now = now_ts() if now is None else now
    n = 0
    for rec in records:
        if rec["status"] == "sending" and \
                now - int(rec.get("updated_at") or 0) > STUCK_SENDING_SECS:
            rec["status"] = "failed"
            _event(rec, "send_uncertain",
                   "sending mein atka draft; bhejna confirm nahi, "
                   "thread check karein, auto-retry nahi hua")
            n += 1
    return n


def expire_stale(records: list[dict], now: int | None = None) -> int:
    now = now_ts() if now is None else now
    recover_stuck_sending(records, now)
    n = 0
    for rec in records:
        if rec["status"] in ("pending", "approved") \
                and rec.get("expires_at") and rec["expires_at"] <= now:
            rec["status"] = "expired"
            _event(rec, "expired", "ttl guzar gaya, stale draft nahi bheja gaya")
            _scrub_terminal(rec)
            n += 1
    return n


def new_id(records: list[dict]) -> str:
    existing = {r["id"] for r in records}
    alphabet = string.ascii_lowercase + string.digits
    while True:
        cand = "aq-" + "".join(secrets.choice(alphabet) for _ in range(6))
        if cand not in existing:
            return cand


def find(records: list[dict], rid: str) -> dict:
    for rec in records:
        if rec["id"] == rid:
            return rec
    raise SystemExit(f"draft nahi mila: {rid} (list se id check karo)")


# ------------------------------------------------------------------- send

def find_send_script() -> Path:
    env = os.environ.get("WHATSAPP_SEND_PY")
    if env:
        return Path(env)
    for cand in (BASE / "wacli-fork" / "scripts" / "whatsapp-send" / "whatsapp-send.py",
                 BASE / ".." / "whatsapp-send" / "whatsapp-send.py"):
        if cand.is_file():
            return cand.resolve()
    return BASE / "whatsapp-send.py"


def chat_key(jid: str) -> str:
    return hashlib.sha256(jid.encode()).hexdigest()[:16]


def resolve_recipient(chat_name: str, chat_hash: str = "",
                      db: Path | None = None) -> str:
    """Naam/hash se JID sirf memory mein resolve karo. Queue/output mein
    kabhi nahi jata. Ek se zyada match ho to ruk jao — ghalat chat ko
    message bhejna sab se bura outcome hai."""
    db = db or DB
    if not db.exists():
        raise SystemExit(f"wacli.db nahi mila ({db}); --to se recipient do")
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
    try:
        rows = conn.execute("SELECT jid, name FROM chats").fetchall()
    finally:
        conn.close()
    matches = []
    for jid, name in rows:
        if not jid:
            continue
        if chat_hash and chat_key(jid) == chat_hash:
            matches.append(jid)
        elif not chat_hash and _norm(name or "") == _norm(chat_name):
            matches.append(jid)
    matches = sorted(set(matches))
    if not matches:
        raise SystemExit(
            f"chat '{chat_name}' wacli.db mein nahi mili; naam exact rakho "
            "ya --to se recipient do (number queue mein record nahi hoga)")
    if len(matches) > 1:
        raise SystemExit(
            f"chat '{chat_name}' ke {len(matches)} matches hain; ghalat chat "
            "ke risk par ruk gaya — chat_hash do ya --to se recipient do")
    return matches[0]


def redact(text: str, recipient: str) -> str:
    if recipient:
        text = text.replace(recipient, "<recipient>")
        user = recipient.split("@", 1)[0]
        if len(user) >= 7:
            text = text.replace(user, "<recipient>")
    return text


def run_pipeline(rec: dict, recipient: str, dry_run: bool,
                 runner=None, strict: bool = True,
                 timeout: int = SEND_TIMEOUT_SECS,
                 fast: bool | str = False,
                 force_observe_override: bool = False,
                 live_file: Path | None = None) -> tuple[bool, str]:
    """Typing pipeline chalao. Strict default hai: seen/typing fail ho
    to message nahi jata (instant-send fingerprint se bachna hai).
    Timeout par uncertain — retry kabhi nahi.

    Observe guard aakhri line par bhi hai: recipient observe window
    wali chat ho to pipeline chalti hi nahi (dry-run samet), jab tak
    explicit force override na ho — wo whatsapp-send.py ko bhi
    passthrough hota hai aur wahan bhi log hota hai."""
    if observe_window_for(rec.get("chat_name") or "",
                          rec.get("chat_hash") or "", recipient,
                          live_file=live_file) is not None:
        if not force_observe_override:
            return False, ("observe mode hai — is chat ko message "
                           "nahi bheja gaya (force sirf owner ke "
                           "kehne par --force-observe-override se)")
        log_observe_override("pipeline", rec.get("chat_name") or "")
    script = find_send_script()
    argv = [sys.executable, str(script), "--to", recipient, "--json"]
    if force_observe_override:
        argv.append("--force-observe-override")
    if strict:
        argv.append("--strict")
    if fast:
        # Live adaptive profile: start typing 1.4-2.2s, continuous
        # 0.45-0.8s; baad walay bubbles aur kam. Paused sirf aakhri
        # bubble ke baad (har bubble par subprocess latency nahi).
        mode = fast if fast in LIVE_PROFILES else "start"
        mn, mx, cps, gap, mn2, mx2 = LIVE_PROFILES[mode]
        argv += ["--seen-pause", "0", "--min-typing", str(mn),
                 "--max-typing", str(mx), "--chars-per-sec", str(cps),
                 "--bubble-gap", str(gap),
                 "--min-typing-next", str(mn2),
                 "--max-typing-next", str(mx2),
                 "--paused-last-only", "--paused-nonblocking",
                 "--post-send-wait", "0"]
    for bubble in rec["draft_bubbles"]:
        argv += ["--message", bubble]
    if dry_run:
        argv.append("--dry-run")
    try:
        if runner is not None:
            rc, out, err = runner(argv)
        else:
            proc = subprocess.run(argv, capture_output=True, text=True,
                                  timeout=timeout)
            rc, out, err = proc.returncode, proc.stdout, proc.stderr
    except subprocess.TimeoutExpired:
        return False, ("pipeline timeout — bhejna uncertain hai, "
                       "thread check karein, dobara mat bhejein")
    detail = redact((err or out or "").strip(), recipient)
    return rc == 0, detail[-500:]


def check_thread_freshness(rec: dict, recipient_jid: str,
                           db: Path | None = None,
                           require_msg_id: bool = False) -> tuple[bool, str]:
    """Draft ab bhi relevant hai? owner khud reply kar chuka ho
    (own_reply), naya message aa gaya ho (newer_incoming), ya jis
    incoming par jawab hai wo edit/delete/revoke ho gaya ho
    (incoming_edited/incoming_deleted) to stale — send nahi hota.

    Rowid-based jab mumkin ho: msg_id (ya incoming.rowid) mile to
    base row ka rowid banta hai aur us ke BAAD insert honay wala
    har non-reaction message (ts base se pehle na ho, taake backfill
    purana message false-stale na kare) nazar aata hai — same-second
    naya message/own reply bhi, jo ts> wali check miss kar deti thi.
    msg_id/rowid na ho to purani ts fallback (incoming.ts, warna
    draft created_at+5s grace); same-second hadd wahan rehti hai,
    is liye agent aakhri incoming ka msg_id lazmi de.
    Edit: draft banne ke baad edit hua ho (edited_ts>created_at) ya
    edit waqt maloom na ho to rok; live-reply (require_msg_id) par
    koi bhi edit rok hai kyunke alert preview purana ho sakta hai.
    JID sirf memory mein hai, kahin log nahi hota.
    Return: (fresh, reason); db_error par caller failed de, stale nahi."""
    db = db or DB
    inc = rec.get("incoming") or {}
    if require_msg_id and not inc.get("msg_id"):
        return False, "msg_id_missing"
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
        try:
            cols = {r[1] for r in conn.execute(
                "PRAGMA table_info(messages)")}
            if not cols:
                return False, "db_error"
            extra = [c for c in ("edited", "edited_ts", "revoked",
                                 "deleted_for_me", "deleted_at",
                                 "payload_purged_at")
                     if c in cols]
            base_ts = base_rowid = None
            exclude_id = ""
            base = None
            if inc.get("msg_id"):
                sel = "rowid, ts" + (", " + ", ".join(extra) if extra
                                     else "")
                base = conn.execute(
                    f"SELECT {sel} FROM messages"
                    " WHERE chat_jid=? AND msg_id=?",
                    (recipient_jid, inc["msg_id"])).fetchone()
                if base is None:
                    # Row gayab = delete/purge bhi ho sakta hai;
                    # fail-closed, purani ts fallback par mat giro.
                    return False, "msg_not_found"
                base_rowid, base_ts = int(base[0]), int(base[1])
                exclude_id = inc["msg_id"]
                vals = dict(zip(extra, base[2:]))
                if vals.get("revoked") or vals.get("deleted_for_me") \
                        or vals.get("deleted_at") is not None \
                        or vals.get("payload_purged_at") is not None:
                    return False, "incoming_deleted"
                if vals.get("edited"):
                    edited_ts = vals.get("edited_ts") or 0
                    created = int(rec.get("created_at") or 0)
                    if require_msg_id or not edited_ts \
                            or int(edited_ts) > created:
                        return False, "incoming_edited"
            elif inc.get("rowid") or inc.get("incoming_rowid"):
                try:
                    base_rowid = int(inc.get("rowid")
                                     or inc.get("incoming_rowid"))
                except (TypeError, ValueError):
                    return False, "msg_not_found"
                row = conn.execute(
                    "SELECT ts, msg_id FROM messages"
                    " WHERE chat_jid=? AND rowid=?",
                    (recipient_jid, base_rowid)).fetchone()
                if row is None:
                    return False, "msg_not_found"
                base_ts, exclude_id = int(row[0]), row[1]
            if base_ts is None and inc.get("ts"):
                base_ts = int(inc["ts"])
            if base_ts is None:
                base_ts = int(rec.get("created_at") or 0) + 5
            reaction = (" AND reaction_to_id IS NULL"
                        if "reaction_to_id" in cols else "")
            if base_rowid is not None:
                row = conn.execute(
                    "SELECT from_me FROM messages WHERE chat_jid=?"
                    " AND rowid>? AND ts>=? AND msg_id!=?"
                    + reaction + " ORDER BY rowid ASC LIMIT 1",
                    (recipient_jid, base_rowid, base_ts,
                     exclude_id)).fetchone()
            else:
                row = conn.execute(
                    "SELECT from_me FROM messages WHERE chat_jid=?"
                    " AND ts>? AND msg_id!=?"
                    + reaction + " ORDER BY ts ASC, rowid ASC LIMIT 1",
                    (recipient_jid, base_ts, exclude_id)).fetchone()
        finally:
            conn.close()
    except (sqlite3.Error, TypeError, ValueError):
        return False, "db_error"
    if row is None:
        return True, "fresh"
    return False, "own_reply" if row[0] else "newer_incoming"


def verify_sent(recipient_jid: str, bubbles: list[str], since_ts: int,
                db: Path | None = None,
                timeout: int = VERIFY_TIMEOUT_SECS) -> bool:
    """Sent bubbles thread (wacli.db) mein nazar ayein to hi sent
    confirm karo. Sync lag ho sakta hai, is liye thoda poll karo."""
    db = db or DB
    want = collections.Counter(bubbles)
    deadline = time.time() + timeout
    while True:
        try:
            conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
            try:
                rows = conn.execute(
                    "SELECT text FROM messages WHERE chat_jid=?"
                    " AND from_me=1 AND ts>=? AND text IS NOT NULL",
                    (recipient_jid, since_ts - 5)).fetchall()
            finally:
                conn.close()
            got = collections.Counter(r[0] for r in rows)
            if all(got[b] >= n for b, n in want.items()):
                return True
        except sqlite3.Error:
            pass
        if time.time() >= deadline:
            return False
        time.sleep(0.1)  # verify poll tez: message ja chuka hota hai,
        # ye sirf agent ko unblock karne ka waqt hai


def validate_bubbles(bubbles) -> list[str] | None:
    """Edit payload ke bubbles validate karo; ghalat hon to None."""
    if not isinstance(bubbles, list) or not (1 <= len(bubbles) <= MAX_BUBBLES):
        return None
    out = []
    for b in bubbles:
        if not isinstance(b, str) or not b.strip() \
                or len(b) > MAX_BUBBLE_CHARS:
            return None
        out.append(b)
    return out


# ------------------------------------------------------- dashboard decision

_MSG = {
    "sent": "Message bhej diya gaya hai.",
    "rejected": "Draft reject kar diya, kuch nahi bheja gaya.",
    "stale_own": "Aap khud is chat mein reply kar chuke hain, "
                 "is liye purana draft nahi bheja gaya.",
    "stale_new": "Is chat mein naya message aa gaya hai, "
                 "is liye purana draft nahi bheja gaya.",
    "conflict": "Draft ki halat badal chuki hai, dashboard refresh "
                "kar ke dobara dekhein. Kuch nahi bheja gaya.",
    "already_done": "Ye decision pehle hi ho chuka hai, dobara nahi "
                    "bheja gaya.",
    "expired": "Draft expire ho chuka hai, kuch nahi bheja gaya.",
    "not_found": "Draft nahi mila, dashboard refresh karein.",
    "failed_send": "Message bhejna fail ho gaya. Thread check kar "
                   "lein, dobara bhejne se pehle confirm kar lein.",
    "failed_resolve": "Chat resolve nahi hui, kuch nahi bheja gaya. "
                      "Draft pending hi hai.",
    "failed_bubbles": "Edited message khaali ya bohat lamba hai, "
                      "kuch nahi bheja gaya.",
    "failed_decision": "Decision samajh nahi aya, kuch nahi bheja gaya.",
    "dashboard_excluded": "Ye chat dashboard se alag hai, main chat "
                          "mein manage hoti hai. Kuch nahi bheja gaya.",
    "observe_blocked": "Observe mode on hai (bas parhna hai), is liye "
                       "message nahi bheja gaya. Draft pending hi hai; "
                       "sambhalne ka keh kar reply mode karein to "
                       "dobara approve karein.",
    "stale_edited": "Jis message ka jawab tha wo edit ho gaya hai, "
                    "is liye purana draft nahi bheja gaya.",
    "stale_deleted": "Jis message ka jawab tha wo delete ho gaya hai, "
                     "is liye purana draft nahi bheja gaya.",
}


def _decision_result(status: str, draft_id: str, msg_key: str) -> dict:
    return {"ok": status in ("sent", "rejected"), "status": status,
            "message": _MSG[msg_key], "draft_id": draft_id}


def apply_decision(draft_id: str, revision, decision: str,
                   bubbles=None, *, queue: Path = QUEUE,
                   db: Path | None = None, runner=None,
                   send_timeout: int = SEND_TIMEOUT_SECS,
                   verify_timeout: int = VERIFY_TIMEOUT_SECS,
                   force_observe_override: bool = False,
                   live_file: Path | None = None) -> dict:
    """Dashboard decision execute karo — ek hi dafa, revision guard ke
    saath. Return contract: {ok, status, message (Roman Urdu),
    draft_id}; status: sent/rejected/stale/conflict/expired/failed/
    not_found. (unauthorized listener token check par deta hai.)
    Observe window wali chat par approve/edit_approve blocked hai
    (draft pending rehta hai, decision consume nahi hota; reject
    phir bhi chalta hai kyunke kuch bhejna nahi). Force override
    sirf CLI `decision --force-observe-override` se aata hai —
    dashboard listener payload se kabhi forward nahi karta."""
    db = db or DB
    if decision not in DECISIONS:
        return _decision_result("failed", draft_id, "failed_decision")
    with queue_lock(queue):
        records = load_queue(queue)
        dirty = expire_stale(records) > 0
        rec = next((r for r in records if r["id"] == draft_id), None)
        if rec is None:
            if dirty:
                save_queue(queue, records)
            return _decision_result("not_found", draft_id, "not_found")
        if rec["status"] == "expired":
            if dirty:
                save_queue(queue, records)
            return _decision_result("expired", draft_id, "expired")
        if rec["status"] != "pending":
            if dirty:
                save_queue(queue, records)
            done = (rec.get("decision") or {}).get("revision") == revision
            return _decision_result(
                "conflict", draft_id,
                "already_done" if done else "conflict")
        if rec.get("revision", 1) != revision:
            if dirty:
                save_queue(queue, records)
            return _decision_result("conflict", draft_id, "conflict")
        if is_dashboard_excluded(rec["chat_name"],
                                 rec.get("chat_hash") or ""):
            if dirty:
                save_queue(queue, records)
            return _decision_result("failed", draft_id,
                                    "dashboard_excluded")
        if decision == "reject":
            rec["status"] = "rejected"
            rec["decision"] = {"revision": revision, "decision": decision,
                               "ts": now_ts()}
            _event(rec, "rejected", "dashboard")
            _scrub_terminal(rec)
            save_queue(queue, records)
            return _decision_result("rejected", draft_id, "rejected")
        observe = observe_window_for(rec["chat_name"],
                                     rec.get("chat_hash") or "",
                                     live_file=live_file)
        if observe is not None and not force_observe_override:
            if dirty:
                save_queue(queue, records)
            return _decision_result("failed", draft_id,
                                    "observe_blocked")
        if decision == "edit_approve":
            clean = validate_bubbles(bubbles)
            if clean is None:
                if dirty:
                    save_queue(queue, records)
                return _decision_result("failed", draft_id,
                                        "failed_bubbles")
        else:
            clean = validate_bubbles(rec.get("draft_bubbles") or [])
            if clean is None:
                if dirty:
                    save_queue(queue, records)
                return _decision_result("failed", draft_id,
                                        "failed_bubbles")
        # Freshness + recipient resolve lock ke andar (race-free);
        # pipeline lock ke bahar chalega.
        try:
            recipient = resolve_recipient(
                rec["chat_name"], rec.get("chat_hash") or "", db=db)
        except SystemExit:
            if dirty:
                save_queue(queue, records)
            return _decision_result("failed", draft_id, "failed_resolve")
        if observe is None:
            observe = observe_window_for(recipient=recipient,
                                         live_file=live_file)
            if observe is not None and not force_observe_override:
                if dirty:
                    save_queue(queue, records)
                return _decision_result("failed", draft_id,
                                        "observe_blocked")
        fresh, reason = check_thread_freshness(rec, recipient, db=db)
        if not fresh and reason == "db_error":
            if dirty:
                save_queue(queue, records)
            return _decision_result("failed", draft_id, "failed_resolve")
        if not fresh:
            rec["status"] = "stale"
            rec["decision"] = {"revision": revision, "decision": decision,
                               "ts": now_ts()}
            _event(rec, "stale", reason)
            _scrub_terminal(rec)
            save_queue(queue, records)
            return _decision_result(
                "stale", draft_id,
                {"own_reply": "stale_own",
                 "incoming_edited": "stale_edited",
                 "incoming_deleted": "stale_deleted",
                 "msg_not_found": "stale_deleted"}.get(
                     reason, "stale_new"))
        # Decision consume + sending mark pipeline se pehle:
        # repeat decision ab conflict dega, double-send nahi hoga.
        if decision == "edit_approve":
            rec["draft_bubbles"] = clean
            rec["revision"] = rec.get("revision", 1) + 1
            _event(rec, "edited", f"revision={rec['revision']} dashboard")
        rec["status"] = "sending"
        rec["decision"] = {"revision": revision, "decision": decision,
                           "ts": now_ts()}
        _event(rec, "send_started",
               "dashboard strict" + (" observe-override"
                                     if observe is not None else ""))
        save_queue(queue, records)
        snapshot = json.loads(json.dumps(rec))
        send_start = now_ts()
    if observe is not None:
        log_observe_override("dashboard-decision",
                             snapshot.get("chat_name") or "")
    ok, detail = run_pipeline(
        snapshot, recipient, dry_run=False, runner=runner, strict=True,
        timeout=send_timeout,
        force_observe_override=force_observe_override,
        live_file=live_file)
    verified = ok and verify_sent(recipient, snapshot["draft_bubbles"],
                                  send_start, db=db,
                                  timeout=verify_timeout)
    with queue_lock(queue):
        records = load_queue(queue)
        rec = next((r for r in records if r["id"] == draft_id), None)
        if rec is not None and rec["status"] == "sending":
            if verified:
                rec["status"] = "sent"
                _event(rec, "sent", "dashboard verified")
                _scrub_terminal(rec)
            else:
                rec["status"] = "failed"
                _event(rec, "send_uncertain" if ok else "send_failed",
                       detail if not ok else
                       "pipeline ok lekin thread mein confirm nahi hua")
            save_queue(queue, records)
    if verified:
        return _decision_result("sent", draft_id, "sent")
    return _decision_result("failed", draft_id, "failed_send")


# ---------------------------------------------------------------- commands

def cmd_tier(args) -> int:
    tiers = load_tiers()
    res = resolve_tier(tiers, args.chat, args.sender, args.group, args.chat_hash)
    print(json.dumps({"chat": args.chat, **res,
                      "rules": (tiers.get("tier_rules") or {}).get(res["tier"], "")},
                     ensure_ascii=False))
    return 0


def cmd_add(args) -> int:
    tiers = load_tiers()
    res = resolve_tier(tiers, args.chat, args.sender, args.group, args.chat_hash)
    tier = args.tier or res["tier"]
    if tier not in TIERS:
        raise SystemExit(f"ghalat tier: {tier} (choices: {', '.join(TIERS)})")
    if tier == "alert_only" and not args.force:
        raise SystemExit(
            f"'{args.chat}' alert_only hai ({res['reason']}) — draft nahi "
            "banta, sirf alert. owner kahe to --force ya tiers.json badlo.")
    bubbles = validate_bubbles([b for b in args.draft if b.strip()])
    if not bubbles:
        raise SystemExit("kam az kam ek --draft bubble chahiye "
                         f"(max {MAX_BUBBLES}, har ek max "
                         f"{MAX_BUBBLE_CHARS} chars)")
    ttl = args.ttl_hours if args.ttl_hours is not None \
        else DEFAULT_TTL_HOURS[tier]
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        expire_stale(records)
        rec = {
            "id": new_id(records),
            "status": "pending",
            "tier": tier,
            "tier_reason": res["reason"],
            "chat_name": args.chat,
            "sender": args.sender or args.chat,
            "group": args.group_name or None,
            "chat_hash": args.chat_hash or None,
            "incoming": {
                "previews": args.incoming or [],
                "quoted": args.quoted or None,
                "count": args.count,
                "time_pkt": args.time_pkt or None,
                "msg_id": args.msg_id or None,
                "rowid": args.incoming_rowid or None,
                "ts": args.incoming_ts or None,
            },
            "draft_bubbles": bubbles,
            "note": args.note or None,
            "revision": 1,
            "created_at": now_ts(),
            "updated_at": now_ts(),
            "expires_at": now_ts() + int(ttl * 3600) if ttl > 0 else None,
            "history": [],
        }
        _event(rec, "created", f"tier={tier}")
        records.append(rec)
        save_queue(QUEUE, records)
    print(json.dumps({"id": rec["id"], "status": "pending", "tier": tier,
                      "chat": args.chat, "bubbles": len(bubbles)},
                     ensure_ascii=False))
    return 0


def _summary(rec: dict) -> dict:
    return {"id": rec["id"], "status": rec["status"], "tier": rec["tier"],
            "chat": rec["chat_name"], "group": rec.get("group"),
            "incoming": (rec.get("incoming") or {}).get("previews", []),
            "quoted": (rec.get("incoming") or {}).get("quoted"),
            "draft_bubbles": rec.get("draft_bubbles", []),
            "note": rec.get("note"),
            "revision": rec.get("revision", 1),
            "created_at": rec.get("created_at"),
            "expires_at": rec.get("expires_at")}


def cmd_list(args) -> int:
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        before = json.dumps(records, sort_keys=True)
        expire_stale(records)
        if json.dumps(records, sort_keys=True) != before:
            save_queue(QUEUE, records)
    shown = [r for r in records
             if args.status == "all" or r["status"] == args.status]
    if args.json:
        print(json.dumps([_summary(r) for r in shown], ensure_ascii=False))
    elif not shown:
        print(f"koi {args.status} draft nahi")
    else:
        for r in shown:
            print(f"{r['id']}  [{r['status']}/{r['tier']}]  {r['chat_name']}"
                  + (f" (group: {r['group']})" if r.get("group") else ""))
            for p in (r.get("incoming") or {}).get("previews", []):
                print(f"    aya: {p}")
            for b in r.get("draft_bubbles", []):
                print(f"    draft: {b}")
    return 0


def cmd_show(args) -> int:
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        expire_stale(records)
        save_queue(QUEUE, records)
    print(json.dumps(_summary(find(records, args.id)), ensure_ascii=False,
                     indent=2))
    return 0


def cmd_edit(args) -> int:
    bubbles = validate_bubbles([b for b in args.draft if b.strip()])
    if not bubbles:
        raise SystemExit("kam az kam ek --draft bubble chahiye")
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        expire_stale(records)
        rec = find(records, args.id)
        if rec["status"] not in ("pending", "failed"):
            raise SystemExit(
                f"{args.id} {rec['status']} hai — sirf pending/failed draft "
                "edit hota hai (approved ko pehle reject kar ke naya banao)")
        rec["draft_bubbles"] = bubbles
        rec["revision"] = rec.get("revision", 1) + 1
        rec["status"] = "pending"
        rec.pop("decision", None)
        _event(rec, "edited", f"revision={rec['revision']}")
        save_queue(QUEUE, records)
    print(json.dumps({"id": args.id, "status": "pending",
                      "revision": rec["revision"]}, ensure_ascii=False))
    return 0


def cmd_reject(args) -> int:
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        expire_stale(records)
        rec = find(records, args.id)
        if rec["status"] in ("sent", "sending"):
            raise SystemExit(f"{args.id} {rec['status']} hai — reject nahi ho sakta")
        rec["status"] = "rejected"
        _event(rec, "rejected", args.reason or "")
        _scrub_terminal(rec)
        save_queue(QUEUE, records)
    print(json.dumps({"id": args.id, "status": "rejected"}, ensure_ascii=False))
    return 0


def cmd_approve(args) -> int:
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        expire_stale(records)
        rec = find(records, args.id)
        if rec["status"] not in ("pending", "failed"):
            raise SystemExit(
                f"{args.id} {rec['status']} hai — sirf pending/failed approve hota hai")
        rec["status"] = "approved"
        _event(rec, "approved")
        save_queue(QUEUE, records)
    print(json.dumps({"id": args.id, "status": "approved"}, ensure_ascii=False))
    if args.send:
        return _send(args.id, args.to, args.dry_run,
                     strict=not args.no_strict,
                     force_observe_override=args.force_observe_override)
    return 0


def _send(rid: str, to: str, dry_run: bool, strict: bool = True,
          force_observe_override: bool = False) -> int:
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        expire_stale(records)
        rec = find(records, rid)
        if rec["status"] != "approved":
            raise SystemExit(
                f"{rid} {rec['status']} hai — send sirf approved draft ka hota hai; "
                "pehle approve karo (owner ki approval lazmi)")
        snapshot = json.loads(json.dumps(rec))
        # CLI freshness (dashboard jaisi): owner khud reply kar chuka
        # ho ya naya incoming ho to purana draft nahi jata. DB query
        # sirf ms leti hai, latency par asar nahi.
        recipient = to or resolve_recipient(
            snapshot["chat_name"], snapshot.get("chat_hash") or "")
        # Observe guard: draft chat, chat_hash aur --to recipient
        # teenon check — override se observe chat ko nahi ja sakta.
        # Block par draft approved hi rehta hai (stale nahi hota).
        observe = observe_window_for(snapshot["chat_name"],
                                     snapshot.get("chat_hash") or "",
                                     recipient)
        if observe is not None and not force_observe_override:
            raise SystemExit(
                "observe mode hai — is chat ko message nahi bheja "
                "gaya, draft approved hi hai. owner sambhalne ko "
                "kahe to live-mode reply karo; force sirf owner ke "
                "kehne par --force-observe-override se.")
        fresh, reason = check_thread_freshness(snapshot, recipient)
        if not fresh:
            if reason == "db_error":
                raise SystemExit("freshness check fail (db) — kuch nahi "
                                 "bheja, draft approved hi hai")
            if not dry_run:
                rec["status"] = "stale"
                _event(rec, "stale", reason)
                _scrub_terminal(rec)
                save_queue(QUEUE, records)
            raise SystemExit(
                f"draft stale hai ({reason}) — kuch nahi bheja gaya")
        # Double-send guard: pipeline se pehle 'sending' mark karo.
        # Dry-run asal status nahi badalta.
        if not dry_run:
            rec["status"] = "sending"
            _event(rec, "send_started",
                   ("strict" if strict else "no-strict")
                   + (" observe-override" if observe is not None
                      else ""))
            save_queue(QUEUE, records)
    if observe is not None:
        log_observe_override("cli-send", snapshot["chat_name"])
    ok, detail = run_pipeline(
        snapshot, recipient, dry_run, strict=strict,
        force_observe_override=force_observe_override)
    if dry_run:
        print(json.dumps({"id": rid, "status": "approved", "dry_run": True,
                          "ok": ok, "pipeline": detail,
                          **({"observe_override": True}
                             if observe is not None else {})},
                         ensure_ascii=False))
        return 0 if ok else 1
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        rec = find(records, rid)
        rec["status"] = "sent" if ok else "failed"
        _event(rec, "sent" if ok else "send_failed", detail if not ok else "")
        if ok:
            _scrub_terminal(rec)
        save_queue(QUEUE, records)
    print(json.dumps({"id": rid, "status": rec["status"],
                      **({"detail": detail} if not ok else {}),
                      **({"observe_override": True}
                         if observe is not None else {})},
                     ensure_ascii=False))
    return 0 if ok else 1


def cmd_send(args) -> int:
    return _send(args.id, args.to, args.dry_run, strict=not args.no_strict,
                 force_observe_override=args.force_observe_override)


def cmd_decision(args) -> int:
    """Dashboard decision ka CLI roop (listener yehi function call
    karta hai; token check listener par hota hai)."""
    res = apply_decision(
        args.id, args.revision, args.decision,
        bubbles=args.draft or None,
        force_observe_override=args.force_observe_override)
    print(json.dumps(res, ensure_ascii=False))
    return 0 if res["ok"] else 1


# ------------------------------------------------------- live window

def _valid_epoch(value) -> float | None:
    """Epoch sirf asal number ho (bool/string/NaN/inf nahi)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    if value != value or value in (float("inf"), float("-inf")) \
            or value <= 0:
        return None
    return value


def load_live_window(now: float | None = None,
                     path: Path | None = None) -> dict | None:
    """Live window parho — fail-closed har shak par.

    Mode sirf exact `reply` ho to reply; missing/typo/corrupt/case
    farq sab observe (bas parho, jawab band). `started_at` ya
    `expires_at` missing/ghalat ho to window expire samjho (None) —
    kharab file window ko hamesha on nahi rakh sakti. Expiry
    started_at+240min par clamp hai; started_at mustaqbil mein
    (60s skew se zyada) ho to bhi corrupt samajh kar expire."""
    now = time.time() if now is None else now
    try:
        data = json.loads((path or LIVE_FILE).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    if not isinstance(data.get("chat_hash"), str) \
            or not data["chat_hash"].strip():
        return None
    started = _valid_epoch(data.get("started_at"))
    expires = _valid_epoch(data.get("expires_at"))
    if started is None or expires is None or started > now + 60:
        return None  # kharab/adhoori file: window expire, crash nahi
    data["started_at"] = started
    data["expires_at"] = min(expires, started + 240 * 60)
    if data["expires_at"] <= now:
        return None
    if data.get("mode") != "reply":
        data["mode"] = "observe"
    return data


def _recipient_chat_key(recipient: str) -> str:
    """Recipient (JID ya bare phone) ka chat_hash. Bare phone ko
    phone-JID bana kar hash karo taake --to override observe guard
    se na nikal sakay; naam ho to khaali (naam match alag hota hai)."""
    r = (recipient or "").strip()
    if not r:
        return ""
    if "@" in r:
        return chat_key(r)
    digits = "".join(c for c in r if c.isdigit())
    if digits and all(c.isdigit() or c in "+- ()" for c in r) \
            and len(digits) >= 7:
        return chat_key(digits + "@s.whatsapp.net")
    return ""


def observe_window_for(chat_name: str = "", chat_hash: str = "",
                       recipient: str = "",
                       live_file: Path | None = None,
                       now: float | None = None) -> dict | None:
    """Agar ye chat observe window mein hai to window dict, warna
    None. Match teenon se: recipient hash (--to override pakarta
    hai), draft chat_hash, exact chat naam (LID/alias recipient par
    bhi naam match rokta hai — fail-closed; redirect test ho to
    explicit force flag hai). Sirf ek chhoti file read hai, send
    latency par asar nahi."""
    window = load_live_window(now=now, path=live_file)
    if window is None or window.get("mode") != "observe":
        return None
    if chat_hash and chat_hash == window.get("chat_hash"):
        return window
    if recipient and _recipient_chat_key(recipient) \
            == window.get("chat_hash"):
        return window
    if chat_name and window.get("chat_name") \
            and _norm(chat_name) == _norm(str(window["chat_name"])):
        return window
    return None


def log_observe_override(route: str, chat_name: str = "") -> None:
    """Force override ka audit log (stderr; number/JID kabhi nahi)."""
    print(f"WARNING observe-override: route={route} "
          f"chat={chat_name or '-'} --force-observe-override use hua "
          "(sirf owner ke kehne par hona chahiye)",
          file=sys.stderr, flush=True)


def _write_live_window(data: dict) -> None:
    LIVE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = LIVE_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, LIVE_FILE)


def _live_failure_alert(chat_name: str, reason: str,
                        window: dict | None = None,
                        msg_id: str | None = None) -> None:
    """Live reply/seen failure main chat tak pohanchay (hook wake).
    Sirf chat naam + wajah, message content/number kabhi nahi.
    Field naam listener alert walay hi hain (`live_mode`,
    `seen_failed`, `live_window_active`, ...) taake hook/agent ek
    hi shape parhay; type `live_observe` sirf listener ka hai,
    yahan `live_failure` rehta hai."""
    window = window if window is not None else load_live_window()
    live = bool(window and _norm(str(window.get("chat_name") or ""))
                == _norm(chat_name))
    try:
        ALERT_QUEUE.parent.mkdir(parents=True, exist_ok=True)
        with open(ALERT_QUEUE, "a", encoding="utf-8") as f:
            f.write(json.dumps({
                "type": "live_failure", "ts": now_ts(),
                "time_pkt": None,
                "sender": chat_name, "preview": reason,
                "previews": [reason], "quoted": None,
                "count": 1, "seen": False,
                "group": None, "reasons": ["live_failure"],
                "mention": False, "quote_reply": False,
                "msg_id": msg_id,
                "live": live, "live_window_active": live,
                "live_mode": window.get("mode") if live else None,
                "own_replied": False,
                "live_note": window.get("note") if live else None,
                "seen_failed": False, "seen_receipts": None,
                "seen_latency_ms": None, "incoming_ts": None,
                "alert_text": f"Live reply fail: {chat_name} — {reason}",
            }, ensure_ascii=False) + "\n")
        os.chmod(ALERT_QUEUE, 0o600)
    except OSError:
        pass


def _claim_live_reply(chat_hash: str, msg_id: str,
                      observe_override: bool = False) -> bool:
    """Dedupe: ek incoming msg-id par ek hi live reply. Claim pipeline
    se pehle lock mein likha jata hai; repeat/retry ruk jata hai.
    File IO ms mein hai, latency nahi barhti."""
    LIVE_SENT_LOG.parent.mkdir(parents=True, exist_ok=True)
    lock_path = LIVE_SENT_LOG.with_suffix(".jsonl.lock")
    with open(lock_path, "a+") as lf:
        os.chmod(lock_path, 0o600)
        fcntl.flock(lf, fcntl.LOCK_EX)
        try:
            entries = []
            try:
                for line in LIVE_SENT_LOG.read_text(
                        encoding="utf-8").splitlines():
                    try:
                        e = json.loads(line)
                    except ValueError:
                        continue
                    if now_ts() - int(e.get("ts") or 0) < 86400:
                        entries.append(e)
            except OSError:
                pass
            if any(e.get("chat_hash") == chat_hash
                   and e.get("msg_id") == msg_id for e in entries):
                return False
            entries.append({"chat_hash": chat_hash, "msg_id": msg_id,
                            "ts": now_ts(), "status": "sending",
                            **({"observe_override": True}
                               if observe_override else {})})
            tmp = LIVE_SENT_LOG.with_suffix(".jsonl.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                for e in entries:
                    f.write(json.dumps(e) + "\n")
            os.chmod(tmp, 0o600)
            os.replace(tmp, LIVE_SENT_LOG)
            return True
        finally:
            fcntl.flock(lf, fcntl.LOCK_UN)


def _finish_live_reply(chat_hash: str, msg_id: str, ok: bool) -> None:
    try:
        entries = [json.loads(l) for l in
                   LIVE_SENT_LOG.read_text(encoding="utf-8").splitlines()
                   if l.strip()]
    except (OSError, ValueError):
        return
    for e in entries:
        if e.get("chat_hash") == chat_hash and e.get("msg_id") == msg_id:
            e["status"] = "sent" if ok else "failed_uncertain"
    tmp = LIVE_SENT_LOG.with_suffix(".jsonl.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        for e in entries:
            f.write(json.dumps(e) + "\n")
    os.chmod(tmp, 0o600)
    os.replace(tmp, LIVE_SENT_LOG)


def live_mode_for(recipient_jid: str, msg_id: str,
                  db: Path | None = None) -> tuple[str, str]:
    """Start ya continuous? Incoming se pehle aakhri exchange dekho:
    owner ka reply LIVE_CONTINUOUS_WINDOW_SECS ke andar hua ho to
    continuous (total 3-6s), warna start (total 15s tak)."""
    db = db or DB
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
        try:
            cols = {r[1] for r in conn.execute(
                "PRAGMA table_info(messages)")}
            reaction = (" AND reaction_to_id IS NULL"
                        if "reaction_to_id" in cols else "")
            row = conn.execute(
                "SELECT rowid, ts FROM messages"
                " WHERE chat_jid=? AND msg_id=?",
                (recipient_jid, msg_id)).fetchone()
            if not row:
                return "start", "incoming_ts_na_mila"
            inc_rowid, inc_ts = int(row[0]), int(row[1])
            # Rowid order: same-second pehle wala own reply bhi
            # exchange mein gina jaye (ts< usay miss kar deta tha).
            own = conn.execute(
                "SELECT MAX(ts) FROM messages WHERE chat_jid=? "
                "AND from_me=1 AND rowid<? AND ts<=?" + reaction,
                (recipient_jid, inc_rowid, inc_ts)).fetchone()[0]
            prev_inc = conn.execute(
                "SELECT MAX(ts) FROM messages WHERE chat_jid=? "
                "AND from_me=0 AND rowid<? AND ts<=?" + reaction,
                (recipient_jid, inc_rowid, inc_ts)).fetchone()[0]
        finally:
            conn.close()
    except sqlite3.Error:
        return "start", "db_error"
    if own and inc_ts - int(own) <= LIVE_CONTINUOUS_WINDOW_SECS:
        return "continuous", f"aakhri_reply_{inc_ts - int(own)}s_pehle"
    if prev_inc and inc_ts - int(prev_inc) <= LIVE_CONTINUOUS_WINDOW_SECS \
            and own and int(own) >= int(prev_inc) - LIVE_CONTINUOUS_WINDOW_SECS:
        return "continuous", "recent_exchange"
    return "start", "gap_ke_baad_pehla"


def cmd_live_on(args) -> int:
    if not (1 <= args.minutes <= 240):
        raise SystemExit("--minutes 1 se 240 ke darmiyan rakho")
    recipient = resolve_recipient(args.chat)
    is_group = recipient.endswith("@g.us")
    tiers = load_tiers()
    res = resolve_tier(tiers, args.chat, is_group=is_group,
                       chat_hash=chat_key(recipient))
    entry = contact_entry(tiers, args.chat, chat_key(recipient))
    live_allowed = bool(entry and entry.get("live_allowed"))
    # Abhi live mode sirf live_allowed chat (Close Contact) ke liye hai.
    # Doosri chat/group/self/alert_only par --force lazmi (test number
    # par test bhi --force se hoga taake galti se na lage).
    if not args.force and (is_group or not live_allowed
                           or res["tier"] == "alert_only"
                           or res["reason"] == "self"):
        raise SystemExit(
            f"live-on roka gaya: '{args.chat}' tier={res['tier']} "
            f"({res['reason']}), live_allowed={live_allowed}, "
            f"group={is_group}. Abhi live mode sirf live_allowed chat "
            "ke liye hai; owner kahe/test ho to --force do.")
    existing = load_live_window()
    warning = None
    if existing and existing.get("chat_hash") != chat_key(recipient):
        warning = (f"purani live window '{existing.get('chat_name')}' "
                   "hat gayi, ab sirf ye chat live hai")
    data = {"chat_name": args.chat, "chat_hash": chat_key(recipient),
            "tier": res["tier"], "mode": args.mode,
            "started_at": now_ts(),
            "expires_at": now_ts() + int(args.minutes * 60),
            "note": args.note or None}
    _write_live_window(data)
    print(json.dumps({"live": True, "chat": args.chat,
                      "tier": res["tier"], "mode": args.mode,
                      "live_mode": args.mode,
                      "minutes": args.minutes,
                      "expires_at": data["expires_at"],
                      **({"warning": warning} if warning else {})},
                     ensure_ascii=False))
    return 0


def cmd_live_mode(args) -> int:
    """Chalti window ka mode badlo: owner 'sambhal lo' kahe to
    `live-mode reply`, 'bas parho' kahe to `live-mode observe`.
    Expiry/note/chat waisa hi rehta hai; seen raasta nahi badalta."""
    data = load_live_window()
    if data is None:
        raise SystemExit("live window on nahi hai — pehle live-on karo")
    data["mode"] = args.mode
    if args.note is not None:
        data["note"] = args.note or None
    _write_live_window(data)
    print(json.dumps({"live": True, "chat": data.get("chat_name"),
                      "mode": args.mode, "live_mode": args.mode,
                      "seconds_left": int(data["expires_at"] - time.time())},
                     ensure_ascii=False))
    return 0


def cmd_live_off(args) -> int:
    try:
        LIVE_FILE.unlink()
        off = True
    except OSError:
        off = False
    print(json.dumps({"live": False, "was_on": off}, ensure_ascii=False))
    return 0


def cmd_live_status(args) -> int:
    data = load_live_window()
    if data is None:
        # Expired file pari ho to saaf kar do taake halat wazeh rahe.
        try:
            LIVE_FILE.unlink()
        except OSError:
            pass
        print(json.dumps({"live": False}, ensure_ascii=False))
        return 0
    print(json.dumps({"live": True, "chat": data.get("chat_name"),
                      "mode": data.get("mode"),
                      "live_mode": data.get("mode"),
                      "note": data.get("note"),
                      "seconds_left": int(data["expires_at"] - time.time())},
                     ensure_ascii=False))
    return 0


def cmd_live_reply(args) -> int:
    """Live window ke andar direct fast reply. Window hi authorisation
    hai; window na ho/expire ho ya chat match na kare to kuch nahi jata.
    owner khud us incoming ke baad reply kar chuka ho to bhi ruk jao
    (us ne chat wapas le li hai)."""
    t0 = time.time()
    data = load_live_window()
    if data is None:
        raise SystemExit("live window on nahi hai — kuch nahi bheja")
    recipient = resolve_recipient(args.chat)
    if chat_key(recipient) != data.get("chat_hash"):
        raise SystemExit("live window is chat ke liye nahi hai — "
                         "kuch nahi bheja")
    observe = data.get("mode") != "reply"  # fail-closed
    if observe and not args.force_observe_override:
        # Observe = bas parho. Jawab tab hi jab owner 'sambhal lo'
        # keh kar live-mode reply kar de; dry-run bhi refuse taake
        # halat hamesha wazeh rahe. Force flag sirf owner ke
        # explicit kehne par, aur log hota hai.
        raise SystemExit("observe mode hai — live-reply band hai, kuch "
                         "nahi bheja. owner sambhalne ko kahe to pehle "
                         "`live-mode reply` chalao.")
    bubbles = validate_bubbles(args.draft)
    if bubbles is None:
        raise SystemExit("draft bubbles ghalat hain — kuch nahi bheja")
    # Fail-closed: msg-id lazmi, stale/db-error/msg-na-mile sab par rok.
    fresh, reason = check_thread_freshness(
        {"incoming": {"msg_id": args.msg_id}, "created_at": now_ts()},
        recipient, require_msg_id=True)
    if not fresh:
        raise SystemExit(f"live reply roka gaya ({reason}) — "
                         "kuch nahi bheja")
    mode, mode_reason = (args.mode, "override") if args.mode != "auto" \
        else live_mode_for(recipient, args.msg_id)
    if not args.dry_run and not _claim_live_reply(
            data["chat_hash"], args.msg_id,
            observe_override=observe):
        raise SystemExit("duplicate live reply roka gaya — is incoming "
                         "par reply pehle ja chuka/claim ho chuka hai")
    if observe:
        log_observe_override("live-reply", args.chat)
    rec = {"draft_bubbles": bubbles, "chat_name": args.chat,
           "chat_hash": data.get("chat_hash") or ""}
    ok, detail = run_pipeline(
        rec, recipient, args.dry_run, strict=True, fast=mode,
        force_observe_override=args.force_observe_override)
    verified = False
    if ok and not args.dry_run:
        verified = verify_sent(recipient, bubbles, int(t0))
    if not args.dry_run:
        _finish_live_reply(data["chat_hash"], args.msg_id, ok)
        if not ok:
            _live_failure_alert(args.chat,
                                "pipeline fail, thread check karein",
                                window=data, msg_id=args.msg_id)
    print(json.dumps({"ok": ok, "verified": verified, "mode": mode,
                      "live_mode": data.get("mode"),
                      **({"observe_override": True} if observe else {}),
                      "mode_reason": mode_reason,
                      "latency_ms": int((time.time() - t0) * 1000),
                      "detail": detail[-200:] if not ok else ""},
                     ensure_ascii=False))
    return 0 if ok else 1


def cmd_expire(args) -> int:
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        before = json.dumps(records, sort_keys=True)
        n = expire_stale(records)
        if json.dumps(records, sort_keys=True) != before:
            save_queue(QUEUE, records)
    print(json.dumps({"expired": n}, ensure_ascii=False))
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(
        description="WhatsApp approval queue: draft -> approve/edit/reject -> "
                    "strict typing pipeline se send (bina approval kuch nahi jata)")
    sub = p.add_subparsers(dest="cmd", required=True)

    t = sub.add_parser("tier", help="chat ka tier dekho")
    t.add_argument("--chat", required=True)
    t.add_argument("--sender", default="")
    t.add_argument("--group", action="store_true")
    t.add_argument("--chat-hash", default="")
    t.set_defaults(fn=cmd_tier)

    a = sub.add_parser("add", help="naya pending draft queue mein daalo")
    a.add_argument("--chat", required=True, help="chat ka naam (number kabhi nahi)")
    a.add_argument("--sender", default="")
    a.add_argument("--group", action="store_true")
    a.add_argument("--group-name", default="")
    a.add_argument("--chat-hash", default="",
                   help="sha256(jid)[:16], agar maloom ho (number nahi)")
    a.add_argument("--incoming", action="append", default=[],
                   help="aya hua message preview; repeat karo")
    a.add_argument("--quoted", default="")
    a.add_argument("--count", type=int, default=1)
    a.add_argument("--time-pkt", default="")
    a.add_argument("--msg-id", default="",
                   help="aakhri incoming message id (freshness check ke liye)")
    a.add_argument("--incoming-ts", type=int, default=0,
                   help="aakhri incoming ka epoch ts (freshness check)")
    a.add_argument("--incoming-rowid", type=int, default=0,
                   help="aakhri incoming ka DB rowid (same-second "
                        "freshness; msg-id ke saath sab se pakka)")
    a.add_argument("--note", default="", help="dashboard note (optional)")
    a.add_argument("--draft", action="append", required=True,
                   help="draft bubble; multiple bubbles ke liye repeat karo")
    a.add_argument("--tier", default="", choices=("",) + TIERS)
    a.add_argument("--ttl-hours", type=float, default=None)
    a.add_argument("--force", action="store_true",
                   help="alert_only chat par bhi draft (sirf owner kahe to)")
    a.set_defaults(fn=cmd_add)

    li = sub.add_parser("list", help="drafts list karo")
    li.add_argument("--status", default="pending",
                    choices=("all",) + STATUSES)
    li.add_argument("--json", action="store_true")
    li.set_defaults(fn=cmd_list)

    sh = sub.add_parser("show", help="ek draft ki detail")
    sh.add_argument("id")
    sh.set_defaults(fn=cmd_show)

    e = sub.add_parser("edit", help="pending draft badlo (status pending rehta hai)")
    e.add_argument("id")
    e.add_argument("--draft", action="append", required=True)
    e.set_defaults(fn=cmd_edit)

    r = sub.add_parser("reject", help="draft reject karo (kuch nahi jayega)")
    r.add_argument("id")
    r.add_argument("--reason", default="")
    r.set_defaults(fn=cmd_reject)

    ap = sub.add_parser("approve", help="owner ki approval record karo")
    ap.add_argument("id")
    ap.add_argument("--send", action="store_true",
                    help="approve ke foran baad typing pipeline se bhejo")
    ap.add_argument("--dry-run", action="store_true",
                    help="--send ke saath: pipeline dry-run, kuch nahi jata")
    ap.add_argument("--no-strict", action="store_true",
                    help="seen/typing fail par bhi bhejo (default strict hai; "
                         "sirf owner khud kahe to)")
    ap.add_argument("--to", default="",
                    help="recipient phone/JID sirf is send ke liye "
                         "(queue mein record nahi hota)")
    ap.add_argument("--force-observe-override", action="store_true",
                    help="observe window wali chat ko bhi bhejo "
                         "(SIRF owner khud kahe to; log hota hai)")
    ap.set_defaults(fn=cmd_approve)

    s = sub.add_parser("send", help="approved draft typing pipeline se bhejo")
    s.add_argument("id")
    s.add_argument("--dry-run", action="store_true")
    s.add_argument("--no-strict", action="store_true",
                   help="seen/typing fail par bhi bhejo (default strict hai)")
    s.add_argument("--to", default="",
                   help="recipient phone/JID sirf is send ke liye "
                        "(queue mein record nahi hota)")
    s.add_argument("--force-observe-override", action="store_true",
                   help="observe window wali chat ko bhi bhejo "
                        "(SIRF owner khud kahe to; log hota hai)")
    s.set_defaults(fn=cmd_send)

    d = sub.add_parser("decision", help="dashboard decision execute karo")
    d.add_argument("id")
    d.add_argument("--revision", type=int, required=True)
    d.add_argument("--decision", required=True, choices=DECISIONS)
    d.add_argument("--draft", action="append", default=[],
                   help="edit_approve ke naye bubbles; repeat karo")
    d.add_argument("--force-observe-override", action="store_true",
                   help="observe window wali chat ko bhi bhejo "
                        "(SIRF owner khud kahe to; dashboard se "
                        "ye flag kabhi nahi aata, log hota hai)")
    d.set_defaults(fn=cmd_decision)

    lo = sub.add_parser("live-on",
                        help="live handling window on karo (zero debounce + foran seen)")
    lo.add_argument("--chat", required=True)
    lo.add_argument("--minutes", type=float, default=30)
    lo.add_argument("--mode", default="observe",
                    choices=("observe", "reply"),
                    help="observe (default) = seen foran + alert, jawab "
                         "band; reply = live-reply allowed")
    lo.add_argument("--note", default="",
                    help="window ki hidayat (masalan lehja), agent ko alert mein milti hai")
    lo.add_argument("--force", action="store_true",
                    help="live_allowed ke ilawa chat/group/self par bhi "
                         "(sirf owner kahe ya test number test ho to)")
    lo.set_defaults(fn=cmd_live_on)

    lm = sub.add_parser("live-mode",
                        help="chalti live window ka mode badlo "
                             "(observe=bas parho, reply=sambhal lo)")
    lm.add_argument("mode", choices=("observe", "reply"))
    lm.add_argument("--note", default=None,
                    help="nayi hidayat (na do to purani note rehti hai)")
    lm.set_defaults(fn=cmd_live_mode)

    lf = sub.add_parser("live-off", help="live handling window band karo")
    lf.set_defaults(fn=cmd_live_off)

    ls = sub.add_parser("live-status", help="live window ki halat dekho")
    ls.set_defaults(fn=cmd_live_status)

    lr = sub.add_parser("live-reply",
                        help="live window mein direct reply (adaptive typing)")
    lr.add_argument("--chat", required=True)
    lr.add_argument("--draft", action="append", required=True)
    lr.add_argument("--msg-id", required=True,
                    help="aakhri incoming id (lazmi; stale/duplicate par rok)")
    lr.add_argument("--mode", default="auto",
                    choices=("auto", "start", "continuous"),
                    help="adaptive delay mode; auto = system khud pehchane")
    lr.add_argument("--dry-run", action="store_true")
    lr.add_argument("--force-observe-override", action="store_true",
                    help="observe mode mein bhi bhejo (SIRF owner "
                         "khud kahe to; aam raasta live-mode reply "
                         "hai; log hota hai)")
    lr.set_defaults(fn=cmd_live_reply)

    ex = sub.add_parser("expire", help="stale pending/approved drafts expire karo")
    ex.set_defaults(fn=cmd_expire)

    args = p.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())

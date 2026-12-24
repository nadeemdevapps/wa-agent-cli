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
       draft         : default; draft banta hai, owner approve/edit/reject.
       alert_only    : sirf alert, draft nahi (groups, unknown sender).
  3. Draft is queue file (JSONL) mein pending record banta hai. owner
     main chat mein approve/edit/reject karta hai; approve par typing
     pipeline (`whatsapp-send.py`: seen -> typing -> send -> paused) se
     bheja jata hai. Bina approval kuch NAHI jata — auto-reply nahi hai.

Privacy: queue/tiers mein phone number ya JID kabhi record nahi hota.
Chat sirf naam aur (agar diya jaye) hash se pehchani jati hai — hash
listener wala hi hai: sha256(jid)[:16]. Send ke waqt recipient JID
wacli.db se naam/hash match kar ke sirf memory mein resolve hota hai,
queue/log/output mein nahi likha jata (pipeline output se bhi redact).
Terminal status (sent/rejected/expired/failed nahi) par incoming preview
scrub ho jata hai taake plaintext pari na rahe.

Examples:
  approval_queue.py tier --chat "Close Contact"
  approval_queue.py add --chat "Ali" --incoming "kal milte hain?" \
      --draft "Theek hai" --draft "kal bata deta hu"
  approval_queue.py list
  approval_queue.py approve aq-abc123 --send
  approval_queue.py edit aq-abc123 --draft "kal pakka"
  approval_queue.py reject aq-abc123
  approval_queue.py send aq-abc123 --dry-run   # approved draft, kuch nahi jata

Env: WACLI_APPROVAL_QUEUE, WACLI_TIERS_FILE, WACLI_DB, WHATSAPP_SEND_PY.
"""
from __future__ import annotations

import argparse
import contextlib
import fcntl
import hashlib
import json
import os
import re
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

TIERS = ("approval_only", "draft", "alert_only")
STATUSES = ("pending", "approved", "sending", "sent", "rejected",
            "expired", "failed")
# Draft purana ho jaye to context badal chuka hota hai — stale draft
# bhejna risky hai, is liye expiry par draft khud expire ho jata hai.
DEFAULT_TTL_HOURS = {"approval_only": 6.0, "draft": 12.0, "alert_only": 0.0}


def now_ts() -> int:
    return int(time.time())


def load_tiers(path: Path | None = None) -> dict:
    path = path or TIERS_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        data = {}
    data.setdefault("default_tier", "draft")
    data.setdefault("group_default_tier", "alert_only")
    data.setdefault("unknown_sender_tier", "alert_only")
    data.setdefault("contacts", [])
    return data


def _norm(s: str) -> str:
    return " ".join((s or "").casefold().split())


def _alias_matches(alias: str, name: str) -> bool:
    """Exact match, ya alias poore alfaaz ke tor par naam mein ho
    (masalan 'Sister' alias 'Sister 💕' se match kare, 'Ali' 'Alina' se nahi)."""
    a, n = _norm(alias), _norm(name)
    if not a or not n:
        return False
    if a == n:
        return True
    return re.search(r"(?<!\w)" + re.escape(a) + r"(?!\w)", n) is not None


def resolve_tier(tiers: dict, chat_name: str, sender: str = "",
                 is_group: bool = False, chat_hash: str = "") -> dict:
    """Chat ka tier + wajah. Order: hash entry > naam entry > group
    default > unknown sender > default."""
    for c in tiers.get("contacts", []):
        if chat_hash and c.get("chat_hash") and c["chat_hash"] == chat_hash:
            return {"tier": c["tier"], "matched": c.get("name", chat_name),
                    "reason": "chat_hash"}
    for c in tiers.get("contacts", []):
        aliases = [c.get("name", "")] + list(c.get("aliases", []))
        for target in (chat_name, sender):
            if target and any(_alias_matches(a, target) for a in aliases):
                return {"tier": c["tier"], "matched": c.get("name", target),
                        "reason": "name"}
    if is_group:
        return {"tier": tiers["group_default_tier"], "matched": None,
                "reason": "group_default"}
    if _norm(sender) in ("", "unknown") and _norm(chat_name) in ("", "unknown"):
        return {"tier": tiers["unknown_sender_tier"], "matched": None,
                "reason": "unknown_sender"}
    return {"tier": tiers["default_tier"], "matched": None, "reason": "default"}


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
    liye rehta hai, rejected/expired draft bhi scrub."""
    inc = rec.get("incoming") or {}
    inc["previews"] = []
    inc["quoted"] = None
    if rec["status"] in ("rejected", "expired"):
        rec["draft_bubbles"] = []


def expire_stale(records: list[dict], now: int | None = None) -> int:
    now = now_ts() if now is None else now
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
                 runner=None) -> tuple[bool, str]:
    script = find_send_script()
    argv = [sys.executable, str(script), "--to", recipient, "--json"]
    for bubble in rec["draft_bubbles"]:
        argv += ["--message", bubble]
    if dry_run:
        argv.append("--dry-run")
    if runner is not None:
        rc, out, err = runner(argv)
    else:
        proc = subprocess.run(argv, capture_output=True, text=True)
        rc, out, err = proc.returncode, proc.stdout, proc.stderr
    detail = redact((err or out or "").strip(), recipient)
    return rc == 0, detail[-500:]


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
    bubbles = [b for b in args.draft if b.strip()]
    if not bubbles:
        raise SystemExit("kam az kam ek --draft bubble chahiye")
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
            },
            "draft_bubbles": bubbles,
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
            "revision": rec.get("revision", 1),
            "expires_at": rec.get("expires_at")}


def cmd_list(args) -> int:
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        if expire_stale(records):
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
        if expire_stale(records):
            save_queue(QUEUE, records)
    print(json.dumps(_summary(find(records, args.id)), ensure_ascii=False,
                     indent=2))
    return 0


def cmd_edit(args) -> int:
    bubbles = [b for b in args.draft if b.strip()]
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
        return _send(args.id, args.to, args.dry_run)
    return 0


def _send(rid: str, to: str, dry_run: bool) -> int:
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        expire_stale(records)
        rec = find(records, rid)
        if rec["status"] != "approved":
            raise SystemExit(
                f"{rid} {rec['status']} hai — send sirf approved draft ka hota hai; "
                "pehle approve karo (owner ki approval lazmi)")
        # Double-send guard: pipeline se pehle 'sending' mark karo.
        # Dry-run asal status nahi badalta.
        if not dry_run:
            rec["status"] = "sending"
            _event(rec, "send_started")
            save_queue(QUEUE, records)
        snapshot = json.loads(json.dumps(rec))
    recipient = to or resolve_recipient(
        snapshot["chat_name"], snapshot.get("chat_hash") or "")
    ok, detail = run_pipeline(snapshot, recipient, dry_run)
    if dry_run:
        print(json.dumps({"id": rid, "status": "approved", "dry_run": True,
                          "ok": ok, "pipeline": detail}, ensure_ascii=False))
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
                      **({"detail": detail} if not ok else {})},
                     ensure_ascii=False))
    return 0 if ok else 1


def cmd_send(args) -> int:
    return _send(args.id, args.to, args.dry_run)


def cmd_expire(args) -> int:
    with queue_lock(QUEUE):
        records = load_queue(QUEUE)
        n = expire_stale(records)
        if n:
            save_queue(QUEUE, records)
    print(json.dumps({"expired": n}, ensure_ascii=False))
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(
        description="WhatsApp approval queue: draft -> approve/edit/reject -> "
                    "typing pipeline se send (bina approval kuch nahi jata)")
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
    a.add_argument("--msg-id", default="")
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
    ap.add_argument("--to", default="",
                    help="recipient phone/JID sirf is send ke liye "
                         "(queue mein record nahi hota)")
    ap.set_defaults(fn=cmd_approve)

    s = sub.add_parser("send", help="approved draft typing pipeline se bhejo")
    s.add_argument("id")
    s.add_argument("--dry-run", action="store_true")
    s.add_argument("--to", default="",
                   help="recipient phone/JID sirf is send ke liye "
                        "(queue mein record nahi hota)")
    s.set_defaults(fn=cmd_send)

    ex = sub.add_parser("expire", help="stale pending/approved drafts expire karo")
    ex.set_defaults(fn=cmd_expire)

    args = p.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())

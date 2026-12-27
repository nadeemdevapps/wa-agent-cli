#!/usr/bin/env python3
"""WhatsApp dashboard snapshot — Space ke sync_snapshot action ke liye
JSON stdout par print karta hai.

  {generated_at, sync:{state,since,updated},
   counts:{pending,approval_only,draft,expired_today,sent_today,
           rejected_today},
   drafts:[{id,chat_name,tier,created_at,expires_at,revision,
            incoming:[{text,quoted,time}],bubbles,note}],
   pending:[{chat_name,kind,label,time}],
   decisions_pending:[{id,title,options:[...]}],
   summary:{...}}

Usool: sirf pending drafts ka content jata hai (terminal drafts sirf
counts mein), number/JID kabhi nahi, stale drafts pehle expire hote
hain. Dashboard-excluded chat (Close Contact, tiers `dashboard_excluded`)
snapshot/counts/pending mein kabhi nahi aati — main chat manage karta
hai, queue record mehfooz rehta hai. Sync state CONNECTED_STATE se aati hai. Jo data maujood nahi
(voice-note/alert-only pending) wo invent nahi hota.

Env: WACLI_APPROVAL_QUEUE, WACLI_CONNECTED_STATE.
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))
import approval_queue as aq  # noqa: E402

PKT = ZoneInfo("Asia/Karachi")
CONNECTED_STATE = Path(os.environ.get(
    "WACLI_CONNECTED_STATE",
    os.path.expanduser("~/.local/state/wacli/CONNECTED_STATE")))


def iso_pkt(ts) -> str | None:
    if not ts:
        return None
    return datetime.fromtimestamp(int(ts), PKT).isoformat(timespec="seconds")


def read_sync() -> dict:
    state, since, updated = "unknown", None, None
    try:
        for part in CONNECTED_STATE.read_text(encoding="utf-8").split():
            if part.startswith("state="):
                state = part[6:] or "unknown"
            elif part.startswith("since="):
                since = part[6:] or None
            elif part.startswith("updated="):
                updated = part[8:] or None
    except OSError:
        pass
    return {"state": state, "since": since, "updated": updated}


def _today_pkt(ts: int) -> bool:
    return datetime.fromtimestamp(ts, PKT).date() == \
        datetime.now(PKT).date()


def _terminal_today(records, status: str, event: str) -> int:
    n = 0
    for rec in records:
        if rec["status"] != status:
            continue
        ts = next((h["ts"] for h in reversed(rec.get("history") or [])
                   if h.get("event") == event), rec.get("updated_at"))
        if ts and _today_pkt(int(ts)):
            n += 1
    return n


def build_snapshot(queue: Path = aq.QUEUE) -> dict:
    with aq.queue_lock(queue):
        records = aq.load_queue(queue)
        before = json.dumps(records, sort_keys=True)
        aq.expire_stale(records)
        if json.dumps(records, sort_keys=True) != before:
            aq.save_queue(queue, records)
    tiers = aq.load_tiers()
    pending = [r for r in records if r["status"] == "pending"
               and not aq.is_dashboard_excluded(
                   r["chat_name"], r.get("chat_hash") or "", tiers)]
    pending.sort(key=lambda r: r.get("created_at") or 0)
    drafts, pending_items = [], []
    for rec in pending:
        inc = rec.get("incoming") or {}
        drafts.append({
            "id": rec["id"],
            "chat_name": rec["chat_name"],
            "tier": rec["tier"],
            "created_at": iso_pkt(rec.get("created_at")),
            "created_at_ts": rec.get("created_at"),
            "expires_at": iso_pkt(rec.get("expires_at")),
            "expires_at_ts": rec.get("expires_at"),
            "revision": rec.get("revision", 1),
            "incoming": [{"text": p, "quoted": inc.get("quoted"),
                          "time": inc.get("time_pkt")}
                         for p in inc.get("previews") or []],
            "bubbles": rec.get("draft_bubbles") or [],
            "note": rec.get("note") or "",
        })
        pending_items.append({
            "chat_name": rec["chat_name"],
            "kind": "reply",
            "label": ("Approval chahiye" if rec["tier"] == "approval_only"
                      else "Draft pending hai"),
            "time": iso_pkt(rec.get("created_at")),
        })
    counts = {
        "pending": len(pending),
        "approval_only": sum(1 for r in pending
                             if r["tier"] == "approval_only"),
        "draft": sum(1 for r in pending if r["tier"] == "draft"),
        "expired_today": _terminal_today(records, "expired", "expired"),
        "sent_today": _terminal_today(records, "sent", "sent"),
        "rejected_today": _terminal_today(records, "rejected", "rejected"),
    }
    sync = read_sync()
    generated = int(time.time())
    return {
        "generated_at": iso_pkt(generated),
        "generated_at_ts": generated,
        "sync": sync,
        "counts": counts,
        "drafts": drafts,
        "pending": pending_items,
        "decisions_pending": [{
            "id": "wacli-ci-deadcode",
            "title": "wacli-call CI deadcode lint red hai — kya karna hai?",
            "options": ["Test-only parser fix kar ke push karo",
                        "Doctor command banao",
                        "Abhi rehne do, baad mein dekhenge"],
        }],
        "summary": {
            "text": (f"{counts['pending']} drafts approval ke liye pending hain "
                     f"({counts['approval_only']} approval lazmi, {counts['draft']} aam). "
                     f"Aaj {counts['sent_today']} bheje, {counts['rejected_today']} reject, "
                     f"{counts['expired_today']} expire hue."),
            **counts,
            "sync_state": sync["state"],
            "oldest_pending_at": iso_pkt(
                pending[0].get("created_at")) if pending else None,
        },
    }


def main() -> int:
    print(json.dumps(build_snapshot(), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())

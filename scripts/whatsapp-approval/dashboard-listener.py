#!/usr/bin/env python3
"""WhatsApp dashboard decision listener — 127.0.0.1:18742 sirf.

Dashboard UI mein owner approve/edit/reject dabata hai; Dashboard ka
server is local listener ko POST karta hai:

  POST /decision  {token, draft_id, revision,
                   decision: approve|reject|edit_approve,
                   bubbles?: [..]}
  -> {ok, status, message (Roman Urdu), draft_id}
     status: sent|rejected|stale|conflict|expired|failed|
             unauthorized|not_found

Token `dashboard-token.txt` (0600) se har request par parha jata hai
aur constant-time compare hota hai; token kabhi log/print nahi hota.
Asal kaam `approval_queue.apply_decision` karta hai (revision guard,
ek dafa consume, thread-freshness, strict seen->typing->send,
thread verify). Approve/edit sends ek waqt mein ek hi chalte hain
(send lock) taake pace insaani rahe; reject foran ho jata hai.
Observe window wali chat par approve/edit `apply_decision` mein
blocked hai (draft pending rehta hai); payload mein
`force_observe_override` aa bhi jaye to listener usay kabhi forward
nahi karta — force sirf CLI flag se, owner ke kehne par hai.

Log: logs/dashboard-listener.log — sirf draft id, decision, status,
latency. Message content, number, JID kabhi log nahi hota.

Env: DASHBOARD_LISTEN_PORT, DASHBOARD_TOKEN_FILE, WACLI_APPROVAL_QUEUE,
WACLI_DB (approval_queue ke env bhi chalte hain).
"""
from __future__ import annotations

import hmac
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))
import approval_queue as aq  # noqa: E402

PORT = int(os.environ.get("DASHBOARD_LISTEN_PORT", "18742"))
MAX_BODY = 64 * 1024
_send_lock = threading.Lock()


def token_path() -> Path:
    env = os.environ.get("DASHBOARD_TOKEN_FILE")
    if env:
        return Path(env)
    state = Path(os.environ.get(
        "WHATSAPP_AGENT_STATE_DIR",
        os.path.expanduser("~/.local/state/whatsapp-agent")))
    for cand in (BASE / "dashboard-token.txt",
                 state / "dashboard-token.txt"):
        if cand.is_file():
            return cand.resolve()
    return state / "dashboard-token.txt"


def log_path() -> Path:
    env = os.environ.get("DASHBOARD_LOG_FILE")
    if env:
        return Path(env)
    state = Path(os.environ.get(
        "WHATSAPP_AGENT_STATE_DIR",
        os.path.expanduser("~/.local/state/whatsapp-agent")))
    for cand in (BASE / "logs", state / "logs"):
        if cand.is_dir():
            return (cand / "dashboard-listener.log").resolve()
    return state / "logs" / "dashboard-listener.log"


def log_line(draft_id: str, decision: str, status: str, latency_ms: int):
    line = (f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} draft={draft_id} "
            f"decision={decision} status={status} latency_ms={latency_ms}\n")
    try:
        p = log_path()
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "a", encoding="utf-8") as f:
            f.write(line)
    except OSError:
        pass
    print(line, end="", file=sys.stderr, flush=True)


def check_token(given) -> bool:
    if not isinstance(given, str) or not given:
        return False
    try:
        expected = token_path().read_text(encoding="utf-8").strip()
    except OSError:
        return False
    return bool(expected) and hmac.compare_digest(given, expected)


class Handler(BaseHTTPRequestHandler):
    server_version = "dashboard-listener/1"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # default access log band
        pass

    def _reply(self, code: int, payload: dict):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self._reply(200, {"ok": True, "service": "dashboard-listener"})
        else:
            self._reply(404, {"ok": False, "status": "not_found",
                              "message": "Ye rasta nahi hai.",
                              "draft_id": ""})

    def do_POST(self):
        start = time.time()
        draft_id, decision, status = "", "", "failed"
        try:
            if self.path != "/decision":
                status = "not_found"
                self._reply(404, {"ok": False, "status": status,
                                  "message": "Ye rasta nahi hai.",
                                  "draft_id": ""})
                return
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0 or length > MAX_BODY:
                self._reply(400, {"ok": False, "status": "failed",
                                  "message": "Request samajh nahi ayi, "
                                             "kuch nahi bheja gaya.",
                                  "draft_id": ""})
                return
            try:
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                self._reply(400, {"ok": False, "status": "failed",
                                  "message": "Request samajh nahi ayi, "
                                             "kuch nahi bheja gaya.",
                                  "draft_id": ""})
                return
            draft_id = str(payload.get("draft_id") or "")
            decision = str(payload.get("decision") or "")
            if not check_token(payload.get("token")):
                status = "unauthorized"
                self._reply(401, {"ok": False, "status": status,
                                  "message": "Token ghalat hai, kuch "
                                             "nahi bheja gaya.",
                                  "draft_id": draft_id})
                return
            revision = payload.get("revision")
            if not draft_id or not isinstance(revision, int):
                self._reply(400, {"ok": False, "status": "failed",
                                  "message": "Draft id ya revision "
                                             "missing hai, kuch nahi "
                                             "bheja gaya.",
                                  "draft_id": draft_id})
                return
            # force_observe_override payload se KABHI nahi liya jata:
            # observe guard dashboard raaste par hamesha lagu hai.
            if decision in ("approve", "edit_approve"):
                with _send_lock:  # ek waqt mein ek hi send
                    res = aq.apply_decision(
                        draft_id, revision, decision,
                        bubbles=payload.get("bubbles"),
                        force_observe_override=False)
            else:
                res = aq.apply_decision(draft_id, revision, decision)
            status = res["status"]
            self._reply(200, res)
        except Exception:  # listener kabhi crash na ho; detail log nahi
            status = "failed"
            try:
                self._reply(500, {"ok": False, "status": "failed",
                                  "message": "Andar kuch ghalat ho gaya, "
                                             "kuch bhejna confirm nahi. "
                                             "Thread check kar lein.",
                                  "draft_id": draft_id})
            except Exception:
                pass
        finally:
            log_line(draft_id or "-", decision or "-", status,
                     int((time.time() - start) * 1000))


def main() -> int:
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    server.daemon_threads = True
    print(f"dashboard-listener 127.0.0.1:{PORT} par sun raha hai",
          file=sys.stderr, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())

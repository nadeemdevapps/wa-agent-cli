#!/usr/bin/env python3
"""WhatsApp reply pipeline: seen -> typing -> send -> paused.

Jab the agent owner ki taraf se WhatsApp reply bheje to ye wrapper use hota hai
taake sequence insaan jaisa lage:

  1. seen     `wacli chats mark-read --chat <to> --receipts`
  2. chhota pause (parhne ka waqt), phir
  3. har bubble ke liye: `wacli presence typing --to <to>`,
     message ki lambai ke hisaab se realistic typing duration wait,
     `wacli send text --to <to> --message <bubble>`,
     `wacli presence paused --to <to>`

Ye auto-reply NAHI hai. Sirf tab chalao jab owner reply bhejne ka kahe —
personal chats (close contacts samait) mein bhi yehi rule hai.

Observe guard (direct raasta bhi): live window file
(`$WACLI_LIVE_WINDOW_FILE`, warna whatsapp-agent/live-window.json
relative) parhi jati hai; observe mode mein window wali chat ko
(--to/--presence-to JID ya bare phone, ya --to exact chat naam)
message nahi jata jab tak `--force-observe-override` na ho (sirf
owner ke kehne par; stderr + JSON mein log). Fail-closed: mode
sirf exact `reply` ho to reply warna observe; started_at/expires_at
missing/ghalat ho to window expire; expiry started+240min clamp.
Window file hi na mile to guard lag nahi sakta (approval_queue wala
guard phir bhi har approval raaste par hai) — is liye direct send
hamesha approval/live raaste se behtar hai.

Examples:
  whatsapp-send.py --to 1234567890 --message "ok ge" --message "kal bata deta hu"
  printf 'pehla bubble\\ndoosra bubble\\n' | whatsapp-send.py --to 1234567890 --stdin-lines
  whatsapp-send.py --to 1234567890 --message "test" --dry-run

Notes:
  - `presence typing/paused` sirf phone number ya JID leta hai (naam nahi),
    is liye --to phone/JID rakho. Agar --to contact ka naam hai to
    --presence-to mein us ka phone/JID alag se do.
  - Typing duration: min-typing + lambai/chars-per-sec, max-typing par cap,
    +/-20% jitter ke saath. Lambay duration mein typing indicator har
    ~8s refresh hota hai (WhatsApp composing state expire kar deta hai).
  - Failure policy: seen/typing/paused fail ho to warning ke saath aage
    barhta hai (message phir bhi jata hai); --strict par send se pehle
    ruk jata hai. Send fail ho to paused bhej kar ruk jata hai, baaki
    bubbles nahi jate.
  - Binary: $WACLI_BIN, warna PATH par `wacli`, warna fork ke paas wali
    `wacli-call-test` / `dist/wacli` copy.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

TYPING_REFRESH_SECS = 8.0


def typing_duration(text: str, *, min_secs: float, max_secs: float,
                    chars_per_sec: float, rng: random.Random) -> float:
    """Message lambai ke hisaab se realistic typing waqt (seconds)."""
    base = min_secs + len(text) / chars_per_sec
    jittered = base * rng.uniform(0.8, 1.2)
    return max(min_secs, min(max_secs, jittered))


def find_wacli() -> str:
    env = os.environ.get("WACLI_BIN")
    if env:
        return env
    on_path = shutil.which("wacli")
    if on_path:
        return on_path
    here = Path(__file__).resolve().parent  # scripts/whatsapp-send/
    for cand in (here / ".." / ".." / "wacli",
                 here / ".." / ".." / "dist" / "wacli"):
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand.resolve())
    return "wacli"


def _chat_key(jid: str) -> str:
    return hashlib.sha256(jid.encode()).hexdigest()[:16]


def _recipient_key(recipient: str) -> str:
    r = (recipient or "").strip()
    if "@" in r:
        return _chat_key(r)
    digits = "".join(c for c in r if c.isdigit())
    if digits and len(digits) >= 7 and all(
            c.isdigit() or c in "+- ()" for c in r):
        return _chat_key(digits + "@s.whatsapp.net")
    return ""


def live_window_path() -> Path | None:
    env = os.environ.get("WACLI_LIVE_WINDOW_FILE")
    if env:
        return Path(env)
    here = Path(__file__).resolve().parent  # scripts/whatsapp-send/
    state = Path(os.environ.get(
        "WHATSAPP_AGENT_STATE_DIR",
        os.path.expanduser("~/.local/state/whatsapp-agent")))
    for cand in (state / "live-window.json",
                 here / ".." / "whatsapp-approval" / "live-window.json",
                 here / "live-window.json"):
        if cand.is_file():
            return cand.resolve()
    return None


def load_live_window(path: Path | None = None,
                     now: float | None = None) -> dict | None:
    """approval_queue.load_live_window jaisi fail-closed parsing
    (standalone script hai, is liye chhoti copy; dono sync rakho)."""
    now = time.time() if now is None else now
    path = path or live_window_path()
    if path is None:
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or not isinstance(
            data.get("chat_hash"), str) or not data["chat_hash"].strip():
        return None
    def epoch(v):
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return None
        v = float(v)
        return v if v > 0 and v == v and abs(v) != float("inf") else None
    started, expires = epoch(data.get("started_at")), epoch(
        data.get("expires_at"))
    if started is None or expires is None or started > now + 60:
        return None
    data["expires_at"] = min(expires, started + 240 * 60)
    if data["expires_at"] <= now:
        return None
    if data.get("mode") != "reply":
        data["mode"] = "observe"
    return data


def observe_blocked(to: str, presence_to: str = "",
                    path: Path | None = None,
                    now: float | None = None) -> dict | None:
    """Observe window wali chat ko send hai to window, warna None."""
    window = load_live_window(path=path, now=now)
    if window is None or window.get("mode") != "observe":
        return None
    for recip in (to, presence_to):
        if recip and _recipient_key(recip) == window.get("chat_hash"):
            return window
    name = " ".join((to or "").casefold().split())
    win_name = " ".join(str(window.get("chat_name") or "")
                        .casefold().split())
    if name and win_name and name == win_name:
        return window
    return None


@dataclass
class StepResult:
    step: str
    ok: bool
    detail: str = ""
    message_id: str = ""
    latency_ms: int = 0


@dataclass
class Pipeline:
    wacli: str
    to: str
    presence_to: str
    global_flags: list[str] = field(default_factory=list)
    dry_run: bool = False
    strict: bool = False
    seen: bool = True
    seen_pause: float = 1.0
    min_typing: float = 1.2
    max_typing: float = 12.0
    chars_per_sec: float = 12.0
    bubble_gap: float = 0.7
    # Live adaptive: baad walay bubbles ka typing pehle se kam,
    # paused sirf aakhri bubble ke baad (subprocess latency kam).
    min_typing_next: float | None = None
    max_typing_next: float | None = None
    paused_last_only: bool = False
    # Live: paused indicator message ke BAAD jata hai, us ka intezar
    # pipeline ko ~0.5s rokta hai jab ke message ja chuka hota hai.
    # Nonblocking = detached bhej do, wait na karo (indicator waisay
    # bhi khud expire ho jata hai agar ye fail ho jaye).
    paused_nonblocking: bool = False
    post_send_wait: str = ""  # live: "0" (daemon connection zinda hai)
    reply_to: str = ""
    reply_to_sender: str = ""
    rng: random.Random = field(default_factory=random.Random)
    # Test hooks: asal subprocess/sleep ki jagah fake lag sakta hai.
    runner: object = None   # callable(argv) -> (returncode, stdout, stderr)
    sleeper: object = None  # callable(seconds)
    log: object = None      # callable(str)
    results: list[StepResult] = field(default_factory=list)

    def _log(self, msg: str) -> None:
        (self.log or (lambda m: print(m, file=sys.stderr)))(msg)

    def _sleep(self, secs: float) -> None:
        if secs <= 0:
            return
        if self.dry_run:
            self._log(f"[dry-run] wait {secs:.1f}s")
            return
        (self.sleeper or time.sleep)(secs)

    def _run(self, step: str, args: list[str]) -> StepResult:
        argv = [self.wacli, *self.global_flags, *args]
        if self.dry_run:
            self._log("[dry-run] " + " ".join(_quote(a) for a in argv))
            res = StepResult(step, True, "dry-run")
            self.results.append(res)
            return res
        t0 = time.time()
        if self.runner is not None:
            rc, stdout, stderr = self.runner(argv)
        else:
            proc = subprocess.run(argv, capture_output=True, text=True)
            rc, stdout, stderr = proc.returncode, proc.stdout, proc.stderr
        latency_ms = int((time.time() - t0) * 1000)
        msg_id = ""
        if rc == 0 and stdout.strip():
            try:
                msg_id = str(json.loads(stdout).get("id", ""))
            except (ValueError, AttributeError):
                pass
        detail = (stderr or stdout or "").strip().splitlines()
        res = StepResult(step, rc == 0,
                         detail[-1] if detail else "", msg_id, latency_ms)
        self.results.append(res)
        if not res.ok:
            self._log(f"warning: {step} fail hua: {res.detail}")
        return res

    def _presence(self, state: str) -> StepResult:
        return self._run(f"presence-{state}",
                         ["presence", state, "--to", self.presence_to, "--json"])

    def _presence_detached(self, state: str) -> StepResult:
        argv = [self.wacli, *self.global_flags, "presence", state,
                "--to", self.presence_to, "--json"]
        try:
            subprocess.Popen(argv, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL,
                             start_new_session=True)
            res = StepResult(f"presence-{state}", True, "detached", "", 0)
        except OSError as e:
            res = StepResult(f"presence-{state}", False, str(e), "", 0)
        self.results.append(res)
        return res

    def _wait_typing(self, secs: float) -> None:
        """Typing duration wait karo; lamba ho to indicator refresh karo."""
        remaining = secs
        while remaining > TYPING_REFRESH_SECS:
            self._sleep(TYPING_REFRESH_SECS)
            remaining -= TYPING_REFRESH_SECS
            self._presence("typing")  # refresh, fail ho to sirf warning
        self._sleep(remaining)

    def send(self, bubbles: list[str]) -> bool:
        """Poora pipeline chalao. True = saare bubbles bhej diye."""
        if self.seen:
            res = self._run("seen", ["chats", "mark-read", "--chat", self.to,
                                     "--receipts", "--json"])
            if not res.ok and self.strict:
                return False
            self._sleep(self.seen_pause * self.rng.uniform(0.6, 1.4))

        for i, text in enumerate(bubbles):
            if i > 0:
                self._sleep(self.bubble_gap * self.rng.uniform(0.6, 1.4))
            typing = self._presence("typing")
            if not typing.ok and self.strict:
                return False
            if typing.ok:
                mn = self.min_typing if i == 0 or \
                    self.min_typing_next is None else self.min_typing_next
                mx = self.max_typing if i == 0 or \
                    self.max_typing_next is None else self.max_typing_next
                dur = typing_duration(text, min_secs=mn, max_secs=mx,
                                      chars_per_sec=self.chars_per_sec,
                                      rng=self.rng)
                self._log(f"typing {dur:.1f}s ({len(text)} chars): {text[:40]!r}")
                self._wait_typing(dur)

            args = ["send", "text", "--to", self.to, "--message", text,
                    "--no-preview", "--json"]
            if self.post_send_wait:
                args += ["--post-send-wait", self.post_send_wait]
            if i == 0 and self.reply_to:
                args += ["--reply-to", self.reply_to]
                if self.reply_to_sender:
                    args += ["--reply-to-sender", self.reply_to_sender]
            sent = self._run("send", args)
            # Send ke baad typing indicator band karo; live mode mein
            # sirf aakhri bubble par (fail par hamesha).
            if not self.paused_last_only or i == len(bubbles) - 1 \
                    or not sent.ok:
                if self.paused_nonblocking and sent.ok \
                        and not self.dry_run and self.runner is None:
                    self._presence_detached("paused")
                else:
                    self._presence("paused")
            if not sent.ok:
                self._log(f"send fail bubble {i + 1}/{len(bubbles)} par; "
                          "baaki bubbles nahi bheje")
                return False
        return True


def _quote(a: str) -> str:
    return a if a and all(c.isalnum() or c in "-_./@+=:" for c in a) else json.dumps(a)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description="WhatsApp reply: seen -> typing -> send -> paused "
                    "(sirf jab owner reply ka kahe; auto-reply nahi)")
    p.add_argument("--to", required=True,
                   help="recipient phone number ya JID (presence ke liye zaroori)")
    p.add_argument("--presence-to", default="",
                   help="typing/paused ke liye phone/JID, agar --to naam hai")
    p.add_argument("--message", action="append", default=[],
                   help="ek bubble; multiple bubbles ke liye repeat karo")
    p.add_argument("--stdin-lines", action="store_true",
                   help="stdin se ek line = ek bubble")
    p.add_argument("--reply-to", default="", help="quote karne wale message ki ID (pehle bubble par)")
    p.add_argument("--reply-to-sender", default="", help="quoted message ke sender ka JID")
    p.add_argument("--no-seen", action="store_true",
                   help="mark-read skip karo (masalan pehle se seen hai)")
    p.add_argument("--seen-pause", type=float, default=1.0,
                   help="seen ke baad parhne ka pause, seconds (default 1.0)")
    p.add_argument("--min-typing", type=float, default=1.2)
    p.add_argument("--max-typing", type=float, default=12.0,
                   help="typing duration ki cap, seconds (default 12)")
    p.add_argument("--chars-per-sec", type=float, default=12.0,
                   help="typing speed (default 12 chars/sec)")
    p.add_argument("--bubble-gap", type=float, default=0.7)
    p.add_argument("--min-typing-next", type=float, default=None,
                   help="doosre bubble se typing floor (live adaptive)")
    p.add_argument("--max-typing-next", type=float, default=None,
                   help="doosre bubble se typing cap (live adaptive)")
    p.add_argument("--paused-last-only", action="store_true",
                   help="paused sirf aakhri bubble ke baad (live mode)")
    p.add_argument("--paused-nonblocking", action="store_true",
                   help="paused detached bhejo, intezar na karo (live)")
    p.add_argument("--post-send-wait", default="",
                   help="wacli send post-send-wait passthrough (live: 0)")
    p.add_argument("--strict", action="store_true",
                   help="seen/typing fail ho to message mat bhejo")
    p.add_argument("--force-observe-override", action="store_true",
                   help="observe window wali chat ko bhi bhejo "
                        "(SIRF owner khud kahe to; log hota hai)")
    p.add_argument("--dry-run", action="store_true",
                   help="commands aur durations print karo, kuch bhejo mat")
    p.add_argument("--json", action="store_true", help="aakhir mein JSON summary")
    p.add_argument("--store", default="", help="wacli --store passthrough")
    p.add_argument("--account", default="", help="wacli --account passthrough")
    p.add_argument("--seed", type=int, default=None,
                   help="jitter seed (tests/repro ke liye)")
    args = p.parse_args(argv)

    bubbles = list(args.message)
    if args.stdin_lines:
        bubbles += [ln.rstrip("\n") for ln in sys.stdin if ln.strip()]
    bubbles = [b for b in bubbles if b.strip()]
    # Observe guard pipeline se pehle (dry-run samet): window wali
    # chat ko kuch nahi jata jab tak explicit force na ho.
    observe = observe_blocked(args.to, args.presence_to)
    if observe is not None and not args.force_observe_override:
        print("observe mode hai — is chat ko message nahi bheja gaya. "
              "owner sambhalne ko kahe to pehle live-mode reply karo; "
              "force sirf owner ke kehne par "
              "--force-observe-override se.", file=sys.stderr)
        if args.json:
            print(json.dumps({"ok": False, "dry_run": args.dry_run,
                              "bubbles": len(bubbles), "steps": [],
                              "live_mode": "observe",
                              "observe_blocked": True}))
        return 1
    if observe is not None:
        print("WARNING observe-override: route=whatsapp-send-direct "
              "--force-observe-override use hua (sirf owner ke "
              "kehne par hona chahiye)", file=sys.stderr)
    if not bubbles:
        p.error("kam az kam ek --message (ya --stdin-lines) chahiye")
    if args.min_typing < 0 or args.max_typing < args.min_typing or args.chars_per_sec <= 0:
        p.error("typing duration settings ghalat hain")

    global_flags: list[str] = []
    if args.store:
        global_flags += ["--store", args.store]
    if args.account:
        global_flags += ["--account", args.account]

    pipe = Pipeline(
        wacli=find_wacli(), to=args.to,
        presence_to=args.presence_to or args.to,
        global_flags=global_flags, dry_run=args.dry_run, strict=args.strict,
        seen=not args.no_seen, seen_pause=args.seen_pause,
        min_typing=args.min_typing, max_typing=args.max_typing,
        chars_per_sec=args.chars_per_sec, bubble_gap=args.bubble_gap,
        min_typing_next=args.min_typing_next,
        max_typing_next=args.max_typing_next,
        paused_last_only=args.paused_last_only,
        paused_nonblocking=args.paused_nonblocking,
        post_send_wait=args.post_send_wait,
        reply_to=args.reply_to, reply_to_sender=args.reply_to_sender,
        rng=random.Random(args.seed),
    )
    ok = pipe.send(bubbles)
    if args.json:
        print(json.dumps({
            "ok": ok, "dry_run": args.dry_run, "bubbles": len(bubbles),
            **({"live_mode": "observe", "observe_override": True}
               if observe is not None else {}),
            "steps": [{"step": r.step, "ok": r.ok,
                       "latency_ms": r.latency_ms,
                       **({"id": r.message_id} if r.message_id else {})}
                      for r in pipe.results],
        }))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Approval queue tests — simulated queue/tiers, fake recipient/db,
dry-run/fake pipeline. Koi asal WhatsApp call/message nahi jata."""
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
HELPER = HERE / "approval_queue.py"
FAKE_TO = "10000000000"  # fake number, sirf dry-run redaction check ke liye

# 2026-12-27 policy: exact saved naam, default alert_only, self guard.
TIERS = {
    "default_tier": "alert_only",
    "group_default_tier": "alert_only",
    "unknown_sender_tier": "alert_only",
    "tier_rules": {},
    "contacts": [
        {"name": "Close Contact", "aliases": ["Close Alias"], "tier": "approval_only",
         "dashboard_excluded": True, "live_allowed": True},
        {"name": "Family Member", "tier": "approval_only"},
        {"name": "Family Elder", "tier": "approval_only"},
        {"name": "Teacher Contact", "tier": "approval_only"},
        {"name": "Friend One", "tier": "draft"},
        {"name": "Friend Two", "tier": "draft"},
        {"name": "Neighbour Bhai", "tier": "draft"},
        {"name": "Friend Three", "tier": "draft"},
        {"name": "Class Fellow", "tier": "draft"},
        {"name": "Own Secondary", "aliases": ["Own Alias"],
         "tier": "alert_only", "self": True},
    ],
}


class ApprovalQueueTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.queue = root / "approval-queue.jsonl"
        self.tiers = root / "tiers.json"
        self.tiers.write_text(json.dumps(TIERS, ensure_ascii=False))
        self.env = {**os.environ,
                    "WACLI_APPROVAL_QUEUE": str(self.queue),
                    "WACLI_TIERS_FILE": str(self.tiers),
                    "WACLI_DB": str(root / "nope.db"),
                    "WACLI_LIVE_WINDOW_FILE": str(root / "live-window.json")}

    def tearDown(self):
        self.tmp.cleanup()

    def run_cli(self, *argv, expect=0):
        proc = subprocess.run([sys.executable, str(HELPER), *argv],
                              capture_output=True, text=True, env=self.env)
        self.assertEqual(proc.returncode, expect,
                         f"{argv}\nstdout={proc.stdout}\nstderr={proc.stderr}")
        return proc

    def add(self, chat="Friend One", *extra):
        proc = self.run_cli("add", "--chat", chat, "--incoming", "kal milte hain?",
                            "--draft", "Theek hai", "--draft", "kal bata deta hu",
                            *extra)
        return json.loads(proc.stdout)["id"]

    def records(self):
        return [json.loads(l) for l in
                self.queue.read_text(encoding="utf-8").splitlines() if l.strip()]

    def tier(self, *argv):
        return json.loads(self.run_cli("tier", *argv).stdout)

    # ------------------------------------------------------------- tiers
    def test_tier_resolution_exact_names(self):
        cases = [
            (("tier", "--chat", "Close Alias"), "approval_only"),
            (("tier", "--chat", "Close Contact"), "approval_only"),
            (("tier", "--chat", "Family Member"), "approval_only"),
            (("tier", "--chat", "Family Elder"), "approval_only"),
            (("tier", "--chat", "Teacher Contact"), "approval_only"),
            (("tier", "--chat", "Friend Three"), "draft"),          # known dost
            (("tier", "--chat", "Class Fellow"), "draft"),
            (("tier", "--chat", "Neighbour Bhai"), "draft"),    # exact poora naam
            (("tier", "--chat", "Friend One"), "draft"),
            # exact match: partial/substring naam listed nahi = alert_only
            (("tier", "--chat", "Family Member 💕"), "alert_only"),
            (("tier", "--chat", "Alina"), "alert_only"),
            (("tier", "--chat", "Unknown", "--sender", "Unknown"), "alert_only"),
            (("tier", "--chat", "Friend One", "--group"), "alert_only"),
        ]
        for argv, want in cases:
            self.assertEqual(self.tier(*argv[1:])["tier"], want, argv)

    def test_group_sender_name_never_drafts(self):
        # Group mein sender ka naam close contacts jaisa ho tab bhi
        # alert_only — group check naam match se pehle hai.
        for sender in ("Close Alias", "Close Contact", "Family Member", "Teacher Contact"):
            out = self.tier("--chat", "Class Group", "--sender", sender, "--group")
            self.assertEqual(out["tier"], "alert_only", sender)
            self.assertEqual(out["reason"], "group_default", sender)

    def test_unknown_and_business_sender_alert_only(self):
        out = self.tier("--chat", "Some Business", "--sender", "Ahmed Khan")
        self.assertEqual(out["tier"], "alert_only")
        # DM mein sender display-name impersonation tier nahi badalta:
        # chat unknown business hai, sender 'Family Member' likha ho tab bhi.
        out = self.tier("--chat", "Some Business", "--sender", "Family Member")
        self.assertEqual(out["tier"], "alert_only")

    def test_own_secondary_self_never_drafts(self):
        for chat in ("Own Secondary", "Own Alias"):
            out = self.tier("--chat", chat)
            self.assertEqual(out["tier"], "alert_only", chat)
            self.assertEqual(out["reason"], "self", chat)
        self.run_cli("add", "--chat", "Own Secondary", "--draft", "hi", expect=1)

    def test_generic_alias_never_matches(self):
        for chat in ("Bhai", "Mama", "Ammi", "Abu", "Papa", "Behen",
                     "Ali Bhai", "Mama Ji"):
            out = self.tier("--chat", chat)
            self.assertEqual(out["tier"], "alert_only", chat)
        # tiers.json mein generic alias galti se aa bhi jaye to match nahi
        sys.path.insert(0, str(HERE))
        import approval_queue as aq
        bad = {**TIERS, "contacts": [
            {"name": "Family", "aliases": ["Bhai", "Mama"],
             "tier": "approval_only"}]}
        self.assertEqual(aq.resolve_tier(bad, "Bhai")["tier"], "alert_only")
        self.assertEqual(aq.resolve_tier(bad, "Mama")["tier"], "alert_only")

    def test_alert_only_add_refused_unless_force(self):
        self.run_cli("add", "--chat", "Unknown", "--sender", "Unknown",
                     "--draft", "hi", expect=1)
        rid = self.add("Unknown", "--sender", "Unknown", "--force")
        self.assertEqual(self.records()[0]["id"], rid)

    # --------------------------------------------------------- lifecycle
    def test_add_edit_approve_dry_run_send(self):
        # CLI freshness ke liye fake DB (messages khaali = fresh)
        db = Path(self.tmp.name) / "wacli.db"
        conn = sqlite3.connect(db)
        conn.execute("CREATE TABLE messages (chat_jid TEXT, msg_id TEXT,"
                     " ts INTEGER, from_me INTEGER,"
                     " reaction_to_id TEXT)")
        conn.commit(); conn.close()
        self.env["WACLI_DB"] = str(db)
        rid = self.add()
        rec = self.records()[0]
        self.assertEqual(rec["status"], "pending")
        self.assertEqual(rec["tier"], "draft")
        self.assertNotIn(FAKE_TO, self.queue.read_text())

        self.run_cli("edit", rid, "--draft", "kal pakka")
        rec = self.records()[0]
        self.assertEqual(rec["draft_bubbles"], ["kal pakka"])
        self.assertEqual(rec["revision"], 2)
        self.assertEqual(rec["status"], "pending")

        # Bina approve send nahi hota.
        self.run_cli("send", rid, "--dry-run", "--to", FAKE_TO, expect=1)

        out = self.run_cli("approve", rid, "--send", "--dry-run",
                           "--to", FAKE_TO)
        self.assertNotIn(FAKE_TO, out.stdout)  # recipient redact
        rec = self.records()[0]
        self.assertEqual(rec["status"], "approved")  # dry-run status nahi badalta
        self.assertNotIn(FAKE_TO, self.queue.read_text())

    def test_reject_scrubs_preview_and_draft(self):
        rid = self.add()
        self.run_cli("reject", rid, "--reason", "khud jawab dunga")
        rec = self.records()[0]
        self.assertEqual(rec["status"], "rejected")
        self.assertEqual(rec["incoming"]["previews"], [])
        self.assertEqual(rec["draft_bubbles"], [])
        self.run_cli("approve", rid, expect=1)

    def test_expired_draft_cannot_approve(self):
        rid = self.add("Friend One", "--ttl-hours", "0.0001")
        time.sleep(0.5)
        out = json.loads(self.run_cli("expire").stdout)
        self.assertEqual(out["expired"], 1)
        self.assertEqual(self.records()[0]["status"], "expired")
        self.run_cli("approve", rid, expect=1)

    def test_list_pending_only(self):
        a, b = self.add("Friend One"), self.add("Friend Two")
        self.run_cli("reject", a)
        out = json.loads(self.run_cli("list", "--json").stdout)
        self.assertEqual([r["id"] for r in out], [b])

    def test_queue_file_permissions(self):
        self.add()
        self.assertEqual(oct(os.stat(self.queue).st_mode & 0o777), "0o600")

    def test_stuck_sending_surfaces_failed_no_retry(self):
        rid = self.add()
        recs = self.records()
        recs[0]["status"] = "sending"
        recs[0]["updated_at"] = int(time.time()) - 3600
        self.queue.write_text(
            "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in recs))
        self.run_cli("list")
        rec = self.records()[0]
        self.assertEqual(rec["status"], "failed")
        self.assertEqual(rec["history"][-1]["event"], "send_uncertain")
        self.assertEqual(rec["id"], rid)

    # --------------------------------------------------- recipient resolve
    def test_resolve_recipient_by_name_and_hash_no_leak(self):
        sys.path.insert(0, str(HERE))
        import approval_queue as aq
        db = Path(self.tmp.name) / "wacli.db"
        conn = sqlite3.connect(db)
        conn.execute("CREATE TABLE chats (jid TEXT, name TEXT)")
        fake_jid = FAKE_TO + "@s.whatsapp.net"
        conn.execute("INSERT INTO chats VALUES (?, ?)", (fake_jid, "Friend One"))
        conn.execute("INSERT INTO chats VALUES (?, ?)",
                     ("10000000001@s.whatsapp.net", "Friend One"))  # duplicate naam
        conn.commit()
        conn.close()
        # Duplicate naam: ghalat chat ke risk par refuse.
        with self.assertRaises(SystemExit):
            aq.resolve_recipient("Friend One", db=db)
        # Hash se exact ek match.
        self.assertEqual(
            aq.resolve_recipient("Friend One", aq.chat_key(fake_jid), db=db), fake_jid)
        with self.assertRaises(SystemExit):
            aq.resolve_recipient("Nobody", db=db)


class DecisionTest(unittest.TestCase):
    """Dashboard apply_decision: fake db + fake pipeline runner."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.queue = root / "approval-queue.jsonl"
        self.db = root / "wacli.db"
        self.jid = FAKE_TO + "@s.whatsapp.net"
        conn = sqlite3.connect(self.db)
        conn.execute("CREATE TABLE chats (jid TEXT, name TEXT)")
        conn.execute("CREATE TABLE messages (chat_jid TEXT, msg_id TEXT,"
                     " ts INTEGER, from_me INTEGER, text TEXT,"
                     " reaction_to_id TEXT)")
        conn.execute("INSERT INTO chats VALUES (?, ?)", (self.jid, "Friend One"))
        conn.commit()
        conn.close()
        sys.path.insert(0, str(HERE))
        import approval_queue as aq
        self.aq = aq
        self.pipeline_calls = []
        # Hermetic: asal live window tests ko kabhi asar na kare.
        self.live = root / "live-window.json"

    def tearDown(self):
        self.tmp.cleanup()

    def make_draft(self, created_at=None, bubbles=("Theek hai",)):
        now = int(time.time())
        rec = {
            "id": "aq-test01", "status": "pending", "tier": "draft",
            "tier_reason": "name", "chat_name": "Friend One", "sender": "Friend One",
            "group": None, "chat_hash": None,
            "incoming": {"previews": ["kal milte hain?"], "quoted": None,
                         "count": 1, "time_pkt": None, "msg_id": None,
                         "ts": None},
            "draft_bubbles": list(bubbles), "note": None, "revision": 1,
            "created_at": created_at or now, "updated_at": now,
            "expires_at": now + 3600, "history": [],
        }
        self.queue.write_text(json.dumps(rec, ensure_ascii=False) + "\n")
        return rec

    def add_message(self, ts, from_me, text="x", msg_id=None):
        conn = sqlite3.connect(self.db)
        conn.execute("INSERT INTO messages VALUES (?,?,?,?,?,NULL)",
                     (self.jid, msg_id or f"m{ts}{from_me}", ts, from_me, text))
        conn.commit()
        conn.close()

    def fake_runner(self, argv):
        self.pipeline_calls.append(argv)
        # Pipeline sent bubbles thread mein likhta hai (asal daemon ki tarah)
        bubbles = [argv[i + 1] for i, a in enumerate(argv)
                   if a == "--message"]
        for b in bubbles:
            self.add_message(int(time.time()), 1, b,
                             msg_id=f"sent{time.time_ns()}")
        return 0, '{"ok": true}', ""

    def decide(self, decision="approve", revision=1, bubbles=None,
               rid="aq-test01", **kw):
        return self.aq.apply_decision(
            rid, revision, decision, bubbles=bubbles, queue=self.queue,
            db=self.db, runner=self.fake_runner, verify_timeout=3,
            live_file=self.live, **kw)

    def write_window(self, mode="observe", chat="Friend One", jid=None, **over):
        now = int(time.time())
        data = {"chat_name": chat,
                "chat_hash": self.aq.chat_key(jid or self.jid),
                "mode": mode, "started_at": now,
                "expires_at": now + 600, "note": None, **over}
        self.live.write_text(json.dumps(data, ensure_ascii=False))
        return data

    def record(self):
        return json.loads(self.queue.read_text().splitlines()[0])

    def test_approve_sends_strict_and_verifies(self):
        self.make_draft()
        res = self.decide()
        self.assertEqual(res["status"], "sent")
        self.assertTrue(res["ok"])
        self.assertIn("--strict", self.pipeline_calls[0])
        rec = self.record()
        self.assertEqual(rec["status"], "sent")
        self.assertEqual(rec["incoming"]["previews"], [])  # scrub
        self.assertEqual(rec["draft_bubbles"], ["Theek hai"])  # audit

    def test_repeat_decision_conflict_no_double_send(self):
        self.make_draft()
        self.assertEqual(self.decide()["status"], "sent")
        res = self.decide()  # wahi id+revision dobara
        self.assertEqual(res["status"], "conflict")
        self.assertEqual(len(self.pipeline_calls), 1)  # double-send nahi

    def test_revision_mismatch_conflict_no_send(self):
        self.make_draft()
        res = self.decide(revision=99)
        self.assertEqual(res["status"], "conflict")
        self.assertEqual(self.pipeline_calls, [])
        self.assertEqual(self.record()["status"], "pending")

    def test_unknown_draft_not_found(self):
        self.make_draft()
        self.assertEqual(self.decide(rid="aq-nope00")["status"], "not_found")

    def test_reject_decision_scrubs(self):
        self.make_draft()
        res = self.decide("reject")
        self.assertEqual(res["status"], "rejected")
        rec = self.record()
        self.assertEqual(rec["status"], "rejected")
        self.assertEqual(rec["draft_bubbles"], [])
        self.assertEqual(self.pipeline_calls, [])

    def test_edit_approve_replaces_bubbles_and_bumps_revision(self):
        self.make_draft(bubbles=("purana",))
        res = self.decide("edit_approve", bubbles=["naya bubble"])
        self.assertEqual(res["status"], "sent")
        rec = self.record()
        self.assertEqual(rec["draft_bubbles"], ["naya bubble"])
        self.assertEqual(rec["revision"], 2)
        sent = [a for a in self.pipeline_calls[0]]
        self.assertIn("naya bubble", sent)
        self.assertNotIn("purana", sent)

    def test_edit_approve_invalid_bubbles_failed_pending(self):
        self.make_draft()
        for bad in ([], [""], ["x"] * 11, "notalist", None):
            res = self.decide("edit_approve", bubbles=bad)
            self.assertEqual(res["status"], "failed", bad)
            self.assertEqual(self.record()["status"], "pending")
        self.assertEqual(self.pipeline_calls, [])

    def test_stale_when_owner_already_replied(self):
        created = int(time.time()) - 600
        self.make_draft(created_at=created)
        self.add_message(created + 60, 1, "khud reply kar diya")
        res = self.decide()
        self.assertEqual(res["status"], "stale")
        self.assertEqual(self.pipeline_calls, [])  # send nahi hua
        rec = self.record()
        self.assertEqual(rec["status"], "stale")
        self.assertEqual(rec["draft_bubbles"], [])  # scrub

    def test_stale_when_newer_incoming(self):
        created = int(time.time()) - 600
        self.make_draft(created_at=created)
        self.add_message(created + 60, 0, "naya message")
        res = self.decide()
        self.assertEqual(res["status"], "stale")
        self.assertEqual(self.pipeline_calls, [])

    def test_pipeline_failure_failed_no_retry(self):
        self.make_draft()
        res = self.aq.apply_decision(
            "aq-test01", 1, "approve", queue=self.queue, db=self.db,
            runner=lambda argv: (1, "", "seen fail"), verify_timeout=1,
            live_file=self.live)
        self.assertEqual(res["status"], "failed")
        self.assertEqual(self.record()["status"], "failed")
        # repeat decision bhi send nahi karega (consume ho chuka)
        res = self.decide()
        self.assertEqual(res["status"], "conflict")



    # --- observe guard: dashboard decision raasta ---
    def test_observe_blocks_dashboard_approve_pending_no_send(self):
        self.make_draft()
        self.write_window("observe")
        for decision, kw in (("approve", {}),
                             ("edit_approve", {"bubbles": ["naya"]})):
            res = self.decide(decision, **kw)
            self.assertEqual(res["status"], "failed", decision)
            self.assertIn("Observe", res["message"])
            self.assertEqual(self.record()["status"], "pending")
        self.assertEqual(self.pipeline_calls, [])
        # Reject observe mein bhi chalta hai (kuch bhejna nahi).
        self.assertEqual(self.decide("reject")["status"], "rejected")

    def test_observe_dashboard_force_override_sends_and_logs(self):
        self.make_draft()
        self.write_window("observe")
        res = self.decide(force_observe_override=True)
        self.assertEqual(res["status"], "sent")
        self.assertIn("--force-observe-override", self.pipeline_calls[0])
        hist = " ".join(h.get("detail", "")
                        for h in self.record()["history"])
        self.assertIn("observe-override", hist)

    def test_reply_mode_and_other_chat_window_do_not_block(self):
        self.make_draft()
        self.write_window("reply")
        self.assertEqual(self.decide()["status"], "sent")

    def test_corrupt_mode_is_observe_and_blocks(self):
        self.make_draft()
        self.write_window("Reply")  # typo/case = observe (fail-closed)
        self.assertEqual(self.decide()["status"], "failed")
        self.assertEqual(self.pipeline_calls, [])


class LiveWindowTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.live = root / "live-window.json"
        self.env = {**os.environ,
                    "WACLI_APPROVAL_QUEUE": str(root / "q.jsonl"),
                    "WACLI_TIERS_FILE": str(root / "tiers.json"),
                    "WACLI_DB": str(root / "nope.db"),
                    "WACLI_LIVE_WINDOW_FILE": str(self.live)}
        (root / "tiers.json").write_text(json.dumps(TIERS))

    def tearDown(self):
        self.tmp.cleanup()

    def run_cli(self, *argv, expect=0):
        proc = subprocess.run([sys.executable, str(HELPER), *argv],
                              capture_output=True, text=True, env=self.env)
        self.assertEqual(proc.returncode, expect,
                         f"{argv}\n{proc.stdout}\n{proc.stderr}")
        return proc

    def test_live_status_off_and_reply_refused_without_window(self):
        out = json.loads(self.run_cli("live-status").stdout)
        self.assertFalse(out["live"])
        self.run_cli("live-reply", "--chat", "Friend One", "--draft", "hi",
                     "--msg-id", "m1", expect=1)
        # msg-id lazmi hai (fail-closed): baghair msg-id argparse rokta hai
        self.run_cli("live-reply", "--chat", "Friend One", "--draft", "hi",
                     expect=2)

    def test_live_expired_window_cleaned(self):
        self.live.write_text(json.dumps(
            {"chat_name": "Friend One", "chat_hash": "abc",
             "expires_at": int(time.time()) - 10}))
        out = json.loads(self.run_cli("live-status").stdout)
        self.assertFalse(out["live"])
        self.assertFalse(self.live.exists())

    def test_fast_pipeline_argv(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("aq", HELPER)
        aq = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(aq)
        seen = {}
        def runner(argv):
            seen["argv"] = argv
            return 0, "{}", ""
        ok, _ = aq.run_pipeline(
            {"draft_bubbles": ["Hmm"]}, "10000000000", False,
            runner=runner, fast=True,
            live_file=Path(self.tmp.name) / "no-live.json")
        self.assertTrue(ok)
        argv = seen["argv"]
        self.assertIn("--strict", argv)
        self.assertEqual(argv[argv.index("--min-typing") + 1], "1.4")
        self.assertEqual(argv[argv.index("--max-typing") + 1], "2.2")
        self.assertIn("--paused-last-only", argv)
        self.assertIn("--paused-nonblocking", argv)
        self.assertEqual(argv[argv.index("--seen-pause") + 1], "0")

    # --- audit fixes 2026-12-28: guards/dedupe/fail-closed/adaptive ---

    def _aq(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("aq2", HELPER)
        aq = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(aq)
        return aq

    def _fake_db(self, root):
        db = root / "wacli.db"
        conn = sqlite3.connect(db)
        conn.executescript("""
            CREATE TABLE chats (jid TEXT, name TEXT);
            CREATE TABLE messages (chat_jid TEXT, msg_id TEXT, ts INTEGER,
                from_me INTEGER, text TEXT, reaction_to_id TEXT);
        """)
        conn.execute("INSERT INTO chats VALUES (?,?)",
                     ("15550000003@s.whatsapp.net", "Close Alias"))
        conn.execute("INSERT INTO chats VALUES (?,?)",
                     ("15550000009@s.whatsapp.net", "Friend One"))
        conn.execute("INSERT INTO chats VALUES (?,?)",
                     ("15550000010@g.us", "Class Group"))
        conn.commit(); conn.close()
        return db

    def test_live_on_guard_other_chat_and_group(self):
        root = Path(self.tmp.name)
        self.env["WACLI_DB"] = str(self._fake_db(root))
        # Doosri chat bina --force nahi lagti
        self.run_cli("live-on", "--chat", "Friend One", "--minutes", "5", expect=1)
        self.run_cli("live-on", "--chat", "Class Group", "--minutes", "5",
                     expect=1)
        # live_allowed chat (close contact) bina force lagti hai, tier echo
        out = json.loads(self.run_cli(
            "live-on", "--chat", "Close Alias", "--minutes", "5").stdout)
        self.assertTrue(out["live"]); self.assertEqual(out["tier"],
                                                      "approval_only")
        # Switch par warning
        out = json.loads(self.run_cli(
            "live-on", "--chat", "Friend One", "--minutes", "5",
            "--force").stdout)
        self.assertIn("warning", out)
        self.run_cli("live-off")

    def test_observe_default_refuse_and_mode_switch(self):
        root = Path(self.tmp.name)
        self.env["WACLI_DB"] = str(self._fake_db(root))
        # Default mode observe hai (owner pehle bas parhwata hai).
        out = json.loads(self.run_cli(
            "live-on", "--chat", "Close Alias", "--minutes", "5").stdout)
        self.assertEqual(out["mode"], "observe")
        out = json.loads(self.run_cli("live-status").stdout)
        self.assertEqual(out["mode"], "observe")
        # Observe mein live-reply code se refuse, kuch nahi jata.
        proc = self.run_cli("live-reply", "--chat", "Close Alias",
                            "--draft", "Ge", "--msg-id", "m1", expect=1)
        self.assertIn("observe", proc.stderr + proc.stdout)
        # 'Sambhal lo' par ek command se reply mode; expiry qaim.
        out = json.loads(self.run_cli("live-mode", "reply").stdout)
        self.assertEqual(out["mode"], "reply")
        self.assertGreater(out["seconds_left"], 0)
        # Reply mode mein observe wali rok nahi; msg na milne par
        # fail-closed rok lagti hai (fake DB mein incoming nahi).
        proc = self.run_cli("live-reply", "--chat", "Close Alias",
                            "--draft", "Ge", "--msg-id", "m1", expect=1)
        self.assertNotIn("observe mode hai", proc.stderr + proc.stdout)
        # Wapas observe bhi ek command se.
        out = json.loads(self.run_cli(
            "live-mode", "observe", "--note", "bas parho").stdout)
        self.assertEqual(out["mode"], "observe")
        self.run_cli("live-off")
        # Window na ho to live-mode bhi refuse.
        self.run_cli("live-mode", "reply", expect=1)

    def test_corrupt_live_file_no_crash_and_clamp(self):
        aq = self._aq()
        aq.LIVE_FILE = self.live
        self.live.write_text(json.dumps(
            {"chat_hash": "abc", "expires_at": "kal"}))
        self.assertIsNone(aq.load_live_window())
        self.live.write_text(json.dumps(
            {"chat_hash": "abc", "started_at": int(time.time()),
             "expires_at": int(time.time()) + 10 * 365 * 86400}))
        data = aq.load_live_window()
        self.assertLessEqual(data["expires_at"],
                             time.time() + 240 * 60 + 5)

    def test_dedupe_claim_once(self):
        aq = self._aq()
        aq.LIVE_SENT_LOG = Path(self.tmp.name) / "live-sent-log.jsonl"
        self.assertTrue(aq._claim_live_reply("hash1", "m1"))
        self.assertFalse(aq._claim_live_reply("hash1", "m1"))
        self.assertTrue(aq._claim_live_reply("hash1", "m2"))

    def test_freshness_fail_closed(self):
        aq = self._aq()
        root = Path(self.tmp.name)
        db = self._fake_db(root)
        jid = "15550000003@s.whatsapp.net"
        rec = {"incoming": {"msg_id": "na-mila"}, "created_at": 0}
        self.assertEqual(aq.check_thread_freshness(
            rec, jid, db=db, require_msg_id=True),
            (False, "msg_not_found"))
        rec = {"incoming": {}, "created_at": 0}
        self.assertEqual(aq.check_thread_freshness(
            rec, jid, db=db, require_msg_id=True),
            (False, "msg_id_missing"))

    def test_adaptive_mode_start_vs_continuous(self):
        aq = self._aq()
        root = Path(self.tmp.name)
        db = self._fake_db(root)
        jid = "15550000003@s.whatsapp.net"
        now = int(time.time())
        conn = sqlite3.connect(db)
        # Start: aakhri reply 2 ghante pehle
        conn.execute("INSERT INTO messages VALUES (?,?,?,?,?,NULL)",
                     (jid, "own1", now - 7200, 1, "purana"))
        conn.execute("INSERT INTO messages VALUES (?,?,?,?,?,NULL)",
                     (jid, "inc1", now, 0, "hello"))
        conn.commit()
        self.assertEqual(aq.live_mode_for(jid, "inc1", db=db)[0], "start")
        # Continuous: reply 2 minute pehle
        conn.execute("INSERT INTO messages VALUES (?,?,?,?,?,NULL)",
                     (jid, "own2", now + 60, 1, "jawab"))
        conn.execute("INSERT INTO messages VALUES (?,?,?,?,?,NULL)",
                     (jid, "inc2", now + 180, 0, "aur"))
        conn.commit(); conn.close()
        self.assertEqual(aq.live_mode_for(jid, "inc2", db=db)[0],
                         "continuous")
        # Continuous typing profile start se kam hai
        self.assertLess(aq.LIVE_PROFILES["continuous"][1],
                        aq.LIVE_PROFILES["start"][0])

    def test_dashboard_excluded_snapshot_and_decision(self):
        # Close Contact draft dashboard snapshot mein nahi, queue mein rehta hai
        root = Path(self.tmp.name)
        self.env["WACLI_DB"] = str(self._fake_db(root))
        kid = json.loads(self.run_cli(
            "add", "--chat", "Close Alias", "--incoming", "hi",
            "--draft", "Ge").stdout)["id"]
        aid = json.loads(self.run_cli(
            "add", "--chat", "Friend One", "--incoming", "hi",
            "--draft", "Ge").stdout)["id"]
        snap = subprocess.run(
            [sys.executable, str(HERE / "dashboard_snapshot.py")],
            capture_output=True, text=True, env=self.env)
        self.assertEqual(snap.returncode, 0, snap.stderr)
        data = json.loads(snap.stdout)
        ids = [d["id"] for d in data["drafts"]]
        self.assertNotIn(kid, ids); self.assertIn(aid, ids)
        self.assertEqual(data["counts"]["pending"], 1)
        # Dashboard decision bhi Close Contact par blocked
        out = self.run_cli("decision", kid, "--revision", "1",
                           "--decision", "reject", expect=1)
        self.assertEqual(json.loads(out.stdout)["status"], "failed")
        # Queue record mehfooz, status pending hi hai
        rec = [r for r in (json.loads(l) for l in
               Path(self.env["WACLI_APPROVAL_QUEUE"]).read_text(
                   encoding="utf-8").splitlines()) if r["id"] == kid][0]
        self.assertEqual(rec["status"], "pending")

    def test_cli_send_freshness_stale(self):
        root = Path(self.tmp.name)
        db = self._fake_db(root)
        self.env["WACLI_DB"] = str(db)
        now = int(time.time())
        conn = sqlite3.connect(db)
        conn.execute("INSERT INTO messages VALUES (?,?,?,?,?,NULL)",
                     ("15550000009@s.whatsapp.net", "inc9", now - 300, 0,
                      "hi"))
        conn.execute("INSERT INTO messages VALUES (?,?,?,?,?,NULL)",
                     ("15550000009@s.whatsapp.net", "own9", now - 60, 1,
                      "khud jawab"))
        conn.commit(); conn.close()
        did = json.loads(self.run_cli(
            "add", "--chat", "Friend One", "--incoming", "hi", "--msg-id", "inc9",
            "--draft", "Ge").stdout)["id"]
        self.run_cli("approve", did)
        self.run_cli("send", did, "--dry-run", expect=1)

class ObserveGuardAndFreshnessTest(unittest.TestCase):
    """HIGH fixes 2/3/7: observe guard har raaste par, fail-closed
    window, rowid freshness. Sab synthetic temp DB/window/fake
    pipeline — asal chat/window kabhi nahi chhuta."""

    ALI = "15550000009@s.whatsapp.net"
    BILAL = "15550000011@s.whatsapp.net"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.root = root
        self.live = root / "live-window.json"
        self.db = root / "wacli.db"
        conn = sqlite3.connect(self.db)
        conn.executescript("""
            CREATE TABLE chats (jid TEXT, name TEXT);
            CREATE TABLE messages (chat_jid TEXT, msg_id TEXT,
                ts INTEGER, from_me INTEGER, text TEXT,
                reaction_to_id TEXT, edited INTEGER DEFAULT 0,
                edited_ts INTEGER DEFAULT 0,
                revoked INTEGER DEFAULT 0,
                deleted_for_me INTEGER DEFAULT 0, deleted_at INTEGER,
                payload_purged_at INTEGER);
        """)
        conn.execute("INSERT INTO chats VALUES (?,?)", (self.ALI, "Friend One"))
        conn.execute("INSERT INTO chats VALUES (?,?)",
                     (self.BILAL, "Friend Two"))
        conn.commit(); conn.close()
        self.marker = root / "pipeline-calls.jsonl"
        fake = root / "fake-send.py"
        fake.write_text(
            "import json, os, sqlite3, sys, time\n"
            "argv = sys.argv[1:]\n"
            "open(os.environ['FAKE_MARKER'], 'a').write("
            "json.dumps(argv) + '\\n')\n"
            "to = argv[argv.index('--to') + 1]\n"
            "bubbles = [argv[i+1] for i, a in enumerate(argv)"
            " if a == '--message']\n"
            "conn = sqlite3.connect(os.environ['WACLI_DB'])\n"
            "for b in bubbles:\n"
            "    conn.execute('INSERT INTO messages (chat_jid,msg_id,"
            "ts,from_me,text) VALUES (?,?,?,?,?)',"
            " (to, 'sent' + str(time.time_ns()), int(time.time()),"
            " 1, b))\n"
            "conn.commit(); conn.close()\n"
            "print(json.dumps({'ok': True}))\n")
        self.env = {**os.environ,
                    "WACLI_APPROVAL_QUEUE": str(root / "q.jsonl"),
                    "WACLI_TIERS_FILE": str(root / "tiers.json"),
                    "WACLI_DB": str(self.db),
                    "WACLI_LIVE_WINDOW_FILE": str(self.live),
                    "WACLI_LIVE_SENT_LOG": str(root / "live-sent.jsonl"),
                    "WACLI_ALERT_QUEUE": str(root / "alerts.jsonl"),
                    "WHATSAPP_SEND_PY": str(fake),
                    "FAKE_MARKER": str(self.marker)}
        (root / "tiers.json").write_text(json.dumps(TIERS))
        sys.path.insert(0, str(HERE))
        import approval_queue as aq
        self.aq = aq

    def tearDown(self):
        self.tmp.cleanup()

    def run_cli(self, *argv, expect=0):
        proc = subprocess.run([sys.executable, str(HELPER), *argv],
                              capture_output=True, text=True, env=self.env)
        self.assertEqual(proc.returncode, expect,
                         f"{argv}\n{proc.stdout}\n{proc.stderr}")
        return proc

    def write_window(self, mode="observe", chat="Friend One", jid=None, **over):
        now = int(time.time())
        data = {"chat_name": chat,
                "chat_hash": self.aq.chat_key(jid or self.ALI),
                "mode": mode, "started_at": now,
                "expires_at": now + 600, "note": None, **over}
        self.live.write_text(json.dumps(data, ensure_ascii=False))
        return data

    def add_msg(self, jid, msg_id, ts, from_me=0, text="hi", **cols):
        conn = sqlite3.connect(self.db)
        keys = ["chat_jid", "msg_id", "ts", "from_me", "text"] + list(cols)
        conn.execute(
            f"INSERT INTO messages ({','.join(keys)})"
            f" VALUES ({','.join('?' * len(keys))})",
            [jid, msg_id, ts, from_me, text] + list(cols.values()))
        conn.commit(); conn.close()

    def marker_calls(self):
        if not self.marker.exists():
            return []
        return [json.loads(l) for l in
                self.marker.read_text().splitlines() if l.strip()]

    # ------------------------------------------------ fail-closed (3)
    def test_fail_closed_mode_and_timestamps(self):
        now = int(time.time())
        base = {"chat_name": "Friend One",
                "chat_hash": self.aq.chat_key(self.ALI),
                "started_at": now, "expires_at": now + 600}
        for mode in (None, "", "Reply", "REPLY", "observ", "reply ",
                     1, True, ["reply"]):
            data = dict(base)
            if mode is not None:
                data["mode"] = mode
            self.live.write_text(json.dumps(data))
            win = self.aq.load_live_window(path=self.live)
            self.assertIsNotNone(win, mode)
            self.assertEqual(win["mode"], "observe", mode)
        self.live.write_text(json.dumps({**base, "mode": "reply"}))
        self.assertEqual(
            self.aq.load_live_window(path=self.live)["mode"], "reply")
        # started/expires missing/ghalat/future = window expire.
        for over in ({"started_at": None}, {"started_at": "kal"},
                     {"started_at": True}, {"started_at": 0},
                     {"started_at": now + 3600},
                     {"expires_at": None}, {"expires_at": "kal"},
                     {"expires_at": 0}, {"chat_hash": ""},
                     {"chat_hash": 123}):
            data = {**base, "mode": "observe", **over}
            if over.get("started_at") is None and "started_at" in over:
                data.pop("started_at")
            if over.get("expires_at") is None and "expires_at" in over:
                data.pop("expires_at")
            self.live.write_text(json.dumps(data))
            self.assertIsNone(self.aq.load_live_window(path=self.live),
                              over)
        self.live.write_text("{corrupt")
        self.assertIsNone(self.aq.load_live_window(path=self.live))

    def test_expiry_clamp_240(self):
        now = int(time.time())
        # 10 saal ki expiry started+240min par clamp.
        self.write_window(started_at=now,
                          expires_at=now + 10 * 365 * 86400)
        win = self.aq.load_live_window(path=self.live)
        self.assertLessEqual(win["expires_at"], now + 240 * 60)
        # Started 300min pehle, expiry mustaqbil mein: clamp ke baad
        # guzar chuki hai — window hamesha on nahi rehti.
        self.write_window(started_at=now - 300 * 60,
                          expires_at=now + 3600)
        self.assertIsNone(self.aq.load_live_window(path=self.live))

    # ------------------------------------------- CLI guard raaste (2)
    def test_cli_send_and_approve_send_blocked_force_logs(self):
        now = int(time.time())
        self.add_msg(self.ALI, "inc1", now - 60)
        self.write_window("observe")
        did = json.loads(self.run_cli(
            "add", "--chat", "Friend One", "--incoming", "hi",
            "--msg-id", "inc1", "--draft", "Ge").stdout)["id"]
        # approve --send blocked, kuch nahi gaya, draft approved raha.
        proc = self.run_cli("approve", did, "--send", expect=1)
        self.assertIn("observe", proc.stderr)
        self.assertEqual(self.marker_calls(), [])
        # send dry-run bhi blocked (halat wazeh rahe).
        self.run_cli("send", did, "--dry-run", expect=1)
        self.assertEqual(self.marker_calls(), [])
        # Force sirf explicit flag se; log + JSON marker.
        proc = self.run_cli("send", did, "--force-observe-override")
        self.assertIn("observe-override", proc.stderr)
        self.assertTrue(json.loads(proc.stdout)["observe_override"])
        self.assertEqual(len(self.marker_calls()), 1)
        self.assertIn("--force-observe-override",
                      self.marker_calls()[0])

    def test_to_override_to_observe_chat_blocked(self):
        now = int(time.time())
        self.add_msg(self.BILAL, "incb", now - 60)
        self.write_window("observe")  # window Ali par hai
        did = json.loads(self.run_cli(
            "add", "--chat", "Friend Two", "--incoming", "hi",
            "--msg-id", "incb", "--draft", "Ge").stdout)["id"]
        self.run_cli("approve", did)
        # --to bare phone aur JID dono roop mein observe chat blocked.
        for to in (self.ALI.split("@")[0], self.ALI):
            proc = self.run_cli("send", did, "--to", to, expect=1)
            self.assertIn("observe", proc.stderr)
        self.assertEqual(self.marker_calls(), [])
        # Doosri chat ko bhejna observe window se blocked nahi.
        self.run_cli("send", did, "--dry-run")
        self.assertEqual(len(self.marker_calls()), 1)

    def test_run_pipeline_guard_last_line(self):
        self.write_window("observe")
        calls = []
        ok, detail = self.aq.run_pipeline(
            {"draft_bubbles": ["Ge"], "chat_name": "Friend One"}, self.ALI,
            False, runner=lambda a: calls.append(a) or (0, "{}", ""),
            live_file=self.live)
        self.assertFalse(ok)
        self.assertIn("observe", detail)
        self.assertEqual(calls, [])

    # --------------------------------- live-reply synthetic e2e (2)
    def test_live_reply_synthetic_e2e_observe_force_duplicate(self):
        now = int(time.time())
        self.add_msg(self.ALI, "inc1", now - 30)
        self.write_window("reply")
        proc = self.run_cli("live-reply", "--chat", "Friend One",
                            "--draft", "Ge", "--msg-id", "inc1")
        out = json.loads(proc.stdout)
        self.assertTrue(out["ok"]); self.assertTrue(out["verified"])
        self.assertEqual(out["live_mode"], "reply")
        self.assertEqual(len(self.marker_calls()), 1)
        # Duplicate claim blocked.
        self.run_cli("live-reply", "--chat", "Friend One", "--draft", "Ge",
                     "--msg-id", "inc1", expect=1)
        # Observe: refuse, pipeline nahi chali.
        self.add_msg(self.ALI, "inc2", now - 10)
        self.write_window("observe")
        proc = self.run_cli("live-reply", "--chat", "Friend One",
                            "--draft", "Ge", "--msg-id", "inc2",
                            expect=1)
        self.assertIn("observe", proc.stderr)
        self.assertEqual(len(self.marker_calls()), 1)
        # Force explicit: gaya, log + claim mein marker.
        proc = self.run_cli("live-reply", "--chat", "Friend One",
                            "--draft", "Ge", "--msg-id", "inc2",
                            "--force-observe-override")
        out = json.loads(proc.stdout)
        self.assertTrue(out["ok"]); self.assertTrue(out["observe_override"])
        self.assertIn("observe-override", proc.stderr)
        claim = Path(self.env["WACLI_LIVE_SENT_LOG"]).read_text()
        self.assertIn("observe_override", claim)

    def test_dashboard_listener_ignores_payload_force(self):
        import importlib.util
        import threading
        import urllib.request
        from http.server import ThreadingHTTPServer
        now = int(time.time())
        self.add_msg(self.ALI, "inc1", now - 60)
        self.write_window("observe")
        did = json.loads(self.run_cli(
            "add", "--chat", "Friend One", "--incoming", "hi",
            "--msg-id", "inc1", "--draft", "Ge").stdout)["id"]
        token = self.root / "token.txt"
        token.write_text("test-token")
        os.environ["DASHBOARD_TOKEN_FILE"] = str(token)
        os.environ["DASHBOARD_LOG_FILE"] = str(self.root / "dash.log")
        spec = importlib.util.spec_from_file_location(
            "dash_listener", HERE / "dashboard-listener.py")
        listener = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(listener)
        real = listener.aq.apply_decision
        seen_kwargs = {}
        def wrapper(*a, **kw):
            seen_kwargs.update(kw)
            return real(*a, queue=Path(self.env["WACLI_APPROVAL_QUEUE"]),
                        db=self.db, live_file=self.live,
                        runner=lambda argv: (0, "{}", ""),
                        verify_timeout=1, **kw)
        listener.aq.apply_decision = wrapper
        server = ThreadingHTTPServer(("127.0.0.1", 0), listener.Handler)
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            body = json.dumps(
                {"token": "test-token", "draft_id": did, "revision": 1,
                 "decision": "approve",
                 "force_observe_override": True}).encode()
            req = urllib.request.Request(
                f"http://127.0.0.1:{server.server_address[1]}/decision",
                data=body, headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                res = json.loads(resp.read())
        finally:
            server.shutdown(); server.server_close()
            listener.aq.apply_decision = real  # shared module, restore
        self.assertEqual(res["status"], "failed")
        self.assertIn("Observe", res["message"])
        self.assertFalse(seen_kwargs.get("force_observe_override"))

    # ------------------------------------------------ freshness (7)
    def fresh(self, msg_id="inc1", created=None, **inc):
        rec = {"incoming": {"msg_id": msg_id, **inc},
               "created_at": created or int(time.time())}
        return self.aq.check_thread_freshness(
            rec, self.ALI, db=self.db, require_msg_id=bool(msg_id))

    def test_freshness_same_second_newer_and_own(self):
        ts = int(time.time()) - 60
        self.add_msg(self.ALI, "inc1", ts)
        self.assertEqual(self.fresh(), (True, "fresh"))
        self.add_msg(self.ALI, "inc2", ts)  # same second naya incoming
        self.assertEqual(self.fresh(), (False, "newer_incoming"))

    def test_freshness_same_second_own_reply(self):
        ts = int(time.time()) - 60
        self.add_msg(self.ALI, "inc1", ts)
        self.add_msg(self.ALI, "own1", ts, from_me=1)
        self.assertEqual(self.fresh(), (False, "own_reply"))

    def test_freshness_backfill_old_ts_not_stale(self):
        ts = int(time.time()) - 60
        self.add_msg(self.ALI, "inc1", ts)
        # Baad mein insert hua purana (backfill) message stale nahi.
        self.add_msg(self.ALI, "old1", ts - 86400)
        self.assertEqual(self.fresh(), (True, "fresh"))
        # Reaction same second bhi stale nahi.
        self.add_msg(self.ALI, "react1", ts, reaction_to_id="inc1")
        self.assertEqual(self.fresh(), (True, "fresh"))

    def test_freshness_edited_deleted_revoked(self):
        now = int(time.time())
        self.add_msg(self.ALI, "inc1", now - 60, edited=1,
                     edited_ts=now - 30)
        self.assertEqual(self.fresh(), (False, "incoming_edited"))
        # Draft edit ke BAAD bana ho to edited version hi base hai.
        rec = {"incoming": {"msg_id": "inc1"}, "created_at": now}
        self.assertEqual(self.aq.check_thread_freshness(
            rec, self.ALI, db=self.db), (True, "fresh"))
        for cols in ({"revoked": 1}, {"deleted_for_me": 1},
                     {"deleted_at": now}, {"payload_purged_at": now}):
            conn = sqlite3.connect(self.db)
            conn.execute("DELETE FROM messages")
            conn.commit(); conn.close()
            self.add_msg(self.ALI, "inc1", now - 60, **cols)
            self.assertEqual(self.fresh(),
                             (False, "incoming_deleted"), cols)
        # Row gayab (delete/purge) bhi fail-closed.
        conn = sqlite3.connect(self.db)
        conn.execute("DELETE FROM messages"); conn.commit(); conn.close()
        self.assertEqual(self.fresh(), (False, "msg_not_found"))

    def test_freshness_incoming_rowid(self):
        ts = int(time.time()) - 60
        self.add_msg(self.ALI, "inc1", ts)
        conn = sqlite3.connect(self.db)
        rowid = conn.execute(
            "SELECT rowid FROM messages WHERE msg_id='inc1'"
        ).fetchone()[0]
        conn.close()
        rec = {"incoming": {"rowid": rowid}, "created_at": ts}
        self.assertEqual(self.aq.check_thread_freshness(
            rec, self.ALI, db=self.db), (True, "fresh"))
        self.add_msg(self.ALI, "own1", ts, from_me=1)
        self.assertEqual(self.aq.check_thread_freshness(
            rec, self.ALI, db=self.db), (False, "own_reply"))

    def test_live_failure_alert_field_names(self):
        old = self.aq.ALERT_QUEUE
        self.aq.ALERT_QUEUE = self.root / "alerts.jsonl"
        self.addCleanup(setattr, self.aq, "ALERT_QUEUE", old)
        self.aq._live_failure_alert(
            "Friend One", "pipeline fail",
            window={"chat_name": "Friend One", "mode": "observe",
                    "note": "bas parho"}, msg_id="inc1")
        alert = json.loads(
            (self.root / "alerts.jsonl").read_text().splitlines()[-1])
        self.assertEqual(alert["type"], "live_failure")
        self.assertEqual(alert["live_mode"], "observe")
        self.assertTrue(alert["live"]); self.assertTrue(
            alert["live_window_active"])
        self.assertFalse(alert["seen_failed"])
        self.assertIn("seen_receipts", alert)
        self.assertIn("seen_latency_ms", alert)
        self.assertEqual(alert["msg_id"], "inc1")


if __name__ == "__main__":
    unittest.main()

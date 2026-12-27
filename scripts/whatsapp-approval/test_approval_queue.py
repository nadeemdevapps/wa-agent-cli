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
        {"name": "Close Contact", "aliases": ["🫠"], "tier": "approval_only"},
        {"name": "Sister", "tier": "approval_only"},
        {"name": "Abu Je", "tier": "approval_only"},
        {"name": "Sir Teacher Contact UK Lvl 3", "tier": "approval_only"},
        {"name": "Ali", "tier": "draft"},
        {"name": "Bilal", "tier": "draft"},
        {"name": "Dilawar Bhai", "tier": "draft"},
        {"name": "Friend Contact", "tier": "draft"},
        {"name": "Class Fellow Ajmal UK Lvl 3", "tier": "draft"},
        {"name": "Own Secondary 🪼", "aliases": ["Own Secondary"],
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

    def add(self, chat="Ali", *extra):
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
            (("tier", "--chat", "🫠"), "approval_only"),
            (("tier", "--chat", "Close Contact"), "approval_only"),
            (("tier", "--chat", "Sister"), "approval_only"),
            (("tier", "--chat", "Abu Je"), "approval_only"),
            (("tier", "--chat", "Sir Teacher Contact UK Lvl 3"), "approval_only"),
            (("tier", "--chat", "Friend Contact"), "draft"),          # known dost
            (("tier", "--chat", "Class Fellow Ajmal UK Lvl 3"), "draft"),
            (("tier", "--chat", "Dilawar Bhai"), "draft"),    # exact poora naam
            (("tier", "--chat", "Ali"), "draft"),
            # exact match: partial/substring naam listed nahi = alert_only
            (("tier", "--chat", "Sister 💕"), "alert_only"),
            (("tier", "--chat", "Alina"), "alert_only"),
            (("tier", "--chat", "Unknown", "--sender", "Unknown"), "alert_only"),
            (("tier", "--chat", "Ali", "--group"), "alert_only"),
        ]
        for argv, want in cases:
            self.assertEqual(self.tier(*argv[1:])["tier"], want, argv)

    def test_group_sender_name_never_drafts(self):
        # Group mein sender ka naam Close Contact/Sister jaisa ho tab bhi
        # alert_only — group check naam match se pehle hai.
        for sender in ("🫠", "Close Contact", "Sister", "Sir Teacher Contact UK Lvl 3"):
            out = self.tier("--chat", "Class Group", "--sender", sender, "--group")
            self.assertEqual(out["tier"], "alert_only", sender)
            self.assertEqual(out["reason"], "group_default", sender)

    def test_unknown_and_business_sender_alert_only(self):
        out = self.tier("--chat", "Some Business", "--sender", "Ahmed Khan")
        self.assertEqual(out["tier"], "alert_only")
        # DM mein sender display-name impersonation tier nahi badalta:
        # chat unknown business hai, sender 'Sister' likha ho tab bhi.
        out = self.tier("--chat", "Some Business", "--sender", "Sister")
        self.assertEqual(out["tier"], "alert_only")

    def test_prime_self_never_drafts(self):
        for chat in ("Own Secondary 🪼", "Own Secondary"):
            out = self.tier("--chat", chat)
            self.assertEqual(out["tier"], "alert_only", chat)
            self.assertEqual(out["reason"], "self", chat)
        self.run_cli("add", "--chat", "Own Secondary 🪼", "--draft", "hi", expect=1)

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
        rid = self.add("Ali", "--ttl-hours", "0.0001")
        time.sleep(0.5)
        out = json.loads(self.run_cli("expire").stdout)
        self.assertEqual(out["expired"], 1)
        self.assertEqual(self.records()[0]["status"], "expired")
        self.run_cli("approve", rid, expect=1)

    def test_list_pending_only(self):
        a, b = self.add("Ali"), self.add("Bilal")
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
        conn.execute("INSERT INTO chats VALUES (?, ?)", (fake_jid, "Ali"))
        conn.execute("INSERT INTO chats VALUES (?, ?)",
                     ("10000000001@s.whatsapp.net", "Ali"))  # duplicate naam
        conn.commit()
        conn.close()
        # Duplicate naam: ghalat chat ke risk par refuse.
        with self.assertRaises(SystemExit):
            aq.resolve_recipient("Ali", db=db)
        # Hash se exact ek match.
        self.assertEqual(
            aq.resolve_recipient("Ali", aq.chat_key(fake_jid), db=db), fake_jid)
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
        conn.execute("INSERT INTO chats VALUES (?, ?)", (self.jid, "Ali"))
        conn.commit()
        conn.close()
        sys.path.insert(0, str(HERE))
        import approval_queue as aq
        self.aq = aq
        self.pipeline_calls = []

    def tearDown(self):
        self.tmp.cleanup()

    def make_draft(self, created_at=None, bubbles=("Theek hai",)):
        now = int(time.time())
        rec = {
            "id": "aq-test01", "status": "pending", "tier": "draft",
            "tier_reason": "name", "chat_name": "Ali", "sender": "Ali",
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
               rid="aq-test01"):
        return self.aq.apply_decision(
            rid, revision, decision, bubbles=bubbles, queue=self.queue,
            db=self.db, runner=self.fake_runner, verify_timeout=3)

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
            runner=lambda argv: (1, "", "seen fail"), verify_timeout=1)
        self.assertEqual(res["status"], "failed")
        self.assertEqual(self.record()["status"], "failed")
        # repeat decision bhi send nahi karega (consume ho chuka)
        res = self.decide()
        self.assertEqual(res["status"], "conflict")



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
        self.run_cli("live-reply", "--chat", "Ali", "--draft", "hi",
                     expect=1)

    def test_live_expired_window_cleaned(self):
        self.live.write_text(json.dumps(
            {"chat_name": "Ali", "chat_hash": "abc",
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
        ok, _ = aq.run_pipeline({"draft_bubbles": ["Hmm"]}, "10000000000",
                                False, runner=runner, fast=True)
        self.assertTrue(ok)
        argv = seen["argv"]
        self.assertIn("--strict", argv)
        self.assertEqual(argv[argv.index("--min-typing") + 1], "3")
        self.assertEqual(argv[argv.index("--max-typing") + 1], "4")
        self.assertEqual(argv[argv.index("--seen-pause") + 1], "0")

if __name__ == "__main__":
    unittest.main()

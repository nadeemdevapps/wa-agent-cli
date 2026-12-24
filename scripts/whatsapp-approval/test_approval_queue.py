#!/usr/bin/env python3
"""Approval queue tests — simulated queue/tiers, fake recipient, dry-run
pipeline. Koi asal WhatsApp call/message nahi jata."""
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

TIERS = {
    "default_tier": "draft",
    "group_default_tier": "alert_only",
    "unknown_sender_tier": "alert_only",
    "tier_rules": {},
    "contacts": [
        {"name": "Close Contact", "aliases": ["🫠", "Close Contact"],
         "tier": "approval_only"},
        {"name": "Sister", "aliases": ["Sister"], "tier": "approval_only"},
        {"name": "Family", "aliases": ["Mama", "Bhai"],
         "tier": "approval_only"},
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
                    "WACLI_DB": str(root / "nope.db")}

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

    # ------------------------------------------------------------- tiers
    def test_tier_resolution(self):
        cases = [
            (("tier", "--chat", "🫠"), "approval_only"),
            (("tier", "--chat", "Close Contact"), "approval_only"),
            (("tier", "--chat", "Sister 💕"), "approval_only"),
            (("tier", "--chat", "Mama"), "approval_only"),
            (("tier", "--chat", "Ali"), "draft"),
            (("tier", "--chat", "Alina"), "draft"),  # 'Ali' substring nahi
            (("tier", "--chat", "Unknown", "--sender", "Unknown"), "alert_only"),
            (("tier", "--chat", "Ali", "--group"), "alert_only"),
        ]
        for argv, want in cases:
            out = json.loads(self.run_cli(*argv).stdout)
            self.assertEqual(out["tier"], want, argv)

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


if __name__ == "__main__":
    unittest.main()

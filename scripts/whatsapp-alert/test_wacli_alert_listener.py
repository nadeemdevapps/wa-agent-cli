#!/usr/bin/env python3
"""Alert listener simulated-DB tests (group mention/quote + session band).

Chalao:  cd scripts/whatsapp-alert && python3 -m unittest test_wacli_alert_listener
Koi asal WhatsApp/DB nahi chhoota; numbers sab fake (1555...) hain.
"""
import importlib.util
import json
import os
import sqlite3
import subprocess
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "wacli_alert_listener", os.path.join(HERE, "wacli-alert-listener.py"))
listener = importlib.util.module_from_spec(spec)
spec.loader.exec_module(listener)

OWN_PN = "15550000001@s.whatsapp.net"   # fake
OWN_LID = "15550000002@lid"             # fake
OTHER = "15550000003@s.whatsapp.net"    # fake
GROUP = "15550000004@g.us"              # fake
NOW = 1_800_000_000.0


class ListenerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = self.tmp.name
        listener.DB = os.path.join(d, "wacli.db")
        listener.SESSION_DB = os.path.join(d, "session.db")
        listener.SESSION_REVOKED_FILE = os.path.join(d, "SESSION_REVOKED")
        listener.QUEUE = os.path.join(d, "alerts", "queue.jsonl")
        listener.STATE = os.path.join(d, "alerts", "listener-state.json")
        listener.LOG = os.path.join(d, "logs", "listener.log")
        listener.LIVE_FILE = os.path.join(d, "live-window.json")
        listener.DELEGATE_SOCKET = os.path.join(d, "no-daemon.sock")
        listener.HEARTBEAT = os.path.join(d, "alerts", "heartbeat.json")
        listener.LOCK_FILE = os.path.join(d, "alerts", "listener.lock")
        listener._heartbeat_last = 0.0
        listener._seen_jobs.clear()
        listener._seen_worker.drain_completed()
        listener._jid_cache.clear()
        listener._live_cache.update(mtime=None, data=None)
        listener.TIERS_CANDIDATES = [os.path.join(d, "tiers.json")]
        listener._important_cache.update(mtime=None, hashes=set())
        listener._reset_own_cache()
        self.conn = sqlite3.connect(listener.DB)
        self.conn.executescript("""
            CREATE TABLE messages (
                rowid INTEGER PRIMARY KEY, chat_jid TEXT, chat_name TEXT,
                msg_id TEXT, sender_jid TEXT, sender_name TEXT, ts INTEGER,
                from_me INTEGER, text TEXT, display_text TEXT,
                quoted_msg_id TEXT, quoted_sender_jid TEXT,
                media_type TEXT, media_caption TEXT, reaction_emoji TEXT,
                revoked INTEGER DEFAULT 0, deleted_for_me INTEGER DEFAULT 0);
            CREATE TABLE chats (
                jid TEXT PRIMARY KEY, unread_count INTEGER, unread INTEGER,
                read_through_rowid INTEGER, read_through_ts INTEGER);
            CREATE TABLE message_mentions (
                chat_jid TEXT, msg_id TEXT, jids TEXT,
                PRIMARY KEY (chat_jid, msg_id));
        """)
        sconn = sqlite3.connect(listener.SESSION_DB)
        sconn.execute("CREATE TABLE whatsmeow_device (jid TEXT, lid TEXT)")
        # Device suffix ke saath, jaisa asal session.db mein hota hai.
        sconn.execute("INSERT INTO whatsmeow_device VALUES (?, ?)",
                      ("15550000001:4@s.whatsapp.net", OWN_LID))
        sconn.commit()
        sconn.close()
        self.state = {"watermark_rowid": 0, "started_at": int(NOW),
                      "pending": {}}
        self.rowid = 0

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def add(self, chat=GROUP, chat_name="Test Group", sender="Friend One",
            text="hello", from_me=0, quoted_msg_id=None,
            quoted_sender_jid=None, display_text=None, mentions=None,
            ts=None):
        self.rowid += 1
        msg_id = f"m{self.rowid}"
        self.conn.execute(
            "INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (self.rowid, chat, chat_name, msg_id,
             OWN_PN if from_me else OTHER, sender, int(ts or NOW), from_me,
             text, display_text if display_text is not None else text,
             quoted_msg_id, quoted_sender_jid, None, None, None, 0, 0))
        if mentions is not None:
            self.conn.execute("INSERT INTO message_mentions VALUES (?,?,?)",
                              (chat, msg_id, json.dumps(mentions)))
        self.conn.commit()
        return msg_id

    def scan_flush(self, now=NOW):
        listener.scan(self.conn, self.state, now=now)
        return listener.flush_due(self.conn, self.state, now=now + 10_000)

    def queue(self):
        try:
            with open(listener.QUEUE) as f:
                return [json.loads(line) for line in f if line.strip()]
        except OSError:
            return []

    # --- group mention / quote-reply ---

    def test_group_ordinary_message_no_alert(self):
        self.add(text="aam group message")
        self.add(text="kisi aur ko mention", mentions=[OTHER])
        self.assertEqual(self.scan_flush(), 0)
        self.assertEqual(self.queue(), [])

    def test_group_mention_pn_alerts_and_scrubs_number(self):
        self.add(text="@15550000001 ye dekho", mentions=[OWN_PN])
        self.assertEqual(self.scan_flush(), 1)
        (a,) = self.queue()
        self.assertEqual(a["type"], "message")
        self.assertEqual(a["group"], "Test Group")
        self.assertTrue(a["mention"])
        self.assertFalse(a["quote_reply"])
        self.assertEqual(a["reasons"], ["mention"])
        self.assertIn("@owner", a["preview"])
        self.assertNotIn("15550000001", json.dumps(a))
        self.assertTrue(a["time_pkt"].endswith("PKT"))

    def test_group_mention_lid_alerts(self):
        self.add(text="@15550000002 lid mention", mentions=[OWN_LID])
        self.assertEqual(self.scan_flush(), 1)
        self.assertTrue(self.queue()[0]["mention"])

    def test_group_quote_reply_by_quoted_sender(self):
        self.add(text="jawab", quoted_msg_id="old1",
                 quoted_sender_jid=OWN_PN,
                 display_text="> mera purana message\njawab")
        self.assertEqual(self.scan_flush(), 1)
        (a,) = self.queue()
        self.assertTrue(a["quote_reply"])
        self.assertEqual(a["preview"], "jawab")
        self.assertEqual(a["quoted"], "mera purana message")

    def test_group_quote_reply_by_own_message_match(self):
        own_msg = self.add(text="mera message", from_me=1)
        # quoted_sender khaali/other ho tab bhi from_me match kaafi hai.
        self.add(text="us ka jawab", quoted_msg_id=own_msg,
                 quoted_sender_jid=None)
        self.assertEqual(self.scan_flush(), 1)
        self.assertTrue(self.queue()[0]["quote_reply"])

    def test_group_quote_to_other_no_alert(self):
        self.add(text="jawab", quoted_msg_id="old9",
                 quoted_sender_jid=OTHER)
        self.assertEqual(self.scan_flush(), 0)

    def test_group_mentions_batch_and_reply_cancels(self):
        self.add(text="@15550000001 ek", mentions=[OWN_PN])
        self.add(text="@15550000001 do", mentions=[OWN_PN])
        listener.scan(self.conn, self.state, now=NOW)
        self.assertEqual(listener.flush_due(self.conn, self.state,
                                            now=NOW + 10_000), 1)
        self.assertEqual(self.queue()[0]["count"], 2)

        self.add(text="@15550000001 phir", mentions=[OWN_PN])
        listener.scan(self.conn, self.state, now=NOW + 20_000)
        self.add(text="mera reply", from_me=1, ts=NOW + 20_010)
        listener.scan(self.conn, self.state, now=NOW + 20_010)
        self.assertEqual(listener.flush_due(self.conn, self.state,
                                            now=NOW + 30_000), 0)
        self.assertEqual(len(self.queue()), 1)  # sirf pehla batched alert

    def test_group_seen_cancels(self):
        self.add(text="@15550000001 dekho", mentions=[OWN_PN])
        listener.scan(self.conn, self.state, now=NOW)
        self.conn.execute("INSERT INTO chats VALUES (?,?,?,?,?)",
                          (GROUP, 0, 0, self.rowid, int(NOW)))
        self.conn.commit()
        self.assertEqual(listener.flush_due(self.conn, self.state,
                                            now=NOW + 10_000), 0)
        self.assertEqual(self.queue(), [])

    def test_dm_still_alerts(self):
        self.add(chat=OTHER, chat_name="Friend One", text="dm hello")
        self.assertEqual(self.scan_flush(), 1)
        self.assertIsNone(self.queue()[0]["group"])

    def test_important_by_fingerprint_survives_rename(self):
        # tiers.json mein sirf fingerprint + important; saved naam
        # bilkul naya hai, naam fallback mein bhi nahi.
        with open(listener.TIERS_CANDIDATES[0], "w") as f:
            json.dump({"contacts": [{
                "name": "Close Contact", "tier": "approval_only",
                "important": True,
                "chat_hash": listener.chat_key(OTHER)}]}, f)
        self.add(chat=OTHER, chat_name="✨", sender="✨", text="hello")
        listener.scan(self.conn, self.state, now=NOW)
        (pending,) = self.state["pending"].values()
        self.assertTrue(pending["important"])
        self.assertEqual(pending["deadline"],
                         NOW + listener.IMPORTANT_DEBOUNCE_SECS)
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW + 10_000), 1)
        (a,) = self.queue()
        self.assertEqual(a["chat_hash"], listener.chat_key(OTHER))
        self.assertNotIn(OTHER, json.dumps(a))  # JID/number nahi

    def test_own_identity_fallback_from_messages(self):
        os.remove(listener.SESSION_DB)
        listener._reset_own_cache()
        self.add(chat=OTHER, chat_name="Friend One", text="mera dm", from_me=1)
        self.add(text="@15550000001 mention", mentions=[OWN_PN])
        self.assertEqual(self.scan_flush(), 1)
        self.assertTrue(self.queue()[0]["mention"])

    # --- live handling window (2026-12-28) ---

    def write_live(self, chat=OTHER, expires=NOW + 1800, note="halka naraz",
                   mode="reply"):
        with open(listener.LIVE_FILE, "w") as f:
            json.dump({"chat_name": "Friend One",
                       "chat_hash": listener.chat_key(chat),
                       "started_at": int(NOW), "expires_at": int(expires),
                       "mode": mode, "note": note}, f)
        listener._live_cache.update(mtime=None, data=None)

    def test_live_window_zero_debounce_and_seen_immediate(self):
        self.write_live()
        self.add(chat=OTHER, chat_name="Friend One", text="live hello")
        seen_calls = []
        def fake_seen(argv):
            seen_calls.append(argv)
            return 0, json.dumps({"receipts": 1}), ""
        listener.scan(self.conn, self.state, now=NOW, seen_runner=fake_seen)
        # Seen scan mein hi ja chuka, flush se pehle.
        self.assertEqual(len(seen_calls), 1)
        # Deadline = now: debounce ka wait bilkul nahi, seen dobara nahi.
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=fake_seen), 1)
        (a,) = self.queue()
        self.assertTrue(a["live"])
        self.assertEqual(a["live_note"], "halka naraz")
        self.assertEqual(a["seen_receipts"], 1)
        self.assertIsNotNone(a["seen_latency_ms"])
        self.assertEqual(len(seen_calls), 1)
        self.assertIn("--through-message-id", seen_calls[0])
        self.assertNotIn(OTHER, json.dumps(a))  # JID queue mein nahi

    def test_live_window_expired_normal_debounce(self):
        self.write_live(expires=NOW - 10)
        self.add(chat=OTHER, chat_name="Friend One", text="purana window")
        listener.scan(self.conn, self.state, now=NOW)
        self.assertEqual(listener.flush_due(self.conn, self.state,
                                            now=NOW), 0)
        self.assertEqual(listener.flush_due(self.conn, self.state,
                                            now=NOW + 46), 1)
        self.assertFalse(self.queue()[0]["live"])

    def test_live_window_other_chat_unaffected(self):
        self.write_live(chat=OTHER)
        self.add(chat=GROUP, chat_name="Test Group", text="@x mention",
                 mentions=[OWN_PN])
        listener.scan(self.conn, self.state, now=NOW)
        self.assertEqual(listener.flush_due(self.conn, self.state,
                                            now=NOW), 0)


    def test_live_flush_hash_mismatch_no_seen_no_note(self):
        # Window doosri chat par switch: seen scan par usi waqt gaya tha
        # jab window isi chat ki thi (wapas nahi ho sakta), lekin flush
        # par doosra seen ya doosri chat ka note nahi jata.
        self.write_live(chat=OTHER)
        self.add(chat=OTHER, chat_name="Friend One", text="live hello")
        seen_calls = []
        def fake_seen(argv):
            seen_calls.append(argv)
            return 0, json.dumps({"receipts": 1}), ""
        listener.scan(self.conn, self.state, now=NOW, seen_runner=fake_seen)
        self.assertEqual(len(seen_calls), 1)
        self.write_live(chat="15550000099@s.whatsapp.net",
                        note="doosri chat ki hidayat")
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW + 1,
            seen_runner=fake_seen), 1)
        (a,) = self.queue()
        # Scan-time live tha: alert phir bhi aya, lekin window ab is
        # chat ki nahi — note nahi, window_active False.
        self.assertTrue(a["live"])
        self.assertFalse(a["live_window_active"])
        self.assertIsNone(a["live_note"])
        self.assertEqual(len(seen_calls), 1)  # flush par dobara nahi
        self.assertEqual(a["seen_receipts"], 1)

    def test_pending_then_live_on_immediate_flush(self):
        # Pehle message pending (45s), phir live-on: foran flush + seen
        self.add(chat=OTHER, chat_name="Friend One", text="pehle aya")
        listener.scan(self.conn, self.state, now=NOW)
        self.assertEqual(listener.flush_due(self.conn, self.state,
                                            now=NOW + 5), 0)
        self.write_live(chat=OTHER)
        seen_calls = []
        def fake_seen(argv):
            seen_calls.append(argv)
            return 0, json.dumps({"receipts": 1}), ""
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW + 6,
            seen_runner=fake_seen), 1)
        (a,) = self.queue()
        self.assertTrue(a["live"]); self.assertEqual(len(seen_calls), 1)

    def test_corrupt_live_file_listener_survives(self):
        with open(listener.LIVE_FILE, "w") as f:
            json.dump({"chat_hash": "abc", "expires_at": "kal"}, f)
        listener._live_cache.update(mtime=None, data=None)
        self.assertIsNone(listener.load_live_window(NOW))
        with open(listener.LIVE_FILE, "w") as f:
            json.dump({"chat_hash": "abc", "started_at": int(NOW),
                       "expires_at": int(NOW) + 10 * 365 * 86400}, f)
        listener._live_cache.update(mtime=None, data=None)
        data = listener.load_live_window(NOW)
        self.assertLessEqual(data["expires_at"], NOW + 240 * 60 + 5)

    def test_live_seen_failure_flagged(self):
        self.write_live(chat=OTHER)
        self.add(chat=OTHER, chat_name="Friend One", text="hello")
        def fail_seen(argv):
            return 1, "", "boom"
        listener.scan(self.conn, self.state, now=NOW, seen_runner=fail_seen)
        # Flush par ek retry, phir bhi fail to flag.
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=fail_seen), 1)
        (a,) = self.queue()
        self.assertTrue(a["seen_failed"])

    # --- seen race audit fixes (2026-12-28) ---

    def _seen_runner(self, receipts=1):
        calls = []
        def fake(argv):
            calls.append(argv)
            return 0, json.dumps({"receipts": receipts}), ""
        return calls, fake

    def test_live_listener_seen_does_not_cancel_alert(self):
        # Listener ka apna seen DB read-through update kar deta hai;
        # flush par seen=True milne par bhi alert queue ho (bug: 11/12
        # live alerts seen-cancel ho rahe thay).
        self.write_live(chat=OTHER)
        self.add(chat=OTHER, chat_name="Friend One", text="live hello")
        calls, fake = self._seen_runner(receipts=1)
        listener.scan(self.conn, self.state, now=NOW, seen_runner=fake)
        self.conn.execute("INSERT INTO chats VALUES (?,?,?,?,?)",
                          (OTHER, 0, 0, self.rowid, int(NOW)))
        self.conn.commit()
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=fake), 1)
        (a,) = self.queue()
        self.assertTrue(a["live"]); self.assertEqual(a["type"], "message")

    def test_live_phone_seen_first_still_alerts(self):
        # Phone seen pehle: listener seen par receipts=0, chat pehle se
        # read-through — phir bhi alert jaye.
        self.write_live(chat=OTHER)
        self.add(chat=OTHER, chat_name="Friend One", text="phone par parha")
        self.conn.execute("INSERT INTO chats VALUES (?,?,?,?,?)",
                          (OTHER, 0, 0, self.rowid, int(NOW)))
        self.conn.commit()
        calls, fake = self._seen_runner(receipts=0)
        listener.scan(self.conn, self.state, now=NOW, seen_runner=fake)
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=fake), 1)
        (a,) = self.queue()
        self.assertTrue(a["live"]); self.assertEqual(a["seen_receipts"], 0)

    def test_live_own_reply_same_scan_observe_alert(self):
        # Incoming + owner ka reply ek hi scan mein: cancel nahi,
        # live_observe alert jaye taake agent context update kare.
        self.write_live(chat=OTHER)
        self.add(chat=OTHER, chat_name="Friend One", text="hello")
        self.add(chat=OTHER, chat_name="Friend One", text="mera jawab",
                 from_me=1, ts=NOW + 2)
        calls, fake = self._seen_runner()
        listener.scan(self.conn, self.state, now=NOW + 2, seen_runner=fake)
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW + 2, seen_runner=fake), 1)
        (a,) = self.queue()
        self.assertEqual(a["type"], "live_observe")
        self.assertTrue(a["own_replied"])
        self.assertIn("khud reply", a["alert_text"])

    def test_live_observe_mode_alert_type(self):
        self.write_live(chat=OTHER, mode="observe",
                        note="bas parho jawab na do")
        self.add(chat=OTHER, chat_name="Friend One", text="observe hello")
        calls, fake = self._seen_runner()
        listener.scan(self.conn, self.state, now=NOW, seen_runner=fake)
        self.assertEqual(len(calls), 1)  # seen observe mein bhi foran
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=fake), 1)
        (a,) = self.queue()
        self.assertEqual(a["type"], "live_observe")
        self.assertEqual(a["live_mode"], "observe")
        self.assertFalse(a["own_replied"])

    def test_live_expire_after_scan_alert_still_queued(self):
        self.write_live(chat=OTHER, expires=NOW + 5)
        self.add(chat=OTHER, chat_name="Friend One", text="expire race")
        calls, fake = self._seen_runner()
        listener.scan(self.conn, self.state, now=NOW, seen_runner=fake)
        self.conn.execute("INSERT INTO chats VALUES (?,?,?,?,?)",
                          (OTHER, 0, 0, self.rowid, int(NOW)))
        self.conn.commit()
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW + 10, seen_runner=fake), 1)
        (a,) = self.queue()
        self.assertTrue(a["live"])
        self.assertFalse(a["live_window_active"])
        self.assertIsNone(a["live_note"])

    def test_seen_via_socket_direct(self):
        # Daemon socket par seedha request: subprocess spawn nahi.
        import socket as socket_mod
        import threading
        sock_path = os.path.join(self.tmp.name, "delegate.sock")
        listener.DELEGATE_SOCKET = sock_path
        got = []
        srv = socket_mod.socket(socket_mod.AF_UNIX, socket_mod.SOCK_STREAM)
        srv.bind(sock_path)
        srv.listen(1)
        def serve():
            conn, _ = srv.accept()
            data = b""
            while b"\n" not in data:
                data += conn.recv(65536)
            got.append(json.loads(data))
            conn.sendall(b'{"ok": true, "receipts": 2}\n')
            conn.close()
        th = threading.Thread(target=serve)
        th.start()
        receipts, latency = listener.mark_seen_live(OTHER, "msg-1")
        th.join(5)
        srv.close()
        self.assertEqual(receipts, 2)
        self.assertEqual(got[0]["kind"], "mark_read_through")
        self.assertEqual(got[0]["through_message_id"], "msg-1")
        self.assertTrue(got[0]["receipts"])

    def test_event_watcher_wakes_on_wal_change(self):
        watcher = listener.EventWatcher()
        if watcher.fd is None:
            self.skipTest("inotify available nahi")
        import threading
        def touch():
            time.sleep(0.05)
            with open(listener.DB + "-wal", "a") as f:
                f.write("x")
        threading.Thread(target=touch).start()
        t0 = time.time()
        self.assertTrue(watcher.wait(5))
        self.assertLess(time.time() - t0, 1.0)

    # --- HIGH fixes (2026-12-28): seen verify/retry, non-blocking,
    # queue durability, heartbeat/singleton ---

    def wait_until(self, pred, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if pred():
                return True
            time.sleep(0.02)
        return pred()

    def test_receipts0_uncovered_seen_failed_and_retry_queue(self):
        self.write_live(chat=OTHER)
        self.add(chat=OTHER, chat_name="Friend One", text="seen nahi gaya")
        calls, fake = self._seen_runner(receipts=0)
        listener.scan(self.conn, self.state, now=NOW, seen_runner=fake)
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=fake), 1)
        (a,) = self.queue()
        self.assertTrue(a["seen_failed"])
        self.assertFalse(a["seen_verified"])
        self.assertEqual(len(calls), 2)  # worker mein ek foran retry
        (entry,) = self.state["seen_retry"]
        self.assertNotIn(OTHER, json.dumps(self.state))
        calls2, fake2 = self._seen_runner(receipts=1)
        self.assertTrue(listener.process_seen_retries(
            self.conn, self.state, now=NOW + 31, seen_runner=fake2))
        self.assertTrue(self.wait_until(
            lambda: listener.drain_seen_completions(
                self.state, now=NOW + 32) or not self.state["seen_retry"]))
        self.assertEqual(self.state["seen_retry"], [])
        self.assertEqual(len(calls2), 1)

    def test_receipts0_phone_seen_first_not_failure(self):
        self.write_live(chat=OTHER)
        self.add(chat=OTHER, chat_name="Friend One", text="phone par parha")
        self.conn.execute("INSERT INTO chats VALUES (?,?,?,?,?)",
                          (OTHER, 0, 0, self.rowid, int(NOW)))
        self.conn.commit()
        calls, fake = self._seen_runner(receipts=0)
        listener.scan(self.conn, self.state, now=NOW, seen_runner=fake)
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=fake), 1)
        (a,) = self.queue()
        self.assertFalse(a["seen_failed"])
        self.assertTrue(a["seen_verified"])
        self.assertEqual(a["mode"], "reply")
        self.assertEqual(a["kind"], "message")
        self.assertTrue(a["alert_id"])
        self.assertEqual(self.state.get("seen_retry", []), [])
        self.assertEqual(len(calls), 1)

    def test_slow_seen_does_not_block_alert(self):
        self.write_live(chat=OTHER, mode="observe")
        self.add(chat=OTHER, chat_name="Friend One", text="slow seen")
        def slow(argv):
            time.sleep(1.2)
            return 0, json.dumps({"receipts": 1}), ""
        t0 = time.time()
        listener.scan(self.conn, self.state, now=NOW, seen_runner=slow)
        self.assertLess(time.time() - t0, 0.5)
        t0 = time.time()
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=slow), 1)
        self.assertLess(time.time() - t0, 0.9)
        (a,) = self.queue()
        self.assertTrue(a["seen_pending"])
        self.assertFalse(a["seen_failed"])
        self.assertEqual(a["type"], "live_observe")
        self.assertEqual(a["mode"], "observe")
        self.assertTrue(self.wait_until(
            lambda: listener.drain_seen_completions(
                self.state, now=NOW + 5) or not listener._seen_jobs))
        self.assertEqual(len(self.queue()), 1)

    def test_slow_seen_failure_followup_alert(self):
        self.write_live(chat=OTHER)
        self.add(chat=OTHER, chat_name="Friend One", text="slow fail")
        def slow_fail(argv):
            time.sleep(0.6)
            return 1, "", "disconnect"
        listener.scan(self.conn, self.state, now=NOW,
                      seen_runner=slow_fail)
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=slow_fail), 1)
        self.assertTrue(self.queue()[0]["seen_pending"])
        self.assertTrue(self.wait_until(
            lambda: listener.drain_seen_completions(
                self.state, now=NOW + 5) and len(self.queue()) == 2,
            timeout=8))
        followup = self.queue()[1]
        self.assertEqual(followup["type"], "seen_failed")
        self.assertTrue(followup["seen_failed"])
        self.assertEqual(len(self.state["seen_retry"]), 1)

    def test_live_burst_seen_coalesced_one_job(self):
        self.write_live(chat=OTHER)
        for i in range(3):
            self.add(chat=OTHER, chat_name="Friend One", text=f"burst {i}")
        calls = []
        def slow(argv):
            calls.append(argv)
            time.sleep(0.3)
            return 0, json.dumps({"receipts": 3}), ""
        t0 = time.time()
        listener.scan(self.conn, self.state, now=NOW, seen_runner=slow)
        self.assertLess(time.time() - t0, 0.25)
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW, seen_runner=slow), 1)
        (a,) = self.queue()
        self.assertEqual(a["count"], 3)
        self.assertEqual(len(calls), 1)
        self.assertIn("m3", calls[0][-1])

    def test_scan_cap_flag_for_immediate_rescan(self):
        rows = [(i, GROUP, "Test Group", f"m{i}", OTHER, "Friend One",
                 int(NOW), 0, "aam", "aam", None, None, None, None,
                 None, 0, 0) for i in range(1, 503)]
        self.conn.executemany(
            "INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            rows)
        self.conn.commit()
        listener.scan(self.conn, self.state, now=NOW)
        self.assertTrue(self.state["_scan_capped"])
        self.assertEqual(self.state["watermark_rowid"], 500)
        listener.scan(self.conn, self.state, now=NOW)
        self.assertFalse(self.state["_scan_capped"])
        self.assertEqual(self.state["watermark_rowid"], 502)

    def test_queue_partial_line_and_crash_dedupe(self):
        os.makedirs(os.path.dirname(listener.QUEUE), exist_ok=True)
        with open(listener.QUEUE, "wb") as f:
            f.write(b'{"type": "mess')
        self.add(chat=OTHER, chat_name="Friend One", text="dm hello")
        listener.scan(self.conn, self.state, now=NOW)
        pending_copy = json.loads(json.dumps(self.state["pending"]))
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW + 10_000), 1)
        lines = open(listener.QUEUE, "rb").read().decode().splitlines()
        self.assertEqual(lines[0], '{"type": "mess')
        self.assertEqual(json.loads(lines[1])["preview"], "dm hello")
        self.state["pending"] = pending_copy
        self.assertEqual(listener.flush_due(
            self.conn, self.state, now=NOW + 10_000), 0)
        self.assertEqual(len(open(listener.QUEUE).readlines()), 2)

    def test_load_seen_tolerates_corrupt_binary(self):
        os.makedirs(os.path.dirname(listener.QUEUE), exist_ok=True)
        with open(listener.QUEUE, "wb") as f:
            f.write(b'{"msg_id": "m1"}\n\xff\xfe garbage\n{"msg_id": "m2"}')
        listener.load_seen(self.state)
        self.assertIn("m1", self.state["_seen"])
        self.assertIn("m2", self.state["_seen"])

    def test_seen_retry_expiry_and_window_guard(self):
        self.state["seen_retry"] = [{
            "chat_hash": listener.chat_key(OTHER), "msg_id": "m1",
            "rowid": 1, "ts": int(NOW), "attempts": 0,
            "next_at": NOW, "expires_at": NOW + 10, "in_flight": False}]
        calls, fake = self._seen_runner()
        listener.process_seen_retries(self.conn, self.state, now=NOW + 1,
                                      seen_runner=fake)
        self.assertEqual(calls, [])
        self.assertEqual(len(self.state["seen_retry"]), 1)
        listener.process_seen_retries(self.conn, self.state, now=NOW + 11,
                                      seen_runner=fake)
        self.assertEqual(self.state["seen_retry"], [])

    def test_heartbeat_and_singleton_lock(self):
        listener.write_heartbeat(self.state, force=True)
        hb = json.load(open(listener.HEARTBEAT))
        self.assertEqual(hb["pid"], os.getpid())
        self.assertGreater(hb["ts"], 0)
        self.assertTrue(listener.acquire_singleton_lock())
        try:
            self.assertFalse(listener.acquire_singleton_lock())
        finally:
            os.close(listener._lock_fd)
            listener._lock_fd = None


    # --- session band / revoke ---

    def write_marker(self, recorded="2026-12-24T13:00:00+00:00"):
        with open(listener.SESSION_REVOKED_FILE, "w") as f:
            f.write(f"reason=logged_out\nrecorded_at={recorded}\n")

    def test_session_revoked_alert_once_dedupe_and_reset(self):
        self.assertFalse(listener.check_session_revoked(self.state, now=NOW))
        self.write_marker()
        self.assertTrue(listener.check_session_revoked(self.state, now=NOW))
        (a,) = self.queue()
        self.assertEqual(a["type"], "session_revoked")
        self.assertIn("session band ho gaya hai, re-pair chahiye",
                      a["alert_text"])
        # Dobara check / restart (state file se reload) par duplicate nahi.
        self.assertFalse(listener.check_session_revoked(self.state, now=NOW))
        reloaded = listener.load_state(self.conn)
        self.assertFalse(listener.check_session_revoked(reloaded, now=NOW))
        self.assertEqual(len(self.queue()), 1)
        # Re-pair: marker hata, dedupe reset; agli revocation phir alert.
        os.remove(listener.SESSION_REVOKED_FILE)
        self.assertFalse(listener.check_session_revoked(reloaded, now=NOW))
        self.write_marker(recorded="2026-12-25T13:00:00+00:00")
        self.assertTrue(listener.check_session_revoked(reloaded, now=NOW))
        self.assertEqual(len(self.queue()), 2)


class HookQueueCheckTest(unittest.TestCase):
    """hook-queue-check.sh synthetic tests: stub runtime, temp queue.
    Asal queue/live window bilkul nahi chhoota."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = self.tmp.name
        self.queue = os.path.join(d, "queue.jsonl")
        self.state_dir = os.path.join(d, "hook-state")
        os.makedirs(self.state_dir)
        self.log = os.path.join(d, "wake.log")
        self.runtime = os.path.join(d, "runtime.sh")
        with open(self.runtime, "w") as f:
            f.write(
                'wake() { echo "WAKE $1" >> "$WAKE_LOG"; '
                'echo "$2" >> "$WAKE_LOG.payload"; '
                'if [ -n "${WAKE_APPEND:-}" ]; then '
                'printf "%s\\n" "$WAKE_APPEND" >> "$WACLI_ALERT_QUEUE"; fi; '
                'return "${WAKE_RC:-0}"; }\n'
                'silent() { echo "SILENT $1" >> "$WAKE_LOG"; }\n')
        self.script = os.path.join(HERE, "hook-queue-check.sh")

    def tearDown(self):
        self.tmp.cleanup()

    def run_hook(self, **extra_env):
        # Long-poll wait tests mein band (default 240s hai); wait wala
        # raasta alag test mein chhoti value se check hota hai.
        env = dict(os.environ, HATCH_HOOK_RUNTIME=self.runtime,
                   HATCH_HOOK_STATE_DIR=self.state_dir,
                   WACLI_ALERT_QUEUE=self.queue, WAKE_LOG=self.log,
                   WACLI_HOOK_WAIT_SECS="0")
        env.update(extra_env)
        return subprocess.run(["bash", self.script], env=env,
                              capture_output=True, text=True, timeout=30)

    def write_alerts(self, alerts, mode="w"):
        with open(self.queue, mode) as f:
            for a in alerts:
                f.write(json.dumps(a) + "\n")

    def payload(self):
        with open(self.log + ".payload") as f:
            return json.loads(f.readlines()[-1])

    def wake_count(self):
        try:
            return open(self.log).read().count("WAKE")
        except OSError:
            return 0

    def alert(self, i=1, **kw):
        a = {"type": "message", "sender": "Friend One", "preview": f"msg {i}",
             "previews": [f"msg {i}"], "count": 1, "msg_id": f"m{i}",
             "alert_id": f"aid{i}", "ts": int(NOW), "live": True,
             "live_mode": "observe", "mode": "observe",
             "seen_failed": False}
        a.update(kw)
        return a

    def test_long_poll_wakes_on_append(self):
        # Queue khaali ho to script wait karta hai; alert append hotay
        # hi wake hona chahiye, wait khatam honay ka intezar nahi.
        import threading
        open(self.queue, "w").close()
        t = threading.Timer(
            1.0, lambda: self.write_alerts([self.alert(1)], mode="a"))
        t.start()
        try:
            started = time.time()
            r = self.run_hook(WACLI_HOOK_WAIT_SECS="20")
            elapsed = time.time() - started
        finally:
            t.join()
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.wake_count(), 1)
        self.assertLess(elapsed, 10)

    def test_wake_fail_alert_not_consumed_then_ack(self):
        self.write_alerts([self.alert(1)])
        r = self.run_hook(WAKE_RC="1")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("aid1", open(self.queue).read())
        r = self.run_hook(WAKE_RC="0")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.wake_count(), 2)
        self.assertEqual(self.payload()["alert_ids"], ["aid1"])
        self.assertEqual(self.payload()["alerts"][0]["mode"], "observe")
        self.assertEqual(open(self.queue).read(), "")
        r = self.run_hook()
        self.assertEqual(self.wake_count(), 2)

    def test_corrupt_offset_does_not_skip_queue(self):
        self.write_alerts([self.alert(1)])
        with open(os.path.join(self.state_dir, "queue-offset"), "w") as f:
            f.write("garbage{{{")
        r = self.run_hook()
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.wake_count(), 1)

    def test_offset_beyond_size_truncate_does_not_skip(self):
        self.write_alerts([self.alert(1)])
        with open(os.path.join(self.state_dir, "queue-offset"), "w") as f:
            f.write("999999")
        r = self.run_hook()
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.wake_count(), 1)
        self.assertEqual(self.payload()["count"], 1)

    def test_append_during_wake_preserved(self):
        self.write_alerts([self.alert(1)])
        r = self.run_hook(WAKE_APPEND=json.dumps(self.alert(2)))
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("aid2", open(self.queue).read())
        self.assertNotIn("aid1", open(self.queue).read())
        r = self.run_hook()
        self.assertEqual(self.payload()["alert_ids"], ["aid2"])

    def test_many_alerts_summary_not_dropped(self):
        self.write_alerts([self.alert(i) for i in range(1, 61)])
        r = self.run_hook()
        self.assertEqual(r.returncode, 0, r.stderr)
        p = self.payload()
        self.assertEqual(p["count"], 60)
        self.assertEqual(len(p["alerts"]), 50)
        self.assertEqual(p["more"], 10)
        self.assertEqual(len(p["more_summary"]), 10)
        self.assertEqual(p["more_summary"][-1]["preview"], "msg 60")
        self.assertEqual(len(p["alert_ids"]), 60)

    def test_partial_and_corrupt_lines(self):
        with open(self.queue, "w") as f:
            f.write(json.dumps(self.alert(1)) + "\n")
            f.write("corrupt line\n")
            f.write('{"type": "message", "alert_id": "aid2", "sen')
        r = self.run_hook()
        self.assertEqual(r.returncode, 0, r.stderr)
        p = self.payload()
        self.assertEqual(p["count"], 1)
        self.assertEqual(p["corrupt_lines"], 1)
        self.assertIn("aid2", open(self.queue).read())
        with open(self.queue, "a") as f:
            f.write('der": "Friend One", "preview": "doosra", "msg_id": "m2"}\n')
        r = self.run_hook()
        self.assertEqual(self.payload()["alert_ids"], ["aid2"])

    def test_acked_alert_deduped_on_reappend(self):
        self.write_alerts([self.alert(1)])
        self.run_hook()
        self.assertEqual(self.wake_count(), 1)
        self.write_alerts([self.alert(1)], mode="a")
        r = self.run_hook()
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.wake_count(), 1)
        self.assertEqual(open(self.queue).read(), "")

    def test_seen_failed_forwarded(self):
        self.write_alerts([self.alert(
            1, type="seen_failed", kind="seen_failed", seen_failed=True)])
        r = self.run_hook()
        self.assertEqual(r.returncode, 0, r.stderr)
        p = self.payload()
        self.assertTrue(p["seen_failed"])
        self.assertTrue(p["alerts"][0]["seen_failed"])
        self.assertEqual(p["alerts"][0]["kind"], "seen_failed")

if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""Alert listener simulated-DB tests (group mention/quote + session band).

Chalao:  cd scripts/whatsapp-alert && python3 -m unittest test_wacli_alert_listener
Koi asal WhatsApp/DB nahi chhoota; numbers sab fake (1555...) hain.
"""
import importlib.util
import json
import os
import sqlite3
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
        listener._jid_cache.clear()
        listener._live_cache.update(mtime=None, data=None)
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

    def add(self, chat=GROUP, chat_name="Test Group", sender="Ali",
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
        self.add(chat=OTHER, chat_name="Ali", text="dm hello")
        self.assertEqual(self.scan_flush(), 1)
        self.assertIsNone(self.queue()[0]["group"])

    def test_own_identity_fallback_from_messages(self):
        os.remove(listener.SESSION_DB)
        listener._reset_own_cache()
        self.add(chat=OTHER, chat_name="Ali", text="mera dm", from_me=1)
        self.add(text="@15550000001 mention", mentions=[OWN_PN])
        self.assertEqual(self.scan_flush(), 1)
        self.assertTrue(self.queue()[0]["mention"])

    # --- live handling window (2026-12-28) ---

    def write_live(self, chat=OTHER, expires=NOW + 1800, note="halka naraz",
                   mode="reply"):
        with open(listener.LIVE_FILE, "w") as f:
            json.dump({"chat_name": "Ali",
                       "chat_hash": listener.chat_key(chat),
                       "started_at": int(NOW), "expires_at": int(expires),
                       "mode": mode, "note": note}, f)
        listener._live_cache.update(mtime=None, data=None)

    def test_live_window_zero_debounce_and_seen_immediate(self):
        self.write_live()
        self.add(chat=OTHER, chat_name="Ali", text="live hello")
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
        self.add(chat=OTHER, chat_name="Ali", text="purana window")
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
        self.add(chat=OTHER, chat_name="Ali", text="live hello")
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
        self.add(chat=OTHER, chat_name="Ali", text="pehle aya")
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
        self.add(chat=OTHER, chat_name="Ali", text="hello")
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
        self.add(chat=OTHER, chat_name="Ali", text="live hello")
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
        self.add(chat=OTHER, chat_name="Ali", text="phone par parha")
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
        self.add(chat=OTHER, chat_name="Ali", text="hello")
        self.add(chat=OTHER, chat_name="Ali", text="mera jawab",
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
        self.add(chat=OTHER, chat_name="Ali", text="observe hello")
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
        self.add(chat=OTHER, chat_name="Ali", text="expire race")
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


if __name__ == "__main__":
    unittest.main()

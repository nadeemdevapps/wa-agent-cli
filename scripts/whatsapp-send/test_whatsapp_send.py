#!/usr/bin/env python3
"""whatsapp-send pipeline ke simulated tests (koi asal WhatsApp call nahi).

Chalao: python3 -m unittest test_whatsapp_send -v   (isi folder se)
"""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import random
import tempfile
import time
import sys
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "whatsapp_send", Path(__file__).with_name("whatsapp-send.py"))
ws = importlib.util.module_from_spec(spec)
sys.modules["whatsapp_send"] = ws  # dataclass ko registered module chahiye
spec.loader.exec_module(ws)


class FakeRunner:
    """wacli ki jagah: har argv record karta hai, tay-shuda jawab deta hai."""

    def __init__(self, fail_steps=()):
        self.calls = []
        self.fail_steps = set(fail_steps)  # masalan {"presence typing", "send"}

    def __call__(self, argv):
        self.calls.append(argv)
        joined = " ".join(argv)
        for step in self.fail_steps:
            if step in joined:
                return 1, "", f"simulated {step} failure"
        if "send text" in joined:
            return 0, '{"sent": true, "id": "MSG1"}', ""
        return 0, '{"sent": true}', ""

    def steps(self):
        out = []
        for argv in self.calls:
            joined = " ".join(argv)
            if "mark-read" in joined:
                out.append("seen")
            elif "presence typing" in joined:
                out.append("typing")
            elif "presence paused" in joined:
                out.append("paused")
            elif "send text" in joined:
                out.append("send")
        return out


def make_pipe(runner, sleeps, **kw):
    return ws.Pipeline(
        wacli="wacli", to="1234567890", presence_to="1234567890",
        runner=runner, sleeper=sleeps.append,
        log=lambda m: None, rng=random.Random(42), **kw)


class TestPipeline(unittest.TestCase):
    def test_sequence_single_bubble(self):
        runner, sleeps = FakeRunner(), []
        ok = make_pipe(runner, sleeps).send(["ok ge"])
        self.assertTrue(ok)
        self.assertEqual(runner.steps(), ["seen", "typing", "send", "paused"])
        # seen pause + typing duration dono hue
        self.assertGreaterEqual(len(sleeps), 2)

    def test_multiple_bubbles_typing_each(self):
        runner, sleeps = FakeRunner(), []
        ok = make_pipe(runner, sleeps).send(["pehla", "doosra bubble", "teesra"])
        self.assertTrue(ok)
        self.assertEqual(
            runner.steps(),
            ["seen", "typing", "send", "paused",
             "typing", "send", "paused",
             "typing", "send", "paused"])

    def test_no_seen(self):
        runner, sleeps = FakeRunner(), []
        make_pipe(runner, sleeps, seen=False).send(["hi"])
        self.assertEqual(runner.steps(), ["typing", "send", "paused"])

    def test_send_failure_pauses_and_stops(self):
        runner, sleeps = FakeRunner(fail_steps={"send text"}), []
        ok = make_pipe(runner, sleeps).send(["pehla", "doosra"])
        self.assertFalse(ok)
        self.assertEqual(runner.steps(), ["seen", "typing", "send", "paused"])

    def test_typing_failure_warns_and_continues(self):
        runner, sleeps = FakeRunner(fail_steps={"presence typing"}), []
        ok = make_pipe(runner, sleeps).send(["hi"])
        self.assertTrue(ok)
        self.assertEqual(runner.steps(), ["seen", "typing", "send", "paused"])

    def test_strict_aborts_on_typing_failure(self):
        runner, sleeps = FakeRunner(fail_steps={"presence typing"}), []
        ok = make_pipe(runner, sleeps, strict=True).send(["hi"])
        self.assertFalse(ok)
        self.assertNotIn("send", runner.steps())

    def test_reply_to_only_first_bubble(self):
        runner, sleeps = FakeRunner(), []
        make_pipe(runner, sleeps, reply_to="ABC123").send(["a", "b"])
        sends = [c for c in runner.calls if "send" in c and "text" in c]
        self.assertIn("--reply-to", sends[0])
        self.assertNotIn("--reply-to", sends[1])


class TestTypingDuration(unittest.TestCase):
    def dur(self, text, **kw):
        return ws.typing_duration(
            text, min_secs=kw.get("min_secs", 1.2),
            max_secs=kw.get("max_secs", 12.0),
            chars_per_sec=kw.get("chars_per_sec", 12.0),
            rng=random.Random(7))

    def test_short_message_near_min(self):
        self.assertLess(self.dur("ok"), 2.5)

    def test_longer_message_longer_typing(self):
        self.assertGreater(self.dur("x" * 60), self.dur("x" * 10))

    def test_cap_respected(self):
        self.assertLessEqual(self.dur("x" * 5000), 12.0)

    def test_min_respected(self):
        self.assertGreaterEqual(self.dur("a"), 1.2)



class TestObserveGuard(unittest.TestCase):
    """Direct raasta observe guard: synthetic window file temp mein,
    dry-run pipeline — koi asal WhatsApp call nahi."""

    JID = "15550000009@s.whatsapp.net"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.live = Path(self.tmp.name) / "live-window.json"
        self.old = os.environ.get("WACLI_LIVE_WINDOW_FILE")
        os.environ["WACLI_LIVE_WINDOW_FILE"] = str(self.live)

    def tearDown(self):
        if self.old is None:
            os.environ.pop("WACLI_LIVE_WINDOW_FILE", None)
        else:
            os.environ["WACLI_LIVE_WINDOW_FILE"] = self.old
        self.tmp.cleanup()

    def write_window(self, mode="observe", **over):
        now = int(time.time())
        data = {"chat_name": "Ali",
                "chat_hash": hashlib.sha256(
                    self.JID.encode()).hexdigest()[:16],
                "mode": mode, "started_at": now,
                "expires_at": now + 600, **over}
        self.live.write_text(json.dumps(data))
        return data

    def run_main(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(err):
            rc = ws.main(list(argv))
        return rc, out.getvalue(), err.getvalue()

    def test_observe_blocks_jid_phone_and_name(self):
        self.write_window("observe")
        for to in (self.JID, self.JID.split("@")[0], "Ali"):
            rc, out, err = self.run_main(
                "--to", to, "--message", "hi", "--dry-run", "--json")
            self.assertEqual(rc, 1, to)
            self.assertIn("observe", err)
            self.assertTrue(json.loads(out)["observe_blocked"])
        # presence-to observe chat ho tab bhi blocked.
        rc, _, _ = self.run_main(
            "--to", "Bilal", "--presence-to", self.JID,
            "--message", "hi", "--dry-run")
        self.assertEqual(rc, 1)
        # Doosri chat blocked nahi.
        rc, _, _ = self.run_main(
            "--to", "15550000011@s.whatsapp.net",
            "--message", "hi", "--dry-run")
        self.assertEqual(rc, 0)

    def test_force_override_sends_and_logs(self):
        self.write_window("observe")
        rc, out, err = self.run_main(
            "--to", self.JID, "--message", "hi", "--dry-run", "--json",
            "--force-observe-override")
        self.assertEqual(rc, 0)
        self.assertIn("observe-override", err)
        self.assertTrue(json.loads(out)["observe_override"])

    def test_fail_closed_mode_and_expiry(self):
        # Mode typo/missing = observe; started missing = expire.
        for mode in ("Reply", "observ", None):
            data = self.write_window("observe")
            if mode is None:
                data.pop("mode")
            else:
                data["mode"] = mode
            self.live.write_text(json.dumps(data))
            self.assertIsNotNone(ws.observe_blocked(self.JID), mode)
        self.write_window("reply")
        self.assertIsNone(ws.observe_blocked(self.JID))
        data = self.write_window("observe")
        data.pop("started_at")
        self.live.write_text(json.dumps(data))
        self.assertIsNone(ws.load_live_window())
        # Clamp: started 300min pehle + future expiry = expire.
        now = int(time.time())
        self.write_window("observe", started_at=now - 300 * 60,
                          expires_at=now + 3600)
        self.assertIsNone(ws.load_live_window())
        self.write_window("observe", started_at=now,
                          expires_at=now + 10 * 365 * 86400)
        self.assertLessEqual(ws.load_live_window()["expires_at"],
                             now + 240 * 60)


if __name__ == "__main__":
    unittest.main()

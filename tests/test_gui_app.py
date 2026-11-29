"""GUI tests: a real (hidden) Tk window driven against a real tracker.

Tk calls run on this thread, like in the app; pump() runs the event loop by hand.
Skipped automatically where Tk cannot open a display.
"""

import tempfile
import time
import tkinter as tk
import unittest
from pathlib import Path

from gui.app import App
from tracker.tracker import Tracker


def make_root():
    try:
        root = tk.Tk()
    except tk.TclError as e:  # no display (e.g. a headless CI machine)
        raise unittest.SkipTest(f"Tk unavailable: {e}")
    root.withdraw()
    return root


class GuiTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)
        self.tracker = Tracker("127.0.0.1", 0)
        self.addr = f"127.0.0.1:{self.tracker.start()}"
        self.addCleanup(self.tracker.stop)
        self.root = make_root()
        self.app = App(self.root, tracker=self.addr, download_dir=str(self.dir / "dl"))
        self.addCleanup(self._close)

    def _close(self):
        try:
            self.app.close()
        except tk.TclError:
            pass  # a test already closed the window

    def pump(self, condition, timeout=10.0):
        """Run the Tk event loop until condition() is true."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.root.update()
            if condition():
                return
            time.sleep(0.02)
        self.fail("timed out waiting for the GUI")

    def log_text(self):
        return self.app.log_text.get("1.0", "end")

    def connect(self, name="gui"):
        self.app.peer_id_var.set(name)
        self.app.connect()
        self.pump(lambda: name in self.tracker.peers and "connect" not in self.app._busy)


class ConnectionTests(GuiTestCase):
    def test_starts_disconnected(self):
        self.root.update()
        self.assertEqual(self.app.connect_btn.cget("text"), "Connect")
        self.assertEqual(str(self.app.share_btn.cget("state")), "disabled")

    def test_connect_and_disconnect(self):
        self.connect()
        self.assertEqual(self.app.connect_btn.cget("text"), "Disconnect")
        self.assertEqual(str(self.app.share_btn.cget("state")), "normal")
        self.assertIn("Connected as gui", self.app.status_var.get())
        self.app.disconnect()
        self.pump(lambda: self.app.node is None)
        self.assertNotIn("gui", self.tracker.peers)
        self.assertEqual(self.app.connect_btn.cget("text"), "Connect")

    def test_bad_tracker_address(self):
        self.app.tracker_var.set("nonsense:port")
        self.app.connect()
        self.assertIsNone(self.app.node)
        self.assertIn("invalid setting", self.log_text())

    def test_tracker_down(self):
        self.tracker.stop()
        self.app.connect()
        self.pump(lambda: "connect" not in self.app._busy, timeout=20)
        self.assertIsNone(self.app.node)
        self.assertIn("connect failed", self.log_text())

    def test_close_unregisters(self):
        self.connect()
        self.app.close()
        self.assertNotIn("gui", self.tracker.peers)


class SharingTests(GuiTestCase):
    def test_share_shows_file_in_list(self):
        src = self.dir / "notes.txt"
        src.write_bytes(b"hello " * 50_000)
        self.connect()
        self.app.share(str(src))
        self.pump(lambda: self.app.files)
        [entry] = self.app.files.values()
        self.assertEqual(entry["name"], "notes.txt")
        row = self.app.tree.item(entry["file_id"], "values")
        self.assertEqual(row[0], "notes.txt")
        self.assertEqual(str(row[4]), "1")  # one seeder: us
        self.assertIn("sharing notes.txt", self.log_text())


if __name__ == "__main__":
    unittest.main()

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
from gui.model import DONE
from peer.node import PeerNode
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


class DownloadTests(GuiTestCase):
    def setUp(self):
        super().setUp()
        self.data = bytes(i % 251 for i in range(20 * 1000 - 77))
        self.src = self.dir / "talk.mp4"
        self.src.write_bytes(self.data)

    def seeder(self, name, **kwargs):
        host, port = self.addr.split(":")
        node = PeerNode((host, int(port)), peer_id=name, host="127.0.0.1",
                        download_dir=self.dir / name, **kwargs)
        node.start()
        self.addCleanup(node.stop)
        return node.share(self.src, chunk_size=1000)  # 20 chunks

    def start_download(self, file_id):
        self.connect()
        self.app.refresh_files()
        self.pump(lambda: file_id in self.app.files)
        self.app.tree.selection_set(file_id)
        self.root.update()
        self.assertEqual(str(self.app.download_btn.cget("state")), "normal")
        self.app.download()

    def test_download_fills_grid_and_progress(self):
        meta = self.seeder("seed")
        self.start_download(meta.file_id)
        self.assertEqual(str(self.app.cancel_btn.cget("state")), "normal")
        self.pump(lambda: "download" not in self.app._busy)

        self.assertEqual((self.dir / "dl" / "talk.mp4").read_bytes(), self.data)
        self.assertEqual(self.app.state.chunks, [DONE] * 20)
        self.assertEqual(float(self.app.progress.cget("value")), 1.0)
        self.assertIn("20/20 chunks", self.app.transfer_var.get())
        self.assertIn("complete", self.app.transfer_var.get())
        self.assertEqual(len(self.app.grid_canvas.find_all()), 20)
        self.assertIn("saved to", self.log_text())
        self.assertEqual(str(self.app.cancel_btn.cget("state")), "disabled")

    def test_corrupted_chunks_shown_and_recovered(self):
        self.seeder("liar", corrupt_chunks=range(20))
        meta = self.seeder("honest")
        self.start_download(meta.file_id)
        self.pump(lambda: "download" not in self.app._busy)
        self.assertEqual((self.dir / "dl" / "talk.mp4").read_bytes(), self.data)
        self.assertGreater(self.app.state.failures, 0)
        self.assertIn("FAILED (hash_mismatch)", self.log_text())

    def test_cancel(self):
        meta = self.seeder("liar", corrupt_chunks=range(20))  # can never finish
        self.start_download(meta.file_id)
        self.pump(lambda: self.app.state.failures > 0)
        self.app.cancel_download()
        self.pump(lambda: "download" not in self.app._busy)
        self.assertIn("cancelled", self.log_text())
        self.assertIn("cancelled or failed", self.app.transfer_var.get())

    def test_uploads_are_counted(self):
        # The GUI peer shares; another peer downloads from it.
        self.connect()
        self.app.share(str(self.src))
        self.pump(lambda: self.app.files)
        [file_id] = self.app.files
        host, port = self.addr.split(":")
        leech = PeerNode((host, int(port)), peer_id="leech", host="127.0.0.1",
                         download_dir=self.dir / "leech")
        leech.start()
        self.addCleanup(leech.stop)
        leech.download(file_id)
        self.pump(lambda: self.app.state.uploaded_chunks >= 1)
        n = self.app.state.uploaded_chunks
        self.assertIn(f"Uploaded: {n} chunks", self.app.upload_var.get())


if __name__ == "__main__":
    unittest.main()

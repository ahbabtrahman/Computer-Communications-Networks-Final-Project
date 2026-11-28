import tempfile
import threading
import time
import unittest
from pathlib import Path

from common import protocol as P
from peer.client import DownloadError
from peer.node import PeerNode, TrackerError
from tracker.tracker import Tracker


class NodeTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)
        self.tracker = Tracker("127.0.0.1", 0)
        self.tracker_addr = ("127.0.0.1", self.tracker.start())
        self.nodes = []

    def tearDown(self):
        for n in self.nodes:
            n.stop()
        self.tracker.stop()
        self._tmp.cleanup()

    def node(self, name, start=True, **kwargs):
        n = PeerNode(self.tracker_addr, peer_id=name, host="127.0.0.1",
                     download_dir=self.dir / name, request_timeout=2.0, **kwargs)
        if start:
            n.start()
            self.nodes.append(n)
        return n


class LifecycleTests(NodeTestCase):
    def test_start_registers_with_tracker(self):
        n = self.node("a")
        self.assertIn("a", self.tracker.peers)
        self.assertEqual(self.tracker.peers["a"].port, n.port)
        self.assertGreater(n.heartbeat_interval, 0)

    def test_stop_unregisters_and_stops_server(self):
        n = self.node("a", start=False)
        port = n.start()
        n.stop()
        self.assertNotIn("a", self.tracker.peers)
        with self.assertRaises(OSError):
            P.request("127.0.0.1", port, {"type": P.GET_BITFIELD, "file_id": "x"}, timeout=1)

    def test_context_manager(self):
        with self.node("a", start=False) as n:
            self.assertIn(n.peer_id, self.tracker.peers)
        self.assertNotIn("a", self.tracker.peers)

    def test_generated_peer_id(self):
        n = PeerNode(self.tracker_addr, download_dir=self.dir / "x")
        self.assertTrue(n.peer_id.startswith("peer-"))

    def test_advertise_host(self):
        self.node("a", advertise_host="10.1.2.3")
        self.assertEqual(self.tracker.peers["a"].host, "10.1.2.3")

    def test_tracker_unreachable_on_start(self):
        port = self.tracker_addr[1]
        self.tracker.stop()
        n = PeerNode(("127.0.0.1", port), host="127.0.0.1", download_dir=self.dir / "a",
                     request_timeout=1.0)
        with self.assertRaisesRegex(TrackerError, "unreachable"):
            n.start()
        # The chunk server was shut down again, so nothing is left listening.
        with self.assertRaises(OSError):
            P.request("127.0.0.1", n.port, {"type": P.GET_BITFIELD, "file_id": "x"}, timeout=1)

    def test_stop_is_safe_when_not_running(self):
        n = self.node("a", start=False)
        n.stop()  # never started: nothing to do
        n.start()
        n.stop()
        n.stop()  # already stopped: nothing to do
        self.assertNotIn("a", self.tracker.peers)

    def test_stop_survives_tracker_gone(self):
        n = self.node("a", start=False)
        n.start()
        self.tracker.stop()
        with self.assertLogs("peer.node", "WARNING") as logs:
            n.stop()  # must not raise
        self.assertIn("UNREGISTER failed", logs.output[0])


class SharingTests(NodeTestCase):
    def setUp(self):
        super().setUp()
        self.data = bytes(i % 253 for i in range(5500))
        self.src = self.dir / "song.mp3"
        self.src.write_bytes(self.data)

    def test_share_publishes_file(self):
        seed = self.node("seed")
        meta = seed.share(self.src, chunk_size=1000)
        files = self.node("other").list_files()
        self.assertEqual(len(files), 1)
        self.assertEqual(files[0]["file_id"], meta.file_id)
        self.assertEqual(files[0]["name"], "song.mp3")
        self.assertEqual(files[0]["num_chunks"], 6)
        self.assertEqual(files[0]["seeders"], 1)

    def test_download_between_nodes(self):
        meta = self.node("seed").share(self.src, chunk_size=1000)
        events = []
        leech = self.node("leech", on_event=events.append)
        out = leech.download(meta.file_id, self.dir / "copy.mp3", refresh_interval=0.5)
        self.assertEqual(out.read_bytes(), self.data)
        self.assertEqual(events[-1]["event"], "complete")
        # The tracker now counts the downloader as a second seeder.
        self.assertEqual(leech.list_files()[0]["seeders"], 2)

    def test_downloaded_file_is_served_after_seeder_leaves(self):
        seed = self.node("seed")
        meta = seed.share(self.src, chunk_size=1000)
        self.node("middle").download(meta.file_id, refresh_interval=0.5)
        seed.stop()
        self.nodes.remove(seed)
        out = self.node("last").download(meta.file_id, self.dir / "last.mp3",
                                         refresh_interval=0.5)
        self.assertEqual(out.read_bytes(), self.data)

    def test_share_missing_file(self):
        with self.assertRaises(OSError):
            self.node("seed").share(self.dir / "nope.bin")

    def test_cancel_downloads(self):
        meta = self.node("liar", corrupt_chunks=range(6)).share(self.src, chunk_size=1000)
        leech = self.node("leech")
        threading.Timer(0.5, leech.cancel_downloads).start()
        with self.assertRaisesRegex(DownloadError, "cancelled"):
            leech.download(meta.file_id, stall_timeout=30.0)


def wait_until(condition, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return False


class HeartbeatTests(NodeTestCase):
    def setUp(self):
        super().setUp()
        # A fresh tracker with a short timeout: peers are dropped after 0.6 s of silence.
        self.tracker.stop()
        self.tracker = Tracker("127.0.0.1", 0, peer_timeout=0.6)
        self.tracker_addr = ("127.0.0.1", self.tracker.start())

    def test_uses_tracker_interval(self):
        n = self.node("a")
        self.assertAlmostEqual(n.heartbeat_interval, 0.2)

    def test_heartbeats_keep_peer_registered(self):
        self.node("a")
        time.sleep(1.5)  # well past peer_timeout
        self.assertIn("a", self.tracker.peers)

    def test_peer_without_heartbeats_is_dropped(self):
        self.node("a", heartbeat_interval=60)  # effectively silent
        self.assertTrue(wait_until(lambda: "a" not in self.tracker.peers))

    def test_reregisters_and_republishes_when_forgotten(self):
        src = self.dir / "f.bin"
        src.write_bytes(bytes(range(256)) * 10)
        n = self.node("a")
        meta = n.share(src, chunk_size=1000)
        with self.tracker._lock:  # simulate a tracker that lost its state
            self.tracker.peers.clear()
            self.tracker.files.clear()
            self.tracker.availability.clear()
        with self.assertLogs("peer.node", "WARNING"):
            self.assertTrue(wait_until(lambda: "a" in self.tracker.peers
                                       and meta.file_id in self.tracker.files))
        self.assertEqual(self.tracker.availability[meta.file_id]["a"], {0, 1, 2})

    def test_stop_ends_heartbeat_thread(self):
        n = self.node("a")
        thread = n._heartbeat_thread
        n.stop()
        self.nodes.remove(n)
        self.assertFalse(thread.is_alive())


if __name__ == "__main__":
    unittest.main()

import tempfile
import unittest
from pathlib import Path

from common import protocol as P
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

    def test_stop_survives_tracker_gone(self):
        n = self.node("a", start=False)
        n.start()
        self.tracker.stop()
        with self.assertLogs("peer.node", "WARNING") as logs:
            n.stop()  # must not raise
        self.assertIn("UNREGISTER failed", logs.output[0])


if __name__ == "__main__":
    unittest.main()

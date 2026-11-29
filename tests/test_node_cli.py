import io
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from peer.node import (PeerNode, format_event, main, parse_address, parse_indices,
                       resolve_file_id)
from tracker.tracker import Tracker


class ParsingTests(unittest.TestCase):
    def test_parse_address(self):
        self.assertEqual(parse_address("10.0.0.5:7000"), ("10.0.0.5", 7000))
        self.assertEqual(parse_address("localhost"), ("localhost", 6881))
        for bad in ("host:", ":80", "host:abc", "host:70000"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_address(bad)

    def test_parse_indices(self):
        self.assertEqual(parse_indices("1,3, 5"), [1, 3, 5])
        self.assertEqual(parse_indices(""), [])
        with self.assertRaises(ValueError):
            parse_indices("1,x")

    def test_resolve_file_id(self):
        files = [{"file_id": "abc123"}, {"file_id": "abd456"}]
        self.assertEqual(resolve_file_id(files, "ABC")["file_id"], "abc123")
        with self.assertRaisesRegex(ValueError, "matches 2"):
            resolve_file_id(files, "ab")
        with self.assertRaisesRegex(ValueError, "no file"):
            resolve_file_id(files, "zz")

    def test_format_event(self):
        line = format_event({"event": "chunk_ok", "index": 7, "peer": "seed",
                             "held": 3, "num_chunks": 20})
        self.assertIn("3/20", line)
        self.assertIn("chunk 7 from seed", line)
        self.assertIn("FAILED (hash_mismatch)", format_event(
            {"event": "chunk_failed", "index": 2, "peer": "liar", "reason": "hash_mismatch"}))
        self.assertIsNone(format_event({"event": "peers", "count": 2}))


class MainTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)
        self.addCleanup(self._tmp.cleanup)
        self.tracker = Tracker("127.0.0.1", 0)
        self.addr = f"127.0.0.1:{self.tracker.start()}"
        self.addCleanup(self.tracker.stop)  # cleanups run last-in first-out, so peers
        self.data = bytes(i % 241 for i in range(300_000))  # stop before the tracker
        self.src = self.dir / "lecture.pdf"
        self.src.write_bytes(self.data)

    def run_main(self, *args, stop=None):
        out = io.StringIO()
        with redirect_stdout(out):
            code = main(["--tracker", self.addr, "--host", "127.0.0.1", *args], stop=stop)
        return code, out.getvalue()

    def seeder(self):
        node = PeerNode(("127.0.0.1", int(self.addr.split(":")[1])), peer_id="seed",
                        host="127.0.0.1", download_dir=self.dir / "seed")
        node.start()
        self.addCleanup(node.stop)
        return node, node.share(self.src)

    def test_list(self):
        _, meta = self.seeder()
        code, out = self.run_main("--list")
        self.assertEqual(code, 0)
        self.assertIn(meta.file_id[:16], out)
        self.assertIn("lecture.pdf", out)

    def test_download_by_prefix_and_exit(self):
        _, meta = self.seeder()
        code, out = self.run_main("--download", meta.file_id[:8], "--exit",
                                  "--download-dir", str(self.dir / "dl"))
        self.assertEqual(code, 0, out)
        self.assertEqual((self.dir / "dl" / "lecture.pdf").read_bytes(), self.data)
        self.assertIn("download complete", out)
        self.assertIn("[   2/2]", out)

    def test_unknown_prefix_fails(self):
        self.seeder()
        code, out = self.run_main("--download", "zzzz", "--exit")
        self.assertEqual(code, 1)
        self.assertIn("no file on the tracker matches", out)

    def test_tracker_unreachable_fails(self):
        self.tracker.stop()
        code, out = self.run_main("--list")
        self.assertEqual(code, 1)
        self.assertIn("unreachable", out)

    def test_share_seeds_until_stopped(self):
        stop = threading.Event()
        result = {}

        def run():
            result["code"], result["out"] = self.run_main(
                "--share", str(self.src), "--peer-id", "cli-seed", stop=stop)

        t = threading.Thread(target=run)
        t.start()
        try:
            for _ in range(100):  # wait until the file is published
                if self.tracker.files:
                    break
                threading.Event().wait(0.05)
            self.assertIn("cli-seed", self.tracker.peers)
            self.assertEqual(len(self.tracker.files), 1)
        finally:
            stop.set()
            t.join(timeout=10)
        self.assertEqual(result["code"], 0)
        self.assertIn("seeding; press Ctrl+C", result["out"])
        self.assertNotIn("cli-seed", self.tracker.peers)  # unregistered on exit


if __name__ == "__main__":
    unittest.main()

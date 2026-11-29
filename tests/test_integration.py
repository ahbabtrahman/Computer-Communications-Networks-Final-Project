"""End-to-end tests: the tracker and peers run as separate OS processes.

These start the real command-line programs (python -m tracker.tracker,
python -m peer.node) exactly as in the demo, talk over real TCP sockets on
127.0.0.1, and check the downloaded file byte for byte. Killing a process
(Process.kill) closes its sockets abruptly without an UNREGISTER, which is
what a crashed or unplugged peer looks like to everyone else.
"""

import os
import queue
import re
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from common import protocol as P

REPO_ROOT = Path(__file__).resolve().parents[1]
CHUNK = P.DEFAULT_CHUNK_SIZE


class Process:
    """A child Python process whose output (stdout + stderr) is collected by a thread."""

    def __init__(self, *args: str):
        self.args = args
        self.proc = subprocess.Popen(
            [sys.executable, "-u", *args], cwd=REPO_ROOT,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
            text=True, encoding="utf-8", errors="replace")
        self.lines: list[str] = []
        self._new = queue.Queue()
        self._reader = threading.Thread(target=self._read, daemon=True)
        self._reader.start()

    def _read(self) -> None:
        for line in self.proc.stdout:
            self.lines.append(line.rstrip("\n"))
            self._new.put(None)
        self._new.put(None)

    @property
    def output(self) -> str:
        return "\n".join(self.lines)

    def wait_for(self, pattern: str, timeout: float = 15.0) -> re.Match:
        """Block until an output line matches the regex; return the match."""
        regex = re.compile(pattern)
        deadline = time.monotonic() + timeout
        seen = 0
        while True:
            for line in self.lines[seen:]:
                m = regex.search(line)
                if m:
                    return m
            seen = len(self.lines)
            remaining = deadline - time.monotonic()
            if remaining <= 0 or (self.proc.poll() is not None and self._new.empty()
                                  and not self._reader.is_alive()):
                raise AssertionError(f"no output line matching {pattern!r} from "
                                     f"{' '.join(self.args)}; output:\n{self.output}")
            try:
                self._new.get(timeout=min(remaining, 0.2))
            except queue.Empty:
                pass

    def wait(self, timeout: float = 60.0) -> int:
        code = self.proc.wait(timeout)
        self._reader.join(5)
        return code

    def kill(self) -> None:
        """Abrupt exit: no UNREGISTER, sockets closed by the OS."""
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait(10)
        self._reader.join(5)
        self.proc.stdout.close()


class IntegrationTestCase(unittest.TestCase):
    peer_timeout = 30.0

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)
        self.tracker = self.spawn("-m", "tracker.tracker", "--host", "127.0.0.1",
                                  "--port", "0", "--peer-timeout", str(self.peer_timeout))
        port = int(self.tracker.wait_for(r"tracker listening on [\d.]+:(\d+)").group(1))
        self.tracker_addr = ("127.0.0.1", port)

    def spawn(self, *args: str) -> Process:
        p = Process(*args)
        self.addCleanup(p.kill)  # runs before the temp dir is removed (LIFO)
        return p

    def make_file(self, name: str, size: int) -> Path:
        path = self.dir / "shared" / name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(os.urandom(size))
        return path

    def peer(self, name: str, *args: str) -> Process:
        """Start python -m peer.node with its own download directory."""
        host, port = self.tracker_addr
        return self.spawn("-m", "peer.node", "--tracker", f"{host}:{port}",
                          "--host", "127.0.0.1", "--peer-id", name,
                          "--download-dir", str(self.dir / name), *args)

    def seeder(self, name: str, path: Path, *args: str) -> tuple[Process, str]:
        """Start a peer sharing path; return it and the file_id once it is published."""
        p = self.peer(name, "--share", str(path), *args)
        file_id = p.wait_for(r"file_id ([0-9a-f]{64})").group(1)
        p.wait_for(r"seeding")
        return p, file_id

    def download(self, name: str, file_id: str, *args: str) -> Process:
        """Run a peer that downloads file_id (by a 12-char prefix) and exits."""
        p = self.peer(name, "--download", file_id[:12], "--exit", *args)
        self.assertEqual(p.wait(), 0, p.output)
        return p

    def tracker_request(self, msg: dict) -> dict:
        reply, _ = P.request(*self.tracker_addr, msg, timeout=5)
        return reply

    @staticmethod
    def chunk_sources(p: Process) -> list[str]:
        """Peer names in the "[ n/N] chunk i from peer" lines, in order."""
        return re.findall(r"chunk \d+ from (\S+)$", p.output, re.M)


class NormalDownloadTests(IntegrationTestCase):
    def test_single_seeder(self):
        src = self.make_file("lecture.mp4", 5 * CHUNK + 1234)  # 6 chunks, short last one
        self.seeder("seed", src)
        p = self.download("leech", file_id=self.tracker_request(
            {"type": P.LIST_FILES})["files"][0]["file_id"])
        out = self.dir / "leech" / "lecture.mp4"
        self.assertEqual(out.read_bytes(), src.read_bytes())
        self.assertIn("download complete", p.output)
        self.assertEqual(self.chunk_sources(p), ["seed"] * 6)

    def test_list_shows_shared_file(self):
        src = self.make_file("notes.pdf", 3 * CHUNK)
        _, file_id = self.seeder("seed", src)
        p = self.peer("viewer", "--list", "--exit")
        self.assertEqual(p.wait(), 0, p.output)
        self.assertRegex(p.output, rf"{file_id[:16]}\s+{3 * CHUNK}\s+3\s+1\s+1\s+notes\.pdf")

    def test_three_seeders_share_the_load(self):
        src = self.make_file("dataset.bin", 24 * CHUNK)
        for name in ("s1", "s2", "s3"):
            _, file_id = self.seeder(name, src)
        p = self.download("leech", file_id)
        self.assertEqual((self.dir / "leech" / "dataset.bin").read_bytes(), src.read_bytes())
        sources = self.chunk_sources(p)
        self.assertEqual(len(sources), 24)
        self.assertGreaterEqual(len(set(sources)), 2, "all chunks came from one seeder")

    def test_unknown_file_prefix_fails_cleanly(self):
        p = self.peer("leech", "--download", "ffffffffffff", "--exit")
        self.assertEqual(p.wait(), 1)
        self.assertIn("no file on the tracker matches", p.output)


class CorruptedChunkTests(IntegrationTestCase):
    def test_corrupted_chunks_rejected_and_refetched(self):
        src = self.make_file("video.mp4", 8 * CHUNK)
        liar, file_id = self.seeder("liar", src, "--corrupt", "0,1,2,3,4,5,6,7")
        self.seeder("honest", src)
        p = self.download("leech", file_id)

        self.assertEqual((self.dir / "leech" / "video.mp4").read_bytes(), src.read_bytes())
        self.assertIn("from liar FAILED (hash_mismatch)", p.output)
        # Every stored chunk came from the honest peer; none from the liar.
        self.assertEqual(self.chunk_sources(p), ["honest"] * 8)
        liar.wait_for(r"sending deliberately corrupted chunk")  # the liar really sent data

    def test_partial_corruption_still_uses_the_liars_good_chunks(self):
        src = self.make_file("video.mp4", 8 * CHUNK)
        _, file_id = self.seeder("liar", src, "--corrupt", "0")
        self.seeder("honest", src)
        p = self.download("leech", file_id)
        self.assertEqual((self.dir / "leech" / "video.mp4").read_bytes(), src.read_bytes())
        sources = re.findall(r"chunk (\d+) from (\S+)$", p.output, re.M)
        self.assertNotIn(("0", "liar"), sources)


if __name__ == "__main__":
    unittest.main()

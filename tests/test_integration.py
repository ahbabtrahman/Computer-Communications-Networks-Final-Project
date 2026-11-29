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
from peer.node import PeerNode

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


class PeerDisconnectTests(IntegrationTestCase):
    """A seeder process is killed part-way through a download.

    The downloader runs in this test process so the kill can happen at an exact
    point: with one worker, nothing else is fetched while on_event runs.
    """

    def downloader(self, on_event) -> PeerNode:
        node = PeerNode(self.tracker_addr, peer_id="leech", host="127.0.0.1",
                        download_dir=self.dir / "leech", on_event=on_event,
                        request_timeout=2.0)
        node.start()
        self.addCleanup(node.stop)
        return node

    def test_seeder_killed_mid_transfer_other_seeder_finishes(self):
        src = self.make_file("talk.mp4", 12 * CHUNK)
        seeders = {}
        for name in ("a", "b"):
            seeders[name], file_id = self.seeder(name, src)
        events = []

        def on_event(e):
            events.append(e)
            if e["event"] == "chunk_ok" and e["held"] == 3:
                seeders[e["peer"]].kill()  # the peer we are downloading from right now
                events.append({"event": "killed", "peer": e["peer"]})

        path = self.downloader(on_event).download(file_id, workers=1, refresh_interval=0.5)

        self.assertEqual(path.read_bytes(), src.read_bytes())
        [kill] = [i for i, e in enumerate(events) if e["event"] == "killed"]
        victim = events[kill]["peer"]
        survivor = "b" if victim == "a" else "a"
        later = [e["peer"] for e in events[kill:] if e["event"] == "chunk_ok"]
        self.assertEqual(later, [survivor] * 9)  # every remaining chunk
        # The tracker still lists the dead peer (no UNREGISTER), so any attempt
        # on it must have failed as "down", never produced data.
        for e in events[kill:]:
            if e["event"] == "chunk_failed":
                self.assertEqual((e["peer"], e["reason"]), (victim, "down"))

    def test_only_seeder_killed_then_new_seeder_joins(self):
        src = self.make_file("talk.mp4", 10 * CHUNK)
        first, file_id = self.seeder("first", src)
        events = []

        def on_event(e):
            events.append(e)
            if e["event"] == "chunk_ok" and e["held"] == 4:
                first.kill()
                events.append({"event": "killed"})
                self.seeder("second", src)  # a replacement comes online

        path = self.downloader(on_event).download(file_id, workers=1, refresh_interval=0.5)

        self.assertEqual(path.read_bytes(), src.read_bytes())
        oks = [e["peer"] for e in events if e["event"] == "chunk_ok"]
        self.assertEqual(oks, ["first"] * 4 + ["second"] * 6)


class ReseedingTests(IntegrationTestCase):
    def test_downloader_becomes_seeder_after_original_leaves(self):
        src = self.make_file("course-notes.zip", 7 * CHUNK + 99)
        original, file_id = self.seeder("original", src)

        # Download without --exit: the peer keeps running and seeds what it got.
        middle = self.peer("middle", "--download", file_id[:12])
        middle.wait_for(r"download complete")
        middle.wait_for(r"seeding")
        original.kill()

        late = self.download("late", file_id)
        self.assertEqual((self.dir / "late" / "course-notes.zip").read_bytes(), src.read_bytes())
        self.assertEqual(self.chunk_sources(late), ["middle"] * 8)
        middle.wait_for(r"served chunk 7 to ")

    def test_chunks_spread_through_a_chain_of_peers(self):
        # Each new peer can download from every peer that finished before it.
        src = self.make_file("big.iso", 16 * CHUNK)
        _, file_id = self.seeder("p0", src)
        for i in range(1, 4):
            p = self.peer(f"p{i}", "--download", file_id[:12])
            p.wait_for(r"seeding")
            self.assertEqual((self.dir / f"p{i}" / "big.iso").read_bytes(), src.read_bytes())
        [entry] = self.tracker_request({"type": P.LIST_FILES})["files"]
        self.assertEqual((entry["peers"], entry["seeders"]), (4, 4))
        self.assertGreaterEqual(len(set(self.chunk_sources(p))), 2)  # p3 used several


class TrackerReapingTests(IntegrationTestCase):
    peer_timeout = 1.5  # peers heartbeat every 0.5 s

    def peer_ids(self, file_id):
        reply = self.tracker_request({"type": P.GET_PEERS, "file_id": file_id})
        return {p["peer_id"] for p in reply["peers"]}

    def test_killed_peer_is_dropped_live_peer_is_kept(self):
        src = self.make_file("a.bin", 2 * CHUNK)
        dead, file_id = self.seeder("dead", src)
        self.seeder("alive", src)
        self.assertEqual(self.peer_ids(file_id), {"dead", "alive"})

        dead.kill()
        deadline = time.monotonic() + 10
        while "dead" in self.peer_ids(file_id):
            self.assertLess(time.monotonic(), deadline, "tracker never dropped the dead peer")
            time.sleep(0.2)
        self.tracker.wait_for(r"peer dead timed out")
        time.sleep(2 * self.peer_timeout)  # well past the timeout
        self.assertEqual(self.peer_ids(file_id), {"alive"})  # heartbeats kept it

    def test_file_shows_no_peers_when_its_last_holder_dies(self):
        # The file's metadata stays on the tracker (a seeder may come back), but
        # it is listed with nobody to download from.
        src = self.make_file("a.bin", CHUNK)
        p, file_id = self.seeder("only", src)
        p.kill()
        deadline = time.monotonic() + 10
        while self.peer_ids(file_id):
            self.assertLess(time.monotonic(), deadline, "dead peer still listed")
            time.sleep(0.2)
        [entry] = self.tracker_request({"type": P.LIST_FILES})["files"]
        self.assertEqual((entry["file_id"], entry["peers"], entry["seeders"]), (file_id, 0, 0))


if __name__ == "__main__":
    unittest.main()

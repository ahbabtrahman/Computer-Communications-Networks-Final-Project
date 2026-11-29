import tempfile
import threading
import unittest
from pathlib import Path

from common import protocol as P
from peer.chunker import ChunkStore, chunk_file
from peer.client import Downloader, DownloadError
from peer.server import ChunkServer
from tracker.tracker import Tracker

CHUNK = 1000
NUM_CHUNKS = 20


def make_data(size):
    return bytes((i * 31 + i // 97) % 256 for i in range(size))


class Swarm(unittest.TestCase):
    """A real tracker plus real chunk servers on 127.0.0.1."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)
        self.tracker = Tracker("127.0.0.1", 0)
        self.tracker_addr = ("127.0.0.1", self.tracker.start())
        self.servers = []
        self.data = make_data(NUM_CHUNKS * CHUNK - 123)  # last chunk is short
        self.src = self.dir / "original.bin"
        self.src.write_bytes(self.data)
        self.file_id = chunk_file(self.src, CHUNK).file_id

    def tearDown(self):
        for s in self.servers:
            s.stop()
        self.tracker.stop()
        self._tmp.cleanup()

    def tracker_req(self, msg):
        reply, _ = P.request(*self.tracker_addr, msg)
        return reply

    def add_peer(self, name, store, **server_kwargs):
        server = ChunkServer(store, "127.0.0.1", 0, **server_kwargs)
        port = server.start()
        self.servers.append(server)
        self.assertEqual(self.tracker_req(
            {"type": P.REGISTER, "peer_id": name, "port": port})["type"], P.OK)
        return server

    def add_seeder(self, name, **server_kwargs):
        store = ChunkStore(self.dir / name)
        meta = store.add_seed_file(self.src, CHUNK)
        server = self.add_peer(name, store, **server_kwargs)
        self.assertEqual(self.tracker_req(
            {"type": P.PUBLISH, "peer_id": name, **meta.to_dict()})["type"], P.OK)
        return server

    def downloader(self, name, events=None, **kwargs):
        store = ChunkStore(self.dir / name)
        kwargs.setdefault("request_timeout", 2.0)
        kwargs.setdefault("refresh_interval", 0.5)
        dl = Downloader(store, self.tracker_addr, peer_id=name,
                        on_event=(events.append if events is not None else None), **kwargs)
        return dl, store

    def peers_holding(self, file_id):
        reply = self.tracker_req({"type": P.GET_PEERS, "file_id": file_id})
        return {p["peer_id"]: p["chunks"] for p in reply["peers"]}


class DownloadTests(Swarm):
    def test_single_seeder(self):
        server = self.add_seeder("seed")
        events = []
        dl, store = self.downloader("leech", events)
        self.add_peer("leech", store)
        out = dl.download(self.file_id, self.dir / "out.bin")

        self.assertEqual(out.read_bytes(), self.data)
        self.assertEqual(server.chunks_served, NUM_CHUNKS)
        self.assertEqual(events[0]["event"], "start")
        self.assertEqual(events[-1]["event"], "complete")
        self.assertEqual(sum(e["event"] == "chunk_ok" for e in events), NUM_CHUNKS)
        # Every chunk was announced with HAVE.
        self.assertEqual(self.peers_holding(self.file_id)["leech"], list(range(NUM_CHUNKS)))

    def test_default_output_path_uses_file_name(self):
        self.add_seeder("seed")
        dl, store = self.downloader("leech")
        out = dl.download(self.file_id)
        self.assertEqual(out, store.download_dir / "original.bin")
        self.assertEqual(out.read_bytes(), self.data)

    def test_load_spread_over_several_seeders(self):
        servers = [self.add_seeder(f"seed{i}") for i in range(3)]
        dl, _ = self.downloader("leech", workers=4)
        dl.download(self.file_id, self.dir / "out.bin")
        served = [s.chunks_served for s in servers]
        self.assertEqual(sum(served), NUM_CHUNKS)
        self.assertTrue(all(n > 0 for n in served), served)

    def test_corrupted_chunks_are_refetched_from_honest_peer(self):
        self.add_seeder("liar", corrupt_chunks=range(NUM_CHUNKS))
        self.add_seeder("honest")
        events = []
        dl, _ = self.downloader("leech", events)
        out = dl.download(self.file_id, self.dir / "out.bin")

        self.assertEqual(out.read_bytes(), self.data)
        bad = [e for e in events if e["event"] == "chunk_failed"]
        self.assertTrue(bad, "the corrupting peer was never asked")
        self.assertTrue(all(e["peer"] == "liar" and e["reason"] == "hash_mismatch" for e in bad))
        self.assertTrue(all(e["peer"] == "honest" for e in events if e["event"] == "chunk_ok"))
        # A chunk that failed its hash is never requested from the same peer twice.
        keys = [(e["peer"], e["index"]) for e in bad]
        self.assertEqual(len(keys), len(set(keys)))

    def test_seeder_disconnects_mid_transfer(self):
        doomed = self.add_seeder("doomed")
        self.add_seeder("survivor")
        events = []
        stopped = threading.Event()

        def on_event(e):
            events.append(e)
            if e["event"] == "chunk_ok" and e["held"] == 5 and not stopped.is_set():
                stopped.set()
                doomed.stop()  # crash without UNREGISTER: tracker still lists it

        dl, _ = self.downloader("leech", workers=4)
        dl.on_event = on_event
        out = dl.download(self.file_id, self.dir / "out.bin")

        self.assertTrue(stopped.is_set())
        self.assertEqual(out.read_bytes(), self.data)

    def test_resumes_partial_download(self):
        server = self.add_seeder("seed")
        events = []
        dl, store = self.downloader("leech", events)
        meta = chunk_file(self.src, CHUNK)
        store.add_download(meta)
        for i in range(0, NUM_CHUNKS, 2):  # already have the even chunks
            store.store_chunk(self.file_id, i, self.data[i * CHUNK:(i + 1) * CHUNK])
        out = dl.download(self.file_id, self.dir / "out.bin")
        self.assertEqual(out.read_bytes(), self.data)
        self.assertEqual(server.chunks_served, NUM_CHUNKS // 2)
        self.assertEqual(events[0]["have"], list(range(0, NUM_CHUNKS, 2)))
        self.assertEqual(events[0]["held"], NUM_CHUNKS // 2)

    def test_downloader_becomes_seeder(self):
        first = self.add_seeder("seed")
        dl1, store1 = self.downloader("peer1")
        self.add_peer("peer1", store1)
        dl1.download(self.file_id, self.dir / "copy1.bin")
        first.stop()
        self.tracker_req({"type": P.UNREGISTER, "peer_id": "seed"})

        dl2, _ = self.downloader("peer2")
        out = dl2.download(self.file_id, self.dir / "copy2.bin")
        self.assertEqual(out.read_bytes(), self.data)


class FailureTests(Swarm):
    def test_unknown_file(self):
        dl, _ = self.downloader("leech")
        with self.assertRaisesRegex(DownloadError, "UNKNOWN_FILE"):
            dl.download("0" * 64)

    def test_tracker_unreachable(self):
        store = ChunkStore(self.dir / "leech")
        port = self.tracker_addr[1]
        self.tracker.stop()
        dl = Downloader(store, ("127.0.0.1", port), request_timeout=2.0)
        with self.assertRaisesRegex(DownloadError, "unreachable"):
            dl.download(self.file_id)

    def test_only_corrupt_source_stalls(self):
        self.add_seeder("liar", corrupt_chunks=range(NUM_CHUNKS))
        dl, _ = self.downloader("leech", stall_timeout=1.0)
        with self.assertRaisesRegex(DownloadError, "no progress"):
            dl.download(self.file_id, self.dir / "out.bin")
        self.assertFalse((self.dir / "out.bin").exists())

    def test_cancel(self):
        self.add_seeder("liar", corrupt_chunks=range(NUM_CHUNKS))  # never finishes
        dl, _ = self.downloader("leech", stall_timeout=30.0)
        threading.Timer(0.5, dl.cancel).start()
        with self.assertRaisesRegex(DownloadError, "cancelled"):
            dl.download(self.file_id)


if __name__ == "__main__":
    unittest.main()

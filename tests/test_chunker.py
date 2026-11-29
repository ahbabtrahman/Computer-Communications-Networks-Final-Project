import hashlib
import os
import tempfile
import threading
import unittest
from pathlib import Path

from common import protocol as P
from peer.chunker import (ChunkHashError, ChunkStore, FileHashError, FileMeta,
                          chunk_file, sha256_hex)
from peer.server import ChunkServer
from tracker.tracker import Tracker

CHUNK = 1000


def make_data(size):
    return bytes((i * 7 + i // 251) % 256 for i in range(size))


class TempDirTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, name, data):
        path = self.dir / name
        path.write_bytes(data)
        return path


class ChunkFileTests(TempDirTest):
    def test_uneven_size(self):
        data = make_data(3500)
        meta = chunk_file(self.write("a.bin", data), CHUNK)
        self.assertEqual(meta.num_chunks, 4)
        self.assertEqual(meta.size, 3500)
        self.assertEqual(meta.name, "a.bin")
        self.assertEqual(meta.file_id, hashlib.sha256(data).hexdigest())
        expected = [sha256_hex(data[i:i + CHUNK]) for i in range(0, 3500, CHUNK)]
        self.assertEqual(list(meta.chunk_hashes), expected)
        self.assertEqual(meta.chunk_length(3), 500)
        self.assertEqual(meta.chunk_length(0), CHUNK)

    def test_exact_multiple(self):
        meta = chunk_file(self.write("b.bin", make_data(3000)), CHUNK)
        self.assertEqual(meta.num_chunks, 3)
        self.assertEqual(meta.chunk_length(2), CHUNK)

    def test_smaller_than_one_chunk(self):
        meta = chunk_file(self.write("c.bin", make_data(10)), CHUNK)
        self.assertEqual(meta.num_chunks, 1)
        self.assertEqual(meta.chunk_length(0), 10)

    def test_default_chunk_size(self):
        meta = chunk_file(self.write("d.bin", make_data(P.DEFAULT_CHUNK_SIZE + 1)))
        self.assertEqual(meta.chunk_size, 256 * 1024)
        self.assertEqual(meta.num_chunks, 2)

    def test_empty_file_rejected(self):
        with self.assertRaises(ValueError):
            chunk_file(self.write("e.bin", b""), CHUNK)

    def test_chunk_length_out_of_range(self):
        meta = chunk_file(self.write("f.bin", make_data(1500)), CHUNK)
        with self.assertRaises(IndexError):
            meta.chunk_length(2)


class FileMetaTests(TempDirTest):
    def setUp(self):
        super().setUp()
        self.meta = chunk_file(self.write("m.bin", make_data(2500)), CHUNK)

    def test_round_trip(self):
        self.assertEqual(FileMeta.from_dict(self.meta.to_dict()), self.meta)

    def test_accepts_tracker_file_info_with_extra_fields(self):
        d = self.meta.to_dict() | {"num_chunks": 3}
        self.assertEqual(FileMeta.from_dict(d), self.meta)

    def test_rejects_bad_metadata(self):
        good = self.meta.to_dict()
        bad_cases = [
            good | {"file_id": "../../etc"},           # used as a directory name
            good | {"file_id": "AB" * 32},              # must be lowercase hex
            good | {"size": 0},
            good | {"size": True},
            good | {"chunk_size": -1},
            good | {"chunk_hashes": good["chunk_hashes"][:-1]},
            good | {"chunk_hashes": ["xyz"] * 3},
            {k: v for k, v in good.items() if k != "name"},
        ]
        for d in bad_cases:
            with self.subTest(d=d), self.assertRaises(ValueError):
                FileMeta.from_dict(d)

    def test_safe_name(self):
        for name, expected in [("movie.mp4", "movie.mp4"), ("../../evil.txt", "evil.txt"),
                               ("C:\\x\\y.bin", "y.bin"), ("..", self.meta.file_id[:16])]:
            meta = FileMeta(self.meta.file_id, name, 1, 1, ("0" * 64,))
            self.assertEqual(meta.safe_name, expected)


class SeedStoreTests(TempDirTest):
    def setUp(self):
        super().setUp()
        self.data = make_data(3500)
        self.store = ChunkStore(self.dir / "downloads")
        self.meta = self.store.add_seed_file(self.write("s.bin", self.data), CHUNK)
        self.fid = self.meta.file_id

    def test_holds_every_chunk(self):
        self.assertEqual(self.store.chunk_indices(self.fid), [0, 1, 2, 3])
        self.assertTrue(self.store.is_complete(self.fid))
        self.assertEqual(self.store.missing_chunks(self.fid), [])

    def test_reads_chunks_from_original_file(self):
        for i in range(4):
            self.assertEqual(self.store.read_chunk(self.fid, i),
                             self.data[i * CHUNK:(i + 1) * CHUNK])
        self.assertFalse((self.dir / "downloads").exists())  # nothing copied

    def test_unknown_file_or_chunk(self):
        self.assertFalse(self.store.has_chunk("0" * 64, 0))
        self.assertFalse(self.store.has_chunk(self.fid, 4))
        self.assertEqual(self.store.chunk_indices("0" * 64), [])
        with self.assertRaises(KeyError):
            self.store.read_chunk(self.fid, 4)


class DownloadStoreTests(TempDirTest):
    def setUp(self):
        super().setUp()
        self.data = make_data(3500)
        self.meta = chunk_file(self.write("src.bin", self.data), CHUNK)
        self.fid = self.meta.file_id
        self.store = ChunkStore(self.dir / "downloads")
        self.store.add_download(self.meta)

    def chunk(self, i):
        return self.data[i * CHUNK:(i + 1) * CHUNK]

    def test_file_ids(self):
        self.assertEqual(self.store.file_ids(), [self.fid])
        self.assertEqual(ChunkStore(self.dir / "empty").file_ids(), [])

    def test_starts_empty(self):
        self.assertEqual(self.store.chunk_indices(self.fid), [])
        self.assertEqual(self.store.missing_chunks(self.fid), [0, 1, 2, 3])
        self.assertFalse(self.store.is_complete(self.fid))

    def test_store_and_read_back(self):
        self.assertTrue(self.store.store_chunk(self.fid, 2, self.chunk(2)))
        self.assertTrue(self.store.has_chunk(self.fid, 2))
        self.assertEqual(self.store.read_chunk(self.fid, 2), self.chunk(2))
        self.assertTrue((self.dir / "downloads" / self.fid / "2.chunk").exists())

    def test_duplicate_store_returns_false(self):
        self.store.store_chunk(self.fid, 0, self.chunk(0))
        self.assertFalse(self.store.store_chunk(self.fid, 0, self.chunk(0)))

    def test_corrupted_chunk_rejected(self):
        bad = bytes([self.chunk(1)[0] ^ 0xFF]) + self.chunk(1)[1:]
        with self.assertRaises(ChunkHashError):
            self.store.store_chunk(self.fid, 1, bad)
        self.assertFalse(self.store.has_chunk(self.fid, 1))
        self.assertFalse((self.dir / "downloads" / self.fid / "1.chunk").exists())

    def test_wrong_index_or_file(self):
        with self.assertRaises(IndexError):
            self.store.store_chunk(self.fid, 4, b"x")
        with self.assertRaises(KeyError):
            self.store.store_chunk("0" * 64, 0, b"x")

    def test_conflicting_metadata_rejected(self):
        other = FileMeta(self.fid, "other", 1, 1, ("0" * 64,))
        with self.assertRaises(ValueError):
            self.store.add_download(other)
        self.store.add_download(self.meta)  # same metadata again is fine

    def test_assemble(self):
        for i in (3, 1, 0, 2):  # arrival order doesn't matter
            self.store.store_chunk(self.fid, i, self.chunk(i))
        out = self.store.assemble(self.fid, self.dir / "out" / "copy.bin")
        self.assertEqual(out.read_bytes(), self.data)
        self.assertFalse(out.with_name("copy.bin.part").exists())

    def test_assemble_incomplete(self):
        self.store.store_chunk(self.fid, 0, self.chunk(0))
        with self.assertRaises(ValueError):
            self.store.assemble(self.fid, self.dir / "copy.bin")
        self.assertFalse((self.dir / "copy.bin").exists())

    def test_assemble_detects_tampered_chunk_file(self):
        for i in range(4):
            self.store.store_chunk(self.fid, i, self.chunk(i))
        (self.dir / "downloads" / self.fid / "1.chunk").write_bytes(b"tampered")
        with self.assertRaises(FileHashError):
            self.store.assemble(self.fid, self.dir / "copy.bin")
        self.assertFalse((self.dir / "copy.bin").exists())
        self.assertFalse((self.dir / "copy.bin.part").exists())

    def test_concurrent_stores(self):
        errors, saved = [], []
        start = threading.Barrier(16)

        def worker(i):
            try:
                start.wait()  # release all threads at once to maximise overlap
                if self.store.store_chunk(self.fid, i, self.chunk(i)):
                    saved.append(i)
            except Exception as e:  # pragma: no cover - reported below
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(i % 4,)) for i in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(sorted(saved), [0, 1, 2, 3])  # each chunk saved exactly once
        self.assertTrue(self.store.is_complete(self.fid))
        for i in range(4):
            self.assertEqual(self.store.read_chunk(self.fid, i), self.chunk(i))
        leftovers = [p for p in os.listdir(self.dir / "downloads" / self.fid)
                     if p.endswith(".part")]
        self.assertEqual(leftovers, [])


class IntegrationWithServersTests(TempDirTest):
    """The store plugs into the existing ChunkServer and tracker unchanged."""

    def test_chunk_server_serves_from_store(self):
        data = make_data(2500)
        store = ChunkStore(self.dir / "downloads")
        meta = store.add_seed_file(self.write("x.bin", data), CHUNK)
        server = ChunkServer(store, "127.0.0.1", 0)
        port = server.start()
        try:
            reply, payload = P.request("127.0.0.1", port, {
                "type": P.GET_CHUNK, "file_id": meta.file_id, "index": 2})
            self.assertEqual(reply["type"], P.CHUNK)
            self.assertEqual(payload, data[2000:])
            reply, _ = P.request("127.0.0.1", port, {
                "type": P.GET_BITFIELD, "file_id": meta.file_id})
            self.assertEqual(reply["chunks"], [0, 1, 2])
        finally:
            server.stop()

    def test_tracker_accepts_published_metadata(self):
        meta = chunk_file(self.write("y.bin", make_data(2500)), CHUNK)
        tracker = Tracker("127.0.0.1", 0)
        port = tracker.start()
        try:
            P.request("127.0.0.1", port, {"type": P.REGISTER, "peer_id": "seed", "port": 7001})
            reply, _ = P.request("127.0.0.1", port,
                                 {"type": P.PUBLISH, "peer_id": "seed", **meta.to_dict()})
            self.assertEqual(reply["type"], P.OK)
            reply, _ = P.request("127.0.0.1", port,
                                 {"type": P.GET_FILE_INFO, "file_id": meta.file_id})
            self.assertEqual(FileMeta.from_dict(reply["file"]), meta)
        finally:
            tracker.stop()


if __name__ == "__main__":
    unittest.main()

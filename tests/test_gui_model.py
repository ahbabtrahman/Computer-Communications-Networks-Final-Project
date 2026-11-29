import unittest

from gui.model import ACTIVE, DONE, FAILED, MISSING, TransferState, human_size


def start(n=4, have=()):
    return {"event": "start", "file_id": "f" * 64, "name": "a.bin", "size": 4000,
            "num_chunks": n, "held": len(have), "have": list(have)}


class TransferStateTests(unittest.TestCase):
    def setUp(self):
        self.s = TransferState()

    def test_initial(self):
        self.assertFalse(self.s.active)
        self.assertEqual(self.s.fraction, 0.0)

    def test_start(self):
        self.assertTrue(self.s.apply(start(4, have=[1, 3])))
        self.assertEqual(self.s.chunks, [MISSING, DONE, MISSING, DONE])
        self.assertEqual(self.s.fraction, 0.5)
        self.assertTrue(self.s.active)
        self.assertEqual(self.s.name, "a.bin")

    def test_chunk_lifecycle(self):
        self.s.apply(start())
        self.s.apply({"event": "chunk_start", "index": 0, "peer": "p"})
        self.assertEqual(self.s.chunks[0], ACTIVE)
        self.s.apply({"event": "chunk_failed", "index": 0, "peer": "p", "reason": "hash_mismatch"})
        self.assertEqual(self.s.chunks[0], FAILED)
        self.assertEqual(self.s.failures, 1)
        self.s.apply({"event": "chunk_start", "index": 0, "peer": "q"})
        self.assertEqual(self.s.chunks[0], ACTIVE)
        self.s.apply({"event": "chunk_ok", "index": 0, "peer": "q", "held": 1, "num_chunks": 4})
        self.assertEqual(self.s.chunks[0], DONE)
        self.assertEqual(self.s.done_count, 1)

    def test_done_chunk_is_never_downgraded(self):
        self.s.apply(start())
        self.s.apply({"event": "chunk_ok", "index": 2})
        self.assertFalse(self.s.apply({"event": "chunk_start", "index": 2}))
        self.s.apply({"event": "chunk_failed", "index": 2, "reason": "busy"})
        self.assertEqual(self.s.chunks[2], DONE)

    def test_out_of_range_index_ignored(self):
        self.s.apply(start())
        self.assertFalse(self.s.apply({"event": "chunk_ok", "index": 99}))
        self.assertFalse(self.s.apply({"event": "chunk_start", "index": -1}))

    def test_complete(self):
        self.s.apply(start())
        self.s.apply({"event": "complete", "file_id": "f" * 64, "path": "downloads/a.bin"})
        self.assertFalse(self.s.active)
        self.assertEqual(self.s.complete_path, "downloads/a.bin")

    def test_restart_resets_download_but_keeps_upload_totals(self):
        self.s.apply({"event": "served", "index": 0, "peer": "x", "bytes": 100})
        self.s.apply(start())
        self.s.apply({"event": "chunk_failed", "index": 0, "reason": "down"})
        self.s.apply(start(2))
        self.assertEqual(self.s.chunks, [MISSING, MISSING])
        self.assertEqual(self.s.failures, 0)
        self.assertEqual((self.s.uploaded_chunks, self.s.uploaded_bytes), (1, 100))

    def test_peers_and_unknown_events(self):
        self.assertTrue(self.s.apply({"event": "peers", "count": 3}))
        self.assertEqual(self.s.peer_count, 3)
        self.assertFalse(self.s.apply({"event": "something_new"}))


class HumanSizeTests(unittest.TestCase):
    def test_units(self):
        self.assertEqual(human_size(512), "512 B")
        self.assertEqual(human_size(1536), "1.5 KB")
        self.assertEqual(human_size(5 * 1024 * 1024), "5.0 MB")
        self.assertEqual(human_size(3 * 1024 ** 4), "3072.0 GB")


if __name__ == "__main__":
    unittest.main()

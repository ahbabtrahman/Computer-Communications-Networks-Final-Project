import hashlib
import socket
import time
import unittest

from common import protocol as P
from peer.server import ChunkServer


class InMemoryProvider:
    """Stand-in for the real chunk storage (Jingyang's side)."""

    def __init__(self, file_id, chunks):
        self.file_id = file_id
        self.chunks = dict(enumerate(chunks))

    def has_chunk(self, file_id, index):
        return file_id == self.file_id and index in self.chunks

    def read_chunk(self, file_id, index):
        return self.chunks[index]

    def chunk_indices(self, file_id):
        return list(self.chunks) if file_id == self.file_id else []


CHUNKS = [bytes([i]) * 4096 for i in range(4)]
FILE_ID = "f" * 64


class ChunkServerTests(unittest.TestCase):
    def setUp(self):
        self.events = []
        self.server = ChunkServer(InMemoryProvider(FILE_ID, CHUNKS), "127.0.0.1", 0,
                                  on_event=self.events.append, corrupt_chunks=[2])
        self.port = self.server.start()

    def tearDown(self):
        self.server.stop()

    def get(self, index, file_id=FILE_ID):
        return P.request("127.0.0.1", self.port,
                         {"type": P.GET_CHUNK, "file_id": file_id, "index": index})

    def test_serves_chunk_bytes(self):
        reply, data = self.get(1)
        self.assertEqual(reply["type"], P.CHUNK)
        self.assertEqual(reply["index"], 1)
        self.assertEqual(data, CHUNKS[1])
        self.assertEqual(self.server.chunks_served, 1)
        self.assertEqual(self.events[0]["event"], "served")

    def test_missing_chunk_not_found(self):
        reply, data = self.get(9)
        self.assertEqual(reply["code"], P.E_NOT_FOUND)
        self.assertEqual(data, b"")

    def test_unknown_file_not_found(self):
        reply, _ = self.get(0, file_id="other")
        self.assertEqual(reply["code"], P.E_NOT_FOUND)

    def test_corrupt_injection_fails_hash_check(self):
        with self.assertLogs("peer.server", "WARNING"):  # also keeps test output clean
            _, data = self.get(2)
        self.assertEqual(len(data), len(CHUNKS[2]))
        self.assertNotEqual(hashlib.sha256(data).digest(), hashlib.sha256(CHUNKS[2]).digest())

    def test_bitfield(self):
        reply, _ = P.request("127.0.0.1", self.port, {"type": P.GET_BITFIELD, "file_id": FILE_ID})
        self.assertEqual(reply["chunks"], [0, 1, 2, 3])

    def test_bad_request(self):
        reply, _ = P.request("127.0.0.1", self.port, {"type": P.GET_CHUNK, "index": "zero"})
        self.assertEqual(reply["code"], P.E_BAD_REQUEST)

    def test_many_chunks_on_one_connection(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=2) as s:
            for i in (0, 1, 3):
                P.send_message(s, {"type": P.GET_CHUNK, "file_id": FILE_ID, "index": i})
                reply, data = P.recv_message(s)
                self.assertEqual(data, CHUNKS[i])

    def test_connection_limit_returns_busy(self):
        self.server.stop()
        self.server = ChunkServer(InMemoryProvider(FILE_ID, CHUNKS), "127.0.0.1", 0,
                                  max_connections=1)
        port = self.server.start()
        held = socket.create_connection(("127.0.0.1", port), timeout=2)
        try:
            time.sleep(0.1)  # let the server accept the first connection
            reply, _ = P.request("127.0.0.1", port,
                                 {"type": P.GET_CHUNK, "file_id": FILE_ID, "index": 0})
            self.assertEqual(reply["code"], P.E_BUSY)
        finally:
            held.close()

    def test_client_disconnect_mid_request_does_not_crash_server(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=2) as s:
            s.sendall(P.encode_message({"type": P.GET_CHUNK, "file_id": FILE_ID, "index": 0})[:6])
        reply, data = self.get(0)
        self.assertEqual(data, CHUNKS[0])


if __name__ == "__main__":
    unittest.main()

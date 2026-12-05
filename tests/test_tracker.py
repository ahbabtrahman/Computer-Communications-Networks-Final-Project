import hashlib
import socket
import threading
import time
import unittest

from common import protocol as P
from tracker.tracker import Tracker


def fake_file(size=1000, chunk_size=300):
    data = bytes(i % 251 for i in range(size))
    chunks = [data[i:i + chunk_size] for i in range(0, size, chunk_size)]
    return {
        "file_id": hashlib.sha256(data).hexdigest(),
        "name": "test.bin",
        "size": size,
        "chunk_size": chunk_size,
        "chunk_hashes": [hashlib.sha256(c).hexdigest() for c in chunks],
    }


class TrackerTests(unittest.TestCase):
    def setUp(self):
        self.tracker = Tracker("127.0.0.1", 0, peer_timeout=30)
        self.port = self.tracker.start()

    def tearDown(self):
        self.tracker.stop()

    def req(self, msg):
        reply, _ = P.request("127.0.0.1", self.port, msg)
        return reply

    def register(self, peer_id, port):
        reply = self.req({"type": P.REGISTER, "peer_id": peer_id, "port": port})
        self.assertEqual(reply["type"], P.OK, reply)
        return reply

    # -------------------------------------------------------------- registration
    def test_register_uses_observed_address(self):
        reply = self.register("p1", 7001)
        self.assertEqual(reply["host"], "127.0.0.1")
        self.assertIn("p1", self.tracker.peers)

    def test_register_rejects_bad_port(self):
        reply = self.req({"type": P.REGISTER, "peer_id": "p1", "port": 70000})
        self.assertEqual(reply["code"], P.E_BAD_REQUEST)

    def test_unregistered_peer_cannot_publish(self):
        reply = self.req({"type": P.PUBLISH, "peer_id": "ghost", **fake_file()})
        self.assertEqual(reply["code"], P.E_UNKNOWN_PEER)

    def test_unknown_message_type(self):
        reply = self.req({"type": "DANCE"})
        self.assertEqual(reply["code"], P.E_UNKNOWN_TYPE)

    # -------------------------------------------------------------- publish/peers
    def test_publish_then_get_peers_and_info(self):
        meta = fake_file()
        self.register("seed", 7001)
        self.register("leech", 7002)
        reply = self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})
        self.assertEqual(reply["num_chunks"], 4)

        info = self.req({"type": P.GET_FILE_INFO, "file_id": meta["file_id"]})
        self.assertEqual(info["file"]["chunk_hashes"], meta["chunk_hashes"])

        peers = self.req({"type": P.GET_PEERS, "file_id": meta["file_id"], "peer_id": "leech"})
        self.assertEqual(peers["peers"], [
            {"peer_id": "seed", "host": "127.0.0.1", "port": 7001, "chunks": [0, 1, 2, 3]}])

        files = self.req({"type": P.LIST_FILES})["files"]
        self.assertEqual(files[0]["seeders"], 1)

    def test_get_peers_excludes_requester(self):
        meta = fake_file()
        self.register("seed", 7001)
        self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})
        peers = self.req({"type": P.GET_PEERS, "file_id": meta["file_id"], "peer_id": "seed"})
        self.assertEqual(peers["peers"], [])

    def test_publish_wrong_hash_count(self):
        meta = fake_file()
        meta["chunk_hashes"] = meta["chunk_hashes"][:2]
        self.register("seed", 7001)
        reply = self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})
        self.assertEqual(reply["code"], P.E_BAD_REQUEST)

    def test_republish_conflict(self):
        meta = fake_file()
        self.register("seed", 7001)
        self.assertEqual(self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})["type"], P.OK)
        self.assertEqual(self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})["type"], P.OK)
        meta["name"] = "other.bin"
        reply = self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})
        self.assertEqual(reply["code"], P.E_CONFLICT)

    def test_have_updates_availability(self):
        meta = fake_file()
        self.register("seed", 7001)
        self.register("leech", 7002)
        self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})
        self.assertEqual(self.req({"type": P.HAVE, "peer_id": "leech",
                                   "file_id": meta["file_id"], "chunks": [0, 2]})["held"], 2)
        self.req({"type": P.HAVE, "peer_id": "leech", "file_id": meta["file_id"], "chunks": [3]})
        peers = self.req({"type": P.GET_PEERS, "file_id": meta["file_id"]})["peers"]
        leech = next(p for p in peers if p["peer_id"] == "leech")
        self.assertEqual(leech["chunks"], [0, 2, 3])

    def test_have_rejects_out_of_range_chunk(self):
        meta = fake_file()
        self.register("seed", 7001)
        self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})
        reply = self.req({"type": P.HAVE, "peer_id": "seed",
                          "file_id": meta["file_id"], "chunks": [99]})
        self.assertEqual(reply["code"], P.E_BAD_REQUEST)

    def test_have_unknown_file(self):
        self.register("p1", 7001)
        reply = self.req({"type": P.HAVE, "peer_id": "p1", "file_id": "nope", "chunks": [0]})
        self.assertEqual(reply["code"], P.E_UNKNOWN_FILE)

    # -------------------------------------------------------------- departures
    def test_unregister_removes_availability(self):
        meta = fake_file()
        self.register("seed", 7001)
        self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})
        self.req({"type": P.UNREGISTER, "peer_id": "seed"})
        peers = self.req({"type": P.GET_PEERS, "file_id": meta["file_id"]})["peers"]
        self.assertEqual(peers, [])

    def test_silent_peer_is_reaped(self):
        self.tracker.peer_timeout = 0.2
        meta = fake_file()
        self.register("seed", 7001)
        self.req({"type": P.PUBLISH, "peer_id": "seed", **meta})
        time.sleep(0.3)
        self.assertEqual(self.tracker.reap_dead_peers(), ["seed"])
        peers = self.req({"type": P.GET_PEERS, "file_id": meta["file_id"]})["peers"]
        self.assertEqual(peers, [])

    def test_heartbeat_keeps_peer_alive(self):
        self.tracker.peer_timeout = 0.3
        self.register("p1", 7001)
        for _ in range(3):
            time.sleep(0.15)
            self.assertEqual(self.req({"type": P.HEARTBEAT, "peer_id": "p1"})["type"], P.OK)
        self.assertEqual(self.tracker.reap_dead_peers(), [])

    # -------------------------------------------------------------- transport
    def test_persistent_connection_multiple_requests(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=2) as s:
            for i in range(5):
                P.send_message(s, {"type": P.REGISTER, "peer_id": f"p{i}", "port": 7000 + i})
                self.assertEqual(P.recv_message(s)[0]["type"], P.OK)
        self.assertEqual(len(self.tracker.peers), 5)

    def test_garbage_bytes_get_error_and_close(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=2) as s:
            s.sendall(b"\x00\x00\x00\x05hello")
            reply, _ = P.recv_message(s)
            self.assertEqual(reply["code"], P.E_BAD_REQUEST)
        # tracker still works afterwards
        self.register("p1", 7001)

    def test_concurrent_clients(self):
        errors = []

        def worker(n):
            try:
                self.register(f"peer{n}", 8000 + n)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(n,)) for n in range(30)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(self.tracker.peers), 30)


class PortTests(unittest.TestCase):
    def test_second_tracker_on_same_port_fails(self):
        first = Tracker("127.0.0.1", 0)
        port = first.start()
        self.addCleanup(first.stop)
        with self.assertRaises(OSError):
            Tracker("127.0.0.1", port).start()
        # The first tracker is unaffected.
        reply, _ = P.request("127.0.0.1", port, {"type": P.LIST_FILES})
        self.assertEqual(reply["type"], P.FILES)

    def test_restart_on_same_port(self):
        first = Tracker("127.0.0.1", 0)
        port = first.start()
        P.request("127.0.0.1", port, {"type": P.LIST_FILES})  # leave a closed connection behind
        first.stop()
        second = Tracker("127.0.0.1", port)
        self.assertEqual(second.start(), port)
        self.addCleanup(second.stop)


if __name__ == "__main__":
    unittest.main()

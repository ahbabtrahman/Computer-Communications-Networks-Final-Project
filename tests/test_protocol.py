import socket
import struct
import threading
import unittest

from common import protocol as P


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.a, self.b = socket.socketpair()
        self.a.settimeout(2)
        self.b.settimeout(2)

    def tearDown(self):
        self.a.close()
        self.b.close()

    def test_round_trip_header_only(self):
        P.send_message(self.a, {"type": P.GET_PEERS, "file_id": "abc"})
        msg, payload = P.recv_message(self.b)
        self.assertEqual(msg["type"], P.GET_PEERS)
        self.assertEqual(msg["file_id"], "abc")
        self.assertEqual(msg["v"], P.PROTOCOL_VERSION)
        self.assertNotIn("payload_len", msg)
        self.assertEqual(payload, b"")

    def test_round_trip_with_binary_payload(self):
        data = bytes(range(256)) * 1000  # bigger than the socket buffer, so send concurrently
        sender = threading.Thread(target=P.send_message,
                                  args=(self.a, {"type": P.CHUNK, "index": 3}, data))
        sender.start()
        msg, payload = P.recv_message(self.b)
        sender.join()
        self.assertEqual(msg["payload_len"], len(data))
        self.assertEqual(payload, data)

    def test_back_to_back_frames_stay_separate(self):
        P.send_message(self.a, {"type": "A"}, b"xyz")
        P.send_message(self.a, {"type": "B"})
        self.assertEqual(P.recv_message(self.b), ({"type": "A", "v": 1, "payload_len": 3}, b"xyz"))
        self.assertEqual(P.recv_message(self.b)[0]["type"], "B")

    def test_clean_close_raises_connection_closed(self):
        self.a.close()
        with self.assertRaises(P.ConnectionClosed):
            P.recv_message(self.b)

    def test_close_mid_frame_is_protocol_error(self):
        frame = P.encode_message({"type": P.CHUNK}, b"0123456789")
        self.a.sendall(frame[:-4])
        self.a.close()
        with self.assertRaises(P.ProtocolError):
            P.recv_message(self.b)

    def test_rejects_bad_json(self):
        self.a.sendall(struct.pack("!I", 5) + b"{oops")
        with self.assertRaises(P.ProtocolError):
            P.recv_message(self.b)

    def test_rejects_oversized_header_length(self):
        self.a.sendall(struct.pack("!I", P.MAX_HEADER_BYTES + 1))
        with self.assertRaises(P.ProtocolError):
            P.recv_message(self.b)

    def test_rejects_missing_type(self):
        with self.assertRaises(P.ProtocolError):
            P.encode_message({"file_id": "x"})


if __name__ == "__main__":
    unittest.main()

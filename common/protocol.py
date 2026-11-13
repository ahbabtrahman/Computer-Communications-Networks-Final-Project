"""Wire protocol shared by the tracker, the peer chunk server and the peer client.

Every message on the wire is one *frame*:

    +----------------------+---------------------------+------------------------+
    | header_len (4 bytes) | header (header_len bytes) | payload (payload_len)  |
    | unsigned, big-endian | UTF-8 JSON object         | raw bytes, optional    |
    +----------------------+---------------------------+------------------------+

The JSON header always has a "type" field and a "v" (protocol version) field.
If the header has "payload_len" > 0, exactly that many raw bytes follow it.
Only CHUNK replies carry a payload today. See PROTOCOL.md for every message.
"""

from __future__ import annotations

import json
import socket
import struct

PROTOCOL_VERSION = 1

HEADER_LEN_FORMAT = "!I"  # network byte order, unsigned 32-bit
HEADER_LEN_SIZE = struct.calcsize(HEADER_LEN_FORMAT)
MAX_HEADER_BYTES = 1 << 20  # 1 MiB of JSON is far more than any message needs
MAX_PAYLOAD_BYTES = 16 << 20  # 16 MiB, well above the default chunk size

DEFAULT_TRACKER_PORT = 6881
DEFAULT_CHUNK_SIZE = 256 * 1024  # 256 KiB
DEFAULT_TIMEOUT = 5.0  # seconds, for client-side requests

# --- Message types: peer -> tracker -------------------------------------------
REGISTER = "REGISTER"
UNREGISTER = "UNREGISTER"
HEARTBEAT = "HEARTBEAT"
PUBLISH = "PUBLISH"
HAVE = "HAVE"
LIST_FILES = "LIST_FILES"
GET_FILE_INFO = "GET_FILE_INFO"
GET_PEERS = "GET_PEERS"

# --- Message types: tracker -> peer -------------------------------------------
OK = "OK"
FILES = "FILES"
FILE_INFO = "FILE_INFO"
PEERS = "PEERS"

# --- Message types: peer <-> peer ---------------------------------------------
GET_CHUNK = "GET_CHUNK"
CHUNK = "CHUNK"
GET_BITFIELD = "GET_BITFIELD"
BITFIELD = "BITFIELD"

# --- Shared --------------------------------------------------------------------
ERROR = "ERROR"

# --- Error codes (the "code" field of an ERROR message) ------------------------
E_BAD_REQUEST = "BAD_REQUEST"
E_UNKNOWN_TYPE = "UNKNOWN_TYPE"
E_UNKNOWN_PEER = "UNKNOWN_PEER"
E_UNKNOWN_FILE = "UNKNOWN_FILE"
E_CONFLICT = "CONFLICT"
E_NOT_FOUND = "NOT_FOUND"
E_BUSY = "BUSY"
E_INTERNAL = "INTERNAL"


class ProtocolError(Exception):
    """The other side sent bytes that do not form a valid frame."""


class ConnectionClosed(ConnectionError):
    """The other side closed the connection cleanly between frames."""


def encode_message(msg: dict, payload: bytes = b"") -> bytes:
    """Serialize a header dict (plus optional payload) into one frame."""
    if not isinstance(msg, dict) or not isinstance(msg.get("type"), str):
        raise ProtocolError("message must be a dict with a string 'type'")
    if len(payload) > MAX_PAYLOAD_BYTES:
        raise ProtocolError(f"payload too large: {len(payload)} bytes")

    header_dict = dict(msg)
    header_dict.setdefault("v", PROTOCOL_VERSION)
    if payload:
        header_dict["payload_len"] = len(payload)
    else:
        header_dict.pop("payload_len", None)

    header = json.dumps(header_dict, separators=(",", ":")).encode("utf-8")
    if len(header) > MAX_HEADER_BYTES:
        raise ProtocolError(f"header too large: {len(header)} bytes")
    return struct.pack(HEADER_LEN_FORMAT, len(header)) + header + payload


def recv_exact(sock: socket.socket, n: int) -> bytes:
    """Read exactly n bytes. TCP is a byte stream, so one recv() may return less."""
    buf = bytearray()
    while len(buf) < n:
        part = sock.recv(n - len(buf))
        if not part:
            if not buf:
                raise ConnectionClosed("peer closed the connection")
            raise ProtocolError(f"connection closed mid-frame ({len(buf)}/{n} bytes)")
        buf += part
    return bytes(buf)


def recv_message(sock: socket.socket) -> tuple[dict, bytes]:
    """Read one frame. Returns (header_dict, payload_bytes).

    Raises ConnectionClosed if the peer closed cleanly before a new frame,
    ProtocolError if the bytes received are malformed.
    """
    (header_len,) = struct.unpack(HEADER_LEN_FORMAT, recv_exact(sock, HEADER_LEN_SIZE))
    if header_len == 0 or header_len > MAX_HEADER_BYTES:
        raise ProtocolError(f"invalid header length {header_len}")

    try:
        header = recv_exact(sock, header_len)
    except ConnectionClosed as exc:  # closed after the length prefix: that's mid-frame
        raise ProtocolError("connection closed mid-frame") from exc
    try:
        msg = json.loads(header.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"header is not valid JSON: {exc}") from exc
    if not isinstance(msg, dict) or not isinstance(msg.get("type"), str):
        raise ProtocolError("header must be a JSON object with a string 'type'")

    payload_len = msg.get("payload_len", 0)
    if not isinstance(payload_len, int) or isinstance(payload_len, bool) \
            or not 0 <= payload_len <= MAX_PAYLOAD_BYTES:
        raise ProtocolError(f"invalid payload_len {payload_len!r}")

    payload = b""
    if payload_len:
        try:
            payload = recv_exact(sock, payload_len)
        except ConnectionClosed as exc:
            raise ProtocolError("connection closed mid-payload") from exc
    return msg, payload


def send_message(sock: socket.socket, msg: dict, payload: bytes = b"") -> None:
    sock.sendall(encode_message(msg, payload))


def make_error(code: str, message: str, **extra) -> dict:
    return {"type": ERROR, "code": code, "message": message, **extra}


def request(host: str, port: int, msg: dict, payload: bytes = b"",
            timeout: float = DEFAULT_TIMEOUT) -> tuple[dict, bytes]:
    """One-shot helper: connect, send one message, read one reply, close."""
    with socket.create_connection((host, port), timeout=timeout) as sock:
        send_message(sock, msg, payload)
        return recv_message(sock)

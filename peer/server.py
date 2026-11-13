"""Peer chunk server: the "serving side" of every peer.

Listens for GET_CHUNK / GET_BITFIELD requests from other peers and answers from
whatever local chunk storage it is given. It never decides *what* to download;
that's the client side (peer/client.py).

Storage is pluggable: anything with the three ChunkProvider methods works.
Jingyang's chunker / download manager is expected to provide it.
"""

from __future__ import annotations

import logging
import threading
from typing import Callable, Iterable, Protocol

from common import protocol as P
from common.tcp_server import ThreadedServer

log = logging.getLogger("peer.server")


class ChunkProvider(Protocol):
    def has_chunk(self, file_id: str, index: int) -> bool: ...
    def read_chunk(self, file_id: str, index: int) -> bytes: ...
    def chunk_indices(self, file_id: str) -> Iterable[int]: ...


class ChunkServer(ThreadedServer):
    """Serves chunks to other peers.

    on_event: optional callback for the GUI, called as on_event(dict) after each
        request, e.g. {"event": "served", "peer": "1.2.3.4:5555", "file_id": ..., "index": 3,
        "bytes": 262144}. It runs on a server thread, so a Tkinter GUI should hand it
        to the main loop (e.g. with a queue.Queue polled via root.after).
    corrupt_chunks: chunk indices to deliberately corrupt before sending. Testing
        only: lets the demo show the downloader's hash check rejecting bad data.
    """

    def __init__(self, provider: ChunkProvider, host: str = "0.0.0.0", port: int = 0,
                 on_event: Callable[[dict], None] | None = None,
                 corrupt_chunks: Iterable[int] = (), **kwargs):
        super().__init__(host, port, name="chunk-server", **kwargs)
        self.provider = provider
        self.on_event = on_event
        self.corrupt_chunks = set(corrupt_chunks)

        self._stats_lock = threading.Lock()
        self.chunks_served = 0
        self.bytes_served = 0

    def handle_message(self, msg, payload, addr):
        mtype = msg["type"]
        if mtype == P.GET_CHUNK:
            return self._on_get_chunk(msg, addr)
        if mtype == P.GET_BITFIELD:
            return self._on_get_bitfield(msg)
        return P.make_error(P.E_UNKNOWN_TYPE, f"unknown message type {mtype!r}"), b""

    def _on_get_chunk(self, msg, addr):
        file_id = msg.get("file_id")
        index = msg.get("index")
        if not isinstance(file_id, str) or not isinstance(index, int) or isinstance(index, bool):
            return P.make_error(P.E_BAD_REQUEST, "GET_CHUNK needs 'file_id' (str) and 'index' (int)"), b""
        if not self.provider.has_chunk(file_id, index):
            return P.make_error(P.E_NOT_FOUND, f"chunk {index} not held",
                                file_id=file_id, index=index), b""

        data = self.provider.read_chunk(file_id, index)
        if index in self.corrupt_chunks and data:
            data = bytes([data[0] ^ 0xFF]) + data[1:]  # flip one byte
            log.warning("sending deliberately corrupted chunk %d", index)

        with self._stats_lock:
            self.chunks_served += 1
            self.bytes_served += len(data)
        self._emit({"event": "served", "peer": f"{addr[0]}:{addr[1]}",
                    "file_id": file_id, "index": index, "bytes": len(data)})
        return {"type": P.CHUNK, "file_id": file_id, "index": index}, data

    def _on_get_bitfield(self, msg):
        file_id = msg.get("file_id")
        if not isinstance(file_id, str):
            return P.make_error(P.E_BAD_REQUEST, "GET_BITFIELD needs 'file_id' (str)"), b""
        chunks = sorted(self.provider.chunk_indices(file_id))
        return {"type": P.BITFIELD, "file_id": file_id, "chunks": chunks}, b""

    def _emit(self, event: dict) -> None:
        if self.on_event is None:
            return
        try:
            self.on_event(event)
        except Exception:
            log.exception("on_event callback failed")

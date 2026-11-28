"""A complete peer: chunk storage + chunk server + tracker registration.

PeerNode ties the pieces together:
  - ChunkStore (peer/chunker.py) holds the chunks this peer has;
  - ChunkServer (peer/server.py) serves them to other peers;
  - the tracker is told who we are (REGISTER) and when we leave (UNREGISTER).
"""

from __future__ import annotations

import logging
import uuid
from pathlib import Path
from typing import Callable, Iterable

from common import protocol as P
from peer.chunker import ChunkStore
from peer.server import ChunkServer

log = logging.getLogger("peer.node")


class TrackerError(Exception):
    """The tracker could not be reached or replied with ERROR."""

    def __init__(self, message: str, code: str | None = None):
        super().__init__(message)
        self.code = code


class PeerNode:
    def __init__(self, tracker: tuple[str, int], peer_id: str | None = None,
                 host: str = "0.0.0.0", port: int = 0, advertise_host: str | None = None,
                 download_dir: str | Path = "downloads",
                 on_event: Callable[[dict], None] | None = None,
                 corrupt_chunks: Iterable[int] = (),
                 request_timeout: float = P.DEFAULT_TIMEOUT):
        """
        tracker: (host, port) of the tracker.
        host, port: where our chunk server listens (port 0 = any free port).
        advertise_host: address other peers should use to reach us. None lets the
            tracker use the source address it sees, which is right on a LAN.
        on_event: optional callback for the GUI; receives chunk-server and download
            events on worker threads (see peer/server.py and peer/client.py).
        corrupt_chunks: chunk indices the server corrupts on purpose (demo only).
        """
        self.tracker = tracker
        self.peer_id = peer_id or f"peer-{uuid.uuid4().hex[:8]}"
        self.advertise_host = advertise_host
        self.on_event = on_event
        self.request_timeout = request_timeout
        self.store = ChunkStore(download_dir)
        self.server = ChunkServer(self.store, host, port, on_event=on_event,
                                  corrupt_chunks=corrupt_chunks)
        self.port: int | None = None
        self.heartbeat_interval: float | None = None

    # ---- lifecycle ----

    def start(self) -> int:
        """Start serving and register with the tracker. Returns our chunk-server port."""
        self.port = self.server.start()
        try:
            self._register()
        except Exception:
            self.server.stop()
            raise
        log.info("%s serving on port %d", self.peer_id, self.port)
        return self.port

    def stop(self) -> None:
        """Unregister (best effort) and stop serving."""
        try:
            self.tracker_request({"type": P.UNREGISTER, "peer_id": self.peer_id})
        except TrackerError as e:
            log.warning("UNREGISTER failed: %s", e)
        self.server.stop()

    def __enter__(self) -> PeerNode:
        self.start()
        return self

    def __exit__(self, *exc) -> None:
        self.stop()

    # ---- tracker ----

    def tracker_request(self, msg: dict) -> dict:
        """One request to the tracker. Network failures and ERROR replies raise TrackerError."""
        try:
            reply, _ = P.request(*self.tracker, msg, timeout=self.request_timeout)
        except (OSError, P.ProtocolError) as e:
            raise TrackerError(f"tracker {self.tracker[0]}:{self.tracker[1]} "
                               f"unreachable: {e}") from None
        if reply.get("type") == P.ERROR:
            raise TrackerError(f"tracker error {reply.get('code')}: {reply.get('message')}",
                               reply.get("code"))
        return reply

    def _register(self) -> None:
        msg = {"type": P.REGISTER, "peer_id": self.peer_id, "port": self.port}
        if self.advertise_host:
            msg["host"] = self.advertise_host
        reply = self.tracker_request(msg)
        self.heartbeat_interval = float(reply.get("heartbeat_interval", 10.0))

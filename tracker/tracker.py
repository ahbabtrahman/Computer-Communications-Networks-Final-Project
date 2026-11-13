"""Tracker server: knows which peers exist, which files exist, and who holds which chunks.

The tracker never stores or relays file data. It only answers "who has what",
so peers can then connect to each other directly.

Run:  python -m tracker.tracker --port 6881
"""

from __future__ import annotations

import argparse
import logging
import math
import threading
import time
from dataclasses import dataclass, field

from common import protocol as P
from common.tcp_server import ThreadedServer

log = logging.getLogger("tracker")


@dataclass
class PeerRecord:
    peer_id: str
    host: str
    port: int
    last_seen: float = field(default_factory=time.monotonic)


class BadRequest(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _require(msg: dict, key: str, typ, *, allow_empty: bool = False):
    value = msg.get(key)
    if typ is int and isinstance(value, bool):  # bool is a subclass of int in Python
        value = None
    if not isinstance(value, typ) or (not allow_empty and value in ("", [])):
        raise BadRequest(P.E_BAD_REQUEST, f"missing or invalid field '{key}'")
    return value


class Tracker(ThreadedServer):
    def __init__(self, host: str = "0.0.0.0", port: int = P.DEFAULT_TRACKER_PORT,
                 peer_timeout: float = 30.0, **kwargs):
        super().__init__(host, port, name="tracker", **kwargs)
        self.peer_timeout = peer_timeout

        self._lock = threading.Lock()
        self.peers: dict[str, PeerRecord] = {}
        self.files: dict[str, dict] = {}                         # file_id -> metadata
        self.availability: dict[str, dict[str, set[int]]] = {}   # file_id -> peer_id -> chunks

        self._handlers = {
            P.REGISTER: self._on_register,
            P.UNREGISTER: self._on_unregister,
            P.HEARTBEAT: self._on_heartbeat,
            P.PUBLISH: self._on_publish,
            P.HAVE: self._on_have,
            P.LIST_FILES: self._on_list_files,
            P.GET_FILE_INFO: self._on_get_file_info,
            P.GET_PEERS: self._on_get_peers,
        }
        self._reaper: threading.Thread | None = None

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> int:
        port = super().start()
        self._reaper = threading.Thread(target=self._reap_loop, name="tracker-reaper",
                                        daemon=True)
        self._reaper.start()
        return port

    def _reap_loop(self) -> None:
        interval = max(0.05, self.peer_timeout / 3)
        while not self._stopping.wait(interval):
            self.reap_dead_peers()

    def reap_dead_peers(self) -> list[str]:
        """Drop peers that haven't been heard from within peer_timeout."""
        now = time.monotonic()
        with self._lock:
            dead = [pid for pid, rec in self.peers.items()
                    if now - rec.last_seen > self.peer_timeout]
            for pid in dead:
                self._remove_peer_locked(pid)
        for pid in dead:
            log.info("peer %s timed out, removed", pid)
        return dead

    def _remove_peer_locked(self, peer_id: str) -> None:
        self.peers.pop(peer_id, None)
        for holders in self.availability.values():
            holders.pop(peer_id, None)

    # ------------------------------------------------------------------ dispatch
    def handle_message(self, msg, payload, addr):
        handler = self._handlers.get(msg["type"])
        if handler is None:
            return P.make_error(P.E_UNKNOWN_TYPE, f"unknown message type {msg['type']!r}"), b""
        try:
            return handler(msg, addr), b""
        except BadRequest as exc:
            return P.make_error(exc.code, str(exc)), b""

    def _touch_locked(self, peer_id: str) -> PeerRecord:
        rec = self.peers.get(peer_id)
        if rec is None:
            raise BadRequest(P.E_UNKNOWN_PEER, f"peer {peer_id!r} is not registered")
        rec.last_seen = time.monotonic()
        return rec

    def _file_locked(self, file_id: str) -> dict:
        meta = self.files.get(file_id)
        if meta is None:
            raise BadRequest(P.E_UNKNOWN_FILE, f"unknown file {file_id!r}")
        return meta

    # ------------------------------------------------------------------ handlers
    def _on_register(self, msg, addr):
        peer_id = _require(msg, "peer_id", str)
        port = _require(msg, "port", int)
        if not 1 <= port <= 65535:
            raise BadRequest(P.E_BAD_REQUEST, "port must be 1-65535")
        # Default to the address we actually see the peer connecting from.
        host = msg.get("host") or addr[0]
        with self._lock:
            self.peers[peer_id] = PeerRecord(peer_id, host, port)
        log.info("registered %s at %s:%d", peer_id, host, port)
        return {"type": P.OK, "peer_id": peer_id, "host": host, "port": port,
                "heartbeat_interval": self.peer_timeout / 3}

    def _on_unregister(self, msg, addr):
        peer_id = _require(msg, "peer_id", str)
        with self._lock:
            self._touch_locked(peer_id)
            self._remove_peer_locked(peer_id)
        log.info("unregistered %s", peer_id)
        return {"type": P.OK}

    def _on_heartbeat(self, msg, addr):
        peer_id = _require(msg, "peer_id", str)
        with self._lock:
            self._touch_locked(peer_id)
        return {"type": P.OK}

    def _on_publish(self, msg, addr):
        peer_id = _require(msg, "peer_id", str)
        file_id = _require(msg, "file_id", str)
        name = _require(msg, "name", str)
        size = _require(msg, "size", int)
        chunk_size = _require(msg, "chunk_size", int)
        hashes = _require(msg, "chunk_hashes", list)

        if size <= 0 or chunk_size <= 0:
            raise BadRequest(P.E_BAD_REQUEST, "size and chunk_size must be positive")
        expected = math.ceil(size / chunk_size)
        if len(hashes) != expected or not all(isinstance(h, str) and h for h in hashes):
            raise BadRequest(P.E_BAD_REQUEST,
                             f"expected {expected} chunk hashes, got {len(hashes)}")

        meta = {"file_id": file_id, "name": name, "size": size,
                "chunk_size": chunk_size, "num_chunks": expected,
                "chunk_hashes": hashes}
        with self._lock:
            self._touch_locked(peer_id)
            existing = self.files.get(file_id)
            if existing is not None and existing != meta:
                raise BadRequest(P.E_CONFLICT,
                                 f"file {file_id!r} already published with different metadata")
            self.files[file_id] = meta
            # The publisher is the original seeder, so it holds every chunk.
            self.availability.setdefault(file_id, {})[peer_id] = set(range(expected))
        log.info("%s published %s (%s, %d chunks)", peer_id, name, file_id[:12], expected)
        return {"type": P.OK, "file_id": file_id, "num_chunks": expected}

    def _on_have(self, msg, addr):
        peer_id = _require(msg, "peer_id", str)
        file_id = _require(msg, "file_id", str)
        chunks = _require(msg, "chunks", list)
        with self._lock:
            self._touch_locked(peer_id)
            meta = self._file_locked(file_id)
            n = meta["num_chunks"]
            if not all(isinstance(c, int) and not isinstance(c, bool) and 0 <= c < n
                       for c in chunks):
                raise BadRequest(P.E_BAD_REQUEST, f"chunk indices must be ints in [0, {n})")
            held = self.availability.setdefault(file_id, {}).setdefault(peer_id, set())
            held.update(chunks)
            count = len(held)
        return {"type": P.OK, "file_id": file_id, "held": count}

    def _on_list_files(self, msg, addr):
        with self._lock:
            files = []
            for fid, meta in self.files.items():
                holders = self.availability.get(fid, {})
                files.append({
                    "file_id": fid, "name": meta["name"], "size": meta["size"],
                    "chunk_size": meta["chunk_size"], "num_chunks": meta["num_chunks"],
                    "peers": sum(1 for c in holders.values() if c),
                    "seeders": sum(1 for c in holders.values() if len(c) == meta["num_chunks"]),
                })
        return {"type": P.FILES, "files": files}

    def _on_get_file_info(self, msg, addr):
        file_id = _require(msg, "file_id", str)
        with self._lock:
            meta = dict(self._file_locked(file_id))
        return {"type": P.FILE_INFO, "file": meta}

    def _on_get_peers(self, msg, addr):
        file_id = _require(msg, "file_id", str)
        requester = msg.get("peer_id")
        with self._lock:
            if isinstance(requester, str) and requester in self.peers:
                self.peers[requester].last_seen = time.monotonic()
            self._file_locked(file_id)
            peers = []
            for pid, chunks in self.availability.get(file_id, {}).items():
                rec = self.peers.get(pid)
                if pid == requester or rec is None or not chunks:
                    continue
                peers.append({"peer_id": pid, "host": rec.host, "port": rec.port,
                              "chunks": sorted(chunks)})
        return {"type": P.PEERS, "file_id": file_id, "peers": peers}


def main() -> None:
    parser = argparse.ArgumentParser(description="P2P file-sharing tracker")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=P.DEFAULT_TRACKER_PORT)
    parser.add_argument("--peer-timeout", type=float, default=30.0,
                        help="seconds of silence before a peer is dropped")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(name)s %(levelname)s: %(message)s")
    tracker = Tracker(args.host, args.port, peer_timeout=args.peer_timeout)
    tracker.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        tracker.stop()


if __name__ == "__main__":
    main()

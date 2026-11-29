"""Download client: the "downloading side" of every peer (PROTOCOL.md section 7).

Downloader.download(file_id):
  1. GET_FILE_INFO from the tracker -> the chunk hashes.
  2. GET_PEERS, repeated every few seconds -> who holds which chunks.
  3. Worker threads fetch missing chunks in parallel with GET_CHUNK:
     - chunk choice: rarest first (fewest usable holders), random tie-break;
     - peer choice: the usable holder with the fewest requests in flight.
     Each chunk is verified by ChunkStore.store_chunk before it is kept, then
     announced to the tracker with HAVE.
  4. Failures never stop the download; the chunk goes back in the queue:
     - hash mismatch      -> never ask that peer for that chunk again
     - NOT_FOUND / error  -> skip that peer for that chunk until the next GET_PEERS
     - BUSY               -> skip that peer for a short back-off
     - timeout / refused / dropped connection -> treat the peer as down for a while
  5. When every chunk is held: reassemble and check the whole-file SHA-256.

Progress is reported through on_event(dict), called from worker threads. A GUI
must hand these events to its own main loop (e.g. queue.Queue + root.after).
"""

from __future__ import annotations

import logging
import random
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from common import protocol as P
from peer.chunker import ChunkHashError, ChunkStore, FileMeta

log = logging.getLogger("peer.client")


class DownloadError(Exception):
    """The download cannot finish (tracker unreachable, no sources, stalled, cancelled)."""


@dataclass(frozen=True)
class PeerInfo:
    peer_id: str
    host: str
    port: int
    chunks: frozenset[int]


# Failure kinds returned by _fetch, and how long each one benches a peer.
_HASH, _NOT_FOUND, _BUSY, _DOWN, _BAD_REPLY = "hash_mismatch", "not_found", "busy", "down", "bad_reply"


class Downloader:
    def __init__(self, store: ChunkStore, tracker: tuple[str, int], peer_id: str | None = None,
                 on_event: Callable[[dict], None] | None = None, workers: int = 4,
                 refresh_interval: float = 3.0, stall_timeout: float = 60.0,
                 request_timeout: float = P.DEFAULT_TIMEOUT,
                 busy_backoff: float = 1.0, down_backoff: float = 10.0):
        """
        store: where chunks are verified and saved (shared with the ChunkServer, so
            downloaded chunks are served to others straight away).
        tracker: (host, port) of the tracker.
        peer_id: our registered id. Used to exclude ourselves from GET_PEERS and to
            send HAVE. None = download without announcing (pure leecher).
        """
        if workers < 1:
            raise ValueError("workers must be at least 1")
        self.store = store
        self.tracker = tracker
        self.peer_id = peer_id
        self.on_event = on_event
        self.workers = workers
        self.refresh_interval = refresh_interval
        self.stall_timeout = stall_timeout
        self.request_timeout = request_timeout
        self.busy_backoff = busy_backoff
        self.down_backoff = down_backoff

        self._cond = threading.Condition()
        self._cancelled = threading.Event()
        self._rng = random.Random()
        self._reset_state()

    # ---- public API ----

    def download(self, file_id: str, out_path: str | Path | None = None) -> Path:
        """Download file_id, reassemble it and return the output path.

        out_path defaults to <store.download_dir>/<file name>. Blocks until done;
        raises DownloadError on failure. One download per Downloader at a time.
        """
        self._reset_state()
        meta = self._get_file_info(file_id)
        self.store.add_download(meta)
        with self._cond:
            self._file_id = file_id
            self._missing = set(self.store.missing_chunks(file_id))
        total = meta.num_chunks
        have = sorted(set(range(total)) - self._missing)
        self._emit({"event": "start", "file_id": file_id, "name": meta.name,
                    "size": meta.size, "num_chunks": total,
                    "held": len(have), "have": have})

        threads = [threading.Thread(target=self._worker, name=f"download-{i}", daemon=True)
                   for i in range(self.workers)]
        for t in threads:
            t.start()
        try:
            self._coordinate(file_id)
        finally:
            with self._cond:
                self._finished = True
                self._cond.notify_all()
            for t in threads:
                t.join()

        out = Path(out_path) if out_path else self.store.download_dir / meta.safe_name
        path = self.store.assemble(file_id, out)
        self._emit({"event": "complete", "file_id": file_id, "path": str(path)})
        return path

    def cancel(self) -> None:
        """Stop a running download(); it raises DownloadError("cancelled")."""
        self._cancelled.set()
        with self._cond:
            self._cond.notify_all()

    # ---- coordinator (the thread that called download) ----

    def _coordinate(self, file_id: str) -> None:
        """Refresh the peer list until all chunks are held; detect stalls."""
        next_refresh = 0.0
        while True:
            if time.monotonic() >= next_refresh:
                self._refresh_peers(file_id)  # socket I/O, outside the lock
                next_refresh = time.monotonic() + self.refresh_interval

            with self._cond:
                if not self._missing:
                    return
                if self._cancelled.is_set():
                    raise DownloadError("cancelled")
                idle = time.monotonic() - self._last_progress
                if idle > self.stall_timeout:
                    raise DownloadError(
                        f"no progress for {idle:.0f} s; {len(self._missing)} chunks have "
                        f"no working source")
                if self._want_refresh:
                    self._want_refresh = False
                    # Workers ran out of options: ask again soon, but not in a tight loop.
                    next_refresh = min(next_refresh, self._last_refresh + 1.0)
                self._cond.wait(timeout=max(0.05, min(0.5, next_refresh - time.monotonic())))

    def _refresh_peers(self, file_id: str) -> None:
        try:
            reply = self._tracker_request({"type": P.GET_PEERS, "file_id": file_id,
                                           **({"peer_id": self.peer_id} if self.peer_id else {})})
            peers = {}
            for p in reply.get("peers", []):
                try:
                    peers[p["peer_id"]] = PeerInfo(p["peer_id"], p["host"], int(p["port"]),
                                                   frozenset(int(c) for c in p["chunks"]))
                except (KeyError, TypeError, ValueError):
                    log.warning("ignoring malformed peer entry %r", p)
        except DownloadError as e:
            log.warning("peer refresh failed: %s", e)
            return
        with self._cond:
            self._peers = peers
            self._last_refresh = time.monotonic()
            self._skip_until_refresh.clear()  # a peer may have the chunk now
            self._cond.notify_all()
        self._emit({"event": "peers", "file_id": file_id, "count": len(peers)})

    # ---- workers ----

    def _worker(self) -> None:
        while True:
            task = self._next_task()
            if task is None:
                return
            index, peer = task
            self._emit({"event": "chunk_start", "index": index, "peer": peer.peer_id})
            failure, data = self._fetch(peer, index)
            if failure is None:
                try:
                    self.store.store_chunk(self._file_id, index, data)
                except ChunkHashError:
                    failure = _HASH
                except OSError as e:  # disk problem: retry later, don't blame the peer
                    log.error("could not save chunk %d: %s", index, e)
                    failure = "io_error"
            self._finish(index, peer, failure, len(data))
            if failure is None:
                self._announce(index)

    def _next_task(self) -> tuple[int, PeerInfo] | None:
        with self._cond:
            while True:
                if self._finished or self._cancelled.is_set() or not self._missing:
                    return None
                task = self._pick_locked()
                if task is not None:
                    index, peer = task
                    self._in_flight.add(index)
                    self._load[peer.peer_id] = self._load.get(peer.peer_id, 0) + 1
                    return task
                if not self._in_flight:
                    self._want_refresh = True  # nothing to do and nothing pending
                    self._cond.notify_all()
                self._cond.wait(timeout=0.5)

    def _pick_locked(self) -> tuple[int, PeerInfo] | None:
        """Rarest missing chunk with a usable source, and that source's least-busy peer."""
        now = time.monotonic()
        live = [p for p in self._peers.values() if self._benched_until.get(p.peer_id, 0) <= now]
        best = None  # (holder_count, tie_break, index, holders)
        for index in self._missing - self._in_flight:
            holders = [p for p in live if index in p.chunks
                       and (p.peer_id, index) not in self._never
                       and (p.peer_id, index) not in self._skip_until_refresh]
            if holders:
                key = (len(holders), self._rng.random())
                if best is None or key < best[0]:
                    best = (key, index, holders)
        if best is None:
            return None
        _, index, holders = best
        peer = min(holders, key=lambda p: (self._load.get(p.peer_id, 0), self._rng.random()))
        return index, peer

    def _finish(self, index: int, peer: PeerInfo, failure: str | None, nbytes: int) -> None:
        with self._cond:
            self._in_flight.discard(index)
            self._load[peer.peer_id] -= 1
            if failure is None or self.store.has_chunk(self._file_id, index):
                self._missing.discard(index)
                self._last_progress = time.monotonic()
                held = self.meta_chunks - len(self._missing)
            else:
                key = (peer.peer_id, index)
                if failure == _HASH:
                    self._never.add(key)
                elif failure == _BUSY:
                    self._benched_until[peer.peer_id] = time.monotonic() + self.busy_backoff
                elif failure == _DOWN:
                    self._benched_until[peer.peer_id] = time.monotonic() + self.down_backoff
                else:
                    self._skip_until_refresh.add(key)
            self._cond.notify_all()
        if failure is None:
            self._emit({"event": "chunk_ok", "index": index, "peer": peer.peer_id,
                        "bytes": nbytes, "held": held, "num_chunks": self.meta_chunks})
        else:
            log.info("chunk %d from %s failed: %s", index, peer.peer_id, failure)
            self._emit({"event": "chunk_failed", "index": index, "peer": peer.peer_id,
                        "reason": failure})

    # ---- network helpers (never called with the lock held) ----

    def _fetch(self, peer: PeerInfo, index: int) -> tuple[str | None, bytes]:
        try:
            reply, data = P.request(peer.host, peer.port,
                                    {"type": P.GET_CHUNK, "file_id": self._file_id,
                                     "index": index}, timeout=self.request_timeout)
        except (OSError, P.ProtocolError) as e:
            log.info("peer %s unreachable: %s", peer.peer_id, e)
            return _DOWN, b""
        if reply.get("type") == P.ERROR:
            code = reply.get("code")
            return (_BUSY if code == P.E_BUSY else
                    _NOT_FOUND if code == P.E_NOT_FOUND else _BAD_REPLY), b""
        if reply.get("type") != P.CHUNK or reply.get("index") != index:
            return _BAD_REPLY, b""
        return None, data

    def _announce(self, index: int) -> None:
        if not self.peer_id:
            return
        try:
            self._tracker_request({"type": P.HAVE, "peer_id": self.peer_id,
                                   "file_id": self._file_id, "chunks": [index]})
        except DownloadError as e:
            log.warning("HAVE for chunk %d failed: %s", index, e)

    def _get_file_info(self, file_id: str) -> FileMeta:
        reply = self._tracker_request({"type": P.GET_FILE_INFO, "file_id": file_id})
        try:
            meta = FileMeta.from_dict(reply.get("file"))
        except ValueError as e:
            raise DownloadError(f"tracker sent invalid file metadata: {e}") from None
        if meta.file_id != file_id:
            raise DownloadError("tracker returned metadata for a different file")
        self.meta_chunks = meta.num_chunks
        return meta

    def _tracker_request(self, msg: dict) -> dict:
        """Send one request to the tracker. ERROR replies and network failures
        become DownloadError."""
        try:
            reply, _ = P.request(*self.tracker, msg, timeout=self.request_timeout)
        except (OSError, P.ProtocolError) as e:
            raise DownloadError(f"tracker {self.tracker[0]}:{self.tracker[1]} "
                                f"unreachable: {e}") from None
        if reply.get("type") == P.ERROR:
            raise DownloadError(f"tracker error {reply.get('code')}: {reply.get('message')}")
        return reply

    # ---- misc ----

    def _reset_state(self) -> None:
        self._cancelled.clear()
        self._file_id: str = ""
        self.meta_chunks = 0
        self._missing: set[int] = set()
        self._in_flight: set[int] = set()
        self._load: dict[str, int] = {}
        self._peers: dict[str, PeerInfo] = {}
        self._never: set[tuple[str, int]] = set()            # hash mismatch
        self._skip_until_refresh: set[tuple[str, int]] = set()
        self._benched_until: dict[str, float] = {}           # busy / down peers
        self._want_refresh = False
        self._finished = False
        self._last_refresh = 0.0
        self._last_progress = time.monotonic()

    def _emit(self, event: dict) -> None:
        if self.on_event is None:
            return
        try:
            self.on_event(event)
        except Exception:
            log.exception("on_event callback failed")

"""A complete peer: chunk storage + chunk server + tracker registration.

PeerNode ties the pieces together:
  - ChunkStore (peer/chunker.py) holds the chunks this peer has;
  - ChunkServer (peer/server.py) serves them to other peers;
  - Downloader (peer/client.py) fetches files from other peers;
  - the tracker is told who we are (REGISTER), what we share (PUBLISH) and
    when we leave (UNREGISTER).
"""

from __future__ import annotations

import logging
import threading
import uuid
from pathlib import Path
from typing import Callable, Iterable

from common import protocol as P
from peer.chunker import ChunkStore, FileMeta
from peer.client import Downloader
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
                 request_timeout: float = P.DEFAULT_TIMEOUT,
                 heartbeat_interval: float | None = None):
        """
        tracker: (host, port) of the tracker.
        host, port: where our chunk server listens (port 0 = any free port).
        advertise_host: address other peers should use to reach us. None lets the
            tracker use the source address it sees, which is right on a LAN.
        on_event: optional callback for the GUI; receives chunk-server and download
            events on worker threads (see peer/server.py and peer/client.py).
        corrupt_chunks: chunk indices the server corrupts on purpose (demo only).
        heartbeat_interval: seconds between HEARTBEATs. None = use the interval the
            tracker returns from REGISTER.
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
        self.heartbeat_interval: float | None = heartbeat_interval
        self._heartbeat_override = heartbeat_interval is not None
        self._stopping = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._published: dict[str, FileMeta] = {}  # files we seed, by file_id
        self._downloads: set[Downloader] = set()

    # ---- lifecycle ----

    def start(self) -> int:
        """Start serving and register with the tracker. Returns our chunk-server port."""
        self.port = self.server.start()
        try:
            self._register()
        except Exception:
            self.server.stop()
            raise
        self._stopping.clear()
        self._heartbeat_thread = threading.Thread(target=self._heartbeat_loop,
                                                  name=f"{self.peer_id}-heartbeat", daemon=True)
        self._heartbeat_thread.start()
        log.info("%s serving on port %d", self.peer_id, self.port)
        return self.port

    def stop(self) -> None:
        """Stop heartbeats, unregister (best effort) and stop serving.
        Does nothing if the node is not running (never started, or already stopped)."""
        if self._heartbeat_thread is None:
            return
        self._stopping.set()
        self._heartbeat_thread.join()
        self._heartbeat_thread = None
        try:
            self.tracker_request({"type": P.UNREGISTER, "peer_id": self.peer_id})
        except TrackerError as e:
            if e.code != P.E_UNKNOWN_PEER:  # already forgotten = already unregistered
                log.warning("UNREGISTER failed: %s", e)
        self.server.stop()

    def __enter__(self) -> PeerNode:
        self.start()
        return self

    def __exit__(self, *exc) -> None:
        self.stop()

    # ---- sharing and downloading ----

    def share(self, path: str | Path, chunk_size: int = P.DEFAULT_CHUNK_SIZE) -> FileMeta:
        """Chunk a local file and PUBLISH it. We become its seeder."""
        meta = self.store.add_seed_file(path, chunk_size)
        self.tracker_request({"type": P.PUBLISH, "peer_id": self.peer_id, **meta.to_dict()})
        with self._lock:
            self._published[meta.file_id] = meta
        log.info("sharing %s as %s", meta.name, meta.file_id)
        return meta

    def list_files(self) -> list[dict]:
        """Files known to the tracker (LIST_FILES entries)."""
        return self.tracker_request({"type": P.LIST_FILES}).get("files", [])

    def download(self, file_id: str, out_path: str | Path | None = None,
                 workers: int = 4, **downloader_kwargs) -> Path:
        """Download a file (blocking). While it runs and afterwards, the chunks we
        hold are served to other peers. Raises DownloadError on failure."""
        dl = Downloader(self.store, self.tracker, peer_id=self.peer_id,
                        on_event=self.on_event, workers=workers,
                        request_timeout=self.request_timeout, **downloader_kwargs)
        with self._lock:
            self._downloads.add(dl)
        try:
            return dl.download(file_id, out_path)
        finally:
            with self._lock:
                self._downloads.discard(dl)

    def cancel_downloads(self) -> None:
        """Cancel every running download(); each raises DownloadError("cancelled")."""
        with self._lock:
            running = list(self._downloads)
        for dl in running:
            dl.cancel()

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
        if not self._heartbeat_override:
            self.heartbeat_interval = float(reply.get("heartbeat_interval", 10.0))

    def _heartbeat_loop(self) -> None:
        """Keep the tracker from timing us out. If the tracker has forgotten us
        (it restarted, or we were silent too long), register again and re-announce."""
        while not self._stopping.wait(self.heartbeat_interval):
            try:
                self.tracker_request({"type": P.HEARTBEAT, "peer_id": self.peer_id})
            except TrackerError as e:
                if e.code != P.E_UNKNOWN_PEER:
                    log.warning("heartbeat failed: %s", e)
                    continue
                log.warning("tracker forgot %s; registering again", self.peer_id)
                try:
                    self._register()
                    self._reannounce()
                except TrackerError as e2:
                    log.warning("re-register failed: %s", e2)

    def _reannounce(self) -> None:
        """Tell the tracker again what we hold: complete files via PUBLISH (which also
        restores their metadata if the tracker lost it), partial ones via HAVE."""
        partial = []
        for file_id in self.store.file_ids():
            meta = self.store.meta(file_id)
            if self.store.is_complete(file_id):
                self.tracker_request({"type": P.PUBLISH, "peer_id": self.peer_id,
                                      **meta.to_dict()})
            else:
                partial.append(file_id)
        for file_id in partial:
            chunks = self.store.chunk_indices(file_id)
            if not chunks:
                continue
            try:
                self.tracker_request({"type": P.HAVE, "peer_id": self.peer_id,
                                      "file_id": file_id, "chunks": chunks})
            except TrackerError as e:  # e.g. nobody has re-published the file yet
                log.info("HAVE for %s not accepted: %s", file_id[:12], e)


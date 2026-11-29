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


# ---- command line: python -m peer.node ----

def parse_address(text: str, default_port: int = P.DEFAULT_TRACKER_PORT) -> tuple[str, int]:
    """"host:port" or "host" -> (host, port)."""
    host, sep, port = text.rpartition(":")
    if not sep:
        return text, default_port
    if not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise ValueError(f"invalid address {text!r}; expected host:port")
    return host, int(port)


def parse_indices(text: str) -> list[int]:
    """"1,3, 5" -> [1, 3, 5]."""
    try:
        return [int(part) for part in text.split(",") if part.strip()]
    except ValueError:
        raise ValueError(f"invalid chunk list {text!r}; expected e.g. 1,3,5") from None


def resolve_file_id(files: list[dict], prefix: str) -> dict:
    """Find the tracker file whose file_id starts with prefix (must be unique)."""
    prefix = prefix.lower()
    matches = [f for f in files if f["file_id"].startswith(prefix)]
    if not matches:
        raise ValueError(f"no file on the tracker matches {prefix!r}")
    if len(matches) > 1:
        raise ValueError(f"{prefix!r} matches {len(matches)} files; use more characters")
    return matches[0]


def format_event(event: dict) -> str | None:
    """One readable line for a progress event, or None to stay quiet."""
    kind = event.get("event")
    if kind == "start":
        return (f"downloading {event['name']} ({event['size']} bytes, "
                f"{event['num_chunks']} chunks, {event['held']} already held)")
    if kind == "chunk_ok":
        return (f"[{event['held']:>4}/{event['num_chunks']}] chunk {event['index']} "
                f"from {event['peer']}")
    if kind == "chunk_failed":
        return f"       chunk {event['index']} from {event['peer']} FAILED ({event['reason']})"
    if kind == "served":
        return f"served chunk {event['index']} to {event['peer']}"
    if kind == "complete":
        return f"download complete: {event['path']}"
    return None


_print_lock = threading.Lock()


def _print_event(event: dict) -> None:
    # Called from several download/server threads at once. print() writes the text
    # and the newline separately, so without the lock two lines can run together.
    line = format_event(event)
    if line:
        with _print_lock:
            print(line, flush=True)


def _print_files(files: list[dict]) -> None:
    if not files:
        print("no files on the tracker")
        return
    print(f"{'file_id':<16}  {'size':>12}  {'chunks':>6}  {'peers':>5}  {'seeders':>7}  name")
    for f in files:
        print(f"{f['file_id'][:16]}  {f['size']:>12}  {f['num_chunks']:>6}  "
              f"{f['peers']:>5}  {f['seeders']:>7}  {f['name']}")


def main(argv: list[str] | None = None, stop: threading.Event | None = None) -> int:
    """Run a peer from the command line. Returns the process exit code.

    stop: optional event that ends seeding mode (used by tests); Ctrl+C also works.
    """
    import argparse

    parser = argparse.ArgumentParser(
        prog="python -m peer.node",
        description="Run a P2P file-sharing peer: share files, download files, and serve "
                    "chunks to other peers until stopped with Ctrl+C.")
    parser.add_argument("--tracker", default=f"127.0.0.1:{P.DEFAULT_TRACKER_PORT}",
                        help="tracker address host:port (default %(default)s)")
    parser.add_argument("--host", default="0.0.0.0", help="address to listen on")
    parser.add_argument("--port", type=int, default=0,
                        help="chunk-server port (default: any free port)")
    parser.add_argument("--advertise-host",
                        help="address other peers should use to reach this peer")
    parser.add_argument("--peer-id", help="peer name shown to others (default: random)")
    parser.add_argument("--download-dir", default="downloads",
                        help="where downloads are saved (default %(default)s)")
    parser.add_argument("--share", action="append", default=[], metavar="PATH",
                        help="share a local file (repeatable)")
    parser.add_argument("--download", action="append", default=[], metavar="FILE_ID",
                        help="download a file by id or unique id prefix (repeatable)")
    parser.add_argument("--list", action="store_true", help="list files on the tracker")
    parser.add_argument("--workers", type=int, default=4,
                        help="parallel chunk downloads (default %(default)s)")
    parser.add_argument("--corrupt", default="", metavar="1,3,5",
                        help="DEMO ONLY: serve these chunk indices corrupted")
    parser.add_argument("--exit", action="store_true",
                        help="exit after sharing/downloading instead of seeding")
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING,
                        format="%(asctime)s %(name)s %(levelname)s: %(message)s")
    try:
        tracker = parse_address(args.tracker)
        corrupt = parse_indices(args.corrupt)
    except ValueError as e:
        parser.error(str(e))

    from peer.client import DownloadError

    node = PeerNode(tracker, peer_id=args.peer_id, host=args.host, port=args.port,
                    advertise_host=args.advertise_host, download_dir=args.download_dir,
                    on_event=_print_event, corrupt_chunks=corrupt)
    try:
        port = node.start()
        print(f"peer {node.peer_id} listening on port {port}, tracker {tracker[0]}:{tracker[1]}")
        if corrupt:
            print(f"WARNING: serving chunks {corrupt} corrupted (demo mode)")

        for path in args.share:
            meta = node.share(path)
            print(f"sharing {meta.name}: file_id {meta.file_id} ({meta.num_chunks} chunks)")
        if args.list:
            _print_files(node.list_files())
        for prefix in args.download:
            info = resolve_file_id(node.list_files(), prefix)
            node.download(info["file_id"], workers=args.workers)

        if args.exit or not (args.share or args.download):
            return 0
        print("seeding; press Ctrl+C to stop")
        stop = stop or threading.Event()
        while not stop.wait(0.5):  # short waits so Ctrl+C is noticed on Windows
            pass
        return 0
    except KeyboardInterrupt:
        return 0
    except (TrackerError, DownloadError, OSError, ValueError) as e:
        print(f"error: {e}")
        return 1
    finally:
        node.stop()
        print("peer stopped")


if __name__ == "__main__":
    raise SystemExit(main())

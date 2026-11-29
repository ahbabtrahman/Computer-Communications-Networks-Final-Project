"""What the GUI displays, computed from progress events. No Tk code here.

TransferState.apply(event) folds PeerNode / Downloader / ChunkServer events
(see peer/client.py and peer/server.py) into per-chunk states and counters.
The window redraws from this state, so the display logic is testable without
a screen.
"""

from __future__ import annotations

MISSING = "missing"
ACTIVE = "active"    # requested, waiting for the reply
DONE = "done"        # verified and stored
FAILED = "failed"    # last attempt failed; will be retried


class TransferState:
    def __init__(self):
        self.file_id: str | None = None
        self.name = ""
        self.size = 0
        self.chunks: list[str] = []
        self.failures = 0          # failed chunk attempts in this download
        self.complete_path: str | None = None
        self.peer_count = 0        # peers the tracker last listed for this file
        self.uploaded_chunks = 0   # served to others, across all files
        self.uploaded_bytes = 0

    # ---- derived values ----

    @property
    def num_chunks(self) -> int:
        return len(self.chunks)

    @property
    def done_count(self) -> int:
        return self.chunks.count(DONE)

    @property
    def fraction(self) -> float:
        return self.done_count / self.num_chunks if self.chunks else 0.0

    @property
    def active(self) -> bool:
        """A download has started and not completed."""
        return self.file_id is not None and self.complete_path is None

    # ---- events ----

    def apply(self, event: dict) -> bool:
        """Update from one event. Returns True if anything visible changed."""
        kind = event.get("event")
        if kind == "start":
            self.file_id = event["file_id"]
            self.name = event.get("name", "")
            self.size = event.get("size", 0)
            self.chunks = [MISSING] * event["num_chunks"]
            for i in event.get("have", []):
                self._set(i, DONE)
            self.failures = 0
            self.complete_path = None
            return True
        if kind == "chunk_start":
            return self._set(event["index"], ACTIVE, unless=DONE)
        if kind == "chunk_ok":
            return self._set(event["index"], DONE)
        if kind == "chunk_failed":
            self.failures += 1
            self._set(event["index"], FAILED, unless=DONE)
            return True
        if kind == "complete":
            self.complete_path = event.get("path")
            return True
        if kind == "peers":
            self.peer_count = event.get("count", 0)
            return True
        if kind == "served":
            self.uploaded_chunks += 1
            self.uploaded_bytes += event.get("bytes", 0)
            return True
        return False

    def _set(self, index: int, state: str, unless: str | None = None) -> bool:
        if not 0 <= index < len(self.chunks) or self.chunks[index] == unless:
            return False
        changed = self.chunks[index] != state
        self.chunks[index] = state
        return changed


def human_size(n: int) -> str:
    """1536 -> '1.5 KB'."""
    size = float(n)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{n} B"  # unreachable

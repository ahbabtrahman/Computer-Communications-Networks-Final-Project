"""File chunking, hashing and local chunk storage.

- chunk_file(path) splits a file into fixed-size chunks and computes the metadata
  that PUBLISH needs (PROTOCOL.md section 3).
- FileMeta holds that metadata, and validates copies that arrive from the network.
- ChunkStore keeps track of which chunks this peer holds, for files it seeds and
  files it is downloading. It implements the ChunkProvider interface used by
  peer.server.ChunkServer (has_chunk / read_chunk / chunk_indices).

ChunkStore is called from several threads at once (chunk server threads and
download workers), so its state is guarded by a lock. File I/O always happens
outside the lock.
"""

from __future__ import annotations

import hashlib
import logging
import math
import os
import re
import threading
from dataclasses import dataclass, field
from pathlib import Path

from common import protocol as P

log = logging.getLogger("peer.chunker")

_HEX64 = re.compile(r"[0-9a-f]{64}")
_READ_BLOCK = 1 << 20  # 1 MiB reads when hashing or copying whole files


class ChunkHashError(ValueError):
    """A chunk's data does not match its expected SHA-256."""


class FileHashError(ValueError):
    """The reassembled file does not match its file_id."""


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class FileMeta:
    file_id: str            # SHA-256 of the whole file
    name: str
    size: int
    chunk_size: int
    chunk_hashes: tuple[str, ...]

    @property
    def num_chunks(self) -> int:
        return len(self.chunk_hashes)

    @property
    def safe_name(self) -> str:
        """`name` reduced to a bare filename, safe to use as a save path."""
        base = Path(self.name.replace("\\", "/")).name
        return base if base not in ("", ".", "..") else self.file_id[:16]

    def chunk_length(self, index: int) -> int:
        if not 0 <= index < self.num_chunks:
            raise IndexError(f"chunk index {index} out of range [0, {self.num_chunks})")
        if index == self.num_chunks - 1:
            return self.size - index * self.chunk_size
        return self.chunk_size

    def to_dict(self) -> dict:
        """The fields a PUBLISH message carries (add "type" and "peer_id")."""
        return {"file_id": self.file_id, "name": self.name, "size": self.size,
                "chunk_size": self.chunk_size, "chunk_hashes": list(self.chunk_hashes)}

    @classmethod
    def from_dict(cls, d: dict) -> FileMeta:
        """Build from a FILE_INFO "file" object. Validates everything, since it
        comes off the network and file_id is later used as a directory name."""
        try:
            file_id, name = d["file_id"], d["name"]
            size, chunk_size, hashes = d["size"], d["chunk_size"], d["chunk_hashes"]
        except (KeyError, TypeError) as e:
            raise ValueError(f"file metadata missing field: {e}") from None
        if not isinstance(file_id, str) or not _HEX64.fullmatch(file_id):
            raise ValueError("file_id must be 64 lowercase hex characters")
        if not isinstance(name, str):
            raise ValueError("name must be a string")
        for key, value in (("size", size), ("chunk_size", chunk_size)):
            if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
                raise ValueError(f"{key} must be a positive integer")
        if not isinstance(hashes, list) or not all(
                isinstance(h, str) and _HEX64.fullmatch(h) for h in hashes):
            raise ValueError("chunk_hashes must be a list of SHA-256 hex strings")
        if len(hashes) != math.ceil(size / chunk_size):
            raise ValueError(f"expected {math.ceil(size / chunk_size)} chunk hashes, "
                             f"got {len(hashes)}")
        return cls(file_id, name, size, chunk_size, tuple(hashes))


def chunk_file(path: str | os.PathLike, chunk_size: int = P.DEFAULT_CHUNK_SIZE) -> FileMeta:
    """Split a file into chunks and hash them. Reads the file once."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    path = Path(path)
    whole = hashlib.sha256()
    hashes = []
    size = 0
    with open(path, "rb") as f:
        while chunk := f.read(chunk_size):
            whole.update(chunk)
            hashes.append(sha256_hex(chunk))
            size += len(chunk)
    if size == 0:
        raise ValueError(f"{path} is empty; empty files cannot be shared")
    return FileMeta(whole.hexdigest(), path.name, size, chunk_size, tuple(hashes))


@dataclass
class _Entry:
    meta: FileMeta
    seed_path: Path | None = None       # original file, when we are the seeder
    held: set[int] = field(default_factory=set)
    writing: set[int] = field(default_factory=set)  # chunks being saved right now


class ChunkStore:
    """Chunks this peer holds. Downloaded chunks are saved as
    <download_dir>/<file_id>/<index>.chunk; seeded files are read in place."""

    def __init__(self, download_dir: str | os.PathLike = "downloads"):
        self.download_dir = Path(download_dir)
        self._lock = threading.Lock()
        self._files: dict[str, _Entry] = {}

    # ---- registering files ----

    def add_seed_file(self, path: str | os.PathLike,
                      chunk_size: int = P.DEFAULT_CHUNK_SIZE) -> FileMeta:
        """Share a local file. Returns the metadata to PUBLISH."""
        meta = chunk_file(path, chunk_size)  # slow I/O, outside the lock
        with self._lock:
            entry = self._files.setdefault(meta.file_id, _Entry(meta))
            entry.seed_path = Path(path)
            entry.held = set(range(meta.num_chunks))
        log.info("seeding %s (%s, %d chunks)", meta.name, meta.file_id[:12], meta.num_chunks)
        return meta

    def add_download(self, meta: FileMeta) -> None:
        """Start tracking a file we are going to download."""
        with self._lock:
            existing = self._files.get(meta.file_id)
            if existing is None:
                self._files[meta.file_id] = _Entry(meta)
            elif existing.meta != meta:
                raise ValueError(f"file {meta.file_id[:12]} already known with different metadata")

    # ---- queries ----

    def file_ids(self) -> list[str]:
        """Every file this store knows about (seeded or being downloaded)."""
        with self._lock:
            return list(self._files)

    def meta(self, file_id: str) -> FileMeta | None:
        with self._lock:
            entry = self._files.get(file_id)
            return entry.meta if entry else None

    def has_chunk(self, file_id: str, index: int) -> bool:
        with self._lock:
            entry = self._files.get(file_id)
            return entry is not None and index in entry.held

    def chunk_indices(self, file_id: str) -> list[int]:
        with self._lock:
            entry = self._files.get(file_id)
            return sorted(entry.held) if entry else []

    def missing_chunks(self, file_id: str) -> list[int]:
        with self._lock:
            entry = self._entry_locked(file_id)
            return [i for i in range(entry.meta.num_chunks) if i not in entry.held]

    def is_complete(self, file_id: str) -> bool:
        with self._lock:
            entry = self._entry_locked(file_id)
            return len(entry.held) == entry.meta.num_chunks

    # ---- reading and writing chunks ----

    def read_chunk(self, file_id: str, index: int) -> bytes:
        with self._lock:
            entry = self._entry_locked(file_id)
            if index not in entry.held:
                raise KeyError(f"chunk {index} of {file_id[:12]} not held")
            meta, seed_path = entry.meta, entry.seed_path
        if seed_path is not None:
            with open(seed_path, "rb") as f:
                f.seek(index * meta.chunk_size)
                return f.read(meta.chunk_length(index))
        return self._chunk_path(file_id, index).read_bytes()

    def store_chunk(self, file_id: str, index: int, data: bytes) -> bool:
        """Verify and save a downloaded chunk.

        Returns True if this call saved the chunk, False if it was already held
        or another thread is saving the same (verified) chunk right now.
        Raises ChunkHashError if the data does not match the expected hash;
        nothing is saved in that case.

        Each chunk file is written at most once. Windows refuses to replace a
        file that another thread is replacing or reading ("Access is denied"),
        so concurrent writers of one chunk must not race on the same path.
        """
        with self._lock:
            entry = self._entry_locked(file_id)
            meta = entry.meta
        if not 0 <= index < meta.num_chunks:
            raise IndexError(f"chunk index {index} out of range [0, {meta.num_chunks})")
        # Verify before claiming the chunk, so bad data never blocks a good copy.
        if sha256_hex(data) != meta.chunk_hashes[index]:
            raise ChunkHashError(f"chunk {index} of {file_id[:12]} failed its SHA-256 check")

        with self._lock:
            if index in entry.held or index in entry.writing:
                return False
            entry.writing.add(index)

        path = self._chunk_path(file_id, index)
        tmp = path.with_name(path.name + ".part")
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_bytes(data)
            os.replace(tmp, path)  # atomic: a reader never sees half a chunk
        except BaseException:
            tmp.unlink(missing_ok=True)
            with self._lock:
                entry.writing.discard(index)
            raise

        with self._lock:
            entry.writing.discard(index)
            entry.held.add(index)
        return True

    def assemble(self, file_id: str, out_path: str | os.PathLike) -> Path:
        """Join all chunks into out_path and check the whole-file SHA-256.

        Raises FileHashError (and leaves nothing at out_path) on a mismatch.
        """
        with self._lock:
            entry = self._entry_locked(file_id)
            if len(entry.held) != entry.meta.num_chunks:
                missing = entry.meta.num_chunks - len(entry.held)
                raise ValueError(f"cannot assemble {file_id[:12]}: {missing} chunks missing")
            meta = entry.meta

        out_path = Path(out_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = out_path.with_name(out_path.name + ".part")
        whole = hashlib.sha256()
        with open(tmp, "wb") as out:
            for i in range(meta.num_chunks):
                data = self.read_chunk(file_id, i)
                whole.update(data)
                out.write(data)
        if whole.hexdigest() != file_id:
            tmp.unlink(missing_ok=True)
            raise FileHashError(f"reassembled file does not match file_id {file_id[:12]}")
        os.replace(tmp, out_path)
        log.info("assembled %s -> %s", file_id[:12], out_path)
        return out_path

    # ---- helpers ----

    def _entry_locked(self, file_id: str) -> _Entry:
        entry = self._files.get(file_id)
        if entry is None:
            raise KeyError(f"unknown file {file_id[:12]}")
        return entry

    def _chunk_path(self, file_id: str, index: int) -> Path:
        return self.download_dir / file_id / f"{index}.chunk"

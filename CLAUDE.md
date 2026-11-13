# CLAUDE.md

Context for Claude Code (and for humans) working in this repo.

## Project

ECSE 4670 Computer Communication Networks (RPI, Fall 2026) final project.
A simplified **peer-to-peer file sharing tool, mini BitTorrent style**:
a central tracker keeps a registry of which peers hold which chunks of a file;
peers connect directly to each other to exchange missing chunks, verify each
chunk with SHA-256, and reassemble the file locally.

- Team: **Ahbab Rahman** (Member A) and **Jingyang Li** (Member B)
- Language: **Python 3.10+, standard library only** (`socket`, `threading`, `hashlib`, `json`, `tkinter`). No pip dependencies.
- Transport: **TCP** for tracker↔peer and peer↔peer. A UDP chunk path is a *stretch goal* only.
- The wire protocol is specified in **`PROTOCOL.md`**. Read it before touching networking code.

## Ownership (keep to your side; coordinate across it)

| Area | Owner | Files |
|---|---|---|
| Protocol spec + framing | Ahbab | `PROTOCOL.md`, `common/protocol.py` |
| Threaded TCP server base | Ahbab | `common/tcp_server.py` |
| Tracker server | Ahbab | `tracker/tracker.py` |
| Peer chunk server (serving side) | Ahbab | `peer/server.py` |
| File chunking + hashing | Jingyang | `peer/chunker.py` (to be created) |
| Peer client (downloading side): tracker queries, peer selection, retries | Jingyang | `peer/client.py` (to be created) |
| Reassembly + hash verification | Jingyang | `peer/` |
| Tkinter GUI | Jingyang | `gui/` |
| Integration tests, write-up, demo | Both | `tests/`, docs |

Rules:
- **Do not change `PROTOCOL.md` or `common/protocol.py` without both teammates agreeing.** If the protocol changes, update the spec, the code and the tests in the same commit.
- Don't edit the other person's files except to fix an obvious break; mention it in the commit message.

## Integration points

- `peer.server.ChunkServer(provider, host, port, on_event=None, corrupt_chunks=())`
  - `provider` is any object with `has_chunk(file_id, index) -> bool`,
    `read_chunk(file_id, index) -> bytes`, `chunk_indices(file_id) -> iterable[int]`
    (see `ChunkProvider` in `peer/server.py`). Jingyang's storage implements this.
  - `on_event(dict)` is called on a server thread after each chunk is served. The GUI must
    marshal it to the Tk main loop (e.g. `queue.Queue` + `root.after` polling). Never touch Tk widgets from a worker thread.
  - `corrupt_chunks` flips a byte in those chunk indices. For the corrupted-chunk demo only.
- Clients use `common.protocol.request(host, port, msg)` for one-shot requests, or
  `send_message` / `recv_message` on a persistent socket.

## Commands

```bash
python -m unittest                       # run all tests (from repo root)
python -m unittest tests.test_tracker -v # one module
python -m tracker.tracker --port 6881    # run the tracker
```

Run everything from the repo root so `common`, `tracker`, `peer` import as packages.
On Windows use `python` (or `py`) in PowerShell.

## Conventions

- Tests use `unittest` (stdlib), live in `tests/`, and bind servers to `127.0.0.1` port `0` (OS-assigned) so they never collide.
- Every server-side handler validates its input and replies with `ERROR <code>` instead of raising. One bad client must never crash a server.
- Shared state in threaded servers is guarded by a lock; keep critical sections short and never do socket I/O while holding a lock.
- Use `logging`, not `print`, in library code.
- Git: work on a personal branch (`ahbab/...`, `jingyang/...`), merge to `main` via pull request. Short imperative commit messages ("Add GET_BITFIELD handler").
- Never commit downloaded or shared test files (`downloads/`, `shared/` are git-ignored).

## Status

- [x] Protocol v1 spec + framing (`common/protocol.py`) with tests
- [x] Threaded server base with connection cap and idle timeout
- [x] Tracker: REGISTER, HEARTBEAT, UNREGISTER, PUBLISH, HAVE, LIST_FILES, GET_FILE_INFO, GET_PEERS, timeout reaping
- [x] Peer chunk server: GET_CHUNK, GET_BITFIELD, BUSY limit, corruption injection, GUI event hook
- [ ] Chunker + storage (Jingyang)
- [ ] Download client (Jingyang)
- [ ] GUI (Jingyang)
- [ ] End-to-end integration tests: normal download, peer disconnect mid-transfer, corrupted chunk
- [ ] Stretch: UDP chunk path

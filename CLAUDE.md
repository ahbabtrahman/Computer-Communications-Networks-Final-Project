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
    (see `ChunkProvider` in `peer/server.py`). `peer.chunker.ChunkStore` implements this.
  - `on_event(dict)` is called on a server thread after each chunk is served. The GUI must
    marshal it to the Tk main loop (e.g. `queue.Queue` + `root.after` polling). Never touch Tk widgets from a worker thread.
  - `corrupt_chunks` flips a byte in those chunk indices. For the corrupted-chunk demo only.
- Clients use `common.protocol.request(host, port, msg)` for one-shot requests, or
  `send_message` / `recv_message` on a persistent socket.
- `peer.client.Downloader(store, tracker, peer_id, on_event=None, workers=4)`:
  `download(file_id, out_path=None) -> Path` blocks until the file is verified and
  reassembled; raises `DownloadError`. `cancel()` stops it from another thread.
  Events: `start`, `peers`, `chunk_start`, `chunk_ok`, `chunk_failed` (`reason`), `complete`.
- `peer.node.PeerNode(tracker, peer_id=None, ...)` is a whole peer (store + chunk server +
  REGISTER/heartbeat/UNREGISTER). The GUI should drive this: `start()`, `share(path)`,
  `list_files()`, `download(file_id)` (run it on a worker thread), `cancel_downloads()`,
  `stop()`. Its `on_event` receives both chunk-server and download events.
- GUI (`gui/`): `tasks.TaskRunner` runs blocking calls on worker threads and queues
  results/events; `app.App` drains the queue every 100 ms with `root.after`;
  `model.TransferState` turns events into what is drawn (testable without Tk).

## Commands

```bash
python -m unittest                       # run all tests (from repo root)
python -m unittest tests.test_tracker -v # one module
python -m unittest tests.test_integration -v  # end-to-end: real tracker/peer processes
python -m tracker.tracker --port 6881    # run the tracker

# run peers (each in its own terminal); see python -m peer.node --help
python -m peer.node --tracker 127.0.0.1:6881 --share path/to/file   # seed a file
python -m peer.node --tracker 127.0.0.1:6881 --list --exit          # list files
python -m peer.node --tracker 127.0.0.1:6881 --download <id-prefix> # download, then seed
python -m peer.node ... --share f --corrupt 0,1,2                    # corrupted-chunk demo
python -m gui.app --tracker 127.0.0.1:6881                          # GUI peer
```

Run everything from the repo root so `common`, `tracker`, `peer` import as packages.
On Windows use `python` (or `py`) in PowerShell.

## Conventions

- Tests use `unittest` (stdlib), live in `tests/`, and bind servers to `127.0.0.1` port `0` (OS-assigned) so they never collide.
- `tests/test_integration.py` runs the real command-line programs as child processes and kills them to simulate crashed peers; it matches their printed output, so keep CLI messages stable or update those tests with them.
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
- [x] Chunker + storage (`peer/chunker.py`)
- [x] Download client: rarest-first, parallel workers, retries, hash checks (`peer/client.py`)
- [x] Peer process + command line: heartbeats, re-register, share/list/download (`peer/node.py`)
- [x] GUI: connect, share, file list, download/cancel, progress bar, chunk grid, log (`gui/`)
- [x] End-to-end integration tests: normal download, peer disconnect mid-transfer, corrupted chunk, re-seeding, tracker timeouts
- [x] README (setup, one-machine and LAN usage, design, tests) and DEMO.md (demo run sheet + fallback)
- [ ] Final report, demo rehearsal on two laptops, fallback screen recording

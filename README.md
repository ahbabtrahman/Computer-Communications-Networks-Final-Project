# Mini-BitTorrent: Peer-to-Peer File Sharing

ECSE 4670 Computer Communication Networks, final project (RPI, Fall 2026).
Team: Ahbab Rahman, Jingyang Li.

A simplified BitTorrent-style file sharing tool. A central **tracker** keeps a
registry of which peers hold which chunks of each file. **Peers** split files
into 256 KiB chunks, download missing chunks directly from each other in
parallel, verify every chunk with SHA-256, and reassemble the file. A peer that
has downloaded chunks immediately serves them to others.

- Python 3.10+, **standard library only** (no `pip install` needed)
- TCP for tracker↔peer and peer↔peer traffic; wire protocol in [PROTOCOL.md](PROTOCOL.md)
- Command-line peer and a Tkinter GUI peer

```
                 +-----------+
     REGISTER,   |  tracker  |   GET_PEERS,
     PUBLISH,    +-----------+   LIST_FILES, ...
     HAVE  ...     ^   ^   ^
                   |   |   |
           +-------+   |   +-------+
           |           |           |
       +--------+  +--------+  +--------+
       | peer A |<>| peer B |<>| peer C |   GET_CHUNK / GET_BITFIELD
       +--------+  +--------+  +--------+   (direct, peer to peer)
```

## Contents

1. [Setup](#setup)
2. [Quick start (one computer)](#quick-start-one-computer)
3. [Using the GUI](#using-the-gui)
4. [Running across two computers (LAN)](#running-across-two-computers-lan)
5. [Command reference](#command-reference)
6. [How it works](#how-it-works)
7. [Tests](#tests)
8. [Project layout](#project-layout)
9. [Troubleshooting](#troubleshooting)

## Setup

1. Install Python 3.10 or newer. On Windows, the python.org installer includes Tkinter.
   On Linux you may need `sudo apt install python3-tk` for the GUI.
2. Clone the repository and open a terminal **in the repository root**. Every command
   below is run from there so that `common`, `tracker`, `peer` and `gui` import as packages.

```bash
git clone https://github.com/ahbabtrahman/Computer-Communications-Networks-Final-Project.git
cd Computer-Communications-Networks-Final-Project
python --version          # 3.10 or newer (use "py" on Windows if "python" is not found)
python -m unittest        # optional: run the test suite
```

## Quick start (one computer)

Each command runs in **its own terminal window**, all opened in the repository root.
Programs that keep running (the tracker, seeding peers) are stopped with **Ctrl+C**.

**1. Make a file to share.** The `shared/` and `downloads/` folders are ignored by git.

```bash
mkdir shared            # skip if it already exists
python -c "import os; open('shared/demo.bin', 'wb').write(os.urandom(20 * 1024 * 1024))"
```

(Any real file works too, for example `--share "C:\Users\me\Videos\lecture.mp4"`.)

**2. Terminal 1: start the tracker.**

```bash
python -m tracker.tracker --port 6881
```

**3. Terminal 2: start a seeder.**

```bash
python -m peer.node --tracker 127.0.0.1:6881 --peer-id seed1 --share shared/demo.bin
```

It prints the file's ID, e.g. `sharing demo.bin: file_id 3f9a1c... (80 chunks)`, then
`seeding; press Ctrl+C to stop`.

**4. Terminal 3: list the files on the tracker.**

```bash
python -m peer.node --tracker 127.0.0.1:6881 --list --exit
```

**5. Terminal 3: download.** Give the first few characters of the file ID from the list
(any unique prefix works).

```bash
python -m peer.node --tracker 127.0.0.1:6881 --peer-id leech1 --download-dir downloads/leech1 --download 3f9a1c
```

Each verified chunk is printed (`[  12/80] chunk 41 from seed1`). When it finishes
the file is in `downloads/leech1/demo.bin`, and the peer keeps running as a **seeder**
for the file it just downloaded. Add `--exit` to quit after downloading instead.

**6. Check the copy is identical.**

```bash
python -c "import filecmp; print(filecmp.cmp('shared/demo.bin', 'downloads/leech1/demo.bin', shallow=False))"
```

Use a different `--peer-id` and `--download-dir` for each peer you run on the same computer.

## Using the GUI

```bash
python -m gui.app --tracker 127.0.0.1:6881
```

1. Check the **Tracker** address, optionally type a **Peer name**, and click **Connect**.
   The status line shows the peer's name and chunk-server port.
2. **Share a file...** opens a file picker; the file then appears in the list.
3. The file list shows every file on the tracker with its size, chunk count, number of
   peers and number of complete seeders. It refreshes every 5 seconds (or click **Refresh**).
4. Select a file and click **Download selected**. The transfer panel shows:
   - a progress bar and `done/total chunks`
   - the **chunk grid**, one square per chunk:
     grey = missing, orange = downloading, green = verified, red = failed (will be retried)
   - how many chunks this peer has uploaded to others
5. **Cancel download** stops it; chunks already verified are kept, so downloading the
   same file again resumes where it stopped.
6. The **log** at the bottom records every event; hash mismatches are shown in red.

Files are saved in `downloads/` (change with `--download-dir`). Closing the window
unregisters the peer from the tracker.

The **Corrupt chunks** field (e.g. `0,2,4`) is for the corrupted-chunk demo only: when
filled in before Connect, this peer deliberately serves those chunks with a flipped byte.

## Running across two computers (LAN)

Both computers must be on the same network (or reachable from each other) and allowed
through the firewall.

1. **Find the tracker computer's IP address**: `ipconfig` on Windows (IPv4 Address),
   `ip addr` or `ifconfig` on Linux/macOS. Example below: `192.168.1.20`.
2. **Start the tracker** on that computer, listening on all interfaces (the default):

   ```bash
   python -m tracker.tracker --port 6881
   ```

3. **Every peer, on both computers, uses the tracker's real IP**, never `127.0.0.1`:

   ```bash
   python -m peer.node --tracker 192.168.1.20:6881 --peer-id laptopA --share shared/demo.bin
   python -m peer.node --tracker 192.168.1.20:6881 --peer-id laptopB --download 3f9a1c
   python -m gui.app   --tracker 192.168.1.20:6881
   ```

   The tracker records each peer at the address it sees the connection come from. A peer
   on the tracker's own computer that connects to `127.0.0.1` would be listed as
   `127.0.0.1`, which the other computer cannot reach. If a peer still registers with
   the wrong address (for example a computer with several network adapters), pass
   `--advertise-host <that computer's IP>`.

4. **Firewall.** The tracker listens on TCP port 6881 and each peer's chunk server on a
   random free port. When Windows asks whether to allow Python on the network, allow it
   for **private networks**. To use a fixed peer port instead, pass `--port 7001`.

Campus Wi-Fi often blocks connections between devices; a phone hotspot or a home
router is more reliable for the demo.

## Command reference

### Tracker: `python -m tracker.tracker`

| Option | Default | Meaning |
|---|---|---|
| `--host` | `0.0.0.0` | address to listen on |
| `--port` | `6881` | TCP port |
| `--peer-timeout` | `30` | seconds without a heartbeat before a peer is dropped |

### Peer: `python -m peer.node`

| Option | Default | Meaning |
|---|---|---|
| `--tracker HOST:PORT` | `127.0.0.1:6881` | tracker address |
| `--peer-id NAME` | random | name shown to other peers |
| `--share PATH` | | share a file (repeatable) |
| `--list` | | print the files on the tracker |
| `--download ID` | | download by file ID or unique prefix (repeatable) |
| `--download-dir DIR` | `downloads` | where downloads are saved |
| `--workers N` | `4` | chunks downloaded in parallel |
| `--exit` | | quit after sharing/listing/downloading instead of seeding |
| `--host`, `--port` | `0.0.0.0`, any | chunk-server listen address and port |
| `--advertise-host IP` | seen by tracker | address other peers should connect to |
| `--corrupt 1,3,5` | | **demo only**: serve these chunks corrupted |
| `-v` | | debug logging |

### GUI: `python -m gui.app`

| Option | Default |
|---|---|
| `--tracker HOST:PORT` | `127.0.0.1:6881` (can be changed in the window) |
| `--download-dir DIR` | `downloads` |

## How it works

**Sharing.** A peer splits the file into 256 KiB chunks and hashes each one with SHA-256.
The file ID is the SHA-256 of the whole file. The peer sends the tracker a `PUBLISH`
with the name, size, chunk size and the list of chunk hashes. Shared files are read in
place; nothing is copied.

**Downloading.**
1. `GET_FILE_INFO` from the tracker gives the chunk hashes; `GET_PEERS` gives which peers
   hold which chunks.
2. Worker threads (4 by default) each pick a missing chunk, **rarest first** (held by the
   fewest peers), and request it with `GET_CHUNK` from the **least busy** peer that has it.
3. Every chunk is checked against its SHA-256 hash before it is stored. A mismatch is
   reported and that peer is never asked for that chunk again; the chunk is fetched from
   someone else.
4. After each stored chunk the peer sends `HAVE` to the tracker, so other peers can
   download that chunk from it right away.
5. Peers that are busy, unreachable or missing the chunk are skipped and retried later;
   the peer list is refreshed every few seconds so new seeders are found.
6. When all chunks are present, the file is reassembled and the whole-file hash is
   checked against the file ID.

**Staying registered.** Peers send `HEARTBEAT` every `peer-timeout / 3` seconds (10 s by
default). The tracker removes peers it has not heard from for `peer-timeout` seconds,
so a peer that crashes or loses its network disappears from the peer lists. If the
tracker restarts, peers re-register and re-announce their files automatically.

**Robustness.** Each server handles every connection on its own thread, caps the
number of connections (`BUSY` beyond that), closes idle connections, and answers bad
requests with `ERROR <code>` instead of crashing.

The message formats and error codes are specified in [PROTOCOL.md](PROTOCOL.md).

## Tests

```bash
python -m unittest                        # everything (about a minute)
python -m unittest tests.test_tracker -v  # one module
```

| Module | Covers |
|---|---|
| `test_protocol` | message framing, size limits, malformed input |
| `test_tracker` | every tracker message, validation, peer timeouts |
| `test_peer_server` | `GET_CHUNK`, `GET_BITFIELD`, `BUSY` limit, corruption injection |
| `test_chunker` | chunking, hashing, storage, reassembly, concurrent writes |
| `test_client` | rarest-first downloads, retries, corrupted chunks, cancel, resume |
| `test_node`, `test_node_cli` | peer lifecycle, heartbeats, re-registration, command line |
| `test_gui_*` | GUI task runner, transfer model, the window itself (skipped without a display) |
| `test_integration` | tracker and peers as **separate processes**: normal download, peer killed mid-transfer, corrupted chunks, downloader becoming a seeder, tracker timeouts |

All servers in the tests bind to `127.0.0.1` port 0, so tests never clash with each
other or with a running tracker.

## Project layout

```
PROTOCOL.md          wire protocol specification (v1)
common/protocol.py   message framing and constants
common/tcp_server.py threaded TCP server base class
tracker/tracker.py   tracker server + command line
peer/chunker.py      chunking, hashing, chunk storage, reassembly
peer/server.py       chunk server (serves GET_CHUNK / GET_BITFIELD)
peer/client.py       download client (rarest-first, parallel, retries)
peer/node.py         a complete peer + command line
gui/                 Tkinter GUI (app.py window, model.py display state, tasks.py threading)
tests/               unittest suite
```

## Troubleshooting

| Problem | Fix |
|---|---|
| `No module named tracker` (or `peer`, `gui`) | Run commands from the repository root. |
| `tracker ... unreachable` | Start the tracker first; check the IP and port; check the firewall. |
| `no file on the tracker matches` | Run `--list` and copy the start of the file ID. |
| Download stalls with `down` failures on a LAN | The seeder registered with an address the downloader cannot reach: use the tracker's real IP everywhere, or `--advertise-host`. |
| `address already in use` (Windows: `WinError 10048`) | Another tracker or peer is already using that port; stop it or pick another `--port`. |
| GUI does not open on Linux | Install Tkinter: `sudo apt install python3-tk`. |

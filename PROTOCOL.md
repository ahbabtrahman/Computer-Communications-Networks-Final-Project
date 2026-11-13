# Protocol Specification (v1)

Mini BitTorrent-style P2P file sharing — ECSE 4670 final project.
Owner: Ahbab Rahman. **Changes to this file must be agreed by both teammates**,
because the tracker, the chunk server and the downloader all depend on it.
Reference implementation: `common/protocol.py`.

## 1. Overview

```
              REGISTER / PUBLISH / HAVE / GET_PEERS ...
   +--------+ <------------------------------------> +---------+
   | Peer A |                                         | Tracker |
   +--------+ <------------------------------------> +---------+
       ^ |                                              ^
       | |  GET_CHUNK / CHUNK  (direct, peer-to-peer)   |
       | v                                              |
   +--------+ -----------------------------------------+
   | Peer B |
   +--------+
```

- **Transport:** TCP for everything. TCP gives reliable, ordered delivery, so the
  application protocol only has to solve *message framing*, not loss or reordering.
- **Tracker** (default port `6881`): metadata only. It knows peers, files and who
  holds which chunks. It never sees file data.
- **Peers** each run a **chunk server** (serving side) on their own port and a
  **client** (downloading side) that talks to the tracker and to other peers.

## 2. Framing

TCP is a byte stream with no message boundaries, so every message is a
length-prefixed frame:

| Field         | Size              | Contents                                   |
|---------------|-------------------|--------------------------------------------|
| `header_len`  | 4 bytes           | unsigned 32-bit, big-endian (network order) |
| `header`      | `header_len` bytes| UTF-8 JSON object                          |
| `payload`     | `payload_len` bytes | raw binary, only if header has `payload_len` > 0 |

Every header contains:

- `"type"`: the message type (string, required)
- `"v"`: protocol version, currently `1` (added automatically by `encode_message`)
- `"payload_len"`: present only when raw bytes follow

Limits: header ≤ 1 MiB, payload ≤ 16 MiB. A receiver that gets an invalid frame
(bad length, bad JSON, no `type`, connection closed mid-frame) replies with
`ERROR BAD_REQUEST` if it can and **closes the connection**, because the
stream can no longer be trusted.

A connection may carry any number of request→reply exchanges, in order.
Servers close idle connections after 60 s.

## 3. Files and chunks

- A file is split into fixed-size chunks (default **256 KiB**; the last chunk may be shorter).
- `num_chunks = ceil(size / chunk_size)`, indices `0 … num_chunks-1`.
- `chunk_hashes[i]` = lowercase hex **SHA-256** of chunk `i`.
- `file_id` = lowercase hex SHA-256 of the **whole file**.
- A downloader **must** verify every received chunk against `chunk_hashes[i]`
  before keeping it or announcing it with `HAVE`, and verify `file_id` after reassembly.

## 4. Peer ↔ Tracker messages

Every request gets exactly one reply: the reply listed below, or `ERROR`.
Any message carrying a registered `peer_id` refreshes that peer's liveness.

| Request | Fields | Success reply |
|---|---|---|
| `REGISTER` | `peer_id` (str), `port` (int, the peer's chunk-server port), `host` (str, optional) | `OK {peer_id, host, port, heartbeat_interval}` |
| `HEARTBEAT` | `peer_id` | `OK` |
| `UNREGISTER` | `peer_id` | `OK` |
| `PUBLISH` | `peer_id`, `file_id`, `name`, `size`, `chunk_size`, `chunk_hashes` (list[str]) | `OK {file_id, num_chunks}` |
| `HAVE` | `peer_id`, `file_id`, `chunks` (list[int]) | `OK {file_id, held}` |
| `LIST_FILES` | — | `FILES {files: [...]}` |
| `GET_FILE_INFO` | `file_id` | `FILE_INFO {file: {...metadata incl. chunk_hashes}}` |
| `GET_PEERS` | `file_id`, `peer_id` (optional, excluded from results) | `PEERS {file_id, peers: [...]}` |

Details:

- **REGISTER**: if `host` is omitted, the tracker uses the source IP it sees on
  the connection. Re-registering the same `peer_id` updates its address.
- **Liveness**: a peer silent for longer than the tracker's `peer_timeout`
  (default 30 s) is removed along with all its chunk availability. Peers should send
  `HEARTBEAT` every `heartbeat_interval` seconds (returned by `REGISTER`).
- **PUBLISH**: registers file metadata. The publisher is recorded as holding
  **every** chunk (it is the original seeder). Publishing identical metadata again
  is fine; different metadata under the same `file_id` → `ERROR CONFLICT`.
- **HAVE**: adds chunks to what this peer holds (a union; it never removes).
  Send it after each verified chunk, or in batches.
- **FILES** entries: `{file_id, name, size, chunk_size, num_chunks, peers, seeders}`,
  where `peers` = peers holding ≥1 chunk, `seeders` = peers holding all chunks.
- **PEERS** entries: `{peer_id, host, port, chunks: [sorted indices]}`; only live
  peers holding ≥1 chunk are listed.

## 5. Peer ↔ Peer messages

Sent to another peer's chunk server (`host`/`port` from `PEERS`).

| Request | Fields | Success reply |
|---|---|---|
| `GET_CHUNK` | `file_id`, `index` (int) | `CHUNK {file_id, index, payload_len}` + **raw chunk bytes** |
| `GET_BITFIELD` | `file_id` | `BITFIELD {file_id, chunks: [sorted indices]}` |

- A peer that doesn't hold the chunk replies `ERROR NOT_FOUND`.
- A chunk server at its connection limit replies `ERROR BUSY` and closes; try another peer.
- The chunk server does **not** verify data it sends. Hash checking is the downloader's job.

## 6. Errors

```json
{"type": "ERROR", "code": "UNKNOWN_FILE", "message": "unknown file 'ab12…'"}
```

| Code | Meaning |
|---|---|
| `BAD_REQUEST` | malformed frame or missing/invalid field |
| `UNKNOWN_TYPE` | message type not recognized by this server |
| `UNKNOWN_PEER` | `peer_id` not registered (or timed out) → re-`REGISTER` |
| `UNKNOWN_FILE` | `file_id` not published |
| `CONFLICT` | `file_id` already published with different metadata |
| `NOT_FOUND` | peer doesn't hold that chunk |
| `BUSY` | server at connection limit, retry later / elsewhere |
| `INTERNAL` | unexpected server-side failure |

## 7. Typical download flow

1. Seeder: `REGISTER` → `PUBLISH` (now holds all chunks) → `HEARTBEAT` periodically.
2. Leecher: `REGISTER` → `LIST_FILES` → `GET_FILE_INFO` (gets `chunk_hashes`).
3. Leecher: `GET_PEERS` → pick a missing chunk and a peer holding it →
   `GET_CHUNK` → verify SHA-256 → store → `HAVE`.
4. On `NOT_FOUND`, `BUSY`, a hash mismatch, a timeout or a dropped connection:
   mark that peer as bad for that chunk and retry the chunk from another peer.
   Re-run `GET_PEERS` periodically to learn about new holders.
5. When all chunks are verified: reassemble, check the whole-file SHA-256 against
   `file_id`. The leecher keeps serving, so it is now a seeder too.

## 8. Example exchange

```
Leecher -> Tracker   {"type":"GET_PEERS","file_id":"9f2c…","peer_id":"leech-1","v":1}
Tracker -> Leecher   {"type":"PEERS","file_id":"9f2c…","peers":[
                       {"peer_id":"seed-1","host":"192.168.1.20","port":7001,"chunks":[0,1,2,3]}],"v":1}
Leecher -> seed-1    {"type":"GET_CHUNK","file_id":"9f2c…","index":2,"v":1}
seed-1  -> Leecher   {"type":"CHUNK","file_id":"9f2c…","index":2,"payload_len":262144,"v":1}
                     <262144 raw bytes>
```

## 9. Stretch goal (not in v1)

A UDP-based chunk-request path applying lecture reliable-data-transfer concepts
(sequence numbers, ACKs, timeouts/retransmission). It would be added as a new
message set and documented here as protocol v2.

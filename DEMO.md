# Demo script

A run sheet for the live demo: what to prepare, what to type, what the audience
should see, and what to do if something goes wrong. About 8 minutes.

Commands are written for one computer (`127.0.0.1`). For two laptops, read
[Two laptops](#two-laptops) first: the tracker runs on laptop A, every command uses
laptop A's IP address instead of `127.0.0.1`, and both seeders need identical copies
of the demo files (see also "Running across two computers" in the [README](README.md)).

## Before the demo

- [ ] `git pull` on every laptop used, then `python -m unittest` passes (about a minute)
- [ ] Demo files created (they are git-ignored). With two laptops, create them on
      **laptop A only** and give bob a copy as described in
      [Two laptops](#two-laptops); files made separately on each laptop are random and differ.

  ```bash
  mkdir shared            # skip if it already exists
  python -c "import os; open('shared/small.bin', 'wb').write(os.urandom(20 * 1024 * 1024))"
  python -c "import os; f = open('shared/big.bin', 'wb'); [f.write(os.urandom(1 << 20)) for _ in range(500)]"
  ```

  `small.bin` (20 MB, 80 chunks) downloads instantly. `big.bin` (500 MB, 2000 chunks)
  takes about 15 seconds on one computer, which leaves time to stop a seeder in the
  middle of the transfer. Over Wi-Fi or a phone hotspot it can take a minute or more;
  for two laptops a 150 MB `big.bin` is enough (change `range(500)` to `range(150)`).
- [ ] Old downloads removed so every download starts from zero: delete the `downloads/` folder.
      With two laptops, do this **before** giving bob his copies, since they are saved
      in `downloads/bob`
- [ ] Two laptops: both on the same network (phone hotspot recommended), Python allowed
      through the firewall, and a test download done once in each direction
- [ ] Four terminals open in the repository root, font size large enough to read from the back
- [ ] Fallback recording ready (see the end of this page)

## Terminal layout

| Terminal | Role |
|---|---|
| 1 | tracker |
| 2 | seeder `alice` |
| 3 | seeder `bob` |
| 4 | downloader (command line), then the GUI |

## Two laptops

Laptop A runs the tracker and alice; laptop B runs bob, the downloaders and the GUI,
so every download crosses the network.

| | Laptop A | Laptop B |
|---|---|---|
| Whole demo | terminal 1 tracker, terminal 2 alice | terminal 3 bob |
| Scenario 1 | alice seeds `small.bin` | terminal 4: carol downloads |
| Scenario 2 | alice seeds `big.bin`; press Ctrl+C partway | terminal 4: dave downloads from alice and bob |
| Scenario 3 | alice seeds `small.bin` with `--corrupt` | terminal 4: erin downloads |
| Scenario 4 | (alice keeps running) | terminal 4: the GUI |

1. Run `ipconfig` on laptop A and note its IPv4 address. In every command on **both**
   laptops, replace `127.0.0.1` with that address.
2. Create `small.bin` and `big.bin` on laptop A only (commands above).
3. **Give bob identical copies.** Both seeders must share the exact same file, or the
   tracker sees two different files. The simplest way is to let bob download them from
   alice before the demo. Start the tracker, then alice sharing both files on laptop A:

   ```bash
   # Laptop A, terminal 2
   python -m peer.node --tracker <A's IP>:6881 --peer-id alice --share shared/small.bin --share shared/big.bin
   ```

   Then on laptop B, run bob **without** `--exit` and leave it running for the whole demo.
   After the download, bob seeds both files:

   ```bash
   # Laptop B, terminal 3
   python -m peer.node --tracker <A's IP>:6881 --peer-id bob --download-dir downloads/bob --download <small.bin id prefix> --download <big.bin id prefix>
   ```

   (Copying the two files to laptop B on a USB stick and sharing them with `--share`
   works too.)
4. Because bob already seeds both files, skip the "stop bob" and "start bob" steps in
   the scenarios below. In scenario 1, carol's chunks then come from both alice and bob,
   and `--list` shows 3 seeders (alice, bob and carol). To show a download from alice
   alone, run scenario 1 before giving bob his copies, for example as part of step 3.

## Scenario 1: normal download (2 min)

**Say:** the tracker only stores who has which chunks. File data goes directly between peers.

```bash
# Terminal 1
python -m tracker.tracker --port 6881

# Terminal 2
python -m peer.node --tracker 127.0.0.1:6881 --peer-id alice --share shared/small.bin
```

Point out the tracker log line `alice published small.bin (... 80 chunks)`.

```bash
# Terminal 4
python -m peer.node --tracker 127.0.0.1:6881 --list --exit
python -m peer.node --tracker 127.0.0.1:6881 --peer-id carol --download-dir downloads/carol --download <first 6 chars of the file_id>
```

**Show:** the `[ n/80] chunk i from alice` lines, then `download complete`. Prove the copy is exact:

```bash
python -c "import filecmp; print(filecmp.cmp('shared/small.bin', 'downloads/carol/small.bin', shallow=False))"
```

With two laptops the original and the copy are on different computers, so compare
their SHA-256 hashes instead. Run this on laptop A for `shared/small.bin` and on
laptop B for `downloads/carol/small.bin`; both print the same value, which is also the
file ID:

```bash
python -c "import hashlib, sys; h = hashlib.sha256(); f = open(sys.argv[1], 'rb'); [h.update(b) for b in iter(lambda: f.read(1 << 20), b'')]; print(h.hexdigest())" shared/small.bin
```

(On Windows, `certutil -hashfile shared\small.bin SHA256` prints the same hash.)

**Say:** carol keeps running as a seeder. Run the `--list` command in terminal 3:
`peers` and `seeders` are now both 2. Stop carol with Ctrl+C before moving on.

## Scenario 2: a peer disconnects mid-transfer (2 min)

**Say:** chunks are downloaded from several peers at once, and a download survives a
peer going away.

```bash
# Terminal 2 (stop alice with Ctrl+C first)
python -m peer.node --tracker 127.0.0.1:6881 --peer-id alice --share shared/big.bin

# Terminal 3
python -m peer.node --tracker 127.0.0.1:6881 --peer-id bob --share shared/big.bin
```

Wait until both print `seeding` (hashing 500 MB takes a few seconds).

```bash
# Terminal 4
python -m peer.node --tracker 127.0.0.1:6881 --peer-id dave --download-dir downloads/dave --download <big.bin id prefix> --exit
```

**Show:** chunks arriving `from alice` and `from bob`, interleaved. After a few hundred
chunks, press **Ctrl+C in terminal 2** (or close that window to simulate a crash).

**Show:** from then on every chunk comes `from bob` (chunks that were in flight from
alice may show as `FAILED (down)` and are fetched again). The download still completes; check it with `filecmp` (or the hashes) as above
(using `big.bin` and `downloads/dave/big.bin`).

**Say:** if a peer crashes instead of quitting, the tracker drops it after 30 seconds
without a heartbeat (the tracker log shows `peer alice timed out, removed`).

## Scenario 3: corrupted chunks (2 min)

**Say:** every chunk is checked against its SHA-256 hash from the tracker, so a peer
cannot slip in bad data.

```bash
# Terminal 2: alice now lies about every even chunk
python -m peer.node --tracker 127.0.0.1:6881 --peer-id alice --share shared/small.bin --corrupt 0,2,4,6,8,10,12,14,16,18

# Terminal 3 (stop bob with Ctrl+C first): bob is honest
python -m peer.node --tracker 127.0.0.1:6881 --peer-id bob --share shared/small.bin

# Terminal 4
python -m peer.node --tracker 127.0.0.1:6881 --peer-id erin --download-dir downloads/erin --download <small.bin id prefix> --exit
```

**Show:** alice's terminal warns `sending deliberately corrupted chunk N`. Erin's output
shows `chunk N from alice FAILED (hash_mismatch)`, then the same chunk `from bob`. The
`filecmp` check prints `True` (two laptops: the hashes match).

## Scenario 4: the GUI (2 min)

Keep the tracker, alice (corrupting) and bob running.

```bash
# Terminal 4
python -m gui.app --tracker 127.0.0.1:6881
```

1. Type peer name `frank`, click **Connect**.
2. Select `small.bin` in the list, click **Download selected**.
3. **Show:** the progress bar, the chunk grid turning green, red flashes for the
   corrupted chunks, and the red `hash_mismatch` lines in the log.
4. For a slower, more visible run, restart alice and bob sharing `big.bin` and download
   that instead; stop bob mid-transfer to show the grid continuing.
5. Click **Share a file...** and share any file; it appears in the list with 1 seeder.

## If something goes wrong

| Symptom | Quick fix |
|---|---|
| `tracker ... unreachable` | Tracker not running, wrong IP, or firewall. On one laptop, fall back to `127.0.0.1`. |
| `WinError 10048` when starting the tracker | A tracker is already running: use that one, or close the old terminal. |
| `no file on the tracker matches` | The seeder is still hashing, or the prefix has a typo: run `--list`. |
| Download already finished before you could stop a seeder | Use `big.bin`, or add `--workers 1` to the downloader to make it slower. |
| `already held` chunks at the start of a download | An earlier download is in that folder: use a new `--download-dir`. |
| LAN downloads fail with `down` | Every peer must use the tracker's real IP, not `127.0.0.1`. Switch to the one-laptop demo. |

## Fallback

If the network or a laptop fails during the presentation:

1. **One laptop.** Every scenario above runs on a single computer with `127.0.0.1`.
2. **Screen recording.** Record a full run of scenarios 1 to 4 beforehand (Windows:
   Win+Alt+R with Xbox Game Bar, or OBS) and keep the file on both laptops and a USB stick.
3. **Tests.** `python -m unittest tests.test_integration -v` runs every scenario
   automatically as separate processes, about 30 seconds, and prints a line per scenario.

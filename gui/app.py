"""Tkinter GUI for a peer: python -m gui.app

Threading rule: Tk widgets are only touched on the main thread. Every blocking
call (connect, share, list, download, disconnect) runs through TaskRunner on a
worker thread; PeerNode's progress events are queued by TaskRunner.post_event.
_poll() drains that queue every POLL_MS milliseconds on the main thread.
"""

from __future__ import annotations

import logging
import tkinter as tk
from tkinter import filedialog, ttk

from common import protocol as P
from gui.model import ACTIVE, DONE, FAILED, MISSING, TransferState, human_size
from gui.tasks import TaskRunner
from peer.node import PeerNode, format_event, parse_address, parse_indices

log = logging.getLogger("gui.app")


class App:
    POLL_MS = 100
    REFRESH_MS = 5000  # re-list the tracker's files while connected
    CELL, GAP = 16, 3  # chunk grid square size and spacing, in pixels
    MAX_GRID_ROWS = 8  # squares shrink so big files still fit in this many rows
    COLORS = {MISSING: "#d0d3d4", ACTIVE: "#f5b041", DONE: "#27ae60", FAILED: "#e74c3c"}

    def __init__(self, root: tk.Tk, tracker: str = f"127.0.0.1:{P.DEFAULT_TRACKER_PORT}",
                 download_dir: str = "downloads"):
        self.root = root
        self.download_dir = download_dir
        self.tasks = TaskRunner()
        self.state = TransferState()
        self.node: PeerNode | None = None
        self.files: dict[str, dict] = {}  # file_id -> LIST_FILES entry
        self._busy: set[str] = set()      # names of tasks still running
        self._after_ids: dict[str, str] = {}

        root.title("P2P File Sharing")
        root.minsize(780, 560)
        self._build(tracker)
        self._update_controls()
        root.protocol("WM_DELETE_WINDOW", self.close)
        self._schedule("poll", self.POLL_MS, self._poll)

    # ---- layout ----

    def _build(self, tracker: str) -> None:
        pad = {"padx": 6, "pady": 4}
        self.root.columnconfigure(0, weight=1)
        self.root.rowconfigure(1, weight=1)
        self.root.rowconfigure(3, weight=1)

        conn = ttk.LabelFrame(self.root, text="Connection")
        conn.grid(row=0, column=0, sticky="ew", **pad)
        self.tracker_var = tk.StringVar(value=tracker)
        self.peer_id_var = tk.StringVar()
        self.port_var = tk.StringVar(value="0")
        self.corrupt_var = tk.StringVar()
        fields = [("Tracker", self.tracker_var, 18), ("Peer name", self.peer_id_var, 14),
                  ("Port", self.port_var, 6), ("Corrupt chunks (demo)", self.corrupt_var, 10)]
        col = 0
        for label, var, width in fields:
            ttk.Label(conn, text=label).grid(row=0, column=col, sticky="w", padx=(6, 2), pady=4)
            entry = ttk.Entry(conn, textvariable=var, width=width)
            entry.grid(row=0, column=col + 1, sticky="w", padx=(0, 8), pady=4)
            col += 2
        self.entries = conn.winfo_children()[1::2]
        self.connect_btn = ttk.Button(conn, text="Connect", command=self.toggle_connection)
        self.connect_btn.grid(row=0, column=col, padx=6, pady=4)
        self.status_var = tk.StringVar(value="Not connected")
        self.status_label = ttk.Label(conn, textvariable=self.status_var)
        self.status_label.grid(row=1, column=0, columnspan=col + 1, sticky="w", padx=6, pady=(0, 4))

        files = ttk.LabelFrame(self.root, text="Files on the tracker")
        files.grid(row=1, column=0, sticky="nsew", **pad)
        files.columnconfigure(0, weight=1)
        files.rowconfigure(0, weight=1)
        columns = ("name", "size", "chunks", "peers", "seeders", "file_id")
        self.tree = ttk.Treeview(files, columns=columns, show="headings", height=6,
                                 selectmode="browse")
        widths = {"name": 220, "size": 80, "chunks": 60, "peers": 50, "seeders": 60,
                  "file_id": 150}
        for c in columns:
            self.tree.heading(c, text=c.replace("_", " ").title())
            self.tree.column(c, width=widths[c], anchor="w" if c in ("name", "file_id") else "e",
                             stretch=c == "name")
        self.tree.grid(row=0, column=0, sticky="nsew", padx=(6, 0), pady=4)
        tree_scroll = ttk.Scrollbar(files, orient="vertical", command=self.tree.yview)
        tree_scroll.grid(row=0, column=1, sticky="ns", pady=4)
        self.tree.configure(yscrollcommand=tree_scroll.set)
        self.tree.bind("<<TreeviewSelect>>", lambda e: self._update_controls())
        buttons = ttk.Frame(files)
        buttons.grid(row=1, column=0, columnspan=2, sticky="w", padx=6, pady=(0, 6))
        self.share_btn = ttk.Button(buttons, text="Share a file...", command=self.share)
        self.share_btn.pack(side="left")
        self.refresh_btn = ttk.Button(buttons, text="Refresh", command=self.refresh_files)
        self.refresh_btn.pack(side="left", padx=6)
        self.file_buttons = buttons

        self.download_btn = ttk.Button(buttons, text="Download selected", command=self.download)
        self.download_btn.pack(side="left")
        self.cancel_btn = ttk.Button(buttons, text="Cancel download", command=self.cancel_download)
        self.cancel_btn.pack(side="left", padx=6)

        transfer = ttk.LabelFrame(self.root, text="Transfer")
        transfer.grid(row=2, column=0, sticky="ew", **pad)
        transfer.columnconfigure(0, weight=1)
        self.transfer_var = tk.StringVar(value="No download yet")
        ttk.Label(transfer, textvariable=self.transfer_var).grid(
            row=0, column=0, sticky="w", padx=6, pady=(4, 0))
        self.upload_var = tk.StringVar(value="Uploaded: 0 chunks")
        ttk.Label(transfer, textvariable=self.upload_var).grid(
            row=0, column=1, sticky="e", padx=6, pady=(4, 0))
        self.progress = ttk.Progressbar(transfer, maximum=1.0)
        self.progress.grid(row=1, column=0, columnspan=2, sticky="ew", padx=6, pady=4)
        self.grid_canvas = tk.Canvas(transfer, height=self.CELL + 4, highlightthickness=0)
        self.grid_canvas.grid(row=2, column=0, columnspan=2, sticky="ew", padx=6)
        self.grid_canvas.bind("<Configure>", lambda e: self._draw_grid())
        legend = ttk.Frame(transfer)
        legend.grid(row=3, column=0, columnspan=2, sticky="w", padx=6, pady=(2, 6))
        for state, label in ((MISSING, "missing"), (ACTIVE, "downloading"),
                             (DONE, "verified"), (FAILED, "failed, retrying")):
            swatch = tk.Canvas(legend, width=12, height=12, highlightthickness=0)
            swatch.create_rectangle(0, 0, 12, 12, fill=self.COLORS[state], outline="")
            swatch.pack(side="left", padx=(0, 3))
            ttk.Label(legend, text=label).pack(side="left", padx=(0, 12))

        logs = ttk.LabelFrame(self.root, text="Log")
        logs.grid(row=3, column=0, sticky="nsew", **pad)
        logs.columnconfigure(0, weight=1)
        logs.rowconfigure(0, weight=1)
        self.log_text = tk.Text(logs, height=8, wrap="none", state="disabled",
                                font=("Consolas", 9))
        self.log_text.grid(row=0, column=0, sticky="nsew", padx=(6, 0), pady=4)
        log_scroll = ttk.Scrollbar(logs, orient="vertical", command=self.log_text.yview)
        log_scroll.grid(row=0, column=1, sticky="ns", pady=4)
        self.log_text.configure(yscrollcommand=log_scroll.set)
        self.log_text.tag_configure("error", foreground="#c0392b")

    # ---- actions (main thread) ----

    def toggle_connection(self) -> None:
        if self.node is None:
            self.connect()
        else:
            self.disconnect()

    def connect(self) -> None:
        if self.node is not None or "connect" in self._busy:
            return
        try:
            tracker = parse_address(self.tracker_var.get().strip())
            port = int(self.port_var.get().strip() or 0)
            corrupt = parse_indices(self.corrupt_var.get())
        except ValueError as e:
            self._error(f"invalid setting: {e}")
            return
        self.node = PeerNode(tracker, peer_id=self.peer_id_var.get().strip() or None,
                             port=port, download_dir=self.download_dir,
                             on_event=self.tasks.post_event, corrupt_chunks=corrupt)
        self.status_var.set(f"Connecting to {tracker[0]}:{tracker[1]}...")
        self._run("connect", self.node.start)

    def disconnect(self) -> None:
        if self.node is None or "disconnect" in self._busy:
            return
        self.node.cancel_downloads()
        self.status_var.set("Disconnecting...")
        self._run("disconnect", self.node.stop)

    def share(self, path: str | None = None) -> None:
        if self.node is None:
            return
        path = path or filedialog.askopenfilename(title="Choose a file to share")
        if path:
            self._log(f"chunking and publishing {path} ...")
            self._run("share", self.node.share, path)

    def refresh_files(self) -> None:
        if self.node is not None and "list" not in self._busy:
            self._run("list", self.node.list_files)

    def download(self, file_id: str | None = None) -> None:
        file_id = file_id or self.selected_file_id()
        if self.node is None or not file_id or "download" in self._busy:
            return
        name = self.files.get(file_id, {}).get("name", file_id[:16])
        self._log(f"starting download of {name}")
        self._run("download", self.node.download, file_id)

    def cancel_download(self) -> None:
        if self.node is not None and "download" in self._busy:
            self.node.cancel_downloads()

    def close(self) -> None:
        """Window closed: stop the peer (unregisters from the tracker) and exit."""
        for after_id in self._after_ids.values():
            self.root.after_cancel(after_id)
        self._after_ids.clear()
        if self.node is not None:
            self.node.cancel_downloads()
            self.node.stop()
            self.node = None
        self.root.destroy()

    # ---- results from worker threads (main thread) ----

    def _poll(self) -> None:
        changed = False
        for kind, name, value in self.tasks.drain():
            if kind == "event":
                changed |= self._on_event(value)
            else:
                self._busy.discard(name)
                if kind == "error":
                    self._on_error(name, value)
                else:
                    self._on_done(name, value)
        if changed:  # redraw once per poll, not once per event
            self._show_transfer()
        self._update_controls()
        self._schedule("poll", self.POLL_MS, self._poll)

    def _on_done(self, name: str, result) -> None:
        if name == "connect":
            self.status_var.set(f"Connected as {self.node.peer_id}, serving on port "
                                f"{self.node.port}")
            self._log(f"connected as {self.node.peer_id} (port {self.node.port})")
            if self.node.server.corrupt_chunks:
                self._log(f"DEMO MODE: serving chunks {sorted(self.node.server.corrupt_chunks)} "
                          "corrupted", error=True)
            self._auto_refresh()
        elif name == "disconnect":
            self.node = None
            self.files.clear()
            self.tree.delete(*self.tree.get_children())
            self.status_var.set("Not connected")
            self._log("disconnected")
            self._cancel("refresh")
        elif name == "share":
            self._log(f"sharing {result.name} ({result.num_chunks} chunks), "
                      f"id {result.file_id[:16]}")
            self.refresh_files()
        elif name == "list":
            self._show_files(result)
        elif name == "download":
            self._log(f"saved to {result}")
            self.refresh_files()

    def _on_error(self, name: str, error: Exception) -> None:
        if name in ("connect", "disconnect"):
            self.node = None
            self.status_var.set("Not connected")
            self._cancel("refresh")
        self._error(f"{name} failed: {error}")
        if name == "download":
            self._show_transfer()  # status line: cancelled or failed

    def _on_event(self, event: dict) -> bool:
        line = format_event(event)
        if line:
            self._log(line.strip(), error=event.get("event") == "chunk_failed")
        return self.state.apply(event)

    def _show_transfer(self) -> None:
        s = self.state
        if s.file_id is not None:
            status = ("complete" if s.complete_path else
                      "cancelled or failed" if "download" not in self._busy else "downloading")
            self.transfer_var.set(
                f"{s.name}: {s.done_count}/{s.num_chunks} chunks ({human_size(s.size)}), "
                f"{s.failures} failed attempts, {s.peer_count} peers - {status}")
            self.progress.configure(value=s.fraction)
        self.upload_var.set(f"Uploaded: {s.uploaded_chunks} chunks "
                            f"({human_size(s.uploaded_bytes)})")
        self._draw_grid()

    def _draw_grid(self) -> None:
        """One square per chunk, coloured by state. Squares shrink for big files."""
        canvas, chunks = self.grid_canvas, self.state.chunks
        canvas.delete("all")
        if not chunks:
            return
        width = max(canvas.winfo_width(), 100)
        cell, gap = self.CELL, self.GAP
        while cell > 4:
            per_row = max(1, (width + gap) // (cell + gap))
            if -(-len(chunks) // per_row) <= self.MAX_GRID_ROWS:
                break
            cell, gap = cell - 2, max(1, gap - 1)
        per_row = max(1, (width + gap) // (cell + gap))
        rows = -(-len(chunks) // per_row)
        canvas.configure(height=rows * (cell + gap))
        for i, state in enumerate(chunks):
            x, y = (i % per_row) * (cell + gap), (i // per_row) * (cell + gap)
            canvas.create_rectangle(x, y, x + cell, y + cell, fill=self.COLORS[state],
                                    outline="")

    # ---- helpers ----

    def _run(self, name: str, fn, *args) -> None:
        self._busy.add(name)
        self.tasks.run(name, fn, *args)
        self._update_controls()

    def _auto_refresh(self) -> None:
        self.refresh_files()
        self._schedule("refresh", self.REFRESH_MS, self._auto_refresh)

    def _schedule(self, key: str, ms: int, fn) -> None:
        self._after_ids[key] = self.root.after(ms, fn)

    def _cancel(self, key: str) -> None:
        after_id = self._after_ids.pop(key, None)
        if after_id:
            self.root.after_cancel(after_id)

    def _show_files(self, files: list[dict]) -> None:
        selected = self.selected_file_id()
        self.files = {f["file_id"]: f for f in files}
        self.tree.delete(*self.tree.get_children())
        for f in files:
            self.tree.insert("", "end", iid=f["file_id"], values=(
                f["name"], human_size(f["size"]), f["num_chunks"], f["peers"],
                f["seeders"], f["file_id"][:16]))
        if selected in self.files:
            self.tree.selection_set(selected)

    def selected_file_id(self) -> str | None:
        selection = self.tree.selection()
        return selection[0] if selection else None

    def _update_controls(self) -> None:
        connected = self.node is not None and self.node.port is not None \
            and "connect" not in self._busy
        changing = bool({"connect", "disconnect"} & self._busy)
        self.connect_btn.configure(text="Disconnect" if self.node is not None else "Connect",
                                   state="disabled" if changing else "normal")
        for entry in self.entries:
            entry.configure(state="disabled" if self.node is not None else "normal")
        ready = "normal" if connected and not changing else "disabled"
        self.share_btn.configure(state=ready)
        self.refresh_btn.configure(state=ready)
        downloading = "download" in self._busy
        can_download = ready == "normal" and not downloading and self.selected_file_id()
        self.download_btn.configure(state="normal" if can_download else "disabled")
        self.cancel_btn.configure(state="normal" if downloading else "disabled")

    def _log(self, line: str, error: bool = False) -> None:
        self.log_text.configure(state="normal")
        self.log_text.insert("end", line + "\n", ("error",) if error else ())
        lines = int(self.log_text.index("end-1c").split(".")[0])
        if lines > 2000:  # keep the widget fast on long runs
            self.log_text.delete("1.0", f"{lines - 2000}.0")
        self.log_text.see("end")
        self.log_text.configure(state="disabled")

    def _error(self, message: str) -> None:
        self._log(message, error=True)
        self.status_var.set(message)


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(prog="python -m gui.app",
                                     description="P2P file-sharing peer with a GUI")
    parser.add_argument("--tracker", default=f"127.0.0.1:{P.DEFAULT_TRACKER_PORT}")
    parser.add_argument("--download-dir", default="downloads")
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING,
                        format="%(asctime)s %(name)s %(levelname)s: %(message)s")
    root = tk.Tk()
    App(root, tracker=args.tracker, download_dir=args.download_dir)
    root.mainloop()


if __name__ == "__main__":
    main()

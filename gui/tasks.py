"""Background work for the GUI without touching Tk from other threads.

Tkinter is not thread-safe: widgets may only be used from the thread running
the main loop. Network calls (connect, share, download) block, so they run on
worker threads here, and everything they produce is put on one queue. The GUI
drains that queue from the main loop (root.after polling) and updates widgets.

Queue items are (kind, name, value) tuples:
    ("done",  name, result)     a run() call returned
    ("error", name, exception)  a run() call raised
    ("event", None, dict)       a progress event from post_event()
"""

from __future__ import annotations

import queue
import threading
from typing import Any, Callable


class TaskRunner:
    def __init__(self):
        self.queue: queue.Queue[tuple[str, str | None, Any]] = queue.Queue()

    def run(self, name: str, fn: Callable[..., Any], *args, **kwargs) -> threading.Thread:
        """Call fn(*args, **kwargs) on a new daemon thread; report the outcome on the queue."""
        def target():
            try:
                result = fn(*args, **kwargs)
            except Exception as e:
                self.queue.put(("error", name, e))
            else:
                self.queue.put(("done", name, result))

        thread = threading.Thread(target=target, name=f"gui-{name}", daemon=True)
        thread.start()
        return thread

    def post_event(self, event: dict) -> None:
        """Thread-safe: queue a progress event. Pass this as PeerNode's on_event."""
        self.queue.put(("event", None, event))

    def drain(self, limit: int = 500) -> list[tuple[str, str | None, Any]]:
        """Take up to `limit` queued items without blocking (main thread only).
        The limit keeps one poll short, so a burst of events can't freeze the window."""
        items = []
        while len(items) < limit:
            try:
                items.append(self.queue.get_nowait())
            except queue.Empty:
                break
        return items

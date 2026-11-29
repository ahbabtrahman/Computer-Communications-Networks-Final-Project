"""A small threaded TCP server base, shared by the tracker and the peer chunk server.

One listening socket, one accept thread, one worker thread per connection.
Each connection may carry many request/reply exchanges; it ends when the
client closes it, sends a malformed frame, or goes idle past idle_timeout.

Subclasses implement handle_message().
"""

from __future__ import annotations

import logging
import socket
import threading

from common import protocol as P

log = logging.getLogger(__name__)


class ThreadedServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 0,
                 max_connections: int = 64, idle_timeout: float = 60.0,
                 name: str = "server"):
        self.host = host
        self.port = port  # 0 = let the OS pick; the real port is set by start()
        self.max_connections = max_connections
        self.idle_timeout = idle_timeout
        self.name = name

        self._listen_sock: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._stopping = threading.Event()
        self._conn_lock = threading.Lock()
        self._conns: set[socket.socket] = set()

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> int:
        """Bind, listen and start accepting in the background. Returns the bound port."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            # Windows: SO_REUSEADDR there would let a second server bind the same
            # port silently and steal connections; this makes it fail instead.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            # POSIX: allows a quick restart on the same port (TIME_WAIT) while a
            # port that is actively listening still cannot be bound twice.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((self.host, self.port))
        except OSError:
            sock.close()
            raise
        sock.listen()
        sock.settimeout(0.5)  # lets the accept loop notice stop() promptly
        self._listen_sock = sock
        self.port = sock.getsockname()[1]
        self._stopping.clear()
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name=f"{self.name}-accept", daemon=True)
        self._accept_thread.start()
        log.info("%s listening on %s:%d", self.name, self.host, self.port)
        return self.port

    def stop(self) -> None:
        self._stopping.set()
        if self._listen_sock is not None:
            try:
                self._listen_sock.shutdown(socket.SHUT_RDWR)  # wakes a blocked accept()
            except OSError:
                pass
            self._listen_sock.close()
        with self._conn_lock:
            for conn in list(self._conns):
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                conn.close()
            self._conns.clear()
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=2)
        log.info("%s stopped", self.name)

    @property
    def active_connections(self) -> int:
        with self._conn_lock:
            return len(self._conns)

    # ------------------------------------------------------------------ internals
    def _accept_loop(self) -> None:
        while not self._stopping.is_set():
            try:
                conn, addr = self._listen_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break  # listening socket closed by stop()

            with self._conn_lock:
                over_limit = len(self._conns) >= self.max_connections
                if not over_limit:
                    self._conns.add(conn)
            if over_limit:
                # Done on its own thread: a graceful close can wait on the client.
                threading.Thread(target=self._reject_busy, args=(conn,),
                                 name=f"{self.name}-busy", daemon=True).start()
                continue

            threading.Thread(target=self._serve_connection, args=(conn, addr),
                             name=f"{self.name}-{addr[0]}:{addr[1]}", daemon=True).start()

    def _reject_busy(self, conn: socket.socket) -> None:
        try:
            conn.settimeout(1.0)
            P.send_message(conn, P.make_error(P.E_BUSY, "too many connections, retry later"))
        except OSError:
            pass
        self._graceful_close(conn)

    @staticmethod
    def _graceful_close(conn: socket.socket, linger: float = 1.0) -> None:
        """Close without losing the reply we just sent.

        If a socket is closed while the client's request is still unread in our
        receive buffer, the OS (notably Windows) sends a TCP RST instead of a FIN,
        and the client may lose our last reply. So: send FIN with shutdown(SHUT_WR),
        drain whatever the client sent until it closes too (or `linger` expires),
        then close.
        """
        try:
            conn.shutdown(socket.SHUT_WR)
            conn.settimeout(linger)
            while conn.recv(4096):
                pass
        except OSError:
            pass
        finally:
            conn.close()

    def _serve_connection(self, conn: socket.socket, addr: tuple) -> None:
        conn.settimeout(self.idle_timeout)
        try:
            while not self._stopping.is_set():
                try:
                    msg, payload = P.recv_message(conn)
                except P.ConnectionClosed:
                    break
                except socket.timeout:
                    break
                except P.ProtocolError as exc:
                    self._try_send(conn, P.make_error(P.E_BAD_REQUEST, str(exc)))
                    self._graceful_close(conn)  # same RST problem as _reject_busy
                    break  # framing is lost; the stream can't be trusted any more

                try:
                    reply = self.handle_message(msg, payload, addr)
                except Exception as exc:  # never let one bad request kill the server
                    log.exception("%s: handler error for %s", self.name, msg.get("type"))
                    reply = (P.make_error(P.E_INTERNAL, f"internal error: {exc}"), b"")

                if reply is None:
                    continue
                reply_msg, reply_payload = reply
                P.send_message(conn, reply_msg, reply_payload)
        except OSError:
            pass  # peer vanished mid-exchange (reset, broken pipe); nothing to do
        finally:
            with self._conn_lock:
                self._conns.discard(conn)
            conn.close()

    @staticmethod
    def _try_send(conn: socket.socket, msg: dict) -> None:
        try:
            P.send_message(conn, msg)
        except OSError:
            pass

    # ------------------------------------------------------------------ override
    def handle_message(self, msg: dict, payload: bytes,
                       addr: tuple) -> tuple[dict, bytes] | None:
        """Return (reply_header, reply_payload), or None to send nothing."""
        raise NotImplementedError

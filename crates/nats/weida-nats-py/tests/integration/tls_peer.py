"""A NATS server that speaks TLS, scripted with Python's `ssl` on a thread.

NATS upgrades the connection in place: the server sends its `INFO` in the
clear (`tls_required`), then the client starts the handshake and everything
after it is encrypted. `scripted.py` is an asyncio server of plain text; this
is the smaller peer for what only TLS can show: what is trusted, what is
refused, what the client says about it. It answers `CONNECT` and `PING`,
records `SUB`, and delivers a `PUB` to the subscriptions that match it by
exact subject, which is enough to prove an encrypted round trip.

One connection at a time, in the order they arrive. A handshake the client
refuses is recorded in `failures` and the peer goes on to the next.
"""

import json
import socket
import ssl
import threading


class Server:
    """The peer. `address` is `(host, port)`; `seen` has one entry per
    completed handshake: `{"version", "client_certificate", "connect"}`;
    `failures` one string per handshake that did not complete."""

    def __init__(self, context: ssl.SSLContext, info=None):
        self._context = context
        self._info = {
            "server_id": "TLS",
            "server_name": "tls-peer",
            "version": "2.14.0",
            "proto": 1,
            "max_payload": 1048576,
            "headers": True,
            "tls_required": True,
        }
        self._info.update(info or {})
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port = self._listener.getsockname()[1]
        self.seen = []
        self.failures = []
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def close(self):
        self._listener.close()

    # -- the wire -----------------------------------------------------

    def _run(self):
        while True:
            try:
                conn, _ = self._listener.accept()
            except OSError:
                return
            try:
                self._serve(conn)
            except (OSError, ssl.SSLError, EOFError):
                pass
            finally:
                conn.close()

    def _serve(self, conn):
        conn.sendall(b"INFO " + json.dumps(self._info).encode() + b"\r\n")
        try:
            tls = self._context.wrap_socket(conn, server_side=True)
        except (ssl.SSLError, OSError) as refused:
            self.failures.append(str(refused))
            return
        record = {"version": tls.version(), "client_certificate": tls.getpeercert(), "connect": None}
        self.seen.append(record)
        subscriptions = []
        stream = tls.makefile("rb")
        while True:
            line = stream.readline()
            if not line:
                return
            parts = line.split()
            if not parts:
                continue
            verb = parts[0].upper()
            if verb == b"CONNECT":
                record["connect"] = json.loads(line[len(b"CONNECT "):])
            elif verb == b"PING":
                tls.sendall(b"PONG\r\n")
            elif verb == b"SUB":
                subscriptions.append((parts[1], parts[-1]))
            elif verb == b"PUB":
                payload = stream.read(int(parts[-1]) + 2)[:-2]
                for subject, sid in subscriptions:
                    if subject == parts[1]:
                        tls.sendall(
                            b"MSG " + subject + b" " + sid + b" " + str(len(payload)).encode() + b"\r\n" + payload + b"\r\n"
                        )

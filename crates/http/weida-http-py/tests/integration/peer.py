"""A scripted peer: a listening socket that reads one request head and answers
with the bytes a test wrote, for what the package's own server would never
send (a close-delimited body, a malformed head, a connection that drops
mid-body), and a raw client for what its own client would never send.
"""

import socket
import threading
from typing import List, Optional


class Server:
    """Accepts connections one after another; for each, reads a request head
    (up to the blank line), records it, sends the next script entry and
    closes. A script entry is bytes, or a list of bytes sent one after the
    other."""

    def __init__(self, *script) -> None:
        self.script: List = list(script)
        self.requests: List[bytes] = []
        self._listener = socket.socket()
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen()
        self.port = self._listener.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}/"
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        for entry in self.script:
            try:
                connection, _ = self._listener.accept()
            except OSError:
                return
            with connection:
                head = b""
                while b"\r\n\r\n" not in head:
                    data = connection.recv(65536)
                    if not data:
                        break
                    head += data
                self.requests.append(head)
                parts = entry if isinstance(entry, list) else [entry]
                try:
                    for part in parts:
                        connection.sendall(part)
                except OSError:
                    pass

    def close(self) -> None:
        self._listener.close()


def raw_exchange(port: int, request: bytes, until_closed: bool = True) -> bytes:
    """Sends `request` on a fresh connection and returns everything the
    server answered until it closes (`until_closed`) or the answer is
    complete as far as `Content-Length` says."""
    with socket.create_connection(("127.0.0.1", port)) as connection:
        connection.sendall(request)
        answer = b""
        while True:
            data = connection.recv(65536)
            if not data:
                return answer
            answer += data
            if not until_closed and _complete(answer):
                return answer


def _complete(answer: bytes) -> bool:
    head, separator, body = answer.partition(b"\r\n\r\n")
    if not separator:
        return False
    for line in head.split(b"\r\n")[1:]:
        name, _, value = line.partition(b":")
        if name.strip().lower() == b"content-length":
            return len(body) >= int(value)
    return False


def header(answer: bytes, name: bytes) -> Optional[bytes]:
    for line in answer.partition(b"\r\n\r\n")[0].split(b"\r\n")[1:]:
        key, _, value = line.partition(b":")
        if key.strip().lower() == name:
            return value.strip()
    return None

"""libzmq's side of the interop tests (interop_test.go), spoken through
pyzmq: one JSON request per line on stdin, one JSON answer per line on
stdout. Frames cross as hex. A blocking receive blocks this process only,
so the Go side keeps running while it waits. The JavaScript package's
crates/js/weida-zmq/test/integration/pyzmq_peer.py, the same protocol.

Requests: {"op": "version"}, {"op": "socket", "kind": "REQ"} -> {"id"},
{"op": "bind", "id"} -> {"endpoint"}, {"op": "connect", "id", "endpoint"},
{"op": "subscribe", "id", "prefix"}, {"op": "send", "id", "frames"},
{"op": "recv", "id"} -> {"frames"}, {"op": "try_recv", "id"} -> {"frames"
or null}, {"op": "set", "id", "name", "value"} (a socket attribute,
`plain_server` and the like, a hex value for the bytes ones), {"op":
"auth_plain", "passwords"} and {"op": "auth_curve_any"} (pyzmq's
ThreadAuthenticator), {"op": "close"}. A failure answers {"error"}.
"""

import json
import sys

import zmq
import zmq.auth
from zmq.auth.thread import ThreadAuthenticator

BYTES = {"curve_serverkey", "curve_publickey", "curve_secretkey", "plain_username", "plain_password"}


def main():
    context = zmq.Context()
    sockets = {}
    auth = None
    try:
        for line in sys.stdin:
            request = json.loads(line)
            try:
                answer = handle(context, sockets, request)
                if request["op"] in ("auth_plain", "auth_curve_any"):
                    auth = answer.pop("auth")
            except Exception as error:  # noqa: BLE001 - reported to the test
                answer = {"error": f"{type(error).__name__}: {error}"}
            sys.stdout.write(json.dumps(answer) + "\n")
            sys.stdout.flush()
            if request["op"] == "close":
                break
    finally:
        if auth is not None:
            auth.stop()
        context.destroy(linger=0)


def handle(context, sockets, request):
    op = request["op"]
    if op == "version":
        return {"pyzmq": zmq.__version__, "libzmq": zmq.zmq_version(), "curve": bool(zmq.has("curve"))}
    if op == "socket":
        socket = context.socket(getattr(zmq, request["kind"]))
        # libzmq's own blocking calls wait without a limit, as ours do: a
        # disagreement that leaves a call waiting is ended by the job budget.
        socket.setsockopt(zmq.RCVTIMEO, -1)
        socket.setsockopt(zmq.SNDTIMEO, -1)
        socket.setsockopt(zmq.LINGER, 0)
        sockets[len(sockets) + 1] = socket
        return {"id": len(sockets)}
    if op == "auth_plain":
        auth = ThreadAuthenticator(context)
        auth.start()
        auth.configure_plain(domain="*", passwords=request["passwords"])
        return {"auth": auth}
    if op == "auth_curve_any":
        auth = ThreadAuthenticator(context)
        auth.start()
        auth.configure_curve(domain="*", location=zmq.auth.CURVE_ALLOW_ANY)
        return {"auth": auth}
    if op == "close":
        return {}
    socket = sockets[request["id"]]
    if op == "bind":
        socket.bind("tcp://127.0.0.1:0")
        return {"endpoint": socket.getsockopt(zmq.LAST_ENDPOINT).decode()}
    if op == "connect":
        socket.connect(request["endpoint"])
        return {}
    if op == "subscribe":
        socket.setsockopt(zmq.SUBSCRIBE, bytes.fromhex(request["prefix"]))
        return {}
    if op == "set":
        value = request["value"]
        setattr(socket, request["name"], bytes.fromhex(value) if request["name"] in BYTES else value)
        return {}
    if op == "send":
        socket.send_multipart([bytes.fromhex(frame) for frame in request["frames"]])
        return {}
    if op == "recv":
        return {"frames": [frame.hex() for frame in socket.recv_multipart()]}
    if op == "try_recv":
        try:
            return {"frames": [frame.hex() for frame in socket.recv_multipart(flags=zmq.NOBLOCK)]}
        except zmq.Again:
            return {"frames": None}
    raise ValueError(f"unknown request {op}")


if __name__ == "__main__":
    main()

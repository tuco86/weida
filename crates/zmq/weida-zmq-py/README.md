# weida-zmq for Python

ZeroMQ for Python, synchronous and asyncio, over `libweida_zmq`: the C ABI of the Rust `weida-zmq`
library, loaded through cffi. It speaks ZMTP 3.1 on its own: **no libzmq is linked** and no C
library beyond the one in the wheel is needed. libzmq's errno vocabulary is exception classes, a
message is one value, and a send on a socket that drops says what became of the message.

- **libzmq's errno names as classes.** Every failure is a class under `weida_zmq.ZmqError`, named
  for libzmq's errno, with `.errno` and `.cause`: `except EAGAIN` for a timeout, `except EFSM` for
  a REQ socket out of step.
- **Eleven socket types as eleven classes**, `ReqSocket` to `PairSocket`, over `tcp://`, `ipc://`
  and `inproc://`, with PLAIN, CURVE and a ZAP handler that is an ordinary REP socket.
- **A message is a value.** `Multipart` crosses whole, all frames or none.
- **Every option row is reachable** by libzmq's own name, honoured or refused where it is set.
- **Monitors and devices**: `socket.monitor()` is an async iterator of typed events, and
  `proxy` and `proxy_steerable` run libzmq's devices.

## Install

```sh
pip install weida-zmq
```

`weida-zmq` is published as wheels only. Each wheel contains `libweida_zmq`, so installing needs
no Rust toolchain and no compiler, and every wheel is `py3-none`: one wheel serves CPython 3.9 and
later, free-threaded CPython and PyPy. With
[`weida[zmq]`](https://weida.doodleshnookie.net/libraries/weida-py/) (which adds
`weida-native-full`) both packages share one native library and `weida.zmq` is this module. From
a checkout, `crates/zmq/weida-zmq-py/package.sh` builds a wheel (needs Rust).

## asyncio

```python
import asyncio

import weida_zmq


async def main() -> None:
    context = weida_zmq.Context()
    server = weida_zmq.RepSocket(context)
    client = weida_zmq.ReqSocket(context)

    endpoint = await server.bind("tcp://127.0.0.1:0")  # the port the kernel chose
    await client.connect(endpoint)

    await client.send(b"Hello")
    assert await server.recv() == [b"Hello"]
    await server.send(b"World")
    assert await client.recv() == [b"World"]

    await context.shutdown()


asyncio.run(main())
```

Every call is a coroutine: nothing blocks the event loop, nothing holds the GIL while waiting,
and a cancelled task cancels the operation underneath (a receive leaves its message queued; a send
that had not left is not sent).

## Without an event loop

`weida_zmq.sync` is the same eleven types for a program with no asyncio loop:

```python
from weida_zmq import sync

context = sync.Context()
server = sync.RepSocket(context)
server.bind("tcp://127.0.0.1:5555")
while True:
    request = server.recv()          # Ctrl-C ends the wait
    server.send(b"World")
```

`recv(timeout=...)` and `send(..., timeout=...)` expire as `EAGAIN`; the GIL is released while
blocked, so one thread per socket is two threads; `close()` from another thread ends a parked call
with `ENOTSOCK`.

## Options

```python
options = weida_zmq.SocketOptions()
options.set("ZMQ_RCVTIMEO", 0.25)            # libzmq's name, durations in seconds
options.set("ZMQ_ROUTING_ID", b"worker-3")
worker = weida_zmq.DealerSocket(context, options)

weida_zmq.option("ZMQ_TOS")                  # a row of the table: honoured, or refused with its reason
weida_zmq.SocketOptions().set("ZMQ_TOS", 1)  # EINVAL here, never silently ignored
```

## CURVE and ZAP

```python
server_public, server_secret = weida_zmq.curve_keypair()
options = weida_zmq.SocketOptions()
options.set("ZMQ_CURVE_SERVER", True)
options.set("ZMQ_CURVE_SECRETKEY", server_secret)
options.set("ZMQ_ZAP_DOMAIN", "global")

# A ZAP handler is a REP socket bound to weida_zmq.ZAP_ENDPOINT: it reads a request, answers
# [b"1.0", request_id, b"200", b"", user_id, b""], and needs no callback registered anywhere.
```

A `CurveKey` is one type for both halves of a pair, so it treats every key as a secret: its
`repr` prints no octets, `hash()` is keyed per process and `==` compares every octet.

## One operation at a time, and `split()`

A socket does one operation at a time: a blocking `send` waits behind a blocking `recv` of another
thread on the same object. Where the two directions are independent, `await socket.split()` hands
out a sending and a receiving half onto the same connections (DEALER, ROUTER, PAIR, XPUB, XSUB),
usable at the same time; the object that was split is retired. REQ and REP have no halves: their
two directions alternate.

## Not here

Named row by row, against pyzmq 27.2.0 and libzmq 4.3.5, in the
[parity document](https://weida.doodleshnookie.net/libraries/zmq-py/): the draft socket types and
the transports the library does not implement (`udp://`, `pgm://`, `ws://`, ...), GSSAPI, pyzmq's
`Poller`, `sock.fd` and `sock.events`, `send_string` and `send_pyobj` (a payload is `bytes`), and
`zmq.auth`'s authenticator framework.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [parity document](https://weida.doodleshnookie.net/libraries/zmq-py/): every row against pyzmq,
  every deviation and every test
- [Repository](https://github.com/tuco86/weida), package in `crates/zmq/weida-zmq-py`

Status: alpha (`0.1.0aN`). Breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.

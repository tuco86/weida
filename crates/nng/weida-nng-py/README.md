# weida-nng for Python

nanomsg/NNG's Scalability Protocols for Python, synchronous and asyncio, over `libweida_nng`:
the C ABI of the Rust `weida-nng` library, loaded through cffi. It is an SP implementation of its
own, not a binding of the NNG C library: nothing of NNG is linked and nothing but the wheel's own
library is needed.

- **Eleven protocols as eleven classes.** `ReqSocket`, `RepSocket`, `PushSocket`, `PullSocket`,
  `PubSocket`, `SubSocket`, `Pair0Socket`, `Pair1Socket`, `SurveyorSocket`, `RespondentSocket` and
  `BusSocket`, over `tcp://`, `tls+tcp://`, `ipc://` and `inproc://`. A PUB has no `recv` and a PULL
  has no `send`.
- **Contexts as objects.** `socket.context()` on REQ, REP, SURVEYOR and RESPONDENT hands out a
  transaction of its own, so concurrent requests are concurrent and `ESTATE` is per context.
- **NNG's errno vocabulary as classes.** `ESTATE`, `ETIMEDOUT`, `ECLOSED` and twenty more, each
  under `NngError`, each with `errno`, `cause` and `condition`.
- **Options refused where they are written.** `SocketOptions` validates at construction, and
  `OPTIONS` / `option("NNG_OPT_...")` say for every name of `nng_options(5)` whether this library
  honours it and, if not, why.
- **TLS, raw sockets, pipes.** `SocketOptions(tls=Tls(...))` for `tls+tcp://`; `RawSocket` and
  `device` for forwarders; `socket.pipes()` and `socket.pipe_events()` for what is connected, the
  peer credentials of an `ipc://` pipe and what TLS verified, and a gate that accepts or rejects a
  connection before it becomes a pipe.

## Install

```sh
pip install weida-nng
```

`weida-nng` is published as wheels only. Each wheel contains `libweida_nng`, so installing needs no
Rust toolchain and no compiler, and every wheel is `py3-none`: one wheel serves CPython 3.9 and
later, free-threaded CPython and PyPy. With
[`weida[nng]`](https://weida.doodleshnookie.net/libraries/weida-py/) (which adds
`weida-native-full`) both packages share one native library and `weida.nng` is this module. From a
checkout, `crates/nng/weida-nng-py/package.sh` builds a wheel (needs Rust).

## asyncio

```python
import asyncio

import weida_nng


async def main() -> None:
    context = weida_nng.Context()
    server = weida_nng.RepSocket(context)
    client = weida_nng.ReqSocket(context)

    url = await server.listen("tcp://127.0.0.1:0")  # the port the kernel chose
    await client.dial(url)

    await client.send(b"Hello")
    assert await server.recv() == b"Hello"
    await server.send(b"World")
    assert await client.recv() == b"World"

    await context.shutdown()


asyncio.run(main())
```

Two coroutines may use one socket at the same time: a receive parked on an empty socket does not
hold it against a send. A cancelled task cancels the operation underneath, and a cancelled receive
loses nothing.

## No event loop? `weida_nng.sync`

The same sockets and contexts, blocking, for a process with no asyncio loop in it:

```python
from weida_nng import SocketOptions, sync

# A timeout is what turns a stalled exchange into an exception rather than a
# parked thread: NNG's default is to wait forever.
options = SocketOptions(recv_timeout=5.0, send_timeout=5.0)

context = sync.Context()
server = sync.RepSocket(context, options)
client = sync.ReqSocket(context, options)
url = server.listen("tcp://127.0.0.1:0")
client.dial(url)

client.send(b"Hello")
assert server.recv() == b"Hello"
server.send(b"World")
assert client.recv() == b"World"

context.shutdown()
```

The surfaces share one implementation: no protocol behaviour is written twice, and a `sync` socket
and an asyncio socket exchange a message. The value classes and the exceptions are the same
objects on both. The GIL is released while a call blocks, so one thread parked in `recv` does not
stop another, and Ctrl-C ends a wait.

## TLS

```python
server_tls = weida_nng.Tls(cert="server.pem", key="server.key", auth_mode=weida_nng.AuthMode.NONE)
client_tls = weida_nng.Tls("ca.pem", server_name="broker.example")  # PEM bytes, a path, or a list

server = weida_nng.RepSocket(context, weida_nng.SocketOptions(tls=server_tls))
client = weida_nng.ReqSocket(context, weida_nng.SocketOptions(tls=client_tls))
url = await server.listen("tls+tcp://0.0.0.0:5556")
await client.dial("tls+tcp://broker.example:5556")
assert client.pipes()[0].tls_verified
```

A listener that asks its clients for a certificate gives `Tls` an authority and the default
`AuthMode.REQUIRED`. The key is write only. A `tls+tcp://` endpoint on a socket with no `Tls` is
refused.

## Pipes

`socket.pipes()` is a snapshot of `PipeInfo` (role, peer protocol, addresses, the user, group and
process of an `ipc://` peer, what TLS verified). `socket.pipe_events()` is a stream of the three
events a socket tells of its pipes, and an `add_pre` event is a question the application answers:

```python
events = server.pipe_events()
async for event in events:  # in a task of its own
    if event.kind == "add_pre":
        event.accept() if event.pipe.peer == "push" else event.reject("not on the list")
```

## Errors

```python
try:
    await responder.send(b"unasked")
except weida_nng.ESTATE as wrong_order:
    assert wrong_order.errno == "ESTATE"
```

## Not here

- **No second reactor to share.** `Context.current()` and `Context.sharing(other)` refuse: the
  library owns one reactor per context.
- **`NNG_OPT_PAIR1_POLY`**, which the library refuses and NNG's own manual deprecates.
- **Message objects on the cooked sockets**: a payload is `bytes` in and `bytes` out. `Message`
  exists for `RawSocket`, where the protocol header is the application's.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/nng-py/): every row against pynng,
  every deviation and every test
- [Repository](https://github.com/tuco86/weida), package in `crates/nng/weida-nng-py`

Status: alpha (`0.1.0aN`). Breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.

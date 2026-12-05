# weida-nats for Python

A Core NATS **client** for Python, synchronous and asyncio, over `libweida_nats`: the C ABI of the
Rust `weida-nats` client, loaded through cffi. A request's window is mandatory, the `503` of "nobody
is listening" is its own exception class, and the server's refusals are something you can read.

- **Request-reply that cannot hang.** `request(subject, payload, timeout)` has no default window.
  `NoResponders` (nobody was subscribed, now) and `RequestTimeout` (somebody may well have been)
  are different classes, because the two facts need different handling.
- **The library's failures as classes.** Every failure is a class under `weida_nats.NatsError`,
  one per variant of the library's error enum, with `errno`, `cause`, and where there is one
  `condition`, `max` and `os_errno`.
- **TLS**, trust anchors and client identity included, and **signers** for NKey and JWT
  authentication, on both surfaces.
- **What the server refused** after a publish returned: `connection.refusals()`.

## Install

```sh
pip install weida-nats
```

`weida-nats` is published as wheels only. Each wheel contains `libweida_nats`, so installing needs
no Rust toolchain and no compiler, and every wheel is `py3-none`: one wheel serves CPython 3.9 and
later, free-threaded CPython and PyPy. With
[`weida[nats]`](https://weida.doodleshnookie.net/libraries/weida-py/) (which adds
`weida-native-full`) both packages share one native library and `weida.nats` is this module. From
a checkout, `crates/nats/weida-nats-py/package.sh` builds a wheel (needs Rust).

## asyncio

```python
import asyncio

import weida_nats


async def main() -> None:
    nats = await weida_nats.connect("127.0.0.1", 4222)

    orders = await nats.subscribe("orders.>")
    await nats.publish("orders.created", b"{}")
    message = await orders.next()
    assert message.subject_str == "orders.created"

    # The window is mandatory: a request API that can hang is a bug.
    reply = await nats.request("service.echo", b"ping", 2.0)
    assert reply.payload == b"ping"

    await nats.close()


asyncio.run(main())
```

A subscription is an async iterator (`async for message in orders`), beside `next()`,
`try_next()`, `unsubscribe()` and `unsubscribe_after(n)`. Every call is a coroutine: nothing blocks
the event loop, and a cancelled task cancels the operation underneath and loses no message.

## Without an event loop

`weida_nats.sync` is the same client for a program with no asyncio loop. Where the asyncio
surface has cancellation, a blocking receive has a deadline:

```python
from weida_nats import sync

nats = sync.connect("127.0.0.1", 4222)
orders = nats.subscribe("orders.>")
nats.publish("orders.created", b"{}")

message = orders.next_msg(2.0)  # raises weida_nats.RequestTimeout; None once the subscription ended
reply = nats.request("service.echo", b"ping", 2.0)
nats.close()
```

The value classes and the exceptions are the same objects on both surfaces; the GIL is released
while blocked, so one thread per subscription is several threads and not one.

## TLS

```python
tls = weida_nats.TlsConfig("ca.pem", server_name="nats.example")  # PEM bytes, a path, or a list
nats = await weida_nats.connect("nats.example", 4222, tls=tls)
```

A client certificate is `TlsConfig(..., identity=(chain_pem, key_pem))`. Which authorities are
trusted is yours to say: there is no default store, and verifying with no anchor is refused.

## Authentication

`token=`, `user=` with `password=`, `jwt=` and `nkey_signer=` are alternatives. The two forms that
sign the server's nonce take a callable (a coroutine function on the asyncio surface): it receives
the nonce as `bytes`, unchanged, and returns the base64url signature, or a `(signature,
public_key)` pair for an NKey. No key is held and no algorithm is chosen by this package:

```python
def sign(nonce: bytes) -> tuple:
    return my_ed25519_sign(seed, nonce), public_key

nats = await weida_nats.connect("127.0.0.1", 4222, nkey_signer=sign)
```

## Refusals

Publishing succeeds when the operation was queued, and nothing more. What the server refuses
afterwards arrives on a reader:

```python
refusals = nats.refusals()
await nats.publish("secret.x", b"nope")
refusal = await refusals.next()
assert refusal.kind is weida_nats.RefusalKind.PERMISSION_VIOLATION
```

## Not here

- **No reconnect.** Neither the library nor this package redials: the protocol has no client
  session to restore, and what a policy needs is exposed (`closed()`, `info().connect_urls`,
  `lame_duck_notice()`).
- **No JetStream, no push callbacks, no drain.** A subscription is pulled from, never pushed into.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/nats-py/): every row against nats-py,
  every deviation and every test
- [Repository](https://github.com/tuco86/weida), package in `crates/nats/weida-nats-py`

Status: alpha (`0.1.0aN`). Breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.

# weida-amqp for Python

An AMQP 1.0 **client** for Python, synchronous and asyncio, over `libweida_amqp`: the C ABI of the
Rust `weida-amqp` client, loaded through cffi. The OASIS standard's own error conditions are
exception classes, `await send` returns the delivery's terminal state, and credit is granted by you.

```python
import asyncio
import weida_amqp

async def main():
    connection = await weida_amqp.connect("127.0.0.1", 5672, container_id="app")
    session = await connection.begin()

    sender = await session.attach("orders", "sender", "/queues/orders")
    outcome = await sender.send(b"an order")
    assert outcome.name == "accepted"        # what the receiver committed to

    receiver = await session.attach("invoices", "receiver", "/queues/invoices")
    await receiver.grant_credit(10)          # nothing arrives before this
    async for delivery in receiver:
        print(delivery.body())
        await receiver.accept(delivery.delivery_id)
        break

    await connection.close()

asyncio.run(main())
```

## Install

```sh
pip install weida-amqp
```

`weida-amqp` is published as wheels only. Each wheel contains `libweida_amqp`, so installing needs
no Rust toolchain and no compiler, and every wheel is `py3-none`: one wheel serves CPython 3.9 and
later, free-threaded CPython and PyPy. With
[`weida[amqp]`](https://weida.doodleshnookie.net/libraries/weida-py/) (which adds
`weida-native-full`) both packages share one native library and `weida.amqp` is this module. From
a checkout, `crates/amqp/weida-amqp-py/package.sh` builds a wheel (needs Rust).

## Without an event loop

```python
from weida_amqp import sync

connection = sync.connect("127.0.0.1", 5672)
session = connection.begin()
sender = session.attach("orders", "sender", "/queues/orders")
assert sender.send(b"an order").name == "accepted"
connection.close()
```

`weida_amqp.sync` is the same client with the waiting moved: every method blocks, the value classes
and the exceptions are the same objects, and `next_delivery(timeout=...)` returns `None` where the
asyncio surface has cancellation. The GIL is released while blocked.

## Three things this client insists on

- **`await send` returns the delivery's terminal state**, not a boolean. On an unsettled link it
  completes when the peer's `disposition` has settled the delivery. On a `settled`-mode link it
  returns `None`, because nothing is coming and nothing can be concluded: that mode's whole cost,
  said out loud.
- **Credit is granted explicitly.** `grant_credit(n)`, and nothing before it. Link credit is the
  receiver's instrument; a client that granted some behind your back would be choosing your
  prefetch.
- **The answering `attach` is data.** `negotiated()` reports the settle modes actually in force and
  the termini the peer actually created, because a broker may narrow what you asked for.

## TLS and SASL

```python
tls = weida_amqp.TlsClient("ca.pem", server_name="broker.example")  # PEM bytes, a path, or a list
connection = await weida_amqp.connect("broker.example", 5671, tls=tls)
```

`tls_mode` is `"direct"` (TLS from the first octet, what `amqps` means; the default with `tls`) or
`"layered"` (TLS negotiated in-band). A client certificate is `TlsClient(..., identity=(chain_pem,
key_pem))`, and SASL is one of `sasl_anonymous=True`, `sasl_user=` with `sasl_password=` (PLAIN), or
`sasl_external=True` (the identity is in the certificate). Verifying with no trust anchor is refused
before a socket is opened.

## Messages and termini

`send` takes bytes (a `data` section), a `str` with `text=True` (an `amqp-value`), or a `Message`,
and every field of the header and the properties, the application properties, the annotations and
the footer. A `Source` or `Target` gives a link durability, an expiry policy, a filter or a dynamic
node; a `Delivery` reads every section back, decoded once.

## Errors

One family under `weida_amqp.AmqpError`: a class per client-side failure (`HandshakeTimeout`,
`ConnectionGone`, `Configuration`, ...) and a class per error condition the specification names
(`LinkStolen`, `SessionWindowViolation`, `ResourceLimitExceeded`, ...). `weida_amqp.CONDITIONS` maps
each class name to its `amqp:...` symbol.

## Differences from `python-qpid-proton`

Row by row in [`docs/libraries/amqp-py.md`](https://weida.doodleshnookie.net/libraries/amqp-py/).

## Building from this checkout

```sh
sh crates/amqp/weida-amqp-py/develop.sh    # venv, editable install, both test tiers
sh crates/amqp/weida-amqp-py/package.sh    # release wheel, proved with no Rust on PATH
```

Status: alpha (`0.1.0aN`). Breaking changes are permitted within `0.x`.

Licensed under MIT OR Apache-2.0.

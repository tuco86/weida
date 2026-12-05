"""What the wheel must do, run from a fresh virtualenv that holds only it.

Not a test suite (that is `tests/`, against an editable install): the
wheel's own proof, with no cargo or compiler on PATH, of the three things a
wheel can get wrong. It imports, its metadata carries the workspace version,
and a round trip works: synchronous over QUIC with a pinned key, and asyncio
over the in-process transport.
"""

import asyncio
import importlib.metadata
import os
import sys
import threading

import weida
import weida.asyncio as wa

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "shared"))
from pep440 import pep440  # noqa: E402

WAIT = 10.0
EXTRAS = {"mqtt", "amqp", "nats", "nng", "zmq", "http", "full"}


def metadata() -> None:
    distribution = importlib.metadata.distribution("weida")
    assert distribution.metadata["Name"] == "weida", distribution.metadata["Name"]
    expected = pep440(os.environ["WEIDA_WORKSPACE_VERSION"])
    assert distribution.version == expected, (distribution.version, expected)
    extras = set(distribution.metadata.get_all("Provides-Extra") or [])
    assert extras == EXTRAS, extras
    requires = [r for r in (distribution.requires or []) if "extra ==" in r]
    assert all(f"=={distribution.version}" in r for r in requires), requires
    assert weida.version() == os.environ["WEIDA_WORKSPACE_VERSION"], weida.version()
    print(f"weida {distribution.version} installed as a wheel, libweida {weida.version()}")


def sync_quic() -> None:
    identity = weida.Identity.generate()
    fingerprint = identity.fingerprint()
    runtime = weida.Runtime.owned()
    listener = runtime.listener()
    binding = listener.bind_quic("127.0.0.1:0", weida.ServerTls(identity), WAIT)
    replier = listener.replier("/echo")

    def serve() -> None:
        request = replier.accept(WAIT)
        body = request.take_body()
        received = b""
        while chunk := body.read(4, WAIT):
            received += chunk
        reply = request.reply(weida.TransferMeta("text/plain"), WAIT)
        reply.write_all(received[::-1], WAIT)
        reply.finish().delivered(WAIT)

    server = threading.Thread(target=serve)
    server.start()
    requester = runtime.requester(weida.ClientTls(weida.Trust().add_pin(fingerprint)))
    requester.connect(f"weida://{fingerprint}@{binding.local_addr()}/echo", WAIT)
    reply = requester.request(b"streamed over quic", WAIT)
    assert reply.meta().content_type == "text/plain"
    message = reply.collect(1024, WAIT)
    assert message.payload == b"ciuq revo demaerts", message.payload
    server.join(WAIT)
    for handle in (requester, replier, binding, listener):
        handle.drop()
    runtime.shutdown(WAIT)
    print("sync round trip over QUIC with a pinned key: ok")


async def asyncio_inproc() -> None:
    runtime = wa.Runtime.owned()
    listener = runtime.listener()
    binding = listener.bind_inproc("smoke")
    replier = listener.replier("/echo")
    requester = runtime.requester(weida.ClientTls(weida.Trust()))
    await requester.connect("weida+inproc://smoke/echo")

    async def serve() -> None:
        request = await replier.accept()
        body = await request.take_body().collect(1024)
        reply = await request.reply()
        await reply.write_all(body.payload.upper())
        await reply.finish().delivered()

    server = asyncio.ensure_future(serve())
    reply = await requester.request(b"in process")
    assert (await reply.collect(1024)).payload == b"IN PROCESS"
    await server
    for handle in (requester, replier, binding, listener):
        handle.drop()
    await runtime.shutdown()
    print("asyncio round trip in process: ok")


metadata()
sync_quic()
asyncio.run(asyncio_inproc())

"""Credentials on the `CONNECT` line, and the signers that answer the server's
nonce.

The scripted server's `INFO` carries a nonce, and the `CONNECT` it records is
what the client wrote. A signer is the caller's callable: it receives the nonce
as `bytes`, unchanged, and answers with the signature, which the library puts on
the line. The connect is bounded by the nonce queue being served *while it
runs*: a connect that only waited on its own descriptor would hang until the
queue's bound refused the request, and every test here that returns is the
proof that it does not.
"""

import asyncio

import pytest

import scripted
import weida_nats
from weida_nats import sync

NONCE = "bm9uY2UtMTIz"


@pytest.fixture
def challenging():
    """A scripted server whose `INFO` asks for authentication and carries a nonce."""
    running = scripted.Server.start(info=dict(scripted.FULL_INFO, auth_required=True, nonce=NONCE))
    try:
        yield running
    finally:
        running.stop()


class TestPlainCredentials:
    def test_a_token(self, server):
        nats = sync.connect("127.0.0.1", server.port, token="s3cret")
        nats.close()
        assert server.connect["auth_token"] == "s3cret"

    def test_a_user_and_a_password(self, server):
        nats = sync.connect("127.0.0.1", server.port, user="alice", password="hunter2")
        nats.close()
        assert server.connect["user"] == "alice"
        assert server.connect["pass"] == "hunter2"

    def test_a_jwt_without_a_signer_signs_nothing(self, server):
        nats = sync.connect("127.0.0.1", server.port, jwt="eyJ.payload.sig")
        nats.close()
        assert server.connect["jwt"] == "eyJ.payload.sig"
        assert "sig" not in server.connect


class TestTheSignerOnTheSynchronousSurface:
    def test_an_nkey_signer_gets_the_nonce_unchanged_and_answers_a_pair(self, challenging):
        seen = []

        def sign(nonce):
            seen.append(nonce)
            return ("SIGNATURE", "UPUBLICKEY")

        nats = sync.connect("127.0.0.1", challenging.port, nkey_signer=sign)
        nats.close()
        assert seen == [NONCE.encode()]
        assert challenging.connect["sig"] == "SIGNATURE"
        assert challenging.connect["nkey"] == "UPUBLICKEY"

    def test_a_jwt_signer_answers_a_bare_signature(self, challenging):
        nats = sync.connect("127.0.0.1", challenging.port, jwt="eyJ.payload.sig", signer=lambda nonce: "SIGNATURE")
        nats.close()
        assert challenging.connect["jwt"] == "eyJ.payload.sig"
        assert challenging.connect["sig"] == "SIGNATURE"

    def test_a_signer_that_raises_fails_the_connect_chained_to_what_it_raised(self, challenging):
        class Refused(Exception):
            pass

        def sign(nonce):
            raise Refused("the key is locked")

        with pytest.raises(weida_nats.Signature) as failed:
            sync.connect("127.0.0.1", challenging.port, nkey_signer=sign)
        assert isinstance(failed.value.__cause__, Refused)

    @pytest.mark.parametrize("answer", [None, b"bytes", 5, ("only one",), ("a", "b", "c")])
    def test_an_answer_of_another_shape_fails_the_connect(self, challenging, answer):
        with pytest.raises(weida_nats.Signature) as failed:
            sync.connect("127.0.0.1", challenging.port, nkey_signer=lambda nonce: answer)
        assert isinstance(failed.value.__cause__, TypeError)

    def test_an_nkey_answer_without_a_public_key_fails_the_connect(self, challenging):
        with pytest.raises(weida_nats.Signature):
            sync.connect("127.0.0.1", challenging.port, nkey_signer=lambda nonce: "SIGNATURE")

    def test_a_coroutine_function_needs_the_asyncio_surface(self, challenging):
        async def sign(nonce):
            return "SIGNATURE"

        with pytest.raises(weida_nats.Signature) as failed:
            sync.connect("127.0.0.1", challenging.port, jwt="eyJ", signer=sign)
        assert "asynchronous signer" in str(failed.value.__cause__)


class TestTheSignerOnTheAsyncioSurface:
    def test_an_nkey_signer_is_served_while_the_connect_is_awaited(self, challenging, run):
        seen = []

        def sign(nonce):
            seen.append(nonce)
            return ("SIGNATURE", "UPUBLICKEY")

        async def scenario():
            nats = await weida_nats.connect("127.0.0.1", challenging.port, nkey_signer=sign)
            await nats.close()

        run(scenario())
        assert seen == [NONCE.encode()]
        assert challenging.connect["sig"] == "SIGNATURE"
        assert challenging.connect["nkey"] == "UPUBLICKEY"

    def test_a_coroutine_function_can_be_the_signer(self, challenging, run):
        async def sign(nonce):
            await asyncio.sleep(0)
            return "SIGNATURE"

        async def scenario():
            nats = await weida_nats.connect("127.0.0.1", challenging.port, jwt="eyJ", signer=sign)
            await nats.close()

        run(scenario())
        assert challenging.connect["sig"] == "SIGNATURE"

    def test_a_signer_that_raises_fails_the_connect_chained_to_what_it_raised(self, challenging, run):
        async def sign(nonce):
            raise KeyError("no such key")

        async def scenario():
            with pytest.raises(weida_nats.Signature) as failed:
                await weida_nats.connect("127.0.0.1", challenging.port, nkey_signer=sign)
            assert isinstance(failed.value.__cause__, KeyError)

        run(scenario())

    def test_an_answer_of_another_shape_fails_the_connect(self, challenging, run):
        async def scenario():
            with pytest.raises(weida_nats.Signature) as failed:
                await weida_nats.connect("127.0.0.1", challenging.port, nkey_signer=lambda nonce: 5)
            assert isinstance(failed.value.__cause__, TypeError)

        run(scenario())

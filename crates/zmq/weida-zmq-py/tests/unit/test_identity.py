"""The three ZeroMQ identities, as three types that convert to nothing."""

import pytest

import weida_zmq


def test_curve_keys_are_taken_as_32_bytes_or_40_characters_of_z85():
    public, secret = weida_zmq.curve_keypair()
    assert isinstance(public, weida_zmq.CurveKey)
    assert len(public.bytes) == 32
    assert len(public.z85) == 40
    # Both forms name the same key.
    assert weida_zmq.CurveKey(public.bytes) == public
    assert weida_zmq.CurveKey(public.z85) == public
    assert weida_zmq.CurveKey(public.z85.encode()) == public
    # X25519 derives the public key from the secret one, which is why a CURVE
    # server need not be told its own.
    assert secret.public_key() == public
    assert public != secret
    for wrong in [b"", b"too short", b"x" * 31, "Z" * 39]:
        with pytest.raises(weida_zmq.EINVAL):
            weida_zmq.CurveKey(wrong)


def test_a_curve_key_never_shows_its_octets_in_a_repr_or_a_str():
    """`CurveKey` is one type for the public and the secret half, so none of
    them may print: a log line, a traceback or an assertion diff holding the
    secret half would be the secret on a disk."""
    public, secret = weida_zmq.curve_keypair()
    for key in (public, secret, weida_zmq.CurveKey(secret.z85)):
        for text in (repr(key), str(key), f"{key}", f"{[key]}", f"{{'k': {key!r}}}"):
            assert key.z85 not in text
            assert key.bytes.hex() not in text.lower()
            assert key.z85[:8] not in text
            assert "CurveKey" in text, "it still says what it is"


def test_a_curve_keys_hash_is_not_made_of_its_octets():
    public, secret = weida_zmq.curve_keypair()
    leading = int.from_bytes(secret.bytes[:8], "little")
    assert hash(secret) not in (leading, leading - (1 << 64))
    # Equal keys still hash equal and work as dictionary keys: a ZAP handler's
    # allow list is a set of them.
    twin = weida_zmq.CurveKey(secret.z85)
    assert hash(twin) == hash(secret)
    assert {secret: "s", public: "p"}[twin] == "s"
    assert len({public, weida_zmq.CurveKey(public.bytes), secret}) == 2


def test_curve_keys_compare_by_every_octet():
    key = weida_zmq.CurveKey(bytes(range(32)))
    assert key == weida_zmq.CurveKey(bytes(range(32)))
    for position in range(32):
        other = bytearray(range(32))
        other[position] ^= 1
        assert key != weida_zmq.CurveKey(bytes(other)), position
    assert key != bytes(range(32))
    assert key != key.z85


def test_the_three_identities_are_three_types_that_convert_to_nothing_else():
    key = weida_zmq.CurveKey(b"k" * 32)
    routing_id = weida_zmq.RoutingId(b"worker-3")
    user = weida_zmq.ZapUserId("admin")

    assert type(key) is not type(routing_id)
    assert type(routing_id) is not type(user)
    # None of them is any of the others, whatever their octets say.
    assert key != routing_id
    assert routing_id != user
    assert user != key
    # A routing id is octets a peer asserts about itself, checked here.
    assert routing_id.bytes == b"worker-3"
    assert routing_id == b"worker-3"
    for wrong in [b"", b"\x00leading-zero", b"x" * 256]:
        with pytest.raises(weida_zmq.EINVAL):
            weida_zmq.RoutingId(wrong)
    # And no weida identity exists here to convert to: the module has none.
    assert not [name for name in dir(weida_zmq) if "ingerprint" in name]
    assert not [name for name in dir(weida_zmq) if "rincipal" in name]

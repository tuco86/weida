"""SWARM over the in-process transport: a declined session, and the piece
tree's input errors. The fetches served on threads, which wait for timeouts
to run out, are integration tests (`tests/integration/test_swarm_seeding.py`)."""

import itertools

import pytest

import weida

WAIT = 5.0

_BUSES = itertools.count()

# 18 pieces of 1 KiB, the last one short.
LEN = 17 * 1024 + 100
DATA = bytes(((i * 0x9E3779B1) & 0xFFFFFFFF) >> 24 for i in range(LEN))


def bus() -> str:
    return f"py-swarm-{next(_BUSES)}"


def client_tls() -> weida.ClientTls:
    return weida.ClientTls(weida.Trust())


def test_a_declined_session_leaves_the_fetch_not_connected():
    server = weida.Runtime.owned()
    client = weida.Runtime.owned()
    name = bus()
    listener = server.listener()
    binding = listener.bind_inproc(name)
    seeder = listener.seeder("/blob")
    swarm = client.swarm(client_tls())
    swarm.connect(f"weida+inproc://{name}/blob", WAIT)

    piece_list = weida.PieceList.of(DATA, weida.PIECE_SIZE_MIN_LOG2)
    blob = piece_list.blob()
    have = weida.Bits(18)
    short = weida.Bits(17)
    with pytest.raises(weida.InvalidArgument):
        swarm.fetch(blob, short)
    with pytest.raises(TypeError):
        swarm.fetch(blob, have, list=b"x")

    fetch = swarm.fetch(blob, have)
    # The orders are written, nobody answers yet.
    with pytest.raises(weida.Again):
        fetch.next(0)
    # The maps answer while a read is in flight.
    assert fetch.delivered().ones() == 0
    assert fetch.blob().count() == 18

    session = seeder.accept(WAIT)
    assert session.next(WAIT) is not None
    # The order before is unanswered.
    with pytest.raises(weida.Protocol):
        session.next(0)
    session.decline(WAIT)

    with pytest.raises(weida.NotConnected):
        fetch.next(WAIT)
    assert fetch.delivered().ones() == 0
    assert fetch.list() is None

    for handle in (fetch, short, have, blob, piece_list, swarm, seeder, binding, listener):
        handle.drop()
    client.shutdown(WAIT)
    server.shutdown(WAIT)


def test_piece_tree_input_errors_raise_at_once():
    with pytest.raises(ValueError):
        weida.Blob(b"short", 1)
    with pytest.raises(weida.InvalidArgument):
        weida.Blob(bytes(weida.BLOB_ID_LEN), 1, 9)
    with pytest.raises(weida.InvalidArgument):
        weida.TreeHasher(weida.PIECE_SIZE_MAX_LOG2 + 1)
    # Padding bits set.
    with pytest.raises(weida.InvalidArgument):
        weida.Bits.from_bytes(18, b"\xff\xff\xff")
    with pytest.raises(TypeError):
        weida.PieceList()
    with pytest.raises(TypeError):
        weida.Bits.full(True)
    with pytest.raises(ValueError):
        weida.Bits(-1)
    assert weida.Bits.from_bytes(18, b"\x55\x55\x01").ones() == 9

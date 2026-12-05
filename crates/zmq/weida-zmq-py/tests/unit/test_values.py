"""The message value: a `Multipart` is one value of `bytes` frames."""

import pytest

import weida_zmq


def test_multipart_is_a_sequence_of_frames():
    message = weida_zmq.Multipart(b"one", b"", b"three")
    assert len(message) == 3
    assert message[0] == b"one"
    assert message[1] == b""
    assert message[-1] == b"three"
    assert list(message) == [b"one", b"", b"three"]
    assert message.frames == [b"one", b"", b"three"]
    assert message == [b"one", b"", b"three"]
    assert message == weida_zmq.Multipart([b"one", b"", b"three"])
    assert message != [b"one"]
    assert message != "not a message"
    with pytest.raises(IndexError):
        message[3]
    assert "3 frame(s)" in repr(message)


def test_a_message_of_no_frames_does_not_exist():
    with pytest.raises(weida_zmq.EINVAL) as empty:
        weida_zmq.Multipart()
    assert empty.value.errno == "EINVAL"
    # The smallest message is one empty frame, and that one is legal: it is
    # the envelope delimiter every request-reply pattern prepends.
    assert len(weida_zmq.Multipart(b"")) == 1

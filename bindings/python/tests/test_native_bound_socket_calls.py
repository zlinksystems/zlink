"""PAIR/DEALER send and message-socket recv_into are native methods.

The extension supplies them as socket-class methods so a call enters C
directly: no Python wrapper frame, ``int(flags)``, argument tuple or
``PyArg_ParseTuple``. Behavior must stay identical to the Python wrapper.
"""

import pytest

import zlink
from zlink._runtime.handles.native_support import _native_extension

native_only = pytest.mark.skipif(
    _native_extension is None, reason="native extension not built"
)


@pytest.fixture
def pair():
    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.create_pair_socket(context) as receiver,
        zlink.create_received() as received,
    ):
        sender.options.linger_ms = receiver.options.linger_ms = 0
        receiver.options.receive_timeout_ms = 1000
        sender.bind("inproc://native-bound-calls")
        receiver.connect("inproc://native-bound-calls")
        yield sender, receiver, received


@native_only
def test_pair_send_and_recv_into_are_native_methods(pair):
    sender, receiver, _ = pair
    assert type(sender.send).__name__ == "builtin_function_or_method"
    assert type(receiver.recv_into).__name__ == "builtin_function_or_method"


@native_only
def test_dealer_send_and_recv_into_are_native_methods():
    with zlink.create_context() as context, zlink.create_dealer_socket(context) as dealer:
        assert type(dealer.send).__name__ == "builtin_function_or_method"
        assert type(dealer.recv_into).__name__ == "builtin_function_or_method"


def test_recv_into_keeps_argument_contract(pair):
    sender, receiver, received = pair
    with pytest.raises(TypeError, match="received must be a Received"):
        receiver.recv_into(None)
    with pytest.raises(TypeError):
        receiver.recv_into(received, zlink.RecvFlags.DONT_WAIT)
    with pytest.raises(TypeError):
        receiver.recv_into(received, unknown=1)
    assert receiver.recv_into(received, flags=zlink.RecvFlags.DONT_WAIT) is False
    sender.send().message(b"x").submit_sync()
    assert receiver.recv_into(received, flags=0) is True
    assert received.to_bytes_list() == [b"x"]
    sender.send().message(b"y").submit_sync()
    assert receiver.recv_into(received=received, flags=0) is True
    assert received.to_bytes_list() == [b"y"]
    with pytest.raises(TypeError):
        receiver.recv_into()
    with pytest.raises(TypeError):
        receiver.recv_into(received, received=received)

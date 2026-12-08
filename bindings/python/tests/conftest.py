from contextlib import contextmanager
import ctypes
from pathlib import Path
import socket
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"

if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


@pytest.fixture
def pair():
    import zlink

    with (
        zlink.create_context() as context,
        zlink.create_pair_socket(context) as sender,
        zlink.create_pair_socket(context) as receiver,
        zlink.create_received() as received,
    ):
        sender.options.linger_ms = receiver.options.linger_ms = 0
        receiver.options.receive_timeout_ms = 1000
        receiver.bind("inproc://pair-send-builder")
        sender.connect("inproc://pair-send-builder")
        yield sender, receiver, received


@pytest.fixture(params=["dealer", "router"])
def managed_link(request):
    import zlink

    with (
        zlink.create_context() as context,
        zlink.create_dealer_socket(context) as dealer,
        zlink.create_router_socket(context) as router,
        zlink.create_received() as received,
    ):
        for sock in (dealer, router):
            sock.options.linger_ms = 0
            sock.options.receive_timeout_ms = 1000
            sock.options.send_timeout_ms = 1000
        router.router_options.mandatory = True
        dealer.set_routing_id(b"builder-dealer")
        router.bind("inproc://managed-send-builder")
        dealer.connect("inproc://managed-send-builder")
        if request.param == "dealer":
            yield dealer, router, received, ()
        else:
            dealer.send().message(b"ready").submit_sync()
            assert router.recv_into(received)
            yield router, dealer, received, (received.routing_id,)


@pytest.fixture
def stream_link():
    import zlink

    with (
        zlink.create_context() as context,
        zlink.create_stream_socket(context) as stream,
        zlink.create_received() as received,
        socket.socket() as client,
    ):
        stream.stream_options.recv_mode = zlink.StreamRecvMode.RAW
        stream.options.linger_ms = 0
        stream.options.receive_timeout_ms = 1000
        stream.options.send_timeout_ms = 1000
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            address = probe.getsockname()
        stream.bind(f"tcp://127.0.0.1:{address[1]}")
        client.settimeout(1)
        client.connect(address)
        client.sendall(b"ready")
        assert stream.recv_into(received)
        yield stream, client, received.routing_id


@pytest.fixture
def vectorcall():
    call = ctypes.PYFUNCTYPE(
        ctypes.py_object, ctypes.py_object, ctypes.POINTER(ctypes.py_object),
        ctypes.c_size_t, ctypes.py_object,
    )(("PyObject_Vectorcall", ctypes.pythonapi))

    def with_empty_kwnames(method, payload):
        # Calling with **{} in Python need not pass an empty tuple to vectorcall.
        args = (ctypes.py_object * 1)(payload)
        return call(method, args, 1, ())

    return with_empty_kwnames


@pytest.fixture(params=["pair", "dealer", "router", "stream"])
def unconnected_sender(request):
    import zlink

    kind = request.param
    factory, args, tail = {
        "pair": (zlink.create_pair_socket, (), (b"",)),
        "dealer": (zlink.create_dealer_socket, (), (b"",)),
        "router": (zlink.create_router_socket, (b"unknown",), (b"",)),
        "stream": (zlink.create_stream_socket, (b"\x00\x00\x00\x01",), ()),
    }[kind]

    with zlink.create_context() as context:
        @contextmanager
        def open_sender(iteration=0):
            with factory(context) as sender:
                sender.options.linger_ms = 0
                sender.options.send_timeout_ms = 0
                if kind == "router":
                    sender.router_options.mandatory = True
                if kind != "stream":
                    sender.bind(f"inproc://native-send-{kind}-{iteration}")
                yield sender, args, tail

        yield open_sender

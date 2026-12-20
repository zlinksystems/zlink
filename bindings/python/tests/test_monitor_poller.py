# SPDX-License-Identifier: MPL-2.0

import errno
import socket
import uuid
from unittest.mock import patch

import pytest
import zlink
from zlink._runtime.eventing import poller as poller_runtime


@pytest.mark.parametrize("transport", ["inproc", "tcp"])
@pytest.mark.parametrize("monitor_alias", [False, True])
def test_monitor_poller_lifecycle(transport, monitor_alias):
    if transport == "tcp":
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            endpoint = f"tcp://127.0.0.1:{reserve.getsockname()[1]}"
    else:
        endpoint = f"inproc://monitor-poller-{uuid.uuid4()}"

    with zlink.create_context() as ctx, zlink.create_router_socket(ctx) as server, \
            zlink.create_dealer_socket(ctx) as client, client.monitor_open(
                zlink.MonitorEventMask.CONNECTION_READY | zlink.MonitorEventMask.DISCONNECTED
            ) as monitor, zlink.create_poller() as poller:
        add = poller.add_monitor if monitor_alias else poller.add_socket
        modify = poller.modify_monitor if monitor_alias else poller.modify_socket
        remove = poller.remove_monitor if monitor_alias else poller.remove_socket
        events = zlink.create_poll_events(1)
        server.bind(endpoint)
        client.connect(endpoint)
        add(monitor, zlink.PollEventFlag.POLLIN, 42)
        assert poller.size() == 1
        modify(monitor, zlink.PollEventFlag.POLLIN)

        def drain(*expected):
            # Core queues each record separately, so NO_DATA only means that the
            # next one has not arrived yet. Drain until every expected event is in.
            remaining = list(expected)
            while remaining:
                assert poller.wait(events, 2000) == 1, remaining
                assert events.slot(0) == 42
                assert events.source_kind(0) == zlink.PollSourceKind.SOCKET
                assert events.revents(0) == zlink.PollEventFlag.POLLIN
                while (event := monitor.recv(flags=zlink.RecvFlags.DONT_WAIT)) is not None:
                    if remaining and event.event == remaining[0]:
                        remaining.pop(0)
            assert poller.wait(events, 0) == 0

        drain(zlink.MonitorEventMask.CONNECTION_READY)
        server.close()
        # A disconnect is followed by a snapshot of the ready peer count.
        drain(zlink.MonitorEventMask.DISCONNECTED, zlink.MonitorEventMask.CONNECTION_READY)
        remove(monitor)
        assert poller.size() == 0
        # Queue a fresh READY event after removal, then use re-registration to
        # prove the source is ready while the old registration stays absent.
        with zlink.create_router_socket(ctx) as replacement:
            replacement.bind(endpoint)
            add(monitor, zlink.PollEventFlag.POLLIN, 42)
            assert poller.wait(events, 2000) == 1
            remove(monitor)
            assert poller.wait(events, 0) == 0
            assert monitor.recv(flags=zlink.RecvFlags.DONT_WAIT).event == zlink.MonitorEventMask.CONNECTION_READY


@pytest.mark.parametrize("monitor_alias", [False, True])
@pytest.mark.parametrize(
    ("flags", "result", "internal_errno"),
    [
        (
            zlink.PollEventFlag.POLLOUT,
            zlink.ConfigResult.NOT_SUPPORTED,
            errno.ENOTSUP,
        ),
        (
            zlink.PollEventFlag.POLLCOMPLETION,
            zlink.ConfigResult.INVALID_ARGUMENT,
            errno.EINVAL,
        ),
        (
            zlink.PollEventFlag.POLLIN | zlink.PollEventFlag.POLLCOMPLETION,
            zlink.ConfigResult.INVALID_ARGUMENT,
            errno.EINVAL,
        ),
        (
            zlink.PollEventFlag.POLLOUT | zlink.PollEventFlag.POLLCOMPLETION,
            zlink.ConfigResult.INVALID_ARGUMENT,
            errno.EINVAL,
        ),
        (
            zlink.PollEventFlag.POLLIN | zlink.PollEventFlag.POLLOUT,
            zlink.ConfigResult.NOT_SUPPORTED,
            errno.ENOTSUP,
        ),
        (
            zlink.PollEventFlag.POLLPRI,
            zlink.ConfigResult.NOT_SUPPORTED,
            errno.ENOTSUP,
        ),
    ],
)
def test_monitor_poller_forwards_core_event_error(
    monitor_alias, flags, result, internal_errno
):
    with zlink.create_context() as ctx, zlink.create_dealer_socket(ctx) as socket, \
            socket.monitor_open() as monitor, zlink.create_poller() as poller:
        add = poller.add_monitor if monitor_alias else poller.add_socket
        modify = poller.modify_monitor if monitor_alias else poller.modify_socket
        with pytest.raises(zlink.ConfigError) as error:
            add(monitor, flags, 1)
        assert error.value.result == result
        assert error.value.internal_errno == internal_errno
        assert poller.size() == 0
        add(monitor, zlink.PollEventFlag.POLLIN, 1)
        with pytest.raises(zlink.ConfigError) as error:
            modify(monitor, flags)
        assert error.value.result == result
        assert error.value.internal_errno == internal_errno
        assert poller.size() == 1
        poller.remove_monitor(monitor)


def test_monitor_event_error_comes_from_native_add_and_modify():
    with zlink.create_context() as ctx, zlink.create_dealer_socket(ctx) as socket, \
            socket.monitor_open() as monitor, zlink.create_poller() as poller:
        real = poller_runtime.lib()
        calls = []

        class Native:
            def __getattr__(self, name):
                return getattr(real, name)

            def zlink_poller_add(self, *args):
                calls.append("add")
                return int(zlink.ConfigResult.NOT_SUPPORTED)

            def zlink_poller_modify(self, *args):
                calls.append("modify")
                return int(zlink.ConfigResult.NOT_SUPPORTED)

            def zlink_errno(self):
                return errno.ENOTSUP

        with patch.object(poller_runtime, "lib", return_value=Native()):
            with pytest.raises(zlink.ConfigError) as error:
                poller.add_monitor(monitor, zlink.PollEventFlag.POLLOUT, 1)
            assert error.value.result == zlink.ConfigResult.NOT_SUPPORTED
            assert error.value.internal_errno == errno.ENOTSUP
        poller.add_monitor(monitor, zlink.PollEventFlag.POLLIN, 1)
        with patch.object(poller_runtime, "lib", return_value=Native()):
            with pytest.raises(zlink.ConfigError) as error:
                poller.modify_monitor(monitor, zlink.PollEventFlag.POLLOUT)
            assert error.value.result == zlink.ConfigResult.NOT_SUPPORTED
            assert error.value.internal_errno == errno.ENOTSUP
        assert calls == ["add", "modify"]
        poller.remove_monitor(monitor)

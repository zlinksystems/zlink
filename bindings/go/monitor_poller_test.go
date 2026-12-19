// SPDX-License-Identifier: MPL-2.0

package zlink_test

import (
	"errors"
	"syscall"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
)

func TestMonitorPollerLifecycle(t *testing.T) {
	for _, transport := range []string{"inproc", "tcp"} {
		for _, alias := range []bool{false, true} {
			name := transport + "/socket"
			if alias {
				name = transport + "/monitor"
			}
			t.Run(name, func(t *testing.T) {
				check := func(err error) {
					t.Helper()
					if err != nil {
						t.Fatal(err)
					}
				}
				ctx := newContext(t)
				defer ctx.Close()
				server, err := ctx.RouterSocket()
				check(err)
				defer server.Close()
				client, err := ctx.DealerSocket()
				check(err)
				defer client.Close()
				monitor, err := zlink.OpenSocketMonitor(client, zlink.MonitorEventConnectionReady, zlink.MonitorEventDisconnected)
				check(err)
				defer monitor.Close()
				poller, err := zlink.NewPoller()
				check(err)
				defer poller.Close()
				add := func() error { return poller.AddSocket(monitor, zlink.PollIn, 42) }
				modify := func() error { return poller.ModifySocket(monitor, zlink.PollIn) }
				remove := func() error { return poller.RemoveSocket(monitor) }
				if alias {
					add = func() error { return poller.AddMonitor(monitor, zlink.PollIn, 42) }
					modify = func() error { return poller.ModifyMonitor(monitor, zlink.PollIn) }
					remove = func() error { return poller.RemoveMonitor(monitor) }
				}
				endpoint := inprocEndpoint("monitor-poller")
				if transport == "tcp" {
					endpoint = tcpEndpoint(t)
				}
				check(server.Bind(endpoint))
				check(client.Connect(endpoint))
				check(add())
				check(modify())
				if size, err := poller.Size(); err != nil || size != 1 {
					t.Fatal("expected one registered monitor")
				}
				events := make([]zlink.PollEvent, 1)
				// Core queues each record separately, so NO_DATA only means that the
				// next one has not arrived yet. Drain until every expected event is in.
				drain := func(expected ...zlink.MonitorEventType) {
					t.Helper()
					for len(expected) > 0 {
						n, err := poller.Wait(events, 2*time.Second)
						check(err)
						if n != 1 || events[0].Slot != 42 || events[0].SourceKind != zlink.PollSourceSocket || events[0].Revents != zlink.PollIn {
							t.Fatalf("waiting for monitor events %v: n=%d events=%+v", expected, n, events)
						}
						for {
							event, err := monitor.Recv(zlink.RecvFlagsDontWait)
							var recvErr *zlink.RecvError
							if errors.As(err, &recvErr) && recvErr.Result == zlink.RecvNoData {
								break
							}
							check(err)
							if event == nil {
								break
							}
							if len(expected) > 0 && event.Event == expected[0] {
								expected = expected[1:]
							}
						}
					}
					n, err := poller.Wait(events, 0)
					check(err)
					if n != 0 {
						t.Fatal("drained monitor remains ready")
					}
				}
				drain(zlink.MonitorEventTypeConnectionReady)
				check(server.Close())
				// A disconnect is followed by a snapshot of the ready peer count.
				drain(zlink.MonitorEventTypeDisconnected, zlink.MonitorEventTypeConnectionReady)
				check(remove())
				if size, err := poller.Size(); err != nil || size != 0 {
					t.Fatal("monitor still registered")
				}
				replacement, err := ctx.RouterSocket()
				check(err)
				defer replacement.Close()
				check(replacement.Bind(endpoint))
				check(add())
				n, err := poller.Wait(events, 2*time.Second)
				check(err)
				if n != 1 {
					t.Fatal("replacement connection did not become ready")
				}
				check(remove())
				n, err = poller.Wait(events, 0)
				check(err)
				if n != 0 {
					t.Fatal("removed monitor was delivered")
				}
				event, err := monitor.Recv(zlink.RecvFlagsDontWait)
				check(err)
				if event == nil || !event.IsConnectionReady() {
					t.Fatalf("removed monitor should retain READY: %+v", event)
				}
			})
		}
	}
}

func TestMonitorPollerRejectsInvalidFlags(t *testing.T) {
	ctx := newContext(t)
	defer ctx.Close()
	socket, err := ctx.DealerSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	monitor, err := zlink.OpenSocketMonitor(socket)
	if err != nil {
		t.Fatal(err)
	}
	defer monitor.Close()
	poller, err := zlink.NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	defer poller.Close()
	invalid := func(err error, result zlink.ConfigResult) {
		t.Helper()
		var typed *zlink.ConfigError
		if !errors.As(err, &typed) || typed.Result != result {
			t.Fatalf("expected ConfigResult %v, got %v", result, err)
		}
	}
	for _, test := range []struct {
		flags       zlink.PollEventFlag
		result      zlink.ConfigResult
		nativeErrno syscall.Errno
	}{
		{zlink.PollOut, zlink.ConfigNotSupported, syscall.ENOTSUP},
		{zlink.PollCompletion, zlink.ConfigInvalidArgument, syscall.EINVAL},
		{zlink.PollIn | zlink.PollOut, zlink.ConfigNotSupported, syscall.ENOTSUP},
		{zlink.PollIn | zlink.PollCompletion, zlink.ConfigInvalidArgument, syscall.EINVAL},
		{zlink.PollOut | zlink.PollCompletion, zlink.ConfigInvalidArgument, syscall.EINVAL},
	} {
		check := func(err error) {
			invalid(err, test.result)
			var typed *zlink.ConfigError
			if !errors.As(err, &typed) || typed.InternalErrno() != int(test.nativeErrno) {
				t.Fatalf("expected errno %v, got %v", test.nativeErrno, err)
			}
		}
		check(poller.AddMonitor(monitor, test.flags, 1))
		check(poller.AddSocket(monitor, test.flags, 1))
		if size, err := poller.Size(); err != nil || size != 0 {
			t.Fatal("invalid add registered monitor")
		}
		if err := poller.AddMonitor(monitor, zlink.PollIn, 1); err != nil {
			t.Fatal(err)
		}
		check(poller.ModifyMonitor(monitor, test.flags))
		check(poller.ModifySocket(monitor, test.flags))
		if size, err := poller.Size(); err != nil || size != 1 {
			t.Fatal("invalid modify lost registration")
		}
		if err := poller.RemoveMonitor(monitor); err != nil {
			t.Fatal(err)
		}
	}
}

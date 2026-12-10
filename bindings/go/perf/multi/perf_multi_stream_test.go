package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	zlink "zlink.systems/zlink"
)

func TestMultiStreamControlKeepsStartAndStopOnOneReader(t *testing.T) {
	control := newMultiStreamControl(strings.NewReader("START,1024\nSTOP\n"), 1024)
	if err := control.waitForStart(time.Second); err != nil {
		t.Fatalf("waitForStart(): %v", err)
	}
	select {
	case <-control.stop:
	case <-time.After(time.Second):
		t.Fatal("STOP was not observed after START on the shared reader")
	}
}

func TestMultiStreamControlRejectsMismatchedStartToken(t *testing.T) {
	control := newMultiStreamControl(strings.NewReader("START,256\n"), 1024)
	err := control.waitForStart(time.Second)
	if err == nil || !strings.Contains(err.Error(), "token mismatch") {
		t.Fatalf("waitForStart() error = %v, want token mismatch", err)
	}
}

func TestMultiStreamExpectedClientsMatchesNonTCPClientCap(t *testing.T) {
	t.Setenv("PERF_STREAM_NON_TCP_CLIENTS_MAX", "8")
	if got := multiStreamExpectedClients(multiConfig{transport: "wss", clients: 100}); got != 8 {
		t.Fatalf("multiStreamExpectedClients(wss) = %d, want 8", got)
	}
	if got := multiStreamExpectedClients(multiConfig{transport: "tcp", clients: 100}); got != 100 {
		t.Fatalf("multiStreamExpectedClients(tcp) = %d, want 100", got)
	}
}

func TestMultiStreamRouteDispatchIsolatesBlockedRoute(t *testing.T) {
	routeA := zlink.NewRoutingIDString("route-a")
	routeB := zlink.NewRoutingIDString("route-b")
	releaseA := make(chan struct{})
	submitted := make(chan string, 2)
	dispatch := newMultiStreamRouteDispatchWithSubmit(
		func(source zlink.RoutingID, packet *zlink.Message) (zlink.SendSubmission, error) {
			submitted <- string(packet.Data())
			if source.Equal(routeA) {
				return testSendSubmission{result: zlink.SubmitBackpressured, release: releaseA}, nil
			}
			return testSendSubmission{result: zlink.SubmitOK}, nil
		},
	)
	defer func() {
		close(releaseA)
		if err := dispatch.stop(); err != nil {
			t.Error(err)
		}
	}()
	dispatch.enqueue(routeA, newMultiStreamTestPacket(t, "a"))
	if got := awaitMultiStreamTest(t, submitted); got != "a" {
		t.Fatalf("first submission = %q, want a", got)
	}
	dispatch.enqueue(routeB, newMultiStreamTestPacket(t, "b"))
	if got := awaitMultiStreamTest(t, submitted); got != "b" {
		t.Fatalf("submission while route A is blocked = %q, want b", got)
	}
}

func TestMultiStreamRouteDispatchDropsOnlyStaleRoute(t *testing.T) {
	routeA := zlink.NewRoutingIDString("stale-route")
	routeB := zlink.NewRoutingIDString("live-route")
	submitted := make(chan string, 2)
	dispatch := newMultiStreamRouteDispatchWithSubmit(
		func(source zlink.RoutingID, packet *zlink.Message) (zlink.SendSubmission, error) {
			submitted <- string(packet.Data())
			if source.Equal(routeA) {
				return nil, &zlink.SubmitError{Result: zlink.SubmitNotFound}
			}
			return testSendSubmission{result: zlink.SubmitOK}, nil
		},
	)
	dispatch.enqueue(routeA, newMultiStreamTestPacket(t, "stale"))
	dispatch.enqueue(routeB, newMultiStreamTestPacket(t, "live"))

	if err := dispatch.stop(); err != nil {
		t.Fatalf("stop(): %v", err)
	}
	counts := make(map[string]int)
	for len(submitted) != 0 {
		counts[<-submitted]++
	}
	if counts["stale"] != 1 || counts["live"] != 1 {
		t.Fatalf("submissions = %v, want one per route", counts)
	}
}

func TestMultiStreamRouteDispatchFailsCellOnSecondPendingPacket(t *testing.T) {
	route := zlink.NewRoutingIDString("overflow")
	submitting := make(chan string, 2)
	release := make(chan struct{})
	dispatch := newMultiStreamRouteDispatchWithSubmit(
		func(_ zlink.RoutingID, packet *zlink.Message) (zlink.SendSubmission, error) {
			submitting <- string(packet.Data())
			return testSendSubmission{result: zlink.SubmitBackpressured, release: release}, nil
		},
	)
	dispatch.enqueue(route, newMultiStreamTestPacket(t, "first"))
	if got := awaitMultiStreamTest(t, submitting); got != "first" {
		t.Fatalf("first submission = %q, want first", got)
	}
	second := newMultiStreamTestPacket(t, "second")
	dispatch.enqueue(route, second)
	close(release)
	err := dispatch.stop()
	if err == nil || !strings.HasPrefix(err.Error(), "multi_server_error:stream_echo:stream_route_overflow\n") {
		t.Fatalf("stop() = %v, want client contract violation for the occupied route", err)
	}
	if got := awaitMultiStreamTest(t, dispatch.errors); got != err {
		t.Fatalf("active error = %v, want drain error %v", got, err)
	}
	if len(submitting) != 0 || second.Size() != 0 {
		t.Fatal("rejected packet was submitted or still owns its payload")
	}
}

func TestMultiStreamStopFailsWithUnadmittedEcho(t *testing.T) {
	t.Setenv("PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS", "20")
	submitted := make(chan struct{}, 1)
	release := make(chan struct{})
	dispatch := newMultiStreamRouteDispatchWithSubmit(
		func(_ zlink.RoutingID, _ *zlink.Message) (zlink.SendSubmission, error) {
			submitted <- struct{}{}
			return testSendSubmission{result: zlink.SubmitBackpressured, release: release}, nil
		},
	)
	defer func() {
		close(release)
		dispatch.senders.Wait()
	}()
	dispatch.enqueue(zlink.NewRoutingIDString("unread"), newMultiStreamTestPacket(t, "echo"))
	awaitMultiStreamTest(t, submitted)
	started := time.Now()
	err := dispatch.stop()
	if err == nil || !strings.HasPrefix(err.Error(), "multi_server_error:stream_echo:stream_stop_undelivered\n") {
		t.Fatalf("stop() = %v, want stream_stop_undelivered", err)
	}
	if elapsed := time.Since(started); elapsed < 20*time.Millisecond {
		t.Fatalf("drain returned after %v, want at least the configured 20ms", elapsed)
	}
}

func TestMultiStreamStopWithNoOutstandingEcho(t *testing.T) {
	t.Setenv("PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS", "20")
	synctest.Test(t, func(t *testing.T) {
		drainChecked := make(chan struct{})
		admission := &multiStreamTestAdmission{
			senderWait: make(chan struct{}),
			wakeSender: make(chan struct{}),
			check: func(context.Context) error {
				// Admission completes when the expired drain checks the route.
				close(drainChecked)
				return nil
			},
		}
		wakeSender := sync.OnceFunc(func() { close(admission.wakeSender) })
		defer wakeSender()
		dispatch := newMultiStreamRouteDispatchWithSubmit(
			func(zlink.RoutingID, *zlink.Message) (zlink.SendSubmission, error) {
				return admission, nil
			},
		)
		dispatch.enqueue(zlink.NewRoutingIDString("drain"), newMultiStreamTestPacket(t, "echo"))
		awaitMultiStreamTest(t, admission.senderWait)

		stopped := make(chan error, 1)
		go func() { stopped <- dispatch.stop() }()
		awaitMultiStreamTest(t, drainChecked)
		synctest.Wait()
		select {
		case err := <-stopped:
			t.Fatalf("stop() returned %v before the sender could exit", err)
		default:
		}

		wakeSender()
		if err := awaitMultiStreamTest(t, stopped); err != nil {
			t.Fatalf("stop() = %v after admission", err)
		}
		dispatch.mu.Lock()
		routesRemaining := len(dispatch.routes)
		dispatch.mu.Unlock()
		if routesRemaining != 0 {
			t.Fatalf("stop() returned with %d live routes, want 0", routesRemaining)
		}
	})
}

type multiStreamTestAdmission struct {
	senderEntered atomic.Bool
	senderWait    chan struct{}
	wakeSender    chan struct{}
	check         func(context.Context) error
}

func (s *multiStreamTestAdmission) Result() zlink.SubmitResult { return zlink.SubmitBackpressured }

func (s *multiStreamTestAdmission) Admitted(ctx context.Context) error {
	if !s.senderEntered.Swap(true) {
		close(s.senderWait)
		<-s.wakeSender
		return nil
	}
	return s.check(ctx)
}

func TestMultiStreamRouteDispatchReusesSlotAfterWritable(t *testing.T) {
	route := zlink.NewRoutingIDString("retry")
	admitted := make(chan struct{})
	admission := &multiStreamTestAdmission{
		check:      (testSendSubmission{release: admitted}).Admitted,
		senderWait: make(chan struct{}),
		wakeSender: make(chan struct{}),
	}
	submitted := make(chan string, 2)
	dispatch := newMultiStreamRouteDispatchWithSubmit(
		func(_ zlink.RoutingID, packet *zlink.Message) (zlink.SendSubmission, error) {
			payload := string(packet.Data())
			submitted <- payload
			if payload == "retain for WRITABLE" {
				// The binding owns a copy or the moved payload while backpressured.
				return admission, nil
			}
			return testSendSubmission{result: zlink.SubmitOK}, nil
		},
	)

	dispatch.enqueue(route, newMultiStreamTestPacket(t, "retain for WRITABLE"))
	awaitMultiStreamTest(t, admission.senderWait)
	// Model the binding accepting its retained retry in the receive poller.
	// Keep the sender asleep to exercise admission observation at enqueue.
	close(admitted)
	dispatch.enqueue(route, newMultiStreamTestPacket(t, "next echo"))
	close(admission.wakeSender)
	if err := dispatch.stop(); err != nil {
		t.Fatalf("stop() after admission: %v", err)
	}
	if len(submitted) != 2 || <-submitted != "retain for WRITABLE" || <-submitted != "next echo" {
		t.Fatal("server did not submit each packet once in route order")
	}
}

func TestMultiStreamEchoServerOneOutstandingPerConnection(t *testing.T) {
	ctx, err := zlink.NewContext()
	if err != nil {
		t.Fatal(err)
	}
	defer ctx.Close()
	server, err := ctx.StreamSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	if err := server.SetReceiveMode(zlink.StreamReceivePacket); err != nil {
		t.Fatal(err)
	}
	if err := server.Bind("tcp://127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	endpoint, err := server.LastEndpoint()
	if err != nil {
		t.Fatal(err)
	}
	stop, senderErrors := startMultiStreamEchoServer(server)
	defer func() {
		if err := stop(); err != nil {
			t.Errorf("stop(): %v", err)
		}
	}()

	const clients = 2
	results := make(chan error, clients)
	for id := range clients {
		go func() {
			conn, err := net.DialTimeout("tcp", strings.TrimPrefix(endpoint, "tcp://"), time.Second)
			if err != nil {
				results <- err
				return
			}
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				results <- err
				return
			}
			for i := range 100 {
				payload := []byte(fmt.Sprintf("client %d packet %d", id, i))
				frame := make([]byte, 7+len(payload))
				binary.BigEndian.PutUint16(frame[:2], 1)
				binary.BigEndian.PutUint32(frame[2:6], uint32(len(payload)))
				frame[6] = byte(id)
				copy(frame[7:], payload)
				if _, err := conn.Write(frame); err != nil {
					results <- err
					return
				}
				echo := make([]byte, len(frame))
				if _, err := io.ReadFull(conn, echo); err != nil {
					results <- err
					return
				}
				if !bytes.Equal(echo, frame) {
					results <- fmt.Errorf("echo = %x, want %x", echo, frame)
					return
				}
			}
			// Closing only the write half lets the server finish the route.
			// The next read must see EOF, so a trailing duplicate also fails.
			if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
				results <- err
				return
			}
			var extra [1]byte
			n, err := conn.Read(extra[:])
			if n != 0 || err != io.EOF {
				results <- fmt.Errorf("read after 100 echoes = (%d, %v), want EOF", n, err)
				return
			}
			results <- nil
		}()
	}
	for range clients {
		select {
		case err := <-results:
			if err != nil {
				t.Error(err)
			}
		case err := <-senderErrors:
			t.Fatalf("echo server: %v", err)
		case <-time.After(6 * time.Second):
			t.Fatal("raw clients did not finish")
		}
	}
}

func newMultiStreamTestPacket(t *testing.T, payload string) *zlink.Message {
	t.Helper()
	packet, err := zlink.NewMessage([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	return packet
}

func awaitMultiStreamTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for route event")
		var zero T
		return zero
	}
}

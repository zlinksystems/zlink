package main

import (
	"context"
	_ "embed"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

// The runner reads the same default for the grace period before SIGTERM.
//
//go:embed stream_drain_timeout_ms.txt
var multiStreamDrainTimeoutMS string

// PERF_MULTI_TEST_POLICY / perf_multi_stream_server.cpp: the measured
// surface for STREAM is the Go STREAM *server* / packet pull loop.
// The client role is the shared C reference binary
// bindings/c/perf/common/streamclient/perf_stream_client, spawned by
// run_benchmarks_multi.sh (mirroring the dotnet runner). There is no
// Go STREAM client reimplementation.
func runMultiStreamServer(cfg multiConfig) {
	ctx, err := perfcommon.NewStreamServerContext()
	perfcommon.Must(err)
	defer ctx.Close()

	server, err := ctx.StreamSocket()
	perfcommon.Must(err)
	defer server.Close()
	perfcommon.Must(server.SetReceiveMode(zlink.StreamReceivePacket))

	perfcommon.Must(perfcommon.ConfigureTLSServer(server, cfg.transport))
	perfcommon.ApplyMultiHWM(server, cfg.pattern)
	perfcommon.ApplyMultiBenchmarkSocketOptions(server, cfg.transport)
	monitor := perfcommon.OpenMonitor(server)
	endpoint := perfcommon.BindAndResolveEndpoint(server, cfg.transport, "perf-multi-stream")
	stopSender, senderErrors := startMultiStreamEchoServer(server)
	control := newMultiStreamControl(os.Stdin, cfg.msgSize)
	flushControlLine("READY,%s", endpoint)
	perfcommon.Must(control.waitForStart(perfcommon.MultiReadyTimeout()))
	perfcommon.Must(perfcommon.WaitUntilReady(perfcommon.ReadyConfig{
		Monitor:   monitor,
		MinEvents: multiStreamExpectedClients(cfg),
		Timeout:   perfcommon.MultiReadyTimeout(),
		Name:      "multi stream server connections",
	}))
	perfcommon.ApplyMultiHWM(server, cfg.pattern)
	perfcommon.Must(ctx.RecalculateAutoHwm())
	perfcommon.PrintMultiSocketAutoHWMDetail(
		server, monitor, cfg.pattern, cfg.transport, "server-connected", "endpoint", zlink.SocketTypeStream, cfg.msgSize,
	)
	perfcommon.Must(monitor.Close())
	flushControlLine("SERVER_START_READY,%d", cfg.msgSize)
	select {
	case <-control.stop:
	case <-senderErrors:
	}
	perfcommon.Must(stopSender())
}

func multiStreamFailure(token, detail string) error {
	return fmt.Errorf("multi_server_error:stream_echo:%s\n%s", token, detail)
}

func multiStreamExpectedClients(cfg multiConfig) int {
	expected := cfg.clients
	if cfg.transport == "tcp" {
		return expected
	}
	limit := 10000
	for _, name := range []string{
		"PERF_STREAM_NON_TCP_CLIENTS_MAX",
		"PERF_MULTI_STREAM_NON_TCP_CLIENTS_MAX",
	} {
		raw := os.Getenv(name)
		if raw == "" {
			continue
		}
		if value, err := strconv.Atoi(raw); err == nil && value > 0 {
			limit = value
			break
		}
	}
	if expected > limit {
		return limit
	}
	return expected
}

func startMultiStreamEchoServer(server *zlink.StreamSocket) (func() error, <-chan error) {
	poller := perfcommon.NewSocketPoller(
		server, perfcommon.ZLinkPollIn|zlink.PollCompletion)
	dispatch := newMultiStreamRouteDispatch(server)
	stop := make(chan struct{})
	done := make(chan struct{})
	stopResult := make(chan error, 1)
	go func() {
		defer close(done)
		defer poller.Close()
		var received zlink.StreamPacket
		defer received.Close()
		events := make([]zlink.PollEvent, 1)
		var dispatchDone <-chan error
		beginStop := func() {
			if dispatchDone != nil {
				return
			}
			result := make(chan error, 1)
			dispatchDone = result
			go func() { result <- dispatch.stop() }()
		}
		for {
			if dispatchDone == nil {
				select {
				case <-stop:
					beginStop()
				default:
				}
			} else {
				select {
				case err := <-dispatchDone:
					stopResult <- err
					return
				default:
				}
			}

			event, err := perfcommon.WaitPollerOne(poller, events, 100*time.Millisecond)
			if err != nil {
				if perfcommon.IsTransient(err) {
					continue
				}
				dispatch.recordError(fmt.Errorf("multi stream server poll: %w", err))
				beginStop()
				continue
			}
			// Poller.Wait above is the only completion drain. While stopping, keep
			// giving retained sends poller turns but admit no new packets.
			if dispatchDone != nil || event == nil ||
				event.Revents&perfcommon.ZLinkPollIn == 0 {
				continue
			}
			for dispatchDone == nil {
				select {
				case <-stop:
					beginStop()
					continue
				default:
				}
				ok, recvErr := server.RecvPacket(&received, zlink.RecvFlagsDontWait)
				if recvErr != nil || (ok && !received.HasRoutingID()) {
					if recvErr == nil {
						recvErr = fmt.Errorf("missing routing ID")
					}
					dispatch.recordError(fmt.Errorf("multi stream server recv: %w", recvErr))
					beginStop()
					break
				}
				if !ok {
					break
				}
				packet := perfcommon.FrameStreamPacketMessage(received.Header(), received.Body())
				dispatch.enqueue(received.RoutingID(), packet)
			}

		}
	}()
	return func() error {
		close(stop)
		<-done
		return <-stopResult
	}, dispatch.errors
}

// A route has one slot until Core admits its echo. The sender owns the
// application packet before submission and tracks the binding's pending
// submission while the receive poller drives completion.
type multiStreamRouteSender struct {
	dispatch *multiStreamRouteDispatch
	source   zlink.RoutingID

	mu       sync.Mutex
	ready    *sync.Cond
	packet   *zlink.Message
	pending  zlink.SendSubmission
	stopping bool
}

type multiStreamRouteDispatch struct {
	submit func(zlink.RoutingID, *zlink.Message) (zlink.SendSubmission, error)

	mu        sync.Mutex
	accepting bool
	routes    map[zlink.RoutingID]*multiStreamRouteSender
	firstErr  error
	senders   sync.WaitGroup
	errors    chan error
}

func newMultiStreamRouteDispatch(server *zlink.StreamSocket) *multiStreamRouteDispatch {
	return newMultiStreamRouteDispatchWithSubmit(
		func(source zlink.RoutingID, packet *zlink.Message) (zlink.SendSubmission, error) {
			return server.SendTo(source).MoveMessage(packet).Submit(context.Background())
		},
	)
}

func newMultiStreamRouteDispatchWithSubmit(
	submit func(zlink.RoutingID, *zlink.Message) (zlink.SendSubmission, error),
) *multiStreamRouteDispatch {
	return &multiStreamRouteDispatch{
		submit:    submit,
		accepting: true,
		routes:    make(map[zlink.RoutingID]*multiStreamRouteSender),
		errors:    make(chan error, 1),
	}
}

func (d *multiStreamRouteDispatch) enqueue(source zlink.RoutingID, packet *zlink.Message) {
	d.mu.Lock()
	if !d.accepting {
		d.mu.Unlock()
		_ = packet.Close()
		return
	}
	route := d.routes[source]
	if route == nil {
		route = &multiStreamRouteSender{dispatch: d, source: source}
		route.ready = sync.NewCond(&route.mu)
		d.routes[source] = route
		d.senders.Add(1)
		go route.run()
	}
	d.mu.Unlock()

	queued, err := route.enqueue(packet)
	if !queued {
		_ = packet.Close()
	}
	if err != nil {
		d.recordError(err)
	}
}

func (r *multiStreamRouteSender) enqueue(packet *zlink.Message) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopping {
		return false, nil
	}
	occupied, err := r.echoOutstanding()
	if err != nil {
		return false, nil // The sender handles the terminal error.
	}
	if occupied {
		return false, multiStreamFailure("stream_route_overflow",
			fmt.Sprintf("multi stream server: client contract violation: second packet before echo admission on route %s", r.source))
	}
	r.packet = packet
	r.ready.Signal()
	return true, nil
}

// The caller holds r.mu. Poller.Wait can finish admission before the sender
// wakes, so check the public terminal before declaring an echo outstanding.
func (r *multiStreamRouteSender) echoOutstanding() (bool, error) {
	if r.pending == nil {
		return r.packet != nil, nil
	}
	admitted, err := multiSendAdmissionReady(r.pending)
	return r.packet != nil || !admitted, err
}

func (r *multiStreamRouteSender) run() {
	defer r.dispatch.routeDone(r)
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		for r.packet == nil && !r.stopping {
			r.ready.Wait()
		}
		if r.packet == nil {
			return
		}
		// Serialize the immediate submit result with enqueue. Core can send an
		// accepted echo before Submit returns to Go.
		submission, err := r.dispatch.submit(r.source, r.packet)
		_ = r.packet.Close()
		r.packet = nil
		if err == nil && submission.Result() == zlink.SubmitBackpressured {
			r.pending = submission
			r.mu.Unlock()
			// The receive poller drives WRITABLE and the binding retries.
			err = submission.Admitted(context.Background())
			r.mu.Lock()
			r.pending = nil
		}
		if err != nil {
			r.stopping = true
			if !perfcommon.IsStaleRoute(err) {
				r.dispatch.recordError(fmt.Errorf("multi stream server send: %w", err))
			}
			return
		}
	}
}

func (r *multiStreamRouteSender) stop() {
	r.mu.Lock()
	r.stopping = true
	r.ready.Signal()
	r.mu.Unlock()
}

func (d *multiStreamRouteDispatch) recordError(err error) {
	d.mu.Lock()
	if d.firstErr != nil {
		d.mu.Unlock()
		return
	}
	d.firstErr = err
	d.accepting = false
	d.mu.Unlock()
	d.errors <- err
}

func (d *multiStreamRouteDispatch) routeDone(route *multiStreamRouteSender) {
	d.mu.Lock()
	if d.routes[route.source] == route {
		delete(d.routes, route.source)
	}
	d.mu.Unlock()
	d.senders.Done()
}

func (d *multiStreamRouteDispatch) stop() error {
	d.mu.Lock()
	d.accepting = false
	routes := make([]*multiStreamRouteSender, 0, len(d.routes))
	for _, route := range d.routes {
		routes = append(routes, route)
	}
	d.mu.Unlock()

	for _, route := range routes {
		route.stop()
	}

	done := make(chan struct{})
	go func() {
		d.senders.Wait()
		close(done)
	}()

	timer := time.NewTimer(multiStreamShutdownTimeout())
	defer timer.Stop()
	var drainErr error
	select {
	case <-done:
	case <-timer.C:
		for _, route := range routes {
			route.mu.Lock()
			outstanding, _ := route.echoOutstanding()
			route.mu.Unlock()
			if outstanding {
				drainErr = multiStreamFailure("stream_stop_undelivered", "multi stream server send drain timed out")
				break
			}
		}
		if drainErr == nil {
			<-done
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.firstErr != nil {
		return d.firstErr
	}
	return drainErr
}

func multiStreamShutdownTimeout() time.Duration {
	maxMillis, err := strconv.Atoi(strings.TrimSpace(multiStreamDrainTimeoutMS))
	if err != nil || maxMillis <= 0 {
		panic("invalid embedded STREAM drain timeout")
	}
	raw := os.Getenv("PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS")
	if raw == "" {
		raw = os.Getenv("PERF_SERVER_SHUTDOWN_TIMEOUT_MS")
	}
	milliseconds, err := strconv.ParseUint(strings.TrimPrefix(raw, "+"), 10, 64)
	if err != nil || milliseconds > uint64(maxMillis) {
		milliseconds = uint64(maxMillis)
	}
	return time.Duration(milliseconds) * time.Millisecond
}

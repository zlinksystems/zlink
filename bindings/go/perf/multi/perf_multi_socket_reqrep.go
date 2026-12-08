package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type multiReqRepClient struct {
	target  zlink.SocketTarget
	monitor *zlink.SocketMonitor
	request func() zlink.RequestOp
}

func runMultiDealerRouterReqRepServer(cfg multiConfig) { runMultiSocketReqRepServer(cfg, false) }
func runMultiRouterRouterReqRepServer(cfg multiConfig) { runMultiSocketReqRepServer(cfg, true) }

func runMultiSocketReqRepServer(cfg multiConfig, hasRoutingID bool) {
	serverCtx, err := perfcommon.NewMultiServerContext()
	perfcommon.Must(err)
	defer serverCtx.Close()
	server, err := serverCtx.RouterSocket()
	perfcommon.Must(err)
	defer server.Close()
	if hasRoutingID {
		perfcommon.Must(server.SetRoutingID(zlink.NewRoutingID([]byte("SERVER"))))
		perfcommon.Must(server.SetMandatory(true))
	}
	perfcommon.Must(perfcommon.ConfigureTLSServer(server, cfg.transport))
	perfcommon.ApplyMultiHWM(server, cfg.pattern)
	perfcommon.ApplyMultiBenchmarkSocketOptions(server, cfg.transport)
	endpoint := perfcommon.BindAndResolveEndpoint(server, cfg.transport, "perf-multi-socket-reqrep")
	flushControlLine("READY,%s", endpoint)
	stop := waitForStopAsync()
	poller := perfcommon.NewSocketPoller(server, perfcommon.ZLinkPollIn)
	defer poller.Close()
	events := make([]zlink.PollEvent, 1)
	autoHWMPrinted := false
	for {
		select {
		case <-stop:
			return
		default:
		}
		event, pollErr := perfcommon.WaitPollerOne(poller, events, 100*time.Millisecond)
		if pollErr != nil {
			if perfcommon.IsTransient(pollErr) {
				continue
			}
			perfcommon.Must(pollErr)
		}
		if event == nil || event.Revents&perfcommon.ZLinkPollIn == 0 {
			continue
		}
		var received zlink.Received
		for {
			select {
			case <-stop:
				return
			default:
			}
			ok, recvErr := server.Recv(&received, zlink.RecvFlagsDontWait)
			if recvErr != nil {
				if perfcommon.IsTransient(recvErr) {
					break
				}
				perfcommon.Must(recvErr)
			}
			if !ok {
				break
			}
			if !autoHWMPrinted {
				perfcommon.Must(serverCtx.RecalculateAutoHwm())
				perfcommon.PrintMultiSocketAutoHWMDetail(
					server, nil, cfg.pattern, cfg.transport, "server", "endpoint", zlink.SocketTypeRouter, cfg.msgSize,
				)
				autoHWMPrinted = true
			}
			_, payloadErr := perfcommon.MeasurementPayload(received.Parts())
			perfcommon.Must(payloadErr)
			if _, valid := received.ReplyToken(); !valid || !received.HasRoutingID() {
				_ = received.Close()
				perfcommon.Must(fmt.Errorf("multi reqrep request missing routing ID or reply token"))
			}
			replyErr := perfcommon.ReplyMeasurement(&received)
			_ = received.Close()
			if replyErr != nil {
				select {
				case <-stop:
					return
				default:
					perfcommon.Must(replyErr)
				}
			}
		}
	}
}

func runMultiDealerRouterReqRepClient(cfg multiConfig, endpoint string) {
	ctx, err := perfcommon.NewMultiClientContext()
	perfcommon.Must(err)
	defer ctx.Close()
	clients := make([]multiReqRepClient, 0, cfg.clients)
	for i := 0; i < cfg.clients; i++ {
		socket, socketErr := ctx.DealerSocket()
		if socketErr != nil {
			perfcommon.Must(fmt.Errorf("multi reqrep create dealer[%d]: %w", i, socketErr))
		}
		monitor := perfcommon.OpenMonitor(socket)
		if err := perfcommon.ConfigureTLSClient(socket, cfg.transport); err != nil {
			perfcommon.Must(fmt.Errorf("multi reqrep configure dealer[%d]: %w", i, err))
		}
		if err := socket.SetRoutingID(zlink.NewRoutingID([]byte(fmt.Sprintf("dealer-req-%06d", i)))); err != nil {
			perfcommon.Must(fmt.Errorf("multi reqrep set dealer routing id[%d]: %w", i, err))
		}
		if err := socket.Connect(endpoint); err != nil {
			perfcommon.Must(fmt.Errorf("multi reqrep connect dealer[%d]: %w", i, err))
		}
		clients = append(clients, multiReqRepClient{target: socket, monitor: monitor, request: socket.Request})
	}
	runMultiReqRepClients(cfg, ctx, clients)
}

func runMultiRouterRouterReqRepClient(cfg multiConfig, endpoint string) {
	ctx, err := perfcommon.NewMultiClientContext()
	perfcommon.Must(err)
	defer ctx.Close()
	serverID := zlink.NewRoutingID([]byte("SERVER"))
	clients := make([]multiReqRepClient, 0, cfg.clients)
	for i := 0; i < cfg.clients; i++ {
		socket, socketErr := ctx.RouterSocket()
		perfcommon.Must(socketErr)
		monitor := perfcommon.OpenMonitor(socket)
		perfcommon.Must(perfcommon.ConfigureTLSClient(socket, cfg.transport))
		perfcommon.Must(socket.SetRoutingID(zlink.NewRoutingID([]byte(fmt.Sprintf("router-req-%06d", i)))))
		perfcommon.Must(socket.SetMandatory(true))
		perfcommon.Must(socket.SetConnectRoutingID(serverID))
		perfcommon.Must(socket.Connect(endpoint))
		clientSocket := socket
		clients = append(clients, multiReqRepClient{
			target:  socket,
			monitor: monitor,
			request: func() zlink.RequestOp { return clientSocket.Request(serverID) },
		})
	}
	runMultiReqRepClients(cfg, ctx, clients)
}

// The public completion poller owns request progress. A canceled context makes
// Reply and Admitted nonblocking checks after the poller drains completion records.
func runMultiReqRepClients(cfg multiConfig, clientCtx *zlink.Context, clients []multiReqRepClient) {
	defer func() {
		for i := range clients {
			_ = clients[i].monitor.Close()
			switch socket := clients[i].target.(type) {
			case *zlink.DealerSocket:
				_ = socket.Close()
			case *zlink.RouterSocket:
				_ = socket.Close()
			}
		}
	}()
	for i := range clients {
		perfcommon.WaitConnectedWithTimeout(perfcommon.MultiReadyTimeout(), clients[i].monitor)
	}
	// PERF_MULTI_TEST_POLICY § 1.6: recalculate after target connections ready.
	if err := clientCtx.RecalculateAutoHwm(); err != nil {
		perfcommon.Must(fmt.Errorf("multi reqrep client auto-HWM recalc: %w", err))
	}
	timeout := 200 * time.Millisecond
	if value, err := strconv.Atoi(os.Getenv("PERF_MULTI_REQREP_TIMEOUT_MS")); err == nil && value > 0 {
		timeout = time.Duration(value) * time.Millisecond
	}
	payloads := make([][]byte, len(clients))
	for index := range payloads {
		payloads[index] = perfcommon.PreparePayload(cfg.msgSize)
	}
	activeSends, _, active := runMultiReqRepWindow(cfg, clients, payloads, activeDeadline(cfg.duration), timeout, nil)
	if active.Count == 0 {
		printMultiResult(cfg, active)
		return
	}
	window := activeDeadline(settle + multiLatencyDuration(cfg.duration))
	schedule := newMultiSchedule(window.ActiveAt, active.Count, cfg.duration)
	_, pacedReceived, result := runMultiReqRepWindow(cfg, clients, payloads, window, timeout, schedule)
	schedule.print(cfg, activeSends, active.Count, pacedReceived, false, -1)
	result.Throughput, result.Bandwidth = active.Throughput, active.Bandwidth
	if len(clients) > 0 {
		socketType := zlink.SocketTypeDealer
		if _, ok := clients[0].target.(*zlink.RouterSocket); ok {
			socketType = zlink.SocketTypeRouter
		}
		perfcommon.PrintMultiSocketAutoHWMDetail(
			clients[0].target, clients[0].monitor, cfg.pattern, cfg.transport, "client", "endpoint", socketType, cfg.msgSize,
		)
	}
	printMultiResult(cfg, result)
	flushControlLine("CLIENT_DONE,%d", cfg.msgSize)
	// The server can still be finishing a reply. Keep its completion targets
	// alive until the runner has stopped the server, then close the sockets.
	waitForStopToken()
}

func runMultiReqRepWindow(cfg multiConfig, clients []multiReqRepClient, payloads [][]byte, window perfcommon.BenchmarkWindow, timeout time.Duration, schedule *multiSchedule) (uint64, uint64, perfcommon.Result) {
	stats := perfcommon.NewMultiStats()
	type counts struct{ attempts, failures, timeouts uint64 }
	countsByClient := make([]counts, len(clients))
	type completion struct {
		client      int
		parts       []*zlink.Message
		err         error
		completedNs int64
	}
	type pendingRequest struct {
		client     int
		submission zlink.RequestSubmission
		due        time.Time
		admitted   bool
	}
	pending := make([]pendingRequest, 0, len(clients))
	readyContext, cancelReady := context.WithCancel(context.Background())
	cancelReady()
	available := make([]bool, len(clients))
	for index := range available {
		available[index] = true
	}
	totalOutstanding := 0
	pendingAdmissions := 0

	var completionPoller *zlink.Poller
	completionEvents := make([]zlink.PollEvent, max(1, len(clients)))
	if len(clients) > 0 && clients[0].target != nil {
		var pollerErr error
		completionPoller, pollerErr = zlink.NewPoller()
		perfcommon.Must(pollerErr)
		defer completionPoller.Close()
		for index := range clients {
			perfcommon.Must(completionPoller.AddSocket(
				clients[index].target, zlink.PollCompletion, uintptr(index)))
		}
	}

	var activeSends, pacedReceived uint64
	observeAdmission := func(due, now time.Time) {
		if schedule != nil {
			schedule.admit(due, now)
		} else if now.Before(window.StopAt) {
			activeSends++
		}
	}
	submitOne := func(index int) {
		countsByClient[index].attempts++
		payload := payloads[index]
		phase := perfcommon.PhaseActive
		due := time.Time{}
		if schedule != nil {
			phase = schedule.phase(time.Now())
			due = schedule.reserve()
		}
		perfcommon.StampPayloadPhase(payload, phase)
		submit := perfcommon.MeasurementParts(clients[index].request(), payload)
		submission, err := submit.Timeout(timeout).Submit(context.Background())
		if err != nil {
			countsByClient[index].failures++
			perfcommon.Must(err)
		}
		totalOutstanding++
		request := pendingRequest{client: index, submission: submission, due: due}
		if submission.Result() == zlink.SubmitBackpressured {
			available[index] = false
			pendingAdmissions++
		} else {
			request.admitted = true
			observeAdmission(due, time.Now())
		}
		pending = append(pending, request)
	}

	processCompletion := func(done completion) {
		totalOutstanding--
		count := &countsByClient[done.client]
		if done.err != nil {
			count.failures++
			var requestErr *zlink.RequestError
			zlink.MultipartClose(done.parts)
			if errors.As(done.err, &requestErr) && requestErr.Result == zlink.RequestTimedOut {
				count.timeouts++
				return
			}
			// BACKPRESSURED with a WRITABLE token is retained and resumed by
			// the binding terminal. Any error returned to the runner is fatal.
			perfcommon.Must(done.err)
		}
		reply, payloadErr := perfcommon.MeasurementPayload(done.parts)
		if payloadErr == nil {
			if recordMultiReceive(stats, reply.Data(), cfg.msgSize, done.completedNs, window, schedule != nil, 2) {
				pacedReceived++
			}
		}
		zlink.MultipartClose(done.parts)
	}

	drainReady := func() bool {
		progressed := false
		keep := 0
		for _, request := range pending {
			if !request.admitted {
				err := request.submission.Admitted(readyContext)
				if err == nil {
					pendingAdmissions--
					request.admitted = true
					available[request.client] = true
					observeAdmission(request.due, time.Now())
					progressed = true
				} else if !errors.Is(err, context.Canceled) {
					perfcommon.Must(err)
				}
			}
			parts, err := request.submission.Reply(readyContext)
			if errors.Is(err, context.Canceled) {
				pending[keep] = request
				keep++
				continue
			}
			processCompletion(completion{
				client: request.client, parts: parts, err: err,
				completedNs: perfcommon.MonotonicNowNs(),
			})
			progressed = true
		}
		pending = pending[:keep]
		return progressed
	}

	waitForProgress := func(deadline time.Time, progressed bool) {
		remaining := multiWait(time.Now(), deadline)
		if completionPoller != nil {
			if progressed {
				remaining = 0
			}
			_, pollErr := completionPoller.Wait(completionEvents, remaining)
			perfcommon.Must(pollErr)
			return
		}
		if progressed {
			return
		}
		time.Sleep(remaining)
	}

	next := 0
	for time.Now().Before(window.StopAt) {
		submitted := false
		for range clients {
			now := time.Now()
			if !now.Before(window.StopAt) || (schedule != nil && !schedule.due(now)) {
				break
			}
			index := next
			next = (next + 1) % len(clients)
			if available[index] {
				submitOne(index)
				submitted = true
			}
		}
		progressed := drainReady()
		until := window.StopAt
		now := time.Now()
		if schedule != nil && !schedule.due(now) && schedule.next().Before(until) {
			until = schedule.next()
		}
		waitForProgress(until, progressed || submitted)
	}

	drainTimeout := max(1000*time.Millisecond, timeout*4)
	if value, err := strconv.Atoi(os.Getenv("PERF_MULTI_REQREP_DRAIN_TIMEOUT_MS")); err == nil && value > 0 {
		drainTimeout = time.Duration(value) * time.Millisecond
	}
	drainDeadline := time.Now().Add(drainTimeout)
	for totalOutstanding > 0 || pendingAdmissions > 0 {
		progressed := drainReady()
		if totalOutstanding == 0 && pendingAdmissions == 0 {
			break
		}
		if !time.Now().Before(drainDeadline) {
			perfcommon.Must(fmt.Errorf("multi reqrep completion drain timed out with %d outstanding", totalOutstanding))
		}
		waitForProgress(drainDeadline, progressed)
	}
	var total counts
	for _, count := range countsByClient {
		total.attempts += count.attempts
		total.failures += count.failures
		total.timeouts += count.timeouts
	}
	fmt.Fprintf(os.Stderr, "REQREP_COUNTS,%s,%s,%d,attempts=%d,failures=%d,timeouts=%d\n",
		cfg.pattern, cfg.transport, cfg.msgSize, total.attempts, total.failures, total.timeouts)
	return activeSends, pacedReceived, stats.Snapshot(cfg.duration, cfg.msgSize)
}

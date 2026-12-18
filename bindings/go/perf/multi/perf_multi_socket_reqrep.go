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
	var pending []*zlink.Received
	byRoute := make(map[zlink.RoutingID]int)
	defer func() {
		for _, r := range pending {
			_ = r.Close()
		}
	}()
	mask := zlink.PollIn
	received := new(zlink.Received)
	for {
		select {
		case <-stop:
			return
		default:
		}
		want := zlink.PollIn
		if len(pending) > 0 {
			want |= zlink.PollOut
		}
		if want != mask {
			perfcommon.Must(poller.ModifySocket(server, want))
			mask = want
		}
		event, pollErr := perfcommon.WaitPollerOne(poller, events, 100*time.Millisecond)
		if pollErr != nil {
			if perfcommon.IsTransient(pollErr) {
				continue
			}
			perfcommon.Must(pollErr)
		}
		if event == nil {
			continue
		}
		for event.Revents&zlink.PollIn != 0 {
			select {
			case <-stop:
				return
			default:
			}
			ok, recvErr := server.Recv(received, zlink.RecvFlagsDontWait)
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
			rid := received.RoutingID()
			if byRoute[rid] == 0 {
				err := perfcommon.ReplyMeasurement(received)
				if err == nil {
					_ = received.Close()
					continue
				}
				if !submitBlocked(err) {
					select {
					case <-stop:
						return
					default:
						perfcommon.Must(err)
					}
				}
			}
			byRoute[rid]++
			pending = append(pending, received)
			received = new(zlink.Received)
		}
		if event.Revents&zlink.PollOut != 0 && len(pending) > 0 {
			head := pending[0]
			err := perfcommon.ReplyMeasurement(head)
			pending[0] = nil
			pending = pending[1:]
			if submitBlocked(err) {
				pending = append(pending, head)
				continue
			}
			rid := head.RoutingID()
			_ = head.Close()
			if err != nil {
				select {
				case <-stop:
					return
				default:
					perfcommon.Must(err)
				}
			}
			byRoute[rid]--
			if byRoute[rid] == 0 {
				delete(byRoute, rid)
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
		perfcommon.ApplyMultiHWM(socket, cfg.pattern)
		perfcommon.ApplyMultiBenchmarkSocketOptions(socket, cfg.transport)
		monitor := perfcommon.OpenMultiMonitor(socket)
		if err := perfcommon.ConfigureTLSClient(socket, cfg.transport); err != nil {
			perfcommon.Must(fmt.Errorf("multi reqrep configure dealer[%d]: %w", i, err))
		}
		if err := socket.SetRoutingID(zlink.NewRoutingID([]byte(fmt.Sprintf("client_%d", i)))); err != nil {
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
		perfcommon.ApplyMultiHWM(socket, cfg.pattern)
		perfcommon.ApplyMultiBenchmarkSocketOptions(socket, cfg.transport)
		monitor := perfcommon.OpenMultiMonitor(socket)
		perfcommon.Must(perfcommon.ConfigureTLSClient(socket, cfg.transport))
		perfcommon.Must(socket.SetRoutingID(zlink.NewRoutingID([]byte(fmt.Sprintf("client_%d", i)))))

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
	readyDeadline := time.Now().Add(perfcommon.MultiReadyTimeout())
	for i := range clients {
		perfcommon.Must(perfcommon.WaitReady(clients[i].monitor, nil, 1, readyDeadline))
	}
	// PERF_MULTI_TEST_POLICY § 1.6: recalculate after target connections ready.
	if err := clientCtx.RecalculateAutoHwm(); err != nil {
		perfcommon.Must(fmt.Errorf("multi reqrep client auto-HWM recalc: %w", err))
	}
	timeout := 200 * time.Millisecond
	// PERF_MULTI_REQREP_TIMEOUT_MS configures paced requests only.
	if value, err := strconv.Atoi(os.Getenv("PERF_MULTI_REQREP_TIMEOUT_MS")); err == nil && value > 0 {
		timeout = time.Duration(value) * time.Millisecond
	}
	poller, err := zlink.NewPoller()
	perfcommon.Must(err)
	defer poller.Close()
	slots := make([]requestSlot, len(clients))
	for index := range clients {
		perfcommon.Must(poller.AddSocket(clients[index].target, zlink.PollCompletion, uintptr(index)))
		slots[index] = requestSlot{request: clients[index].request, payload: perfcommon.PreparePayload(cfg.msgSize)}
	}
	activeSends, _, active := runMultiReqRepWindow(cfg, slots, poller, timeout, nil)
	if active.Count == 0 {
		printMultiResult(cfg, active)
		return
	}
	schedule := newMultiSchedule(time.Now(), active.Count, cfg.duration)
	_, pacedReceived, result := runMultiReqRepWindow(cfg, slots, poller, timeout, schedule)
	schedule.print(cfg, activeSends, active.Count, pacedReceived)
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

type requestSlot struct {
	request  func() zlink.RequestOp
	payload  []byte
	pending  []zlink.RequestSubmission
	blocked  bool
	sequence uint64
}

type requestPoller interface {
	Wait([]zlink.PollEvent, time.Duration) (int, error)
}

func runMultiReqRepWindow(cfg multiConfig, slots []requestSlot, poller requestPoller, pacedTimeout time.Duration, schedule *multiSchedule) (uint64, uint64, perfcommon.Result) {
	timeout := phaseDrainLimit
	if schedule != nil {
		timeout = pacedTimeout
	}
	events := make([]zlink.PollEvent, len(slots))
	ready, cancel := context.WithCancel(context.Background())
	cancel()
	duration := cfg.duration
	if schedule != nil {
		duration = settle + multiLatencyDuration(cfg.duration)
	}
	window := activeDeadline(duration)
	if schedule != nil {
		schedule.epoch = window.ActiveAt
	}
	stats := perfcommon.NewMultiStats()
	for index := range slots {
		slots[index].sequence = 0
	}
	var attempts, failures, timeouts, activeSends, pacedReceived uint64
	outstanding := 0
	phase := expectedPhase(schedule)
	admit := func() {
		if phase == perfcommon.PhaseDrainFence {
			return
		}
		now := time.Now()
		if schedule != nil {
			schedule.admit(now)
		} else if now.Before(window.StopAt) {
			activeSends++
		}
	}
	// PollCompletion identifies a socket. Only its public submissions can
	// have progressed. The binding exposes no per-request dequeue order.
	progress := func(wait time.Duration) {
		n, err := poller.Wait(events, wait)
		perfcommon.Must(err)
		for _, event := range events[:n] {
			slot := &slots[event.Slot]
			if slot.blocked {
				err := slot.pending[len(slot.pending)-1].Admitted(ready)
				if !errors.Is(err, context.Canceled) {
					perfcommon.Must(err)
					slot.blocked = false
					admit()
				}
			}
			kept := slot.pending[:0]
			for index, submission := range slot.pending {
				if slot.blocked && index == len(slot.pending)-1 {
					kept = append(kept, submission)
					continue
				}
				parts, err := submission.Reply(ready)
				if errors.Is(err, context.Canceled) {
					kept = append(kept, submission)
					continue
				}
				outstanding--
				if phase == perfcommon.PhaseDrainFence {
					reply, payloadErr := perfcommon.MeasurementPayload(parts)
					valid := err == nil && payloadErr == nil && reply != nil &&
						perfcommon.HasMetricHeaderPhase(reply.Data(), cfg.msgSize, phase)
					zlink.MultipartClose(parts)
					if err != nil {
						perfcommon.Must(fmt.Errorf("multi reqrep drain fence on socket %d: %w", event.Slot, err))
					}
					if !valid {
						perfcommon.Must(fmt.Errorf("invalid multi reqrep drain fence reply on socket %d", event.Slot))
					}
					continue
				}
				if err != nil {
					failures++
					zlink.MultipartClose(parts)
					var requestErr *zlink.RequestError
					if errors.As(err, &requestErr) && requestErr.Result == zlink.RequestTimedOut {
						timeouts++
						continue
					}
					perfcommon.Must(err)
				}
				if reply, err := perfcommon.MeasurementPayload(parts); err == nil {
					header, ok := perfcommon.DecodeMetricHeader(reply.Data())
					if ok && header.Magic == perfcommon.MetricMagic && header.RunID == perfcommon.MetricRunID && header.Phase == phase && header.MsgSize == uint32(cfg.msgSize) {
						now := perfcommon.MonotonicNowNs()
						if schedule == nil {
							if now < window.StopAtNs && header.SentTsNs > 0 && now >= header.SentTsNs {
								stats.AddCount()
							}
						} else if recordLatency(stats, header, now, window, 2) {
							pacedReceived++
						}
					}
				}
				zlink.MultipartClose(parts)
			}
			clear(slot.pending[len(kept):])
			slot.pending = kept
		}
	}
	submit := func(slot *requestSlot, requestTimeout time.Duration) bool {
		slot.sequence++
		perfcommon.StampPayloadPhaseAtSequence(slot.payload, phase, perfcommon.MonotonicNowNs(), slot.sequence)
		op := perfcommon.MeasurementParts(slot.request(), slot.payload)
		submission, err := op.Timeout(requestTimeout).Submit(context.Background())
		perfcommon.Must(err)
		slot.pending = append(slot.pending, submission)
		outstanding++
		switch submission.Result() {
		case zlink.SubmitOK:
			admit()
			return true
		case zlink.SubmitBackpressured:
			slot.blocked = true
		default:
			perfcommon.Must(fmt.Errorf("request submit result %v", submission.Result()))
		}
		return false
	}
	next := 0
	deadline := window.StopAt
	for time.Now().Before(deadline) {
		accepted := false
		for range slots {
			if schedule != nil && !schedule.due(time.Now()) {
				break
			}
			slot := &slots[next]
			next = (next + 1) % len(slots)
			if slot.blocked {
				continue
			}
			attempts++
			accepted = submit(slot, timeout) || accepted
		}
		until := deadline
		now := time.Now()
		if schedule != nil && !schedule.due(now) && schedule.next().Before(until) {
			until = schedule.next()
		}
		wait := multiWait(now, until)
		if accepted {
			wait = 0
		}
		progress(wait)
	}
	drainDeadline := window.StopAt.Add(phaseDrainLimit)
	if schedule != nil {
		drainDeadline = time.Now().Add(max(multiSendDrainTimeout(), timeout*4))
	}
	drain := func() {
		for outstanding > 0 {
			now := time.Now()
			if !now.Before(drainDeadline) {
				perfcommon.Must(fmt.Errorf("multi reqrep phase %d drain timed out with %d outstanding", phase, outstanding))
			}
			progress(multiWait(now, drainDeadline))
		}
	}
	drain()
	if schedule == nil {
		phase = perfcommon.PhaseDrainFence
		for index := range slots {
			remaining := time.Until(drainDeadline)
			if remaining <= 0 {
				perfcommon.Must(fmt.Errorf("multi reqrep drain fence deadline expired before socket %d", index))
			}
			submit(&slots[index], remaining)
		}
		drain()
		if !time.Now().Before(drainDeadline) {
			perfcommon.Must(fmt.Errorf("multi reqrep drain fence deadline expired"))
		}
	}
	fmt.Fprintf(os.Stderr, "REQREP_COUNTS,%s,%s,%d,attempts=%d,failures=%d,timeouts=%d\n", cfg.pattern, cfg.transport, cfg.msgSize, attempts, failures, timeouts)
	return activeSends, pacedReceived, stats.Snapshot(cfg.duration, cfg.msgSize)
}

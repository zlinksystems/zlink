package main

import (
	"context"
	"fmt"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type dealerDealerClient struct {
	socket  *zlink.DealerSocket
	mon     *zlink.SocketMonitor
	payload []byte
}

func runMultiDealerDealerServer(cfg multiConfig) {
	serverCtx, err := perfcommon.NewMultiServerContext()
	perfcommon.Must(err)
	defer serverCtx.Close()

	server, err := serverCtx.DealerSocket()
	perfcommon.Must(err)
	defer server.Close()

	perfcommon.Must(perfcommon.ConfigureTLSServer(server, cfg.transport))
	perfcommon.ApplyMultiHWM(server, cfg.pattern)
	perfcommon.ApplyMultiBenchmarkSocketOptions(server, cfg.transport)
	endpoint := perfcommon.BindAndResolveEndpoint(server, cfg.transport, "perf-multi-dealer-dealer")
	flushControlLine("READY,%s", endpoint)
	if !waitForStartToken(cfg.msgSize) {
		return
	}
	// PERF_MULTI_TEST_POLICY § 1.6: recalculate the context auto-HWM once the
	// target connections are ready, like the C reference
	// (bindings/c/perf/multi/src/perf_multi_dealer_dealer_server.cpp:492).
	perfcommon.Must(serverCtx.RecalculateAutoHwm())

	poller := perfcommon.NewSocketPoller(server, perfcommon.ZLinkPollIn)
	defer poller.Close()
	events := make([]zlink.PollEvent, 1)
	receive := func(window perfcommon.BenchmarkWindow, paced bool) (perfcommon.Result, uint64) {
		stats := perfcommon.NewMultiStats()
		duration := window.StopAt.Sub(window.ActiveAt)
		drain := max(2*time.Second, duration)
		if cfg.msgSize >= 65536 {
			drain = max(10*time.Second, 2*duration)
		}
		end := window.StopAt.Add(drain)
		// A single deadline bounds a missing stop token without periodic wakeups.
		timer, err := zlink.NewTimer()
		perfcommon.Must(err)
		defer timer.Close()
		perfcommon.Must(poller.AddTimer(timer, 1))
		defer poller.RemoveTimer(timer)
		perfcommon.Must(timer.Start(uint64(max(time.Until(end), 1)), 1))
		remaining := cfg.clients
		var pacedReceived uint64
		var received zlink.Received
		for remaining > 0 && time.Now().Before(end) {
			started := perfcommon.MonotonicNowNs()
			ok, err := server.Recv(&received, zlink.RecvFlagsDontWait)
			if err != nil && !perfcommon.IsTransient(err) {
				perfcommon.Must(err)
			}
			if !ok || err != nil {
				event, err := perfcommon.WaitPollerOne(poller, events, -1)
				if err != nil && !perfcommon.IsTransient(err) {
					perfcommon.Must(err)
				}
				if event != nil && event.Slot == 1 {
					break
				}
				continue
			}
			parts := received.Parts()
			if len(parts) > 0 && perfcommon.IsStopTokenMessage(parts[0]) {
				if len(parts) != 1 {
					perfcommon.Must(fmt.Errorf("invalid multipart stop token"))
				}
				remaining--
			} else {
				part, err := perfcommon.MeasurementPayload(parts)
				perfcommon.Must(err)
				observed := started
				if paced {
					observed = perfcommon.MonotonicNowNs()
				}
				if recordMultiReceive(stats, part.Data(), cfg.msgSize, observed, window, paced, 1) {
					pacedReceived++
				}
			}
			_ = received.Close()
		}
		if remaining != 0 {
			perfcommon.Must(fmt.Errorf("multi dealer/dealer receive drain timed out"))
		}
		return stats.Snapshot(cfg.duration, cfg.msgSize), pacedReceived
	}
	active, _ := receive(activeDeadline(cfg.duration), false)
	if active.Count == 0 {
		printMultiResult(cfg, active)
		return
	}
	flushControlLine("PHASE_DRAINED,%d,%d", cfg.msgSize, active.Count)
	paced, pacedReceived := receive(activeDeadline(settle+multiLatencyDuration(cfg.duration)), true)
	flushControlLine("PHASE_COMPLETE,%d,%d", cfg.msgSize, pacedReceived)
	perfcommon.PrintMultiSocketAutoHWMDetail(server, nil, cfg.pattern, cfg.transport, "server", "endpoint", zlink.SocketTypeDealer, cfg.msgSize)
	paced.Throughput, paced.Bandwidth = active.Throughput, active.Bandwidth
	printMultiResult(cfg, paced)
}

func runMultiDealerDealerClient(cfg multiConfig, endpoint string) {
	clients := make([]dealerDealerClient, 0, cfg.clients)
	clientCtx, err := perfcommon.NewMultiClientContext()
	perfcommon.Must(err)
	defer clientCtx.Close()
	for i := 0; i < cfg.clients; i++ {
		client, err := clientCtx.DealerSocket()
		perfcommon.Must(err)
		clientMon := perfcommon.OpenMultiMonitor(client)
		perfcommon.Must(perfcommon.ConfigureTLSClient(client, cfg.transport))
		perfcommon.ApplyMultiHWM(client, cfg.pattern)
		perfcommon.ApplyMultiBenchmarkSocketOptions(client, cfg.transport)
		rid := zlink.NewRoutingID([]byte(fmt.Sprintf("client_%d", i)))
		perfcommon.Must(client.SetRoutingID(rid))
		perfcommon.Must(client.Connect(endpoint))
		clients = append(clients, dealerDealerClient{socket: client, mon: clientMon})
	}
	readyDeadline := time.Now().Add(perfcommon.MultiReadyTimeout())
	for _, client := range clients {
		perfcommon.Must(perfcommon.WaitReady(client.mon, nil, 1, readyDeadline))
	}
	// PERF_MULTI_TEST_POLICY § 1.6: connection count feeds the plan, so
	// recalculate once every target connection is ready.
	perfcommon.Must(clientCtx.RecalculateAutoHwm())
	defer func() {
		for _, client := range clients {
			_ = client.mon.Close()
			_ = client.socket.Close()
		}
	}()
	completionPoller, err := zlink.NewPoller()
	perfcommon.Must(err)
	defer completionPoller.Close()
	completionEvents := make([]zlink.PollEvent, len(clients))
	for index := range clients {
		perfcommon.Must(completionPoller.AddSocket(clients[index].socket, zlink.PollCompletion, uintptr(index)))
		clients[index].payload = perfcommon.PrepareMeasurementPayload(cfg.msgSize)
	}
	var sequence uint64
	run := func(window perfcommon.BenchmarkWindow, schedule *multiSchedule) uint64 {
		submit := func(index int) (zlink.SendSubmission, error) {
			phase := perfcommon.PhaseActive
			var sentAt int64
			if schedule != nil {
				now := time.Now()
				phase = schedule.phase(now, window.StopAt)
				sentAt = window.ActiveAtNs + now.Sub(window.ActiveAt).Nanoseconds()
			} else {
				sentAt = perfcommon.MonotonicNowNs()
			}
			sequence++
			payload := clients[index].payload
			perfcommon.StampPayloadPhaseAtSequence(payload, phase, sentAt, sequence)
			return perfcommon.MeasurementParts(clients[index].socket.Send(), payload).Submit(context.Background())
		}
		progress := func(wait time.Duration, _ func() error) error {
			_, err := completionPoller.Wait(completionEvents, wait)
			if perfcommon.IsTransient(err) {
				return nil
			}
			return err
		}
		sent, err := runMultiSendTurns(len(clients), window, schedule, cfg.pattern, submit, progress, nil)
		perfcommon.Must(err)
		return sent
	}
	flushControlLine("CLIENT_READY,%d", cfg.msgSize)
	if !waitForStartToken(cfg.msgSize) {
		return
	}
	active := run(activeDeadline(cfg.duration), nil)
	for _, client := range clients {
		sendMultiDealerStopToken(client.socket, completionPoller, completionEvents)
	}
	received := readPhaseCount("PHASE_PACED", cfg.msgSize)
	window := activeDeadline(settle + multiLatencyDuration(cfg.duration))
	schedule := newMultiSchedule(window.ActiveAt, received, cfg.duration)
	run(window, schedule)
	for _, client := range clients {
		sendMultiDealerStopToken(client.socket, completionPoller, completionEvents)
	}
	paced := readPhaseCount("PHASE_COMPLETE", cfg.msgSize)
	schedule.print(cfg, active, received, paced)
	if len(clients) > 0 {
		perfcommon.PrintMultiSocketAutoHWMDetail(
			clients[0].socket, clients[0].mon, cfg.pattern, cfg.transport, "client", "endpoint", zlink.SocketTypeDealer, cfg.msgSize,
		)
	}
	flushControlLine("CLIENT_DONE,%d", cfg.msgSize)
}

// sendMultiDealerStopToken pushes the wire-level stop token through the
// dealer socket. Its public completion poller drives a WRITABLE retry before
// the outer bound handles other terminal-phase connection/lifecycle failures.
func sendMultiDealerStopToken(socket *zlink.DealerSocket, completionPoller *zlink.Poller, completionEvents []zlink.PollEvent) {
	for attempt := 0; attempt < perfcommon.StopTokenSendAttempts; attempt++ {
		submission, err := socket.Send().Bytes(perfcommon.StopToken).Submit(context.Background())
		if err == nil {
			err = waitMultiSendAdmission(completionPoller, completionEvents, submission)
		}
		if err == nil {
			return
		}
		if !perfcommon.IsTransient(err) {
			perfcommon.Must(err)
		}
		perfcommon.PollIdle(perfcommon.StopTokenSendBackoff)
	}
	perfcommon.Must(fmt.Errorf("dealer stop token was not admitted"))
}

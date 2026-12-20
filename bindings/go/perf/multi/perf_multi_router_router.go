package main

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type multiRouterClient struct {
	socket  *zlink.RouterSocket
	monitor *zlink.SocketMonitor
}

func runMultiRouterRouterServer(cfg multiConfig) {
	serverCtx, err := perfcommon.NewMultiServerContext()
	perfcommon.Must(err)

	server, err := serverCtx.RouterSocket()
	perfcommon.Must(err)

	teardownDone := make(chan struct{})
	teardown := func() {
		select {
		case <-teardownDone:
			return
		default:
		}
		setRelayStage(relayStageCloseSocket)
		_ = server.Close()
		setRelayStage(relayStageCloseContext)
		_ = serverCtx.Close()
		setRelayStage(relayStageDone)
		close(teardownDone)
	}
	defer teardown()

	serverID := zlink.NewRoutingID([]byte("SERVER"))
	perfcommon.Must(perfcommon.ConfigureTLSServer(server, cfg.transport))
	perfcommon.ApplyMultiHWM(server, cfg.pattern)
	perfcommon.ApplyMultiBenchmarkSocketOptions(server, cfg.transport)
	perfcommon.Must(server.SetRoutingID(serverID))
	endpoint := perfcommon.BindAndResolveEndpoint(server, cfg.transport, "perf-multi-router-router")
	// PERF_MULTI_TEST_POLICY § 1.6: same recalculation point as the C relay
	// server (bindings/c/perf/multi/common/perf_multi_relay_server.hpp:658).
	perfcommon.Must(serverCtx.RecalculateAutoHwm())
	flushControlLine("READY,%s", endpoint)

	stopSignal := waitForStopAsync()
	watchRelayShutdown(stopSignal, teardownDone)
	perfcommon.Must(runMultiRelay(server, stopSignal))
}

// Relay teardown stages. The runner kills a server that outlives
// PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS with SIGTERM and then SIGKILL, so the
// stalled stage has to reach stderr while the budget is still running; there
// is no post-mortem output from a killed process.
const (
	relayStageEchoLoop int32 = iota
	relayStageCloseSocket
	relayStageCloseContext
	relayStageDone
)

var relayStageNames = [...]string{"echo_loop", "close_socket", "close_context", "done"}

var (
	relayStage            atomic.Int32
	relayReplySubmitStart atomic.Int64
	relayReplySubmitEnd   atomic.Int64
)

func setRelayStage(stage int32) {
	relayStage.Store(stage)
}

func relayStageLabel() string {
	stage := relayStage.Load()
	if stage < 0 || int(stage) >= len(relayStageNames) {
		return "unknown"
	}
	return relayStageNames[stage]
}

// watchRelayShutdown names the teardown stage on stderr once the control STOP
// arrives, so a server that misses the runner shutdown budget reports which
// step held it and for how long instead of dying silently.
func watchRelayShutdown(stop <-chan struct{}, done <-chan struct{}) {
	go func() {
		select {
		case <-done:
			return
		case <-stop:
		}
		startedNs := perfcommon.MonotonicNowNs()
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		dumped := false
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
			}
			elapsedMs := (perfcommon.MonotonicNowNs() - startedNs) / int64(time.Millisecond)
			started := relayReplySubmitStart.Load()
			finished := relayReplySubmitEnd.Load()
			fmt.Fprintf(
				os.Stderr,
				"[perf-multi-relay] shutdown stalled stage=%s elapsed_ms=%d reply_submit_started=%d reply_submit_finished=%d reply_submit_inflight=%d\n",
				relayStageLabel(), elapsedMs, started, finished, started-finished)
			if !dumped && os.Getenv("PERF_GO_SHUTDOWN_STACK_DUMP") == "1" {
				dumped = true
				buf := make([]byte, 1<<20)
				n := runtime.Stack(buf, true)
				_, _ = os.Stderr.Write(buf[:n])
			}
		}
	}()
}

func runMultiRouterRouterClientRole(cfg multiConfig, endpoint string) perfcommon.Result {
	serverID := zlink.NewRoutingID([]byte("SERVER"))
	clientCtx, err := perfcommon.NewMultiClientContext()
	perfcommon.Must(err)
	defer clientCtx.Close()

	clients := make([]multiRouterClient, 0, cfg.clients)
	for i := 0; i < cfg.clients; i++ {
		client, socketErr := clientCtx.RouterSocket()
		perfcommon.Must(socketErr)
		clientMon := perfcommon.OpenMultiMonitor(client)
		perfcommon.Must(perfcommon.ConfigureTLSClient(client, cfg.transport))
		perfcommon.ApplyMultiHWM(client, cfg.pattern)
		perfcommon.ApplyMultiBenchmarkSocketOptions(client, cfg.transport)
		clientID := zlink.NewRoutingID([]byte(fmt.Sprintf("client_%d", i)))
		perfcommon.Must(client.SetRoutingID(clientID))
		perfcommon.Must(client.SetConnectRoutingID(serverID))
		perfcommon.Must(client.Connect(endpoint))
		clients = append(clients, multiRouterClient{socket: client, monitor: clientMon})
	}
	readyDeadline := time.Now().Add(perfcommon.MultiReadyTimeout())
	for _, client := range clients {
		perfcommon.Must(perfcommon.WaitReady(client.monitor, nil, 1, readyDeadline))
	}
	// PERF_MULTI_TEST_POLICY § 1.6: recalculate after target connections ready.
	perfcommon.Must(clientCtx.RecalculateAutoHwm())
	defer func() {
		for _, client := range clients {
			_ = client.monitor.Close()
			_ = client.socket.Close()
		}
	}()

	targets := make([]multiEchoSocket, len(clients))
	for i, client := range clients {
		targets[i] = client.socket
	}
	result := runMultiEcho(cfg, targets, func(index int, payload []byte) (zlink.SendSubmission, error) {
		return perfcommon.MeasurementParts(clients[index].socket.SendTo(serverID), payload).Submit(context.Background())
	})
	if len(clients) > 0 {
		perfcommon.PrintMultiSocketAutoHWMDetail(
			clients[0].socket, clients[0].monitor, cfg.pattern, cfg.transport, "client", "endpoint", zlink.SocketTypeRouter, cfg.msgSize,
		)
	}
	return result
}

// The binding owns each retained send. Keep receiving other routes while
// the same poller advances all outstanding admissions.
func runMultiRelay(server *zlink.RouterSocket, stop <-chan struct{}) error {
	poller := perfcommon.NewSocketPoller(server, zlink.PollIn|zlink.PollCompletion)
	defer poller.Close()
	events := make([]zlink.PollEvent, 1)
	var pending []zlink.SendSubmission
	var deadline time.Time
	var received zlink.Received
	defer received.Close()
	for {
		select {
		case <-stop:
			if len(pending) == 0 {
				return nil
			}
			if deadline.IsZero() {
				deadline = time.Now().Add(multiSendDrainTimeout())
				if err := poller.ModifySocket(server, zlink.PollCompletion); err != nil {
					return err
				}
			}
		default:
		}
		wait := 100 * time.Millisecond
		if !deadline.IsZero() {
			wait = min(wait, time.Until(deadline))
			if wait <= 0 {
				return fmt.Errorf("relay drain expired with %d pending replies", len(pending))
			}
		}
		event, err := perfcommon.WaitPollerOne(poller, events, wait)
		if err != nil {
			if perfcommon.IsTransient(err) {
				continue
			}
			return err
		}
		if event == nil {
			continue
		}
		if event.Revents&zlink.PollCompletion != 0 {
			kept := pending[:0]
			for _, reply := range pending {
				ready, err := multiSendAdmissionReady(reply)
				if !ready {
					kept = append(kept, reply)
					continue
				}
				relayReplySubmitEnd.Add(1)
				if err != nil && !perfcommon.IsStaleRoute(err) {
					return err
				}
			}
			clear(pending[len(kept):])
			pending = kept
		}
		if !deadline.IsZero() || event.Revents&zlink.PollIn == 0 {
			continue
		}
		if _, err := drainMultiRelayBurst(server, &received, stop, &pending); err != nil {
			return err
		}
	}
}

func drainMultiRelayBurst(
	server *zlink.RouterSocket,
	received *zlink.Received,
	stop <-chan struct{},
	pending *[]zlink.SendSubmission,
) (bool, error) {
	for burst := 0; burst < maxBurstPerSender; burst++ {
		select {
		case <-stop:
			return false, nil
		default:
		}
		ok, err := server.Recv(received, zlink.RecvFlagsDontWait)
		if err != nil && !perfcommon.IsTransient(err) {
			return false, err
		}
		if !ok || err != nil {
			return true, nil
		}
		if _, token := received.ReplyToken(); token || !received.HasRoutingID() {
			return false, fmt.Errorf("invalid relay request metadata")
		}
		if _, err := perfcommon.MeasurementPayload(received.Parts()); err != nil {
			return false, err
		}
		relayReplySubmitStart.Add(1)
		submission, err := submitMultiRouterReply(received)
		_ = received.Close()
		if err != nil {
			return false, err
		}
		if submission != nil {
			*pending = append(*pending, submission)
		} else {
			relayReplySubmitEnd.Add(1)
		}
	}
	return false, nil
}

func submitMultiRouterReply(
	received *zlink.Received,
) (zlink.SendSubmission, error) {
	parts := received.Parts()
	reply := received.Send().MoveMessage(parts[0])
	for _, part := range parts[1:] {
		reply = reply.MoveMessage(part)
	}
	submission, err := reply.Submit(context.Background())
	if err != nil {
		if perfcommon.IsStaleRoute(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("multi router/router server send: %w", err)
	}
	if submission == nil {
		return nil, fmt.Errorf("multi router/router server send returned no submission")
	}
	switch submission.Result() {
	case zlink.SubmitOK:
		return nil, nil
	case zlink.SubmitBackpressured:
		return submission, nil
	default:
		return nil, fmt.Errorf(
			"multi router/router server send returned submit result %d", submission.Result())
	}
}

package main

import (
	"fmt"
	"os"
	"runtime"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type recvSocket interface {
	zlink.SocketTarget
	Recv(*zlink.Received, zlink.RecvFlags) (bool, error)
}

func runSingleOneWay(
	cfg benchmarkConfig,
	receiver recvSocket,
	sender zlink.SocketTarget,
	sendActive func([]byte) (zlink.SendSubmission, error),
	sendStop func([]byte) (zlink.SendSubmission, error),
) perfcommon.Result {
	return runSingleOneWayWithTransient(cfg, receiver, sender, sendActive, sendStop, perfcommon.IsTransient)
}

func runSingleOneWayWithTransient(
	cfg benchmarkConfig,
	receiver recvSocket,
	sender zlink.SocketTarget,
	sendActive func([]byte) (zlink.SendSubmission, error),
	sendStop func([]byte) (zlink.SendSubmission, error),
	isTransient func(error) bool,
) perfcommon.Result {
	if isTransient == nil {
		isTransient = perfcommon.IsTransient
	}
	window := perfcommon.NewBenchmarkWindow(cfg.duration)
	stats := perfcommon.NewStats()
	var received zlink.Received
	defer received.Close()

	// perf_single_one_way.hpp run_active_phase starts the receiver thread
	// before the sender and uses POLLIN readiness followed by a DONTWAIT
	// receive drain. The role remains pinned to this dedicated OS thread.
	receiverDone := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		poller := perfcommon.NewSocketPoller(receiver, perfcommon.ZLinkPollIn)
		defer poller.Close()
		events := make([]zlink.PollEvent, 1)
		for {
			event, waitErr := perfcommon.WaitPollerOne(poller, events, -1)
			if waitErr != nil {
				if perfcommon.IsTransient(waitErr) {
					continue
				}
				receiverDone <- waitErr
				return
			}
			if event == nil || event.Revents&perfcommon.ZLinkPollIn == 0 {
				continue
			}
			stop, drainErr := drainSingleOneWayUntilStop(receiver, &received, stats, cfg.msgSize, window.ActiveAtNs, window.StopAtNs)
			if drainErr != nil {
				receiverDone <- drainErr
				return
			}
			if stop {
				receiverDone <- nil
				return
			}
		}
	}()
	completionPoller := perfcommon.NewSocketPoller(sender, zlink.PollCompletion)
	defer completionPoller.Close()
	completionEvents := make([]zlink.PollEvent, 1)

	payload := perfcommon.PrepareMeasurementPayload(cfg.msgSize)
	sequence := perfcommon.NextMetricSequence()
	for time.Now().Before(window.StopAt) {
		perfcommon.StampActivePayload(payload, sequence)
		submission, err := sendActive(payload)
		if err == nil {
			err = perfcommon.AdmitSubmission(completionPoller, completionEvents, submission)
		}
		if err != nil {
			if isTransient(err) {
				perfcommon.PollIdle(time.Millisecond)
				continue
			}
			if perfDebugEnabled {
				fmt.Fprintf(os.Stderr, "single active send error: %v\n", err)
			}
			perfcommon.Must(err)
		}
		sequence = perfcommon.NextMetricSequence()
	}
	// PERF_SINGLE_TEST_POLICY § 1.4: signal phase end via wire-level
	// stop token. Managed send handles WRITABLE retry internally; the outer
	// bound still prevents terminal-phase connection failures from hanging.
	if !sendStopTokenSingle(func(payload []byte) error {
		submission, err := sendStop(payload)
		if err != nil {
			return err
		}
		return perfcommon.AdmitSubmission(completionPoller, completionEvents, submission)
	}, isTransient) {
		perfcommon.Must(fmt.Errorf("single stop token send failed"))
	}
	if err := <-receiverDone; err != nil {
		perfcommon.Must(err)
	}

	return stats.Snapshot(cfg.duration, cfg.msgSize)
}

func recvSingleOneWayUntilStop(
	receiver recvSocket,
	received *zlink.Received,
	stats *perfcommon.Stats,
	msgSize int,
	activeAtNs int64,
	stopAtNs int64,
) (bool, error) {
	return drainSingleOneWayUntilStop(receiver, received, stats, msgSize, activeAtNs, stopAtNs)
}

// drainSingleOneWayUntilStop drains the receiver until either a transient
// EAGAIN-style condition or the wire-level stop token arrives. It returns
// stop=true when the stop token has been observed.
func drainSingleOneWayUntilStop(
	receiver recvSocket,
	received *zlink.Received,
	stats *perfcommon.Stats,
	msgSize int,
	activeAtNs int64,
	stopAtNs int64,
) (bool, error) {
	for {
		stop, processed, err := recvSingleOneWayOnce(receiver, received, stats, msgSize, activeAtNs, stopAtNs, zlink.RecvFlagsDontWait)
		if err != nil || stop {
			return stop, err
		}
		if !processed {
			return false, nil
		}
	}
}

func recvSingleOneWayOnce(
	receiver recvSocket,
	received *zlink.Received,
	stats *perfcommon.Stats,
	msgSize int,
	activeAtNs int64,
	stopAtNs int64,
	flags zlink.RecvFlags,
) (bool, bool, error) {
	ok, err := receiver.Recv(received, flags)
	if err != nil {
		if perfcommon.IsTransient(err) {
			return false, false, nil
		}
		return false, false, err
	}
	if !ok {
		return false, false, nil
	}
	parts := received.Parts()
	if len(parts) == 1 && perfcommon.IsStopTokenMessage(parts[0]) {
		return true, true, nil
	}
	part, partErr := perfcommon.MeasurementPayload(parts)
	if partErr != nil {
		return false, true, fmt.Errorf("unexpected multipart receive: %w", partErr)
	}
	if stats != nil {
		perfcommon.RecordMessageLatency(stats, activeAtNs, stopAtNs, msgSize, part)
	}
	return false, true, nil
}

// drainSingleOneWayProbe drains the receiver of pending messages once
// during ready-probe / phase-end barrier handshakes. It is not used by
// the active measurement loop (which goes through
// drainSingleOneWayUntilStop) but is kept for ready helpers that just
// need to know "did anything arrive."
func drainSingleOneWayProbe(receiver recvSocket) bool {
	processed := false
	var received zlink.Received
	for {
		ok, err := receiver.Recv(&received, zlink.RecvFlagsDontWait)
		if err != nil {
			if perfcommon.IsTransient(err) {
				return processed
			}
			perfcommon.Must(err)
		}
		if !ok {
			return processed
		}
		processed = true
		_ = received.Close()
	}
}

// sendStopTokenSingle attempts to push the wire-level stop token onto the
// connection. Managed WRITABLE retry occurs inside Submit. This outer loop is
// capped by StopTokenSendAttempts for other transient terminal-phase failures;
// a non-transient error is fatal.
func sendStopTokenSingle(send func([]byte) error, isTransient func(error) bool) bool {
	if isTransient == nil {
		isTransient = perfcommon.IsTransient
	}
	for attempt := 0; attempt < perfcommon.StopTokenSendAttempts; attempt++ {
		err := send(perfcommon.StopToken)
		if err == nil {
			return true
		}
		if !isTransient(err) {
			if perfDebugEnabled {
				fmt.Fprintf(os.Stderr, "single stop token send error: %v\n", err)
			}
			return false
		}
		perfcommon.PollIdle(perfcommon.StopTokenSendBackoff)
	}
	if perfDebugEnabled {
		fmt.Fprintln(os.Stderr, "single stop token send: attempts exhausted")
	}
	return false
}

func waitSingleRouteReady(
	name string,
	send func([]byte) error,
	receiver recvSocket,
) {
	payload := perfcommon.PreparePayload(64)
	if perfDebugEnabled {
		fmt.Fprintf(os.Stderr, "%s ready probe poller create\n", name)
	}
	poller := perfcommon.NewSocketPoller(receiver, perfcommon.ZLinkPollIn)
	defer poller.Close()
	events := make([]zlink.PollEvent, 1)
	perfcommon.StampProbePayload(payload)
	if perfDebugEnabled {
		fmt.Fprintf(os.Stderr, "%s ready probe send\n", name)
	}
	if err := send(payload); err != nil {
		perfcommon.Must(fmt.Errorf("%s ready probe send: %w", name, err))
	}
	if perfDebugEnabled {
		fmt.Fprintf(os.Stderr, "%s ready probe sent\n", name)
	}
	deadline := time.Now().Add(perfcommon.SingleReadyTimeout())
	for time.Now().Before(deadline) {
		timeout := time.Until(deadline)
		if timeout <= 0 {
			break
		}
		event, err := perfcommon.WaitPollerOne(poller, events, timeout)
		if err != nil {
			if perfDebugEnabled {
				fmt.Fprintf(os.Stderr, "%s ready probe poller wait error: %v\n", name, err)
			}
			perfcommon.Must(err)
		}
		if event == nil || event.Revents&perfcommon.ZLinkPollIn == 0 {
			if perfDebugEnabled {
				fmt.Fprintf(os.Stderr, "%s ready probe poller wait timeout\n", name)
			}
			continue
		}
		if perfDebugEnabled {
			fmt.Fprintf(os.Stderr, "%s ready probe poller readable\n", name)
		}
		if drainSingleOneWayProbe(receiver) {
			if perfDebugEnabled {
				fmt.Fprintf(os.Stderr, "%s ready probe drained\n", name)
			}
			return
		}
	}
	perfcommon.Must(fmt.Errorf("%s did not become ready", name))
}

func perfPayloadPart(received *zlink.Received) (*zlink.Message, error) {
	if received == nil {
		return nil, nil
	}
	return perfcommon.MeasurementPayload(received.Parts())
}

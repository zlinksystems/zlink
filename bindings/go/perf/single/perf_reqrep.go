package main

import (
	"context"
	"errors"
	"fmt"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

func runReqRep(cfg benchmarkConfig, requester zlink.SocketTarget, replier *zlink.RouterSocket, request func() zlink.RequestOp) perfcommon.Result {
	poller := perfcommon.NewSocketPoller(requester, zlink.PollCompletion)
	defer poller.Close()
	var events [1]zlink.PollEvent
	ready, cancel := context.WithCancel(context.Background())
	cancel()

	var received zlink.Received
	defer received.Close()
	options := replier.CommonOptions()
	finishTimeout := cfg.receiveTimeout
	receiveAndReply := func(flags zlink.RecvFlags) (bool, error) {
		ok, err := replier.Recv(&received, flags)
		if err != nil || !ok {
			return ok, err
		}
		// Echo malformed requests so every submitted request completes.
		return true, perfcommon.ReplyMeasurement(&received)
	}
	return runRequestBatches(cfg, func(payload []byte) zlink.RequestSubmission {
		// Preserve the Core default documented in core/doc/spec/core/socket/README.en.md
		// under Request and reply.
		submission, err := perfcommon.MeasurementParts(request(), payload).Submit(context.Background())
		requireSubmitted(submission, err)
		return submission
	}, func(window batchWindow, count int) {
		window.receiveBatch(count, options, finishTimeout, receiveAndReply, nil)
	}, func(window batchWindow, submission zlink.RequestSubmission) []*zlink.Message {
		for {
			// Reply checks for a published result before consulting the
			// canceled context, so only this thread can advance completion.
			parts, err := submission.Reply(ready)
			if !errors.Is(err, context.Canceled) {
				perfcommon.Must(err)
				return parts
			}
			timeout := window.receiveWait(perfcommon.MonotonicNowNs(), finishTimeout)
			if timeout == 0 {
				perfcommon.Must(fmt.Errorf("single batch completion timed out"))
			}
			n, err := poller.Wait(events[:], timeout)
			perfcommon.Must(err)
			if n == 0 && timeout >= 0 {
				perfcommon.Must(fmt.Errorf("single batch completion timed out"))
			}
		}
	})
}

func runRequestBatches(
	cfg benchmarkConfig,
	submit func([]byte) zlink.RequestSubmission,
	receiveAndReply func(batchWindow, int),
	complete func(batchWindow, zlink.RequestSubmission) []*zlink.Message,
) perfcommon.Result {
	pending := make([]zlink.RequestSubmission, 0, cfg.batch)
	return runBatches(cfg, func(payload []byte) {
		pending = append(pending, submit(payload))
	}, func(window batchWindow) {
		receiveAndReply(window, len(pending))
		for _, submission := range pending {
			parts := complete(window, submission)
			if window.stats != nil {
				window.record(parts, perfcommon.MonotonicNowNs(), window.start)
			}
			zlink.MultipartClose(parts)
		}
		clear(pending)
		pending = pending[:0]
	})
}

package main

import (
	"context"
	"errors"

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
	return runRequestBatches(cfg, func(payload []byte) zlink.RequestSubmission {
		submission, err := perfcommon.MeasurementParts(request(), payload).Submit(context.Background())
		requireSubmitted(submission, err)
		return submission
	}, func() {
		requireReceived(replier.Recv(&received, zlink.RecvFlagsNone))
		// Echo malformed requests as well so every submitted request completes.
		// Only the validated echo contributes to the measurements.
		perfcommon.Must(perfcommon.ReplyMeasurement(&received))
	}, func(submission zlink.RequestSubmission) []*zlink.Message {
		for {
			// Reply checks for a published result before consulting the
			// canceled context, so only this thread can advance completion.
			parts, err := submission.Reply(ready)
			if !errors.Is(err, context.Canceled) {
				perfcommon.Must(err)
				return parts
			}
			_, err = poller.Wait(events[:], -1)
			perfcommon.Must(err)
		}
	})
}

func runRequestBatches(
	cfg benchmarkConfig,
	submit func([]byte) zlink.RequestSubmission,
	receiveAndReply func(),
	complete func(zlink.RequestSubmission) []*zlink.Message,
) perfcommon.Result {
	pending := make([]zlink.RequestSubmission, 0, cfg.batch)
	return runBatches(cfg, func(payload []byte) {
		pending = append(pending, submit(payload))
	}, func(window batchWindow) {
		for range pending {
			receiveAndReply()
		}
		for _, submission := range pending {
			parts := complete(submission)
			if window.stats != nil {
				window.record(parts, perfcommon.MonotonicNowNs(), window.start)
			}
			zlink.MultipartClose(parts)
		}
		clear(pending)
		pending = pending[:0]
	})
}

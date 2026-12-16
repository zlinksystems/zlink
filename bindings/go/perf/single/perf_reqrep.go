package main

import (
	"context"
	"errors"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

func runReqRep(cfg benchmarkConfig, requester zlink.SocketTarget, replier *zlink.RouterSocket, request func() zlink.RequestOp) perfcommon.Result {
	poller := perfcommon.NewSocketPoller(requester, zlink.PollCompletion)
	defer poller.Close()
	ready, cancel := context.WithCancel(context.Background())
	cancel()
	completion := requestCompletion{poller: poller, ready: ready, finishTimeout: cfg.receiveTimeout}

	var received zlink.Received
	defer received.Close()
	options := replier.CommonOptions()
	receiveAndReply := func(flags zlink.RecvFlags) (bool, error) {
		ok, err := replier.Recv(&received, flags)
		if err != nil || !ok {
			return ok, err
		}
		if _, valid := received.ReplyToken(); !valid || !received.RoutingID().Equal(senderID) {
			return false, errors.New("invalid ROUTER request metadata")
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
		window.receiveBatch(count, options, cfg.receiveTimeout, receiveAndReply, nil)
	}, completion.reply)
}

type requestCompletion struct {
	poller interface {
		Wait([]zlink.PollEvent, time.Duration) (int, error)
	}
	events        [1]zlink.PollEvent
	ready         context.Context
	finishTimeout time.Duration
}

func (c *requestCompletion) reply(window batchWindow, submission zlink.RequestSubmission) ([]*zlink.Message, error) {
	for {
		// Reply checks for a published result before consulting the canceled context.
		// Only the benchmark thread polls to advance completion.
		parts, err := submission.Reply(c.ready)
		if !errors.Is(err, context.Canceled) {
			return parts, err
		}
		timeout := window.receiveWait(perfcommon.MonotonicNowNs(), c.finishTimeout)
		n, err := c.poller.Wait(c.events[:], timeout)
		if err != nil {
			return nil, err
		}
		// A bounded wait consumes the rest of the batch finish budget.
		if n == 0 && timeout >= 0 {
			return nil, errors.New("single batch completion timed out")
		}
	}
}

func runRequestBatches(
	cfg benchmarkConfig,
	submit func([]byte) zlink.RequestSubmission,
	receiveAndReply func(batchWindow, int),
	complete func(batchWindow, zlink.RequestSubmission) ([]*zlink.Message, error),
) perfcommon.Result {
	pending := make([]zlink.RequestSubmission, 0, cfg.batch)
	return runBatches(cfg, func(payload []byte) {
		pending = append(pending, submit(payload))
	}, func(window batchWindow) {
		receiveAndReply(window, len(pending))
		for _, submission := range pending {
			parts, err := complete(window, submission)
			perfcommon.Must(err)
			if window.stats != nil {
				window.record(parts, perfcommon.MonotonicNowNs(), window.start)
			}
			zlink.MultipartClose(parts)
		}
		clear(pending)
		pending = pending[:0]
	})
}

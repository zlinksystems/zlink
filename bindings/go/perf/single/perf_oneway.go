package main

import (
	"context"
	"fmt"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type directSocket interface {
	singleSocket
	Send() zlink.SendOp
	Recv(*zlink.Received, zlink.RecvFlags) (bool, error)
}

func runDirect[S directSocket](cfg benchmarkConfig, socket func() (S, error)) perfcommon.Result {
	receiver, err := socket()
	perfcommon.Must(err)
	defer receiver.Close()
	sender, err := socket()
	perfcommon.Must(err)
	defer sender.Close()
	connectSockets(cfg, receiver, sender, "receiver")
	return runSocketOneWay(cfg, sender.Send, receiver)
}

func runSocketOneWay(
	cfg benchmarkConfig,
	send func() zlink.SendOp,
	receiver interface {
		CommonOptions() *zlink.CommonSocketOptions
		Recv(*zlink.Received, zlink.RecvFlags) (bool, error)
	},
) perfcommon.Result {
	var received zlink.Received
	defer received.Close()
	return runOneWay(cfg, receiver.CommonOptions(), func(payload []byte) {
		requireSubmitted(perfcommon.MeasurementParts(send(), payload).Submit(context.Background()))
	}, func(flags zlink.RecvFlags) (bool, error) {
		return receiver.Recv(&received, flags)
	}, received.Parts)
}

func runOneWay(
	cfg benchmarkConfig,
	options *zlink.CommonSocketOptions,
	send func([]byte),
	receive func(zlink.RecvFlags) (bool, error),
	parts func() []*zlink.Message,
) perfcommon.Result {
	return runBatches(cfg, send, func(window batchWindow) {
		window.receiveBatch(cfg.batch, options, cfg.receiveTimeout, receive, parts)
	})
}

type batchWindow struct {
	start   int64
	end     int64
	msgSize int
	stats   *perfcommon.SingleStats
}

// A receive started in warmup or active may wait indefinitely. After
// active, all blocking waits share the budget ending at deadline + RCVTIMEO.
func (w batchWindow) receiveWait(now int64, timeout time.Duration) time.Duration {
	if w.stats == nil || now < w.end {
		return -1
	}
	remaining := timeout - time.Duration(now-w.end)
	if remaining <= 0 {
		return 0
	}
	// The socket and poller truncate to whole milliseconds, so a budget
	// shorter than a millisecond permits an immediate attempt only.
	return remaining
}

func (w batchWindow) receiveBatch(
	count int,
	options *zlink.CommonSocketOptions,
	timeout time.Duration,
	receive func(zlink.RecvFlags) (bool, error),
	parts func() []*zlink.Message,
) {
	now := perfcommon.MonotonicNowNs()
	for i := range count {
		wait := w.receiveWait(now, timeout)
		if wait == 0 {
			perfcommon.Must(fmt.Errorf("single batch receive timed out"))
		}
		var received bool
		if i > 0 {
			ok, err := receive(zlink.RecvFlagsDontWait)
			perfcommon.Must(err)
			received = ok
			if !received {
				// Refresh the budget after the nonblocking attempt.
				wait = w.receiveWait(perfcommon.MonotonicNowNs(), timeout)
				if wait == 0 {
					perfcommon.Must(fmt.Errorf("single batch receive timed out"))
				}
			}
		}
		if !received {
			if wait > 0 {
				perfcommon.Must(options.SetReceiveTimeout(wait))
			}
			requireReceived(receive(zlink.RecvFlagsNone))
		}
		now = perfcommon.MonotonicNowNs()
		if parts != nil && w.stats != nil && now < w.end {
			w.record(parts(), now, 0)
		}
	}
}

func (w batchWindow) record(parts []*zlink.Message, receivedAt, requestStart int64) {
	if receivedAt >= w.end {
		return
	}
	part, err := perfcommon.MeasurementPayload(parts)
	if err != nil {
		return
	}
	sentAt, valid := perfcommon.SentTimestampNsFromMessagePhase(part, w.msgSize, perfcommon.PhaseActive)
	if !valid || (requestStart != 0 && (sentAt < requestStart || sentAt >= w.end)) {
		return
	}
	var latency int64
	if sentAt > 0 && sentAt <= receivedAt {
		latency = receivedAt - sentAt
	}
	w.stats.AddLatencyNs(float64(latency))
}

func runBatches(cfg benchmarkConfig, send func([]byte), receive func(batchWindow)) perfcommon.Result {
	payload := perfcommon.PrepareMeasurementPayload(cfg.MsgSize)
	var seq uint64
	run := func(duration time.Duration, phase uint8, stats *perfcommon.SingleStats) {
		start := perfcommon.MonotonicNowNs()
		window := batchWindow{start: start, end: start + duration.Nanoseconds(), msgSize: cfg.MsgSize, stats: stats}
		for perfcommon.MonotonicNowNs() < window.end {
			for range cfg.batch {
				seq++
				perfcommon.StampPayloadPhaseAtSequence(payload, phase, perfcommon.MonotonicNowNs(), seq)
				send(payload)
			}
			receive(window)
		}
	}
	stats := perfcommon.NewSingleStats()
	run(singleWarmupMS*time.Millisecond, perfcommon.PhaseWarmup, nil)
	run(cfg.Duration, perfcommon.PhaseActive, stats)
	return stats.Snapshot(cfg.Duration, cfg.MsgSize)
}

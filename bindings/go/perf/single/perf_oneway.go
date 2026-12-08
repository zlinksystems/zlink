package main

import (
	"context"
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
	}, func() {
		requireReceived(receiver.Recv(&received, zlink.RecvFlagsNone))
	}, received.Parts)
}

func runOneWay(
	cfg benchmarkConfig,
	options *zlink.CommonSocketOptions,
	send func([]byte),
	receive func(),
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

// A wait begun during warmup or active can block indefinitely. Once the
// active deadline is observed, all pending receives use RCVTIMEO, including
// the first receive when sending the batch crossed the deadline.
func (w batchWindow) receiveBatch(
	remaining int,
	options *zlink.CommonSocketOptions,
	timeout time.Duration,
	receive func(),
	parts func() []*zlink.Message,
) {
	if w.stats != nil {
		now := perfcommon.MonotonicNowNs()
		for remaining > 0 && now < w.end {
			receive()
			remaining--
			now = perfcommon.MonotonicNowNs()
			if parts != nil && now < w.end {
				w.record(parts(), now, 0)
			}
		}
		if remaining > 0 {
			perfcommon.Must(options.SetReceiveTimeout(timeout))
		}
	}
	for range remaining {
		receive()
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

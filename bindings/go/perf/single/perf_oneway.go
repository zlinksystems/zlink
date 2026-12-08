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
	connectSockets(cfg, receiver, sender)
	return runSocketOneWay(cfg, sender.Send, receiver.Recv, false)
}

func runSocketOneWay(
	cfg benchmarkConfig,
	send func() zlink.SendOp,
	recv func(*zlink.Received, zlink.RecvFlags) (bool, error),
	routed bool,
) perfcommon.Result {
	var received zlink.Received
	defer received.Close()
	return runOneWay(cfg, func(payload []byte) {
		requireSubmitted(perfcommon.MeasurementParts(send(), payload).Submit(context.Background()))
	}, func(flags zlink.RecvFlags) (bool, error) {
		return recv(&received, flags)
	}, func() []*zlink.Message {
		if _, request := received.ReplyToken(); received.HasRoutingID() != routed || request {
			perfcommon.Must(fmt.Errorf("unexpected single receive routing metadata"))
		}
		return received.Parts()
	})
}

func runOneWay(
	cfg benchmarkConfig,
	send func([]byte),
	recv func(zlink.RecvFlags) (bool, error),
	parts func() []*zlink.Message,
) perfcommon.Result {
	return runBatches(cfg, send, func(window batchWindow) {
		for i := 0; i < cfg.batch; i++ {
			receiveBatchMessage(recv, i == 0)
			now := perfcommon.MonotonicNowNs()
			window.record(parts(), now)
		}
	})
}

const singleWarmup = time.Second

type batchWindow struct {
	start   int64
	end     int64
	msgSize int
	stats   *perfcommon.SingleStats
}

func (w batchWindow) record(parts []*zlink.Message, receivedAt int64) {
	if w.stats == nil || receivedAt >= w.end {
		return
	}
	part, err := perfcommon.MeasurementPayload(parts)
	if err != nil {
		return
	}
	sentAt, valid := perfcommon.SentTimestampNsFromMessagePhase(part, w.msgSize, perfcommon.PhaseActive)
	if valid && sentAt >= w.start && sentAt <= receivedAt {
		w.stats.AddLatencyNs(float64(receivedAt - sentAt))
	}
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
	run(singleWarmup, perfcommon.PhaseWarmup, nil)
	run(cfg.Duration, perfcommon.PhaseActive, stats)
	return stats.Snapshot(cfg.Duration, cfg.MsgSize)
}

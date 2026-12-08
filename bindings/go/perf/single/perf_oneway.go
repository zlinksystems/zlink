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
	return runSocketOneWay(cfg, sender.Send, receiver)
}

func runSocketOneWay(
	cfg benchmarkConfig,
	send func() zlink.SendOp,
	receiver interface {
		zlink.SocketTarget
		Recv(*zlink.Received, zlink.RecvFlags) (bool, error)
	},
) perfcommon.Result {
	var received zlink.Received
	defer received.Close()
	return runOneWay(cfg, receiver, func(payload []byte) {
		requireSubmitted(perfcommon.MeasurementParts(send(), payload).Submit(context.Background()))
	}, func(flags zlink.RecvFlags) (bool, error) {
		return receiver.Recv(&received, flags)
	}, received.Parts)
}

func runOneWay(
	cfg benchmarkConfig,
	receiver zlink.SocketTarget,
	send func([]byte),
	recv func(zlink.RecvFlags) (bool, error),
	parts func() []*zlink.Message,
) perfcommon.Result {
	poller := perfcommon.NewSocketPoller(receiver, zlink.PollIn)
	defer poller.Close()
	var events [1]zlink.PollEvent
	timeout := perfcommon.SingleReceiveTimeout()
	if cfg.Pattern == "PUBSUB" {
		timeout = perfcommon.SinglePubSubReceiveTimeout()
	}

	return runBatches(cfg, send, func(window batchWindow) {
		for i := 0; i < cfg.batch; i++ {
			if i == 0 {
				requireReceived(recv(zlink.RecvFlagsNone))
			} else {
				ok, err := recv(zlink.RecvFlagsDontWait)
				perfcommon.Must(err)
				if !ok {
					n, err := poller.Wait(events[:], timeout)
					perfcommon.Must(err)
					if n == 0 {
						perfcommon.Must(fmt.Errorf("single batch receive timed out"))
					}
					requireReceived(recv(zlink.RecvFlagsDontWait))
				}
			}
			if window.stats != nil {
				now := perfcommon.MonotonicNowNs()
				window.record(parts(), now, 0)
			}
		}
	})
}

type batchWindow struct {
	start   int64
	end     int64
	msgSize int
	stats   *perfcommon.SingleStats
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

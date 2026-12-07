package main

import (
	"context"
	"fmt"
	"runtime"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

const singlePubSubTopic = "bench"

func runPubSub(cfg benchmarkConfig) perfcommon.Result {
	ctx, err := perfcommon.NewSingleContext()
	perfcommon.Must(err)
	defer ctx.Close()

	publisher, err := ctx.PubSocket()
	perfcommon.Must(err)
	defer publisher.Close()
	subscriber, err := ctx.SubSocket()
	perfcommon.Must(err)
	defer subscriber.Close()

	pubMon := perfcommon.OpenMonitor(publisher)
	defer pubMon.Close()
	subMon := perfcommon.OpenMonitor(subscriber)
	defer subMon.Close()

	perfcommon.Must(perfcommon.ConfigureTLSServer(publisher, cfg.transport))
	perfcommon.Must(perfcommon.ConfigureTLSClient(subscriber, cfg.transport))
	perfcommon.Must(publisher.SetNoDrop(true))
	perfcommon.ApplySingleHWM(publisher)
	perfcommon.ApplySingleHWM(subscriber)
	endpoint := perfcommon.BindAndResolveEndpoint(publisher, cfg.transport, "perf-pubsub")
	perfcommon.Must(subscriber.Connect(endpoint))
	perfcommon.ApplySingleBenchmarkSocketOptions(publisher, cfg.transport)
	perfcommon.ApplySingleBenchmarkSocketOptions(subscriber, cfg.transport)
	perfcommon.WaitConnectedWithTimeout(perfcommon.SingleReadyTimeout(), pubMon, subMon)

	perfcommon.Must(subscriber.SetSubscription(""))
	perfcommon.Must(subscriber.SetReceiveTimeout(perfcommon.SinglePubSubReceiveTimeout()))
	perfcommon.PostReadySettle(cfg.pattern)

	window := perfcommon.NewBenchmarkWindow(cfg.duration)
	stats := perfcommon.NewStats()
	var received zlink.TopicMessage
	defer received.Close()

	receiverDone := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		poller := perfcommon.NewSocketPoller(subscriber, perfcommon.ZLinkPollIn)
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
			stop, drainErr := drainSinglePubSubUntilStop(subscriber, &received, stats, cfg.msgSize, window.ActiveAtNs, window.StopAtNs)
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

	payload := perfcommon.PrepareMeasurementPayload(cfg.msgSize)
	sequence := perfcommon.NextMetricSequence()
	for time.Now().Before(window.StopAt) {
		perfcommon.StampActivePayload(payload, sequence)
		sent, err := perfcommon.MeasurementParts(publisher.Publish(singlePubSubTopic), payload).Submit(context.Background())
		if err != nil {
			if perfcommon.IsTransient(err) {
				perfcommon.PollIdle(time.Millisecond)
				continue
			}
			perfcommon.Must(err)
		}
		if !sent {
			perfcommon.PollIdle(time.Millisecond)
			continue
		}
		sequence = perfcommon.NextMetricSequence()
	}
	// PERF_SINGLE_TEST_POLICY § 1.4: signal phase end via wire-level
	// stop token published on the same topic so the subscriber sees
	// it as the last message in the active stream.
	if !sendPubSubStopToken(publisher) {
		perfcommon.Must(fmt.Errorf("PUBSUB stop token send failed"))
	}
	if err := <-receiverDone; err != nil {
		perfcommon.Must(err)
	}

	result := stats.Snapshot(cfg.duration, cfg.msgSize)
	perfcommon.PrintSingleAutoHWMDetail(pubMon, cfg.pattern, cfg.transport, "publisher", zlink.SocketTypePub, cfg.msgSize)
	perfcommon.PrintSingleAutoHWMDetail(subMon, cfg.pattern, cfg.transport, "subscriber", zlink.SocketTypeSub, cfg.msgSize)
	return result
}

func recvSinglePubSubUntilStop(
	subscriber *zlink.SubSocket,
	received *zlink.TopicMessage,
	stats *perfcommon.Stats,
	msgSize int,
	activeAtNs int64,
	stopAtNs int64,
) (bool, error) {
	return drainSinglePubSubUntilStop(subscriber, received, stats, msgSize, activeAtNs, stopAtNs)
}

// drainSinglePubSubUntilStop drains the subscriber until either a
// transient EAGAIN-style condition or the wire-level stop token arrives.
// It returns stop=true when the stop token has been observed.
func drainSinglePubSubUntilStop(
	subscriber *zlink.SubSocket,
	received *zlink.TopicMessage,
	stats *perfcommon.Stats,
	msgSize int,
	activeAtNs int64,
	stopAtNs int64,
) (bool, error) {
	for {
		stop, processed, err := recvSinglePubSubOnce(subscriber, received, stats, msgSize, activeAtNs, stopAtNs, zlink.RecvFlagsDontWait)
		if err != nil || stop {
			return stop, err
		}
		if !processed {
			return false, nil
		}
	}
}

func recvSinglePubSubOnce(
	subscriber *zlink.SubSocket,
	received *zlink.TopicMessage,
	stats *perfcommon.Stats,
	msgSize int,
	activeAtNs int64,
	stopAtNs int64,
	flags zlink.RecvFlags,
) (bool, bool, error) {
	ok, err := subscriber.Subscribe(received, flags)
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
	if received.Topic() != singlePubSubTopic {
		return false, true, fmt.Errorf("unexpected PUBSUB metadata topic=%q parts=%d", received.Topic(), len(received.Parts()))
	}
	if len(parts) == 1 && perfcommon.IsStopTokenMessage(parts[0]) {
		return true, true, nil
	}
	part, partErr := perfcommon.MeasurementPayload(parts)
	if partErr != nil {
		return false, true, partErr
	}
	perfcommon.RecordMessageLatency(stats, activeAtNs, stopAtNs, msgSize, part)
	return false, true, nil
}

// sendPubSubStopToken pushes the wire-level stop token on the bench
// topic. PUB/XPUB has no WRITABLE completion, so bounded DONTWAIT publish
// attempts remain appropriate. The token is published on the same `bench`
// topic so it is delivered to subscribers that matched the active stream.
func sendPubSubStopToken(publisher *zlink.PubSocket) bool {
	for attempt := 0; attempt < perfcommon.StopTokenSendAttempts; attempt++ {
		_, err := publisher.Publish(singlePubSubTopic).Bytes(perfcommon.StopToken).Submit(context.Background())
		if err == nil {
			return true
		}
		if !perfcommon.IsTransient(err) {
			return false
		}
		perfcommon.PollIdle(perfcommon.StopTokenSendBackoff)
	}
	return false
}

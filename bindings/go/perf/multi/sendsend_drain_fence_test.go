package main

import (
	"context"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

func TestSendSendDrainFence(t *testing.T) {
	echo := func(received *zlink.Received) error {
		_, err := submitMultiRouterReply(received)
		return err
	}
	testDrainFence(t, "DEALER_ROUTER_SENDSEND", echo, func(client *zlink.DealerSocket, cfg multiConfig, observation *drainObservation) {
		runMultiEcho(cfg, []multiEchoSocket{client}, func(_ int, payload []byte) (zlink.SendSubmission, error) {
			header, _ := perfcommon.DecodeMetricHeader(payload)
			submission, err := perfcommon.MeasurementParts(client.Send(), payload).Submit(context.Background())
			if err == nil && submission.Result() == zlink.SubmitOK {
				if header.Phase == perfcommon.PhaseLatency {
					observation.paced.Store(true)
				} else if header.Phase == perfcommon.PhaseActive {
					time.Sleep(time.Millisecond) // Keep the fixture below HWM during the stall.
				}
			}
			return submission, err
		})
	})
}

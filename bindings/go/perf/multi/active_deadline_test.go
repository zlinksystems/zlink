package main

import (
	"testing"
	"time"

	"zlink.systems/zlink/perf/internal/perfcommon"
)

func TestDealerDealerUsesReceiveDeadline(t *testing.T) {
	const size = 64
	stats := perfcommon.NewMultiStats()
	payload := perfcommon.PreparePayload(size)
	perfcommon.StampPayloadPhaseAtSequence(payload, perfcommon.PhaseActive, 50, 1)
	for _, observed := range []int64{99, 100, 101} {
		recordMultiReceive(stats, payload, size, observed, perfcommon.BenchmarkWindow{StopAtNs: 100}, false, 1)
	}
	if count := stats.Snapshot(time.Second, size).Count; count != 1 {
		t.Fatalf("count = %d, want only the pre-deadline message", count)
	}
}

func TestPacedSampleUsesSendWindow(t *testing.T) {
	stats := perfcommon.NewMultiStats()
	w := perfcommon.BenchmarkWindow{ActiveAtNs: 100, StopAtNs: 1000000100}
	payload := perfcommon.PreparePayload(64)
	for _, sent := range []int64{500000099, 500000100, w.StopAtNs - 1, w.StopAtNs} {
		perfcommon.StampPayloadPhaseAtSequence(payload, perfcommon.PhaseLatency, sent, 1)
		recordMultiReceive(stats, payload, 64, w.StopAtNs+10, w, true, 2)
	}
	if got := stats.Snapshot(time.Second, 64).Count; got != 2 {
		t.Fatalf("paced samples = %d, want 2", got)
	}
}

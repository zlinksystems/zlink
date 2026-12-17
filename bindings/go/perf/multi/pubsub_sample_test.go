package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"zlink.systems/zlink/perf/internal/perfcommon"
)

func TestPubSubSamplesSlowSubscriber(t *testing.T) {
	stats := perfcommon.NewMultiStats()
	// Only two of the scheduled 80 samples arrive, both during drain.
	epoch := time.Unix(0, 100)
	schedule := newMultiSchedule(epoch, 100, time.Second)
	start := epoch.Add(settle)
	end := start.Add(time.Second)
	for _, sample := range []struct {
		sent  time.Time
		delay time.Duration
	}{
		{start.Add(-time.Nanosecond), 1200 * time.Millisecond},
		{start, 1200 * time.Millisecond},
		{end.Add(-time.Nanosecond), 1400 * time.Millisecond},
		{end, 1400 * time.Millisecond},
	} {
		recordOneWaySample(stats, perfcommon.MetricHeader{
			Phase: schedule.phase(sample.sent, end), SentTsNs: sample.sent.UnixNano(),
		}, sample.sent.Add(sample.delay).UnixNano())
	}
	result := stats.Snapshot(time.Second, 64)
	if !result.Valid || result.Count != 2 || result.LatencyNs != 1_300_000_000 {
		t.Fatalf("slow subscriber: valid=%t, samples=%d, mean=%g ns; want valid, 2 samples, mean 1.3 s",
			result.Valid, result.Count, result.LatencyNs)
	}
}

func TestMultiNoLatencySamples(t *testing.T) {
	const child = "ZLINK_TEST_EMPTY_PACED"
	if os.Getenv(child) == "1" {
		for _, pattern := range []string{"PUBSUB", "DEALER_DEALER", "DEALER_ROUTER_SENDSEND", "ROUTER_ROUTER_REQREP"} {
			cfg := multiConfig{pattern: pattern, transport: "tcp", msgSize: 64}
			result := perfcommon.NewMultiStats().Snapshot(time.Second, cfg.msgSize)
			result.Throughput = 100
			printMultiResult(cfg, result)
		}
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestMultiNoLatencySamples$")
	cmd.Env = append(cmd.Environ(), child+"=1")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("empty paced phase: %v\n%s", err, output)
	}
	for _, metric := range []string{"throughput,100.000", "latency,invalid:no_latency_samples",
		"latency_p95,invalid:no_latency_samples", "latency_p99,invalid:no_latency_samples"} {
		if strings.Count(string(output), ",64,"+metric+"\n") != 4 {
			t.Errorf("missing %s in multi results:\n%s", metric, output)
		}
	}
}

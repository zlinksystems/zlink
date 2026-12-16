package perfcommon

import (
	"os"
	"testing"
	"time"
)

func TestPercentileUsesLinearInterpolation(t *testing.T) {
	values := []float64{0, 10}
	if got := percentile(values, 95); got != 9.5 {
		t.Fatalf("percentile(95) = %v, want 9.5", got)
	}
	if got := percentile(values, 99); got != 9.9 {
		t.Fatalf("percentile(99) = %v, want 9.9", got)
	}
}

func TestRecordBytesRTTLatencySeparatesCountFromClockSample(t *testing.T) {
	stats := newStats(8)
	payload := make([]byte, MetricHeaderSize)
	nowNs := MonotonicNowNs()
	StampPayloadPhaseAtSequence(payload, PhaseActive, MonotonicNowNs()+int64(time.Hour), 1)

	RecordBytesRTTLatency(
		stats, nowNs-int64(time.Second), nowNs+int64(2*time.Hour), len(payload), payload)

	if got := stats.count; got != 1 {
		t.Fatalf("throughput count = %d, want 1", got)
	}
	if got := stats.latencyCount; got != 0 {
		t.Fatalf("latency sample count = %d, want 0", got)
	}
	if result := stats.Snapshot(time.Second, len(payload)); result.Valid {
		t.Fatal("result with no latency sample must be invalid")
	}
}

func TestRecordBytesRTTLatencyExcludesPostDeadlineMessage(t *testing.T) {
	stats := newStats(8)
	payload := make([]byte, MetricHeaderSize)
	nowNs := MonotonicNowNs()
	StampPayloadPhaseAtSequence(payload, PhaseActive, MonotonicNowNs()-int64(time.Second), 1)

	RecordBytesRTTLatency(
		stats, nowNs-int64(2*time.Second), nowNs-int64(time.Second), len(payload), payload)

	if got := stats.count; got != 0 {
		t.Fatalf("post-deadline throughput count = %d, want 0", got)
	}
	if got := stats.latencyCount; got != 0 {
		t.Fatalf("post-deadline latency sample count = %d, want 0", got)
	}
}

func TestLoadMultiConfigCanonicalizesSendSendAliases(t *testing.T) {
	tests := map[string]string{
		"DEALER_ROUTER":          "DEALER_ROUTER_SENDSEND",
		"DEALER_ROUTER_SENDSEND": "DEALER_ROUTER_SENDSEND",
		"ROUTER_ROUTER":          "ROUTER_ROUTER_SENDSEND",
		"ROUTER_ROUTER_SENDSEND": "ROUTER_ROUTER_SENDSEND",
	}
	for input, want := range tests {
		t.Run(input, func(t *testing.T) {
			got := LoadMultiConfig(input, "tcp", MetricHeaderSize, 1, 1).Pattern
			if got != want {
				t.Fatalf("canonical pattern = %q, want %q", got, want)
			}
		})
	}
}

func TestLoadMultiConfigDefaultsEveryPatternToOneHundredClients(t *testing.T) {
	t.Setenv("PERF_MULTI_CLIENTS", "")

	for _, pattern := range []string{"DEALER_DEALER", "STREAM"} {
		t.Run(pattern, func(t *testing.T) {
			got := LoadMultiConfig(pattern, "tcp", MetricHeaderSize, 1, 0).Clients
			if got != 100 {
				t.Fatalf("default clients = %d, want 100", got)
			}
		})
	}
}

func TestMultiReadyTimeoutDefaultsToTenSeconds(t *testing.T) {
	t.Setenv("PERF_MULTI_CONNECT_READY_TIMEOUT_MS", "")
	t.Setenv("PERF_CONNECT_READY_TIMEOUT_MS", "")

	if got := MultiReadyTimeout(); got != 10*time.Second {
		t.Fatalf("multi ready timeout = %s, want 10s", got)
	}
}

func TestNewMultiStatsHonorsZeroLatencySampleCap(t *testing.T) {
	const envName = "PERF_MULTI_LATENCY_SAMPLE_CAP"
	previous, hadPrevious := os.LookupEnv(envName)
	t.Cleanup(func() {
		if hadPrevious {
			_ = os.Setenv(envName, previous)
		} else {
			_ = os.Unsetenv(envName)
		}
	})
	if err := os.Setenv(envName, "0"); err != nil {
		t.Fatal(err)
	}

	stats := NewMultiStats()
	stats.AddCount()
	stats.AddLatencySampleNs(123)

	if got := len(stats.latNs); got != 0 {
		t.Fatalf("retained latency samples = %d, want 0", got)
	}
	result := stats.Snapshot(time.Second, MetricHeaderSize)
	if !result.Valid || result.LatencyNs != 123 {
		t.Fatalf("zero-cap exact result = %+v, want valid mean 123", result)
	}
}

func TestNewSingleStatsHonorsZeroLatencySampleCap(t *testing.T) {
	t.Setenv("PERF_SINGLE_LATENCY_SAMPLE_CAP", "0")

	stats := NewSingleStats()
	stats.AddLatencyNs(123)

	if got := len(stats.latNs); got != 0 {
		t.Fatalf("retained latency samples = %d, want 0", got)
	}
	result := stats.Snapshot(time.Second, MetricHeaderSize)
	if !result.Valid || result.LatencyNs != 123 || result.LatencyP95Ns != 123 || result.LatencyP99Ns != 123 {
		t.Fatalf("zero-cap exact result = %+v, want valid mean/percentiles 123", result)
	}
}

func TestFinalizeResultUsesRoundTripBandwidthForMultiReqRep(t *testing.T) {
	for _, pattern := range []string{
		"DEALER_ROUTER_REQREP",
		"ROUTER_ROUTER_REQREP",
	} {
		t.Run(pattern, func(t *testing.T) {
			result := FinalizeResult(SuiteMulti, pattern, 1024, Result{Throughput: 1000})
			if result.Bandwidth != 2.048 {
				t.Fatalf("bandwidth = %v, want 2.048", result.Bandwidth)
			}
		})
	}
}

func TestFinalizeResultUsesSuiteContextForCollidingPatternName(t *testing.T) {
	single := FinalizeResult(SuiteSingle, "ROUTER_ROUTER", 1024, Result{Throughput: 1000})
	multi := FinalizeResult(SuiteMulti, "ROUTER_ROUTER", 1024, Result{Throughput: 1000})
	if single.Bandwidth != 1.024 {
		t.Fatalf("single bandwidth = %v, want 1.024", single.Bandwidth)
	}
	if multi.Bandwidth != 2.048 {
		t.Fatalf("multi bandwidth = %v, want 2.048", multi.Bandwidth)
	}
}

func TestLoadMultiConfigDoesNotAcceptLegacyPrefix(t *testing.T) {
	const legacy = "MULTI_ROUTER_ROUTER"
	if got := LoadMultiConfig(legacy, "tcp", MetricHeaderSize, 1, 1).Pattern; got != legacy {
		t.Fatalf("legacy pattern = %q, want unsupported token %q unchanged", got, legacy)
	}
}

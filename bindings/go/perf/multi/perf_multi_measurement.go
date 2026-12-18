package main

import (
	"os"
	"strconv"
	"time"

	"zlink.systems/zlink/perf/internal/perfcommon"
)

const (
	maxBurstPerSender = 64
	settle            = 500 * time.Millisecond
	// PERF_MULTI_TEST_POLICY.md §5.1: drain watchdog after a phase (PUBSUB receive, SENDSEND·REQREP fence).
	phaseDrainLimit   = 60 * time.Second
	recheckBelowMs    = 1
	maxWaitMs         = 50
)

type multiSchedule struct {
	epoch          time.Time
	rate           float64
	accepted, late uint64
}

func newMultiSchedule(epoch time.Time, received uint64, active time.Duration) *multiSchedule {
	return &multiSchedule{epoch: epoch, rate: float64(received) / active.Seconds() * 0.8}
}

func (s *multiSchedule) next() time.Time {
	return s.epoch.Add(time.Duration(float64(s.accepted) * float64(time.Second) / s.rate))
}

func (s *multiSchedule) due(now time.Time) bool {
	return s.rate > 0 && !now.Before(s.next())
}

func (s *multiSchedule) admit(now time.Time) {
	if now.Sub(s.next()) > time.Millisecond {
		s.late++
	}
	s.accepted++
}

func (s *multiSchedule) phase(now, end time.Time) uint8 {
	if now.Before(s.epoch.Add(settle)) {
		return perfcommon.PhaseWarmup
	}
	if !now.Before(end) {
		return perfcommon.PhaseCooldown
	}
	return perfcommon.PhaseLatency
}

func (s *multiSchedule) print(cfg multiConfig, activeSends, received, paced uint64) {
	flushControlLine("BENCH_DIAG,%s,%d,active_sender_rate,%.12g,target_sender_rate,%.12g,latency_sends,%d,late_sends_gt_1ms,%d,received_rate,%.12g,paced_received_rate,%.12g",
		cfg.pattern, cfg.msgSize, float64(activeSends)/cfg.duration.Seconds(), s.rate, s.accepted, s.late,
		float64(received)/cfg.duration.Seconds(), float64(paced)/multiLatencyDuration(cfg.duration).Seconds())
}

func multiLatencyDuration(active time.Duration) time.Duration {
	if seconds, err := strconv.Atoi(os.Getenv("PERF_MULTI_LATENCY_DURATION_SECONDS")); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return active
}

func multiWait(now, until time.Time) time.Duration {
	remainingMs := until.Sub(now).Milliseconds()
	if remainingMs < recheckBelowMs {
		return 0
	}
	return time.Duration(min(maxWaitMs, remainingMs)) * time.Millisecond
}

func minReceived(counts []uint64) uint64 {
	value := counts[0]
	for _, count := range counts[1:] {
		value = min(value, count)
	}
	return value
}

func recordMultiReceive(stats *perfcommon.Stats, payload []byte, size int, observed int64, window perfcommon.BenchmarkWindow, paced bool, divisor float64) bool {
	if !paced {
		if observed < window.StopAtNs && perfcommon.HasMetricHeaderPhase(payload, size, perfcommon.PhaseActive) {
			stats.AddCount()
		}
		return false
	}
	header, valid := perfcommon.DecodeMetricHeader(payload)
	if !valid || header.Magic != perfcommon.MetricMagic || header.RunID != perfcommon.MetricRunID ||
		header.MsgSize != uint32(size) || (header.Phase != perfcommon.PhaseWarmup && header.Phase != perfcommon.PhaseLatency) {
		return false
	}
	return recordLatency(stats, header, observed, window, divisor)
}

func recordLatency(stats *perfcommon.Stats, header perfcommon.MetricHeader, observed int64, window perfcommon.BenchmarkWindow, divisor float64) bool {
	if divisor == 1 {
		recordOneWaySample(stats, header, observed)
	} else if header.Phase == perfcommon.PhaseLatency && header.SentTsNs > 0 && observed >= header.SentTsNs &&
		header.SentTsNs >= window.ActiveAtNs+settle.Nanoseconds() && header.SentTsNs < window.StopAtNs {
		stats.AddLatencyNs(float64(observed-header.SentTsNs) / divisor)
	}
	return observed >= window.ActiveAtNs+settle.Nanoseconds() && observed < window.StopAtNs
}

func recordOneWaySample(stats *perfcommon.Stats, header perfcommon.MetricHeader, observed int64) bool {
	if header.Phase != perfcommon.PhaseLatency || header.SentTsNs <= 0 || observed < header.SentTsNs {
		return false
	}
	stats.AddLatencyNs(float64(observed - header.SentTsNs))
	return true
}

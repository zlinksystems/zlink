package main

import (
	"fmt"
	"runtime"
)

const (
	cgoSetup = iota
	cgoWarmup
	cgoActive
	cgoDrain
	cgoTeardown
	cgoPhaseCount
)

type cgoPhaseCounts struct {
	calls, sent, received, misses, timeoutSets int64
}

type cgoPhases struct {
	phase  int
	last   int64
	counts [cgoPhaseCount]cgoPhaseCounts
}

func (p *cgoPhases) enter(next int) {
	now := runtime.NumCgoCall()
	p.counts[p.phase].calls = now - p.last
	p.phase, p.last = next, now
}

func (p *cgoPhases) enterDrain(now, deadline int64) {
	if p.phase == cgoActive && now >= deadline {
		p.enter(cgoDrain)
	}
}

func (p *cgoPhases) print(partCount int, samples uint64) {
	// Finish the teardown bucket after deferred socket and context closes.
	p.counts[cgoTeardown].calls = runtime.NumCgoCall() - p.last
	fmt.Printf("CGO_PHASES,parts=%d,active_samples=%d", partCount, samples)
	var total int64
	for i, name := range [...]string{"setup", "warmup", "active", "drain", "teardown"} {
		count := p.counts[i]
		total += count.calls
		fmt.Printf(",%s_calls=%d,%s_sent=%d,%s_recv=%d,%s_miss=%d,%s_timeout_sets=%d",
			name, count.calls, name, count.sent, name, count.received, name, count.misses, name, count.timeoutSets)
	}
	if samples != 0 {
		fmt.Printf(",calls_per_active_sample=%.6f", float64(total)/float64(samples))
	}
	fmt.Println()
}

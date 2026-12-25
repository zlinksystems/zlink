package store

import (
	"context"
	"time"
)

// SystemTime is the real clock of this computer.
type SystemTime struct{ start time.Time }

// NewSystemTime returns a clock whose monotonic time starts at zero.
func NewSystemTime() SystemTime { return SystemTime{start: time.Now()} }

// Monotonic does not follow changes of the wall clock: time.Since uses the monotonic reading of start.
func (t SystemTime) Monotonic() time.Duration { return time.Since(t.start) }

// Wall returns the time of day.
func (SystemTime) Wall() time.Time { return time.Now() }

// Sleep returns after d or when ctx ends.
func (SystemTime) Sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

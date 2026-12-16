//go:build linux

// SPDX-License-Identifier: MPL-2.0

package native

import (
	"context"
	"testing"
	"time"

	"zlink.systems/zlink/internal/native/completiontest"
)

// Done is evaluated by Reply only when the result is still pending.
type replyWaitContext struct {
	context.Context
	waiting chan struct{}
}

func (c *replyWaitContext) Done() <-chan struct{} {
	c.waiting <- struct{}{}
	return c.Context.Done()
}

func TestRequestAllocations(t *testing.T) {
	p, s := pollerFixture(t)
	if err := p.AddSocket(s, PollCompletion, 1); err != nil {
		t.Fatal(err)
	}
	target := NewRoutingIDString("submit-target")
	data := []byte("request")
	events := make([]PollEvent, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wait := &replyWaitContext{ctx, make(chan struct{}, 1)}
	requests := make(chan RequestSubmission)
	defer close(requests)
	results := make(chan error, 1)
	go func() {
		for sub := range requests {
			_, err := sub.Reply(wait)
			results <- err
		}
	}()
	drain := func() {
		completiontest.Wake(1)
		if n, err := p.Wait(events, 0); err != nil || n != 1 || events[0].Revents != PollCompletion {
			t.Fatalf("completion progress = %d %v %v", n, events, err)
		}
	}
	for _, tc := range []struct {
		name   string
		budget float64
	}{{"normal", 11}, {"writable", 23}, {"waiting", 11}} {
		name := tc.name
		allocs := testing.AllocsPerRun(100, func() {
			completiontest.Stop()
			completiontest.Start(s.raw())
			if name == "writable" {
				completiontest.BackpressureOnce(true)
			}
			sub, err := s.Request(target).Bytes(data).Submit(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if name == "writable" {
				if sub.Result() != SubmitBackpressured {
					t.Fatal("missing WRITABLE wait")
				}
				drain()
			} else if sub.Result() != SubmitOK {
				t.Fatal(sub.Result())
			}
			if err = sub.Admitted(ctx); err != nil {
				t.Fatal(err)
			}
			if name == "waiting" {
				requests <- sub
				select {
				case <-wait.waiting:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			drain()
			if name == "waiting" {
				err = <-results
			} else {
				_, err = sub.Reply(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("%s: %g allocations/request", name, allocs)
		if allocs > tc.budget {
			t.Errorf("%s: %g allocations/request, budget %g", name, allocs, tc.budget)
		}
	}
}

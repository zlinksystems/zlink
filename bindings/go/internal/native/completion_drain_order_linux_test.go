//go:build linux

// SPDX-License-Identifier: MPL-2.0

package native

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"zlink.systems/zlink/internal/native/completiontest"
)

func TestWritableResubmitsOnlyAfterNoData(t *testing.T) {
	for _, kind := range []completionOperationKind{completionSendRetry, completionRequest} {
		t.Run(completionTestName(kind), func(t *testing.T) {
			owner, entry := newWritableFixture(t, kind)
			second := newCompletionEntry(completionRequest)
			if err := owner.register(second); err != nil {
				t.Fatal(err)
			}
			second.publish(42)
			completiontest.Writable(41, entry.handleKey, "submit-target")
			completiontest.Request(42, second.handleKey)
			drained, err := owner.drain()
			if err != nil {
				t.Fatal(err)
			}
			want := "WQNS"
			if kind == completionRequest {
				want = "WQNR"
			}
			if got := completiontest.Trace(); got != want {
				t.Fatalf("native call order = %q, want %q (W: WRITABLE, Q: REQUEST, N: NO_DATA, S/R: resubmit)", got, want)
			}
			if drained.processed != 2 {
				t.Fatalf("first drain = %+v, want the original WRITABLE and REQUEST records", drained)
			}
			if !second.isSettled() || second.err != nil {
				t.Fatalf("second queued completion was not delivered: settled=%v err=%v", second.isSettled(), second.err)
			}
			if kind == completionRequest {
				select {
				case <-entry.done:
					t.Fatal("retry's new completion was consumed by the original drain")
				default:
				}
				drained, err = owner.drain()
				if err != nil || drained.processed != 1 {
					t.Fatalf("next drain = (%+v, %v), want the retry's one REQUEST completion", drained, err)
				}
			}
			if !entry.isSettled() || entry.err != nil || len(owner.pending()) != 0 {
				t.Fatalf("retry did not settle cleanly: settled=%v err=%v entries=%d", entry.isSettled(), entry.err, len(owner.pending()))
			}
		})
	}
}

func TestWritableRetryCancellationDuringDrain(t *testing.T) {
	for _, kind := range []completionOperationKind{completionSendRetry, completionRequest} {
		t.Run(completionTestName(kind), func(t *testing.T) {
			owner, entry := newWritableFixture(t, kind)
			second := newCompletionEntry(completionRequest)
			if err := owner.register(second); err != nil {
				t.Fatal(err)
			}
			// Hold the second completion at its submit/capture join, so caller
			// cancellation occurs after WRITABLE capture and before NO_DATA.
			defer func() {
				if second.state.Load() == unpublished {
					second.publish(42)
				}
			}()
			completiontest.Writable(41, entry.handleKey, "submit-target")
			completiontest.Request(42, second.handleKey)
			done := make(chan error, 1)
			go func() { _, err := owner.drain(); done <- err }()
			captured := false
			for i := 0; i < 100_000; i++ {

				captured = second.slot.waiter.Load() != nil

				if captured {
					break
				}
				runtime.Gosched()
			}
			if !captured {
				t.Fatal("drain did not reach the second queued completion")
			}
			entry.stop(context.Canceled, false)
			second.publish(42)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if got := completiontest.Trace(); got != "WQN" {
				t.Fatalf("canceled retry made a native submission: trace=%q", got)
			}
			if !entry.isSettled() || !errors.Is(entry.err, context.Canceled) || len(owner.pending()) != 0 {
				t.Fatalf("canceled waiter cleanup: settled=%v err=%v entries=%d", entry.isSettled(), entry.err, len(owner.pending()))
			}
			if len(writableFixturePayload(entry).owned) != 0 {
				t.Fatal("canceled waiter retained its payload")
			}
		})
	}
}

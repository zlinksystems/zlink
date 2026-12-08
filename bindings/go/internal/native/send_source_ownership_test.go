// SPDX-License-Identifier: MPL-2.0

package native

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"
)

func TestManagedSendMessageSourcePreservedOnHardFailure(t *testing.T) {
	ctx, err := NewContext()
	if err != nil {
		t.Fatal(err)
	}
	defer ctx.Close()
	router, err := ctx.RouterSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	if err = router.SetMandatory(true); err != nil {
		t.Fatal(err)
	}
	if err = router.Bind(fmt.Sprintf("inproc://source-failure-%p", ctx)); err != nil {
		t.Fatal(err)
	}
	source, err := NewMessage([]byte("caller-retains-this"))
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	err = submitNativeSend(context.Background(), router.SendTo(NewRoutingIDString("missing-peer")).Message(source))
	if err == nil {
		t.Fatal("send to missing route unexpectedly succeeded")
	}
	if source.closed || !bytes.Equal(source.Data(), []byte("caller-retains-this")) {
		t.Fatalf("Message source after hard failure: closed=%v payload=%q", source.closed, source.Data())
	}
}

func TestManagedSendBackpressureConsumesMessageSources(t *testing.T) {
	for _, move := range []bool{false, true} {
		t.Run(fmt.Sprintf("move=%v", move), func(t *testing.T) { testManagedSendBackpressureConsumesSource(t, move) })
	}
}

// newBackpressuredRoute returns a ROUTER whose route to dealerRID holds one
// filler record, so the next record gets a WRITABLE wait token.
func newBackpressuredRoute(t *testing.T) (router *RouterSocket, dealer *DealerSocket, dealerRID RoutingID, poller *Poller) {
	t.Helper()
	ctx, err := NewContext()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctx.Close() })
	if err := ctx.Options().SetAutoHwmEnabled(false); err != nil {
		t.Fatal(err)
	}
	router, err = ctx.RouterSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = router.Close() })
	dealer, err = ctx.DealerSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dealer.Close() })
	for _, s := range []interface{ SetLinger(time.Duration) error }{router, dealer} {
		if err := s.SetLinger(0); err != nil {
			t.Fatal(err)
		}
	}
	// Same one-record HWM setup as TestManagedSendRetriesExactPacketAfterWritable.
	if err := router.SetSendHighWaterMark(1); err != nil {
		t.Fatal(err)
	}
	if err := dealer.SetReceiveHighWaterMark(1); err != nil {
		t.Fatal(err)
	}
	dealerRID = NewRoutingIDString("go-send-source-backpressure")
	if err := dealer.SetRoutingID(dealerRID); err != nil {
		t.Fatal(err)
	}
	endpoint := fmt.Sprintf("inproc://go-send-source-backpressure-%p", ctx)
	if err := router.Bind(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := dealer.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := submitNativeSend(context.Background(), dealer.Send().Bytes([]byte("route-prime"))); err != nil {
		t.Fatal(err)
	}
	var prime Received
	if ok, err := router.Recv(&prime, RecvFlagsNone); err != nil || !ok {
		t.Fatalf("router prime Recv() = (%v, %v)", ok, err)
	}
	_ = prime.Close()
	if err := submitNativeSend(context.Background(), router.SendTo(dealerRID).Bytes(bytes.Repeat([]byte{'f'}, 64))); err != nil {
		t.Fatalf("HWM filler Submit() error = %v", err)
	}

	poller, err = NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = poller.Close() })
	if err := poller.AddSocket(router, PollOut|PollCompletion, 1); err != nil {
		t.Fatal(err)
	}

	return router, dealer, dealerRID, poller
}

func testManagedSendBackpressureConsumesSource(t *testing.T, move bool) {
	router, dealer, dealerRID, poller := newBackpressuredRoute(t)
	payload := bytes.Repeat([]byte{'m'}, 128)
	tail := bytes.Repeat([]byte{'t'}, 64)
	source, err := NewMessage(payload)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	op := router.SendTo(dealerRID).Message(source).Bytes(tail)
	if move {
		op = router.SendTo(dealerRID).MoveMessage(source).Bytes(tail)
	}

	submission, err := op.Submit(context.Background())
	if err != nil || submission.Result() != SubmitBackpressured {
		t.Fatalf("Submit() = (%v, %v), want a WRITABLE wait token", submission, err)
	}
	if !source.closed {
		t.Fatal("source is open after the wait token, want consumed")
	}

	var filler Received
	if ok, err := dealer.Recv(&filler, RecvFlagsNone); err != nil || !ok {
		t.Fatalf("dealer filler Recv() = (%v, %v)", ok, err)
	}
	_ = filler.Close()

	// Admission advances only while the caller drives the PollCompletion poller.
	wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	admitted := make(chan error, 1)
	go func() { admitted <- submission.Admitted(wait) }()
	events := make([]PollEvent, 1)
	for done := false; !done; {
		select {
		case err := <-admitted:
			if err != nil {
				t.Fatalf("retried admission: %v", err)
			}
			done = true
		default:
			if _, err := poller.Wait(events, 10*time.Millisecond); err != nil {
				t.Fatalf("Wait() after peer drains: %v", err)
			}
		}
	}

	var received Received
	defer received.Close()
	if ok, err := dealer.Recv(&received, RecvFlagsNone); !ok || err != nil {
		t.Fatalf("retried Recv() = (%v, %v)", ok, err)
	}
	parts := received.Parts()
	if len(parts) != 2 || !bytes.Equal(parts[0].Data(), payload) || !bytes.Equal(parts[1].Data(), tail) {
		t.Fatalf("retried record = %d parts, want the exact staged 2-part record", len(parts))
	}
}

func TestManagedSendStagingFailureAfterWaitTokenSettlesOnce(t *testing.T) {
	router, dealer, dealerRID, poller := newBackpressuredRoute(t)
	injected := newSubmitError(SubmitInternalError, 12)
	restore := stageSendRetry
	stageSendRetry = func(*socketCore, *RoutingID, []sendBuilderPart) (sendRetryState, error) {
		return sendRetryState{}, injected
	}
	t.Cleanup(func() { stageSendRetry = restore })

	source, err := NewMessage([]byte("not-staged"))
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if submission, err := router.SendTo(dealerRID).Message(source).Submit(context.Background()); submission != nil || err != injected {
		t.Fatalf("Submit() = (%v, %v), want staging error", submission, err)
	}
	if source.closed {
		t.Fatal("Message source consumed although staging failed")
	}
	owner := router.socketCore.completion
	entries := func() int {
		owner.mu.Lock()
		defer owner.mu.Unlock()
		return len(owner.entries)
	}
	if n := entries(); n != 1 {
		t.Fatalf("registered entries = %d, want the token tombstone", n)
	}

	var filler Received
	if ok, err := dealer.Recv(&filler, RecvFlagsNone); err != nil || !ok {
		t.Fatalf("dealer filler Recv() = (%v, %v)", ok, err)
	}
	_ = filler.Close()
	events := make([]PollEvent, 1)
	deadline := time.Now().Add(5 * time.Second)
	for entries() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("token completion was not drained")
		}
		if _, err := poller.Wait(events, 10*time.Millisecond); err != nil {
			t.Fatalf("Wait(): %v", err)
		}
	}
	var resent Received
	defer resent.Close()
	if ok, err := dealer.Recv(&resent, RecvFlagsDontWait); ok || err != nil {
		t.Fatalf("Recv(DontWait) = (%v, %v), want no resubmitted record", ok, err)
	}
}

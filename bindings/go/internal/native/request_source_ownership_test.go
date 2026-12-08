// SPDX-License-Identifier: MPL-2.0

package native

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"
)

func TestManagedRequestMessageSourcePreservedOnHardFailure(t *testing.T) {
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
	if err := router.SetMandatory(true); err != nil {
		t.Fatal(err)
	}
	source, err := NewMessage([]byte("request-hard-failure"))
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	_, err = submitCompletionRequest(context.Background(), router.socketCore, ptrRoutingID(NewRoutingIDString("missing-request-peer")), time.Second, []requestBuilderPart{{message: source}})
	if err == nil {
		t.Fatal("request to missing route unexpectedly succeeded")
	}
	if source.closed || !bytes.Equal(source.Data(), []byte("request-hard-failure")) {
		t.Fatalf("Message after hard failure: closed=%v payload=%q", source.closed, source.Data())
	}
}

func TestManagedRequestBackpressureConsumesMessageAndRetriesExactPayload(t *testing.T) {
	for _, move := range []bool{false, true} {
		t.Run(fmt.Sprintf("move=%v", move), func(t *testing.T) {
			router, dealer, poller := newRequestSourceBackpressure(t)
			payload := []byte("exact-request-retry")
			source, err := NewMessage(payload)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			submission, err := submitCompletionRequest(context.Background(), dealer.socketCore, nil, 5*time.Second, []requestBuilderPart{{message: source, move: move}})
			if err != nil || submission.Result() != SubmitBackpressured {
				t.Fatalf("Submit() = (%v, %v), want a WRITABLE token", submission, err)
			}
			if !source.closed {
				t.Fatal("Message source remains open after wait token")
			}
			serverReply(t, router, "request-source-prime", "prime-reply")
			waitForRequestAdmissionAndWritable(t, poller, submission)
			serverReply(t, router, string(payload), "retry-reply")
		})
	}
}

func TestManagedRequestStagingFailureAfterWaitToken(t *testing.T) {
	router, dealer, poller := newRequestSourceBackpressure(t)
	injected := newSubmitError(SubmitInternalError, 12)
	restore := stageRequestRetry
	stageRequestRetry = func(*socketCore, *RoutingID, uint32, []requestBuilderPart) (*requestRetryState, error) {
		// newRequestRetryState returns its state with no payload on failure.
		return &requestRetryState{}, injected
	}
	t.Cleanup(func() { stageRequestRetry = restore })
	source, err := NewMessage([]byte("request-not-staged"))
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	submission, err := submitCompletionRequest(context.Background(), dealer.socketCore, nil, 5*time.Second, []requestBuilderPart{{message: source}})
	if err != injected || (submission != nil && submission.Result() != SubmitBackpressured) {
		t.Fatalf("Submit() = (%v, %v), want staging error", submission, err)
	}
	if source.closed || !bytes.Equal(source.Data(), []byte("request-not-staged")) {
		t.Fatalf("Message after staging failure: closed=%v payload=%q", source.closed, source.Data())
	}
	serverReply(t, router, "request-source-prime", "prime-reply")
	events := make([]PollEvent, 1)
	deadline := time.Now().Add(5 * time.Second)
	for {
		owner := dealer.socketCore.completion
		owner.mu.Lock()
		n := len(owner.entries)
		owner.mu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("unstaged request token was not drained")
		}
		if _, err := poller.Wait(events, 10*time.Millisecond); err != nil {
			t.Fatalf("Poller.Wait(): %v", err)
		}
	}
	var unexpected Received
	if ok, err := router.Recv(&unexpected, RecvFlagsDontWait); err != nil || ok {
		t.Fatalf("unexpected retry after staging failure: received=%v err=%v", ok, err)
	}
}

func ptrRoutingID(value RoutingID) *RoutingID { return &value }

func newRequestSourceBackpressure(t *testing.T) (*RouterSocket, *DealerSocket, *Poller) {
	t.Helper()
	ctx, err := NewContext()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctx.Close() })
	if err := ctx.Options().SetAutoHwmEnabled(false); err != nil {
		t.Fatal(err)
	}
	router, err := ctx.RouterSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = router.Close() })
	dealer, err := ctx.DealerSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dealer.Close() })
	_ = dealer.SetLinger(0)
	_ = router.SetLinger(0)
	if err := dealer.SetSendHighWaterMark(1); err != nil {
		t.Fatal(err)
	}
	if err := router.SetReceiveHighWaterMark(1); err != nil {
		t.Fatal(err)
	}
	endpoint := fmt.Sprintf("inproc://go-request-source-%p", ctx)
	if err := router.Bind(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := dealer.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	poller, err := NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = poller.Close() })
	if err := poller.AddSocket(dealer, PollOut|PollCompletion, 2); err != nil {
		t.Fatal(err)
	}
	primeDone := make(chan error, 1)
	go func() {
		primeDone <- submitNativeSend(context.Background(), dealer.Send().Bytes([]byte("route-prime")))
	}()
	events := make([]PollEvent, 1)
	for done := false; !done; {
		select {
		case err := <-primeDone:
			if err != nil {
				t.Fatal(err)
			}
			done = true
		default:
			if _, err := poller.Wait(events, 10*time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}
	}
	var received Received
	if ok, err := router.Recv(&received, RecvFlagsNone); err != nil || !ok {
		t.Fatalf("route prime Recv() = (%v, %v)", ok, err)
	}
	_ = received.Close()
	first, err := dealer.Request().Bytes([]byte("request-source-prime")).Timeout(5 * time.Second).Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.Result() == SubmitBackpressured {
		t.Fatal("first request unexpectedly backpressured")
	}
	return router, dealer, poller
}

func waitForRequestAdmissionAndWritable(t *testing.T, poller *Poller, submission RequestSubmission) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- submission.Admitted(ctx) }()
	events := make([]PollEvent, 1)
	for {
		select {
		case err := <-result:
			if err != nil {
				t.Fatalf("Admitted(): %v", err)
			}
			return
		default:
			if _, err := poller.Wait(events, 10*time.Millisecond); err != nil {
				t.Fatalf("Poller.Wait(): %v", err)
			}
		}
	}
}

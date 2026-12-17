package native

import (
	"context"
	"errors"
	"runtime"
	"syscall"
	"testing"
	"time"
)

func TestSendCompletionErrorPreservesResult(t *testing.T) {
	tests := []struct {
		name          string
		sendResult    SendCompleteResult
		errno         int
		result        SubmitResult
		expectedErrno int
	}{
		{name: "route removed", sendResult: SendNotFound, errno: int(syscall.ENOENT), result: SubmitNotFound},
		{name: "stream disconnected", sendResult: SendNotConnected, errno: int(syscall.ENOTCONN), result: SubmitNotConnected},
		{name: "send timed out", sendResult: SendTimedOut, errno: int(syscall.EAGAIN), result: SubmitInternalError, expectedErrno: int(syscall.EPROTO)},
		{name: "unknown result", sendResult: SendCompleteResult(999), errno: int(syscall.ENOENT), result: SubmitInternalError, expectedErrno: int(syscall.EPROTO)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var submitErr *SubmitError
			err := sendCompletionError(test.sendResult, test.errno)
			expectedErrno := test.expectedErrno
			if expectedErrno == 0 {
				expectedErrno = test.errno
			}
			if !errors.As(err, &submitErr) || submitErr.Result != test.result || submitErr.InternalErrno() != expectedErrno {
				t.Fatalf("sendCompletionError(%d) = %v, want result %d with errno %d", test.sendResult, err, test.result, expectedErrno)
			}
		})
	}
}

func startEarlyReply(t *testing.T, entry *completionEntry, parts []*Message) {
	t.Helper()
	owner := newCompletionOwner(nil)
	entry.owner = owner
	entry.slot = owner.reserve(entry.handleKey)
	go func() {
		e := owner.lookup(entry.handleKey)
		e.finish(e.state.Load(), parts, nil, false)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for entry.slot.waiter.Load() == nil {
		if time.Now().After(deadline) {
			t.Fatal("record did not reach publication join")
		}
		runtime.Gosched()
	}
}

func TestRequestCompletionEntryJoinsCaptureBeforePublish(t *testing.T) {
	entry := newCompletionEntry(completionRequest)
	startEarlyReply(t, entry, nil)
	select {
	case <-entry.done:
		t.Fatal("request capture must not settle before submit publishes its completion id")
	default:
	}
	entry.publish(42)
	if parts, err := entry.waitRequest(context.Background()); err != nil || len(parts) != 0 {
		t.Fatalf("waitRequest() = (%v, %v), want (empty, nil)", parts, err)
	}
	awaitCompletion(t, entry)
}

func TestCompletionEntryPreservesLateRequestAfterWaitCancellation(t *testing.T) {
	waitCtx, cancel := context.WithCancel(context.Background())
	entry := newCompletionEntry(completionRequest)
	cancel()
	if _, err := entry.waitRequest(waitCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitRequest() error = %v, want context.Canceled", err)
	}
	part, err := NewMessage([]byte("late"))
	if err != nil {
		t.Fatalf("NewMessage() error = %v", err)
	}
	startEarlyReply(t, entry, []*Message{part})
	entry.publish(43)
	awaitCompletion(t, entry)
	parts, err := entry.waitRequest(context.Background())
	if err != nil || len(parts) != 1 || string(parts[0].Data()) != "late" {
		t.Fatalf("late request result = (%v, %v)", parts, err)
	}
	MultipartClose(parts)
}

func TestImmediateManagedSendAllocationBudget(t *testing.T) {
	ctx, err := NewContext()
	if err != nil {
		t.Fatal(err)
	}
	defer ctx.Close()
	sender, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	receiver, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	if err = receiver.Bind("inproc://send-allocation-budget"); err != nil {
		t.Fatal(err)
	}
	if err = sender.Connect("inproc://send-allocation-budget"); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 64)
	exchange := func() {
		body, err := NewMessage(data)
		if err != nil {
			t.Fatal(err)
		}
		tail, err := NewMessageWithSize(0)
		if err != nil {
			t.Fatal(err)
		}
		if err = submitNativeSend(context.Background(), sender.Send().MoveMessage(body).Message(tail)); err != nil {
			t.Fatal(err)
		}
		var received Received
		if ok, err := receiver.Recv(&received, RecvFlagsNone); err != nil || !ok {
			t.Fatalf("recv=(%v,%v)", ok, err)
		}
		if !body.closed || !tail.closed {
			t.Fatal("admitted send did not consume its sources")
		}
		received.Close()
	}
	exchange()
	// Two public input messages, the builder, retained native packet and receive
	// wrappers are included. The pre-optimization path allocated 32 objects;
	// admitting an immediate send must not allocate a completion entry.
	if allocations := testing.AllocsPerRun(100, exchange); allocations > 17 {
		t.Fatalf("immediate two-part send/receive allocated %.0f objects, budget 17", allocations)
	}
}

func TestSinglePartPairSendAllocationBudget(t *testing.T) {
	ctx, err := NewContext()
	if err != nil {
		t.Fatal(err)
	}
	defer ctx.Close()
	sender, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	receiver, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	const endpoint = "inproc://single-part-send-allocation-budget"
	if err = receiver.Bind(endpoint); err != nil {
		t.Fatal(err)
	}
	if err = sender.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 64)
	parts := []sendBuilderPart{{bytes: true, data: data}}
	var result sendSubmission
	sends := 0
	allocationsSend := testing.AllocsPerRun(100, func() {
		sends++
		if err := submitManagedSend(context.Background(), sender.socketCore, nil, parts, &result); err != nil || result.result != SubmitOK || result.entry != nil {
			t.Fatalf("immediate SEND = %+v %v", result, err)
		}
	})
	if allocationsSend != 0 {
		t.Fatalf("immediate SEND allocated %g objects", allocationsSend)
	}
	t.Logf("immediate SEND: %g allocations", allocationsSend)
	var received Received
	for range sends {
		if ok, err := receiver.Recv(&received, RecvFlagsNone); err != nil || !ok {
			t.Fatalf("immediate SEND receive = %v %v", ok, err)
		}
	}
	defer received.Close()
	exchange := func() {
		submission, sendErr := sender.Send().Bytes(data).Submit(context.Background())
		if sendErr != nil {
			t.Fatal(sendErr)
		}
		if submission.Result() != SubmitOK {
			t.Fatalf("single-part immediate result = %v, want SubmitOK", submission.Result())
		}
		if sendErr = submission.Admitted(context.Background()); sendErr != nil {
			t.Fatal(sendErr)
		}
		if ok, recvErr := receiver.Recv(&received, RecvFlagsNone); recvErr != nil || !ok {
			t.Fatalf("recv=(%v,%v)", ok, recvErr)
		}
		if len(received.parts) != 1 || string(received.parts[0].Data()) != string(data) {
			t.Fatalf("received parts = %d, want one 64-byte part", len(received.parts))
		}
	}
	exchange()
	allocations := testing.AllocsPerRun(100, exchange)
	if allocations > 2 {
		t.Fatalf("single-part send with reused receive storage allocated %.0f objects, budget 2", allocations)
	}
	t.Logf("single-part send with reused receive storage: %.0f allocations/run", allocations)
}

func submitNativeSend(ctx context.Context, op SendSubmitOp) error {
	submission, err := op.Submit(ctx)
	if err != nil {
		return err
	}
	return submission.Admitted(ctx)
}

func (e *completionEntry) isSettled() bool {
	select {
	case <-e.done:
		return true
	default:
		return false
	}
}
func awaitCompletion(t *testing.T, e *completionEntry) {
	t.Helper()
	select {
	case <-e.done:
	case <-time.After(5 * time.Second):
		t.Fatal("completion did not settle")
	}
}
func (o *completionOwner) pending() map[uintptr]*completionEntry {
	entries := make(map[uintptr]*completionEntry)
	for i := range o.slots {
		for s := &o.slots[i]; s != nil; s = s.next.Load() {
			if e := s.entry.Load(); e != nil {
				entries[e.handleKey] = e
			}
		}
	}
	return entries
}
func (o *completionOwner) unpublished() map[uintptr]*earlyJoin {
	entries := make(map[uintptr]*earlyJoin)
	for i := range o.slots {
		for s := &o.slots[i]; s != nil; s = s.next.Load() {
			if key := s.key.Load(); key != 0 && s.entry.Load() == nil {
				entries[key] = s.waiter.Load()
			}
		}
	}
	return entries
}

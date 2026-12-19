// SPDX-License-Identifier: MPL-2.0

package zlink_test

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
)

func TestBytesRoundTripCgoBudget(t *testing.T) {
	for _, partCount := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d-part", partCount), func(t *testing.T) {
			sender, receiver := cgoTestPair(t)
			payload := bytes.Repeat([]byte{0x5a}, 64)
			var received zlink.Received
			defer received.Close()
			for round := 0; round < 2; round++ {
				op := sender.Send().Bytes(payload)
				if partCount == 2 {
					op = op.Bytes(nil)
				}
				before := runtime.NumCgoCall()
				err := submitAndWait(context.Background(), op)
				afterSend := runtime.NumCgoCall()
				if err != nil {
					t.Fatalf("Submit: %v", err)
				}
				ok, err := receiver.Recv(&received, zlink.RecvFlagsDontWait)
				afterRecv := runtime.NumCgoCall()
				if err != nil || !ok {
					t.Fatalf("Recv: %v, %v", ok, err)
				}
				parts := received.Parts()
				if len(parts) != partCount || !bytes.Equal(parts[0].Data(), payload) ||
					(partCount == 2 && parts[1].Size() != 0) {
					t.Fatalf("unexpected record with %d parts", len(parts))
				}
				// First round leaves live parts in the reusable envelope.
				if round == 1 {
					tx, rx := afterSend-before, afterRecv-afterSend
					t.Logf("cgo/record = %d (send %d, recv %d)", tx+rx, tx, rx)
					if tx != 1 || rx != 1 {
						t.Fatalf("want 2 cgo calls (send 1, recv 1)")
					}
				}
			}
		})
	}
}

func cgoTestPair(t *testing.T) (*zlink.PairSocket, *zlink.PairSocket) {
	t.Helper()
	ctx := newContext(t)
	t.Cleanup(func() { _ = ctx.Close() })
	receiver, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = receiver.Close() })
	sender, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sender.Close() })
	endpoint := inprocEndpoint("cgo-roundtrip")
	if err := receiver.Bind(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := sender.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	return sender, receiver
}

func TestReceiveReusesPartsAcrossCgoAttempts(t *testing.T) {
	sender, receiver := cgoTestPair(t)
	ctx := context.Background()
	var received zlink.Received
	defer received.Close()

	inline := []byte("inline")
	medium := bytes.Repeat([]byte{0x64}, 64)
	large := bytes.Repeat([]byte{0xa3}, 64<<10)
	var snapshot []byte
	for round, payloads := range [][][]byte{
		{inline}, {nil, medium}, {large, inline, medium}, {inline},
		{medium, nil, inline, medium, inline, nil, medium, large, inline}, {large},
	} {
		op := sender.Send().Bytes(payloads[0])
		for _, payload := range payloads[1:] {
			op = op.Bytes(payload)
		}
		before := runtime.NumCgoCall()
		if err := submitAndWait(ctx, op); err != nil {
			t.Fatal(err)
		}
		afterSend := runtime.NumCgoCall()
		if ok, err := receiver.Recv(&received, zlink.RecvFlagsDontWait); !ok || err != nil {
			t.Fatalf("round %d: Recv = (%v, %v)", round, ok, err)
		}
		afterRecv := runtime.NumCgoCall()
		if send := afterSend - before; send != 1 {
			t.Fatalf("round %d: cgo send = %d, want 1", round, send)
		}
		parts := received.Parts()
		if len(parts) != len(payloads) {
			t.Fatalf("round %d: got %d parts, want %d", round, len(parts), len(payloads))
		}
		for i, payload := range payloads {
			if data := parts[i].Data(); parts[i].Size() != len(payload) || !bytes.Equal(data, payload) {
				t.Fatalf("round %d part %d: wrong size or payload", round, i)
			}
		}
		if runtime.NumCgoCall() != afterRecv {
			t.Fatalf("round %d: Data or Size crossed cgo", round)
		}

		switch round {
		case 0:
			snapshot = parts[0].Bytes()
			if err := parts[0].Close(); err != nil || parts[0].Data() != nil {
				t.Fatalf("prior part Close = %v, want an invalidated view", err)
			}
		case 2:
			if err := submitAndWait(ctx, receiver.Send().MoveMessage(parts[0])); err != nil {
				t.Fatal(err)
			}
			if parts[0].Data() != nil {
				t.Fatal("MoveMessage left a live view")
			}
			var moved zlink.Received
			defer moved.Close()
			if ok, err := sender.Recv(&moved, zlink.RecvFlagsDontWait); !ok || err != nil ||
				len(moved.Parts()) != 1 || !bytes.Equal(moved.Parts()[0].Data(), large) {
				t.Fatalf("moved part Recv = (%v, %v), want the original payload", ok, err)
			}
		}
	}

	live := received.Parts()[0]
	before := runtime.NumCgoCall()
	ok, err := receiver.Recv(&received, zlink.RecvFlagsDontWait)
	if ok || err != nil || len(received.Parts()) != 0 || received.HasRoutingID() {
		t.Fatalf("miss Recv = (%v, %v), want an empty envelope", ok, err)
	}
	if delta := runtime.NumCgoCall() - before; delta != 1 {
		t.Fatalf("miss used %d cgo calls, want 1", delta)
	}
	if live.Data() != nil || live.Size() != 0 || !bytes.Equal(snapshot, inline) {
		t.Fatal("miss left a live view or changed the Bytes snapshot")
	}
}

func TestRequestReplyCgoBudget(t *testing.T) {
	ctx := newContext(t)
	defer ctx.Close()
	router, err := ctx.RouterSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	dealer, err := ctx.DealerSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer dealer.Close()
	poller, err := zlink.NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	defer poller.Close()
	if err := poller.AddSocket(dealer, zlink.PollCompletion, 1); err != nil {
		t.Fatal(err)
	}
	endpoint := inprocEndpoint("request-reply-cgo")
	if err := router.Bind(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := dealer.Connect(endpoint); err != nil {
		t.Fatal(err)
	}

	wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var received zlink.Received
	defer received.Close()
	events := make([]zlink.PollEvent, 1)
	inline := []byte("inline reply")
	external := bytes.Repeat([]byte{0x5a}, 256)
	for _, payloads := range [][][]byte{
		{inline, external},
		{nil, inline, external, nil, inline, external, nil, inline, external},
		{external, inline},
	} {
		beforeSubmit := runtime.NumCgoCall()
		sub, err := dealer.Request().Bytes(inline).Bytes(nil).Submit(wait)
		submitCalls := runtime.NumCgoCall() - beforeSubmit
		if err != nil || sub.Result() != zlink.SubmitOK {
			t.Fatalf("request submission = %v, %v", sub, err)
		}

		if ok, err := router.Recv(&received, zlink.RecvFlagsNone); !ok || err != nil {
			t.Fatalf("receive request = %v, %v", ok, err)
		}
		token, ok := received.ReplyToken()
		if !ok {
			t.Fatal("missing reply token")
		}
		reply := router.Reply(received.RoutingID(), token)
		response := reply.Message(newMessage(t, string(payloads[0])))
		for _, payload := range payloads[1:] {
			response = response.Message(newMessage(t, string(payload)))
		}
		if err := response.Submit(wait); err != nil {
			t.Fatal(err)
		}

		beforeCompletion := runtime.NumCgoCall()
		if n, err := poller.Wait(events, 5*time.Second); n != 1 || err != nil || events[0].Revents != zlink.PollCompletion {
			t.Fatalf("completion poll = %d, %v, %v", n, err, events)
		}
		parts, err := sub.Reply(wait)
		if err != nil || len(parts) != len(payloads) {
			zlink.MultipartClose(parts)
			t.Fatalf("reply = %d parts, %v", len(parts), err)
		}
		for i, part := range parts {
			if !bytes.Equal(part.Data(), payloads[i]) {
				zlink.MultipartClose(parts)
				t.Fatalf("reply part %d has unexpected payload", i)
			}
		}
		zlink.MultipartClose(parts)

		// Exclude the readiness wait and the final NO_DATA probe from the
		// fixed per-request boundary. The server runs outside both intervals.
		calls := submitCalls + runtime.NumCgoCall() - beforeCompletion - 2
		want := int64(3 + len(payloads)) // submit, record receive, transfer, part closes
		t.Logf("cgo/request (%d parts) = %d, want %d", len(payloads), calls, want)
		if calls != want {
			t.Errorf("cgo/request (%d parts) = %d, want %d", len(payloads), calls, want)
		}
	}
}

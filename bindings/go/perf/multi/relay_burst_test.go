// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

func TestRelayBurstYieldsAtMaxBurstSoWritableCompletes(t *testing.T) {
	ctx, err := zlink.NewContext()
	if err != nil {
		t.Fatalf("NewContext: %v", err)
	}
	defer ctx.Close()
	if err := ctx.Options().SetAutoHwmEnabled(false); err != nil {
		t.Fatalf("SetAutoHwmEnabled: %v", err)
	}
	router, err := ctx.RouterSocket()
	if err != nil {
		t.Fatalf("RouterSocket: %v", err)
	}
	defer router.Close()
	blocked, err := ctx.DealerSocket()
	if err != nil {
		t.Fatalf("DealerSocket(blocked): %v", err)
	}
	defer blocked.Close()
	burst, err := ctx.DealerSocket()
	if err != nil {
		t.Fatalf("DealerSocket(burst): %v", err)
	}
	defer burst.Close()

	_ = router.SetLinger(0)
	_ = router.SetSendHighWaterMark(1)
	_ = router.SetReceiveHighWaterMark(64 * 1024)
	_ = router.SetReceiveTimeout(2 * time.Second)
	_ = router.SetMandatory(true)
	_ = blocked.SetLinger(0)
	_ = blocked.SetReceiveHighWaterMark(1)
	_ = blocked.SetSendHighWaterMark(64 * 1024)
	_ = blocked.SetReceiveTimeout(2 * time.Second)
	_ = blocked.SetRoutingID(zlink.NewRoutingID([]byte("blocked-peer")))
	_ = burst.SetLinger(0)
	_ = burst.SetReceiveHighWaterMark(64 * 1024)
	_ = burst.SetSendHighWaterMark(64 * 1024)
	_ = burst.SetReceiveTimeout(2 * time.Second)
	_ = burst.SetRoutingID(zlink.NewRoutingID([]byte("burst-peer")))

	endpoint := fmt.Sprintf("inproc://perf-go-routed-relay-burst-%d", time.Now().UnixNano())
	if err := router.Bind(endpoint); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := blocked.Connect(endpoint); err != nil {
		t.Fatalf("Connect(blocked): %v", err)
	}
	if err := burst.Connect(endpoint); err != nil {
		t.Fatalf("Connect(burst): %v", err)
	}

	poller := perfcommon.NewSocketPoller(router, zlink.PollIn|zlink.PollCompletion)
	defer poller.Close()
	events := make([]zlink.PollEvent, 1)
	stop := make(chan struct{})
	var pending []zlink.SendSubmission
	var received zlink.Received
	defer received.Close()

	for i := 0; i < 4; i++ {
		body, err := zlink.NewMessage([]byte(fmt.Sprintf("b%d", i)))
		if err != nil {
			t.Fatalf("blocked NewMessage %d: %v", i, err)
		}
		tail, err := zlink.NewMessageWithSize(0)
		if err != nil {
			t.Fatalf("blocked tail NewMessageWithSize %d: %v", i, err)
		}
		if _, err := blocked.Send().MoveMessage(body).MoveMessage(tail).Submit(context.Background()); err != nil {
			t.Fatalf("blocked send %d: %v", i, err)
		}
	}
	if ev, err := perfcommon.WaitPollerOne(poller, events, time.Second); err != nil || ev == nil {
		t.Fatalf("wait blocked: ev=%v err=%v", ev, err)
	}
	drained, err := drainMultiRelayBurst(router, &received, stop, &pending)
	if err != nil {
		t.Fatalf("initial drain: %v", err)
	}
	if !drained || len(pending) == 0 {
		t.Fatalf("initial drain=%v pending=%d, want true and >0", drained, len(pending))
	}

	burstTotal := maxBurstPerSender + 5
	for i := 0; i < burstTotal; i++ {
		body, err := zlink.NewMessage([]byte(fmt.Sprintf("q%d", i)))
		if err != nil {
			t.Fatalf("burst NewMessage %d: %v", i, err)
		}
		tail, err := zlink.NewMessageWithSize(0)
		if err != nil {
			t.Fatalf("burst tail NewMessageWithSize %d: %v", i, err)
		}
		if _, err := burst.Send().MoveMessage(body).MoveMessage(tail).Submit(context.Background()); err != nil {
			t.Fatalf("burst send %d: %v", i, err)
		}
	}
	if ev, err := perfcommon.WaitPollerOne(poller, events, time.Second); err != nil || ev == nil {
		t.Fatalf("wait burst: ev=%v err=%v", ev, err)
	}
	// Must yield after maxBurstPerSender so WRITABLE completions run before draining more.
	drained, err = drainMultiRelayBurst(router, &received, stop, &pending)
	if err != nil {
		t.Fatalf("burst drain: %v", err)
	}
	if drained {
		t.Fatalf("drainMultiRelayBurst drained all queued requests without yielding at %d", maxBurstPerSender)
	}
	if len(pending) == 0 {
		t.Fatalf("expected pending blocked reply before completion poll")
	}

	var echoed zlink.Received
	defer echoed.Close()
	receivedBlocked := 0
	for turn := 0; turn < 16 && receivedBlocked < 4; turn++ {
		for {
			ok, err := blocked.Recv(&echoed, zlink.RecvFlagsDontWait)
			if err != nil && !perfcommon.IsTransient(err) {
				t.Fatalf("blocked recv: %v", err)
			}
			if !ok || err != nil {
				break
			}
			_ = echoed.Close()
			receivedBlocked++
		}
		if receivedBlocked == 4 {
			break
		}
		if _, err := perfcommon.WaitPollerOne(poller, events, time.Second); err != nil && !perfcommon.IsTransient(err) {
			t.Fatalf("wait completion: %v", err)
		}
		kept := pending[:0]
		for _, reply := range pending {
			ready, err := multiSendAdmissionReady(reply)
			if !ready {
				kept = append(kept, reply)
				continue
			}
			if err != nil && !perfcommon.IsStaleRoute(err) {
				t.Fatalf("admission failed: %v", err)
			}
		}
		clear(pending[len(kept):])
		pending = kept
	}
	if receivedBlocked != 4 || len(pending) != 0 {
		t.Fatalf("receivedBlocked=%d pending=%d, want 4 and 0", receivedBlocked, len(pending))
	}

	if drained, err := drainMultiRelayBurst(router, &received, stop, &pending); err != nil || !drained {
		t.Fatalf("final drain=(%v, %v), want (true, nil)", drained, err)
	}
}

// SPDX-License-Identifier: MPL-2.0

package zlink_test

import (
	"context"
	"testing"
	"time"

	"zlink.systems/zlink"
)

func topicReceiveSockets(t *testing.T) (*zlink.XPubSocket, *zlink.SubSocket) {
	t.Helper()
	ctx := newContext(t)
	t.Cleanup(func() { _ = ctx.Close() })
	publisher, err := ctx.XPubSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = publisher.Close() })
	subscriber, err := ctx.SubSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = subscriber.Close() })

	endpoint := inprocEndpoint("topic-receive-allocations")
	if err := publisher.Bind(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := publisher.SetReceiveTimeout(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.SetReceiveTimeout(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	return publisher, subscriber
}

func TestSubscribeReusesTopicString(t *testing.T) {
	publisher, subscriber := topicReceiveSockets(t)
	if err := subscriber.SetSubscription("topic-"); err != nil {
		t.Fatal(err)
	}
	var ready zlink.SubscriptionEvent
	if ok, err := publisher.ReceiveSubscriptionEvent(&ready, zlink.RecvFlagsNone); err != nil || !ok {
		t.Fatalf("subscription ready = (%v, %v)", ok, err)
	}

	const runs = 100
	var received zlink.TopicMessage
	t.Cleanup(func() { _ = received.Close() })
	countAllocations := func(alternate bool) float64 {
		for i := 0; i <= runs; i++ {
			topic := "topic-first"
			if alternate && i%2 == 0 {
				topic = "topic-other"
			}
			if _, err := publisher.Publish(topic).Bytes([]byte("payload")).Submit(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		i := 0
		return testing.AllocsPerRun(runs, func() {
			want := "topic-first"
			if alternate && i%2 == 0 {
				want = "topic-other"
			}
			i++
			if ok, err := subscriber.Subscribe(&received, zlink.RecvFlagsNone); err != nil || !ok {
				t.Fatalf("Subscribe() = (%v, %v)", ok, err)
			}
			if got := received.Topic(); got != want {
				t.Fatalf("Topic() = %q, want %q", got, want)
			}
		})
	}

	repeated := countAllocations(false)
	saved := received.Topic()
	changed := countAllocations(true)
	if err := received.Close(); err != nil {
		t.Fatal(err)
	}
	if saved != "topic-first" || received.Topic() != "" {
		t.Fatalf("after Close(), saved topic = %q, current topic = %q", saved, received.Topic())
	}
	t.Logf("allocations per successful receive: repeated=%g changed=%g", repeated, changed)
	if repeated != 0 || changed != 1 {
		t.Errorf("allocations per receive = (%g, %g), want (0, 1)", repeated, changed)
	}
}

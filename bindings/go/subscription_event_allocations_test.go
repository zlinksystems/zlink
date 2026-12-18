// SPDX-License-Identifier: MPL-2.0

package zlink_test

import (
	"testing"

	"zlink.systems/zlink"
)

func TestReceiveSubscriptionEventReusesTopicString(t *testing.T) {
	publisher, subscriber := topicReceiveSockets(t)
	// Each pair emits subscribe and unsubscribe events for the same filter.
	// Compare consecutive events with an equal-length filter change on every
	// pair. The receive paths otherwise perform the same work.
	const pairs = 100
	var event zlink.SubscriptionEvent
	countAllocations := func(alternate bool) float64 {
		for i := 0; i <= pairs; i++ {
			topic := "topic-first"
			if alternate && i%2 == 0 {
				topic = "topic-other"
			}
			if err := subscriber.SetSubscription(topic); err != nil {
				t.Fatal(err)
			}
			if err := subscriber.UnsetSubscription(topic); err != nil {
				t.Fatal(err)
			}
		}
		i := 0
		return testing.AllocsPerRun(pairs, func() {
			want := "topic-first"
			if alternate && i%2 == 0 {
				want = "topic-other"
			}
			i++
			for _, subscribed := range []bool{true, false} {
				if ok, err := publisher.ReceiveSubscriptionEvent(&event, zlink.RecvFlagsNone); err != nil || !ok {
					t.Fatalf("ReceiveSubscriptionEvent() = (%v, %v)", ok, err)
				}
				if event.Topic() != want || event.Subscribed() != subscribed {
					t.Fatalf("event = (%q, %v), want (%q, %v)", event.Topic(), event.Subscribed(), want, subscribed)
				}
			}
		})
	}

	repeated := countAllocations(false)
	saved := event
	changed := countAllocations(true)
	if saved.Topic() != "topic-first" || saved.Subscribed() {
		t.Fatalf("saved event = (%q, %v)", saved.Topic(), saved.Subscribed())
	}
	t.Logf("allocations per successful event pair: repeated=%g changed=%g", repeated, changed)
	if repeated > 8 || changed != repeated+1 {
		t.Errorf("allocations per event pair = (%g, %g), want at most 8 for repeated topics and one extra for changed topics", repeated, changed)
	}
}

// SPDX-License-Identifier: MPL-2.0

package native

import (
	"context"
	"testing"
	"time"
)

func TestMessageCachedDataInvalidated(t *testing.T) {
	for _, action := range []struct {
		name  string
		apply func(*Message) error
	}{
		{"close", (*Message).Close},
		{"move", func(m *Message) error { m.moved(); return nil }},
	} {
		t.Run(action.name, func(t *testing.T) {
			msg := &Message{cachedData: []byte("payload"), hasCachedData: true}
			if action.name == "close" {
				var err error
				msg, err = NewMessage([]byte("payload"))
				if err != nil {
					t.Fatal(err)
				}
				msg.cachedData = msg.Data()
				msg.hasCachedData = true
			}
			if err := action.apply(msg); err != nil {
				t.Fatal(err)
			}
			if msg.cachedData != nil || msg.hasCachedData {
				t.Fatal("cachedData retained after ownership ended")
			}
			if msg.Data() != nil {
				t.Fatal("Data() retained a view after ownership ended")
			}
		})
	}
}

func TestReceivedMessageCacheAcrossReuse(t *testing.T) {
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
	const endpoint = "inproc://message-cache"
	if err := receiver.Bind(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := sender.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := receiver.CommonOptions().SetReceiveTimeout(time.Second); err != nil {
		t.Fatal(err)
	}

	var received Received
	defer received.Close()
	for _, payload := range []string{"first", "", "second"} {
		submission, err := sender.Send().Bytes([]byte(payload)).Submit(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if submission.Result() != SubmitOK {
			t.Fatalf("Submit result = %v", submission.Result())
		}
		ok, err := receiver.Recv(&received, RecvFlagsNone)
		if err != nil || !ok {
			t.Fatalf("Recv = %v, %v", ok, err)
		}
		message, err := received.SinglePartOrError()
		if err != nil {
			t.Fatal(err)
		}
		data := message.Data()
		if message.Size() != len(payload) || string(data) != payload || (payload == "" && data != nil) {
			t.Fatalf("reused message size/data = %d/%#v, want %q", message.Size(), data, payload)
		}
	}
}

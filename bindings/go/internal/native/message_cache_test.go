// SPDX-License-Identifier: MPL-2.0

package native

import "testing"

func TestMessageCachedDataInvalidated(t *testing.T) {
	for _, action := range []struct {
		name  string
		apply func(*Message) error
	}{
		{"close", (*Message).Close},
		{"move", func(m *Message) error { m.moved(); return nil }},
	} {
		t.Run(action.name, func(t *testing.T) {
			msg := &Message{cachedData: []byte("payload")}
			if action.name == "close" {
				var err error
				msg, err = NewMessage([]byte("payload"))
				if err != nil {
					t.Fatal(err)
				}
				msg.cachedData = msg.Data()
			}
			if err := action.apply(msg); err != nil {
				t.Fatal(err)
			}
			if msg.cachedData != nil {
				t.Fatal("cachedData retained after ownership ended")
			}
			if msg.Data() != nil {
				t.Fatal("Data() retained a view after ownership ended")
			}
		})
	}
}

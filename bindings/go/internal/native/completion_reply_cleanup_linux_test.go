//go:build linux

// SPDX-License-Identifier: MPL-2.0

package native

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"zlink.systems/zlink/internal/native/completiontest"
)

func TestCompletionReplyPartCleanup(t *testing.T) {
	for _, scenario := range []string{"partial adopt failure", "duplicate after settlement", "late after stop"} {
		t.Run(scenario, func(t *testing.T) {
			poller, socket := pollerFixture(t)
			if err := poller.AddSocket(socket, PollCompletion, 1); err != nil {
				t.Fatal(err)
			}
			owner := socket.completion
			entry := newCompletionEntry(completionRequest)
			if err := owner.register(entry); err != nil {
				t.Fatal(err)
			}
			const id = 42
			entry.publish(id)
			drain := func(invalidSecond bool) {
				t.Helper()
				completiontest.RequestParts(id, entry.handleKey, invalidSecond)
				if progress, err := owner.drain(); progress.processed != 1 || err != nil {
					t.Fatalf("drain = %+v, %v", progress, err)
				}
			}
			expectReleases := func(want int) {
				t.Helper()
				if got := completiontest.ReplyReleases(); got != want {
					t.Fatalf("payload releases = %d, want %d", got, want)
				}
			}
			ctx := context.Background()
			switch scenario {
			case "partial adopt failure":
				drain(true)
				parts, err := entry.waitRequest(ctx)
				var failure *ConfigError
				if len(parts) != 0 || !errors.As(err, &failure) ||
					failure.Result != ConfigInvalidHandle || failure.InternalErrno() != int(syscall.EFAULT) {
					t.Fatalf("failed adopt = %v, %v", parts, err)
				}
				expectReleases(2)
			case "duplicate after settlement":
				drain(false)
				parts, err := entry.waitRequest(ctx)
				defer MultipartClose(parts)
				if err != nil || len(parts) != 3 {
					t.Fatalf("reply = %v, %v", parts, err)
				}
				expectReleases(0)
				drain(false)
				expectReleases(3)
				if data := parts[0].Data(); len(data) != 64 || data[0] != 'a' {
					t.Fatalf("settled payload = %v", data)
				}
				MultipartClose(parts)
				expectReleases(6)
			case "late after stop":
				entry.stop(context.Canceled, false)
				drain(false)
				parts, err := entry.waitRequest(ctx)
				if len(parts) != 0 || !errors.Is(err, context.Canceled) {
					t.Fatalf("stopped request = %v, %v", parts, err)
				}
				expectReleases(3)
			}
			if owner.lookup(entry.handleKey) != nil {
				t.Fatal("completion entry was not retired")
			}
		})
	}
}

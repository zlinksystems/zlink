//go:build linux

// SPDX-License-Identifier: MPL-2.0

package native

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"zlink.systems/zlink/internal/native/completiontest"
)

func TestLockFreeSources(t *testing.T) {
	for _, name := range []string{"completion_owner.go", "dealer_router_request.go", "operations.go", "send_retry.go", "socket_multipart.go", "poller.go", "socket_core.go", "context.go",
		"socket_pair.go", "socket_dealer.go", "socket_routed.go", "socket_stream.go", "received.go", "message.go", "error.go", "utility.go"} {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		source := string(data)
		if name == "utility.go" {
			source, _, _ = strings.Cut(source, "type Thread struct")
		}
		var function string
		lines := strings.Split(source, "\n")
		for i, line := range lines {
			if strings.HasPrefix(line, "func ") {
				function = line
			}
			for _, word := range []string{"sync.Mutex", "sync.RWMutex", "sync.Cond", ".Lock(", ".RLock(", ".TryLock(", "sync.Map", "sync.Once", "runtime.Gosched(", "time.Sleep(", "<-"} {
				if !strings.Contains(line, word) {
					continue
				}
				// A caller may yield only while its own native destroy is in progress.
				if name == "poller.go" && strings.TrimSpace(line) == "runtime.Gosched()" {
					if function == "func (p *Poller) destroy() error {" {
						continue
					}
					if function == "func (p *Poller) enter(kind uint64) (pollerSnapshot, error) {" &&
						strings.TrimSpace(lines[i-1]) == "if users&destroying != 0 {" {
						continue
					}
				}
				if name == "context.go" && function == "func (g *closeGroup) run(closeNative func() error) error {" && strings.TrimSpace(line) == "<-active.done" {
					continue
				}
				switch strings.TrimSpace(line) {
				case "case <-e.done:", "<-e.done", "case <-e.admittedDone:", "<-e.admittedDone", "case <-ctx.Done():", "<-join.ready":
					continue
				}
				if name == "context.go" && strings.Contains(line, "optionsMu") {
					continue
				}
				t.Errorf("%s:%d %s", name, i+1, line)
				break
			}
		}
	}
}

func concurrentCall(fn func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return done
}

func checkCall(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		completiontest.Release()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("call did not finish after release")
		}
		t.Fatal("caller waited for another goroutine")
	}
}

func pausedCall(t *testing.T, at int, fn func() error) <-chan error {
	t.Helper()
	completiontest.Pause(at)
	t.Cleanup(completiontest.Release)
	done := concurrentCall(fn)
	waitUntilEarlyJoin(t, completiontest.Paused)
	return done
}

func TestLockFreeRetryCancellation(t *testing.T) {
	for _, kind := range []completionOperationKind{completionSendRetry, completionRequest} {
		t.Run(completionTestName(kind), func(t *testing.T) {
			o, e := newWritableFixture(t, kind)
			completiontest.Writable(41, e.handleKey, "submit-target")
			done := pausedCall(t, completiontest.AfterSubmit, func() error { _, err := o.drain(); return err })
			defer func() {
				completiontest.Release()
				checkCall(t, done)
				awaitCompletion(t, e)
				if !errors.Is(e.err, context.Canceled) {
					t.Fatalf("retry result: %v", e.err)
				}
				if _, err := o.drain(); err != nil || len(o.pending()) != 0 {
					t.Fatalf("late cleanup: %v, pending %d", err, len(o.pending()))
				}
			}()
			checkCall(t, concurrentCall(func() error { e.stop(context.Canceled, false); return nil }))
			select {
			case <-e.done:
				t.Fatal("cancellation settled before native result")
			default:
			}
		})
	}
}

func TestLockFreeCloseBeforePublish(t *testing.T) {
	s := newBackpressureTestSocket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var sub RequestSubmission
	done := pausedCall(t, completiontest.AfterSubmit, func() error {
		var err error
		sub, err = s.Request(NewRoutingIDString("target")).Bytes([]byte("request")).Submit(ctx)
		return err
	})
	defer func() {
		completiontest.Release()
		checkCall(t, done)
		if err := sub.Admitted(ctx); err != nil {
			t.Fatal(err)
		}
		var reqErr *RequestError
		if _, err := sub.Reply(ctx); !errors.As(err, &reqErr) || reqErr.Result != RequestTerminated {
			t.Fatalf("reply after close: %v", err)
		}
	}()
	checkCall(t, concurrentCall(s.Close))
}

func pollerFixture(t *testing.T) (*Poller, *RouterSocket) {
	ctx, err := NewContext()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctx.Close() })
	s, err := ctx.RouterSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	p, err := NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	completiontest.Start(s.raw())
	t.Cleanup(completiontest.Stop)
	return p, s
}

func TestLockFreePollerLifetime(t *testing.T) {
	for _, at := range []int{completiontest.AfterAdd, completiontest.AfterRemove, completiontest.AfterModify, completiontest.AfterSize, completiontest.BeforeWait} {
		t.Run([]string{"", "", "add", "remove", "wait", "", "modify", "size"}[at], func(t *testing.T) {
			p, s := pollerFixture(t)
			if at != completiontest.AfterAdd {
				if err := p.AddSocket(s, PollCompletion, 1); err != nil {
					t.Fatal(err)
				}
			}
			before := completiontest.Destroys()
			done := pausedCall(t, at, func() error {
				switch at {
				case completiontest.AfterAdd:
					return p.AddSocket(s, PollCompletion, 1)
				case completiontest.AfterRemove:
					return p.RemoveSocket(s)
				case completiontest.AfterModify:
					return p.ModifySocket(s, PollIn)
				case completiontest.AfterSize:
					_, err := p.Size()
					return err
				default:
					_, err := p.Wait(make([]PollEvent, 1), 0)
					return err
				}
			})
			closeAfterBorrow(t, p, done, before)
			if err := p.Close(); err != nil || completiontest.Destroys() != before+1 {
				t.Fatalf("destroy count %d, close %v", completiontest.Destroys()-before, err)
			}
			if _, err := p.Size(); err == nil {
				t.Fatal("new call after close")
			}
		})
	}
}

func TestLockFreeReadd(t *testing.T) {
	p, s := pollerFixture(t)
	if err := p.AddSocket(s, PollCompletion, 1); err != nil {
		t.Fatal(err)
	}
	done := pausedCall(t, completiontest.AfterRemove, func() error { return p.RemoveSocket(s) })
	defer func() {
		completiontest.Release()
		checkCall(t, done)
		if _, err := s.Request(NewRoutingIDString("target")).Bytes([]byte("x")).Submit(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()
	checkCall(t, concurrentCall(func() error { return p.AddSocket(s, PollCompletion, 2) }))
}

func TestLockFreeAddBeforeReturn(t *testing.T) {
	p, s := pollerFixture(t)
	done := pausedCall(t, completiontest.AfterAdd, func() error { return p.AddSocket(s, PollCompletion, 1) })
	defer func() { completiontest.Release(); checkCall(t, done) }()
	completiontest.Wake(1)
	checkCall(t, concurrentCall(func() error {
		n, err := p.Wait(make([]PollEvent, 1), 0)
		if err == nil && (n != 0 || completiontest.Trace() != "N") {
			return errors.New("unresolved completion registration")
		}
		return err
	}))
}

// Both wakes are injected. Check exclusive consumption and delivery on the next wake.
func TestLockFreeDrainHandoverOnInjectedWake(t *testing.T) {
	p, s := pollerFixture(t)
	if err := p.AddSocket(s, PollCompletion, 1); err != nil {
		t.Fatal(err)
	}
	completiontest.Wake(1)
	done := pausedCall(t, completiontest.BeforeNoData, func() error { _, err := p.Wait(make([]PollEvent, 1), 0); return err })
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	target := NewRoutingIDString("target")
	if _, err := s.Request(target).Bytes([]byte("orphan")).Submit(context.Background()); err == nil {
		t.Fatal("old snapshot retained ownership")
	}
	q, err := NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err = q.AddSocket(s, PollCompletion, 2); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sub, err := s.Request(target).Bytes([]byte("new")).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	completiontest.Wake(2)
	n, err := q.Wait(make([]PollEvent, 1), 0)
	completiontest.Release()
	checkCall(t, done)
	if err != nil || n != 0 {
		t.Fatalf("second consumer entered drain: %d %v", n, err)
	}
	completiontest.Wake(2)
	if n, err = q.Wait(make([]PollEvent, 1), 0); err != nil || n != 1 {
		t.Fatalf("completion on second injected wake: %d %v", n, err)
	}
	if _, err = sub.Reply(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestLockFreeEarlyRequestSingleConsumer(t *testing.T) {
	s := newBackpressureTestSocket(t)
	o := s.completion
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var sub RequestSubmission
	submit := pausedCall(t, completiontest.AfterSubmit, func() error {
		var err error
		sub, err = s.Request(NewRoutingIDString("target")).Bytes([]byte("one")).Submit(ctx)
		return err
	})
	drain := concurrentCall(func() error { _, err := o.drain(); return err })
	waitUntilEarlyJoin(t, func() bool {
		for _, w := range o.unpublished() {
			if w != nil {
				return true
			}
		}
		return false
	})
	checkCall(t, concurrentCall(func() error {
		d, err := o.drain()
		if d.processed != 0 {
			return errors.New("second consumer drained during join")
		}
		return err
	}))
	checkCall(t, concurrentCall(func() error {
		_, err := s.SendTo(NewRoutingIDString("target")).Bytes([]byte("two")).Submit(ctx)
		return err
	}))
	select {
	case <-drain:
		t.Fatal("progress before submit publication")
	default:
	}
	completiontest.Release()
	checkCall(t, submit)
	checkCall(t, drain)
	if _, err := sub.Reply(ctx); err != nil {
		t.Fatal(err)
	}
	if len(o.pending()) != 0 {
		t.Fatal("entry retained after reply")
	}
}

func TestLockFreeCloseReleasesOwnerOnReturn(t *testing.T) {
	p, s := pollerFixture(t)
	if err := p.AddSocket(s, PollCompletion, 1); err != nil {
		t.Fatal(err)
	}
	before := completiontest.Destroys()
	done := pausedCall(t, completiontest.AfterSize, func() error { _, err := p.Size(); return err })
	closeAfterBorrow(t, p, done, before)
	var submitErr *SubmitError
	_, err := s.Request(NewRoutingIDString("target")).Bytes([]byte("orphan")).Submit(context.Background())
	if !errors.As(err, &submitErr) || submitErr.Result != SubmitInvalidState {
		t.Fatalf("submit with closed poller: %v", err)
	}
}

func TestLockFreeConcurrentAddsAndRollback(t *testing.T) {
	p, s := pollerFixture(t)
	other, err := s.socketCore.context.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	first := pausedCall(t, completiontest.AfterAdd, func() error { return p.AddSocket(s, PollCompletion, 1) })
	checkCall(t, concurrentCall(func() error { return p.AddSocket(other, PollIn, 2) }))
	completiontest.Release()
	checkCall(t, first)
	if n, err := p.Size(); err != nil || n != 2 {
		t.Fatalf("size = %d %v", n, err)
	}
	if err := p.AddSocket(s, PollCompletion, 3); err == nil {
		t.Fatal("duplicate registration succeeded")
	}
	if _, err := s.Request(NewRoutingIDString("target")).Bytes([]byte("request")).Submit(context.Background()); err != nil {
		t.Fatal(err)
	}
	completiontest.Wake(1)
	out := make([]PollEvent, 1)
	if n, err := p.Wait(out, 0); err != nil || n != 1 || out[0].Slot != 1 || out[0].Revents != PollCompletion {
		t.Fatalf("wait after rollback: %d %v %v", n, out, err)
	}
}

func TestLockFreeSocketCloseDuringDrain(t *testing.T) {
	p, s := pollerFixture(t)
	if err := p.AddSocket(s, PollCompletion, 1); err != nil {
		t.Fatal(err)
	}
	completiontest.Wake(1)
	done := pausedCall(t, completiontest.BeforeNoData, func() error { _, err := p.Wait(make([]PollEvent, 1), 0); return err })
	defer func() { completiontest.Release(); checkCall(t, done) }()
	checkCall(t, concurrentCall(s.Close))
}

func TestLockFreeModifyWhileAddReturns(t *testing.T) {
	p, s := pollerFixture(t)
	add := pausedCall(t, completiontest.AfterAdd, func() error { return p.AddSocket(s, PollCompletion, 1) })
	err := p.ModifySocket(s, PollIn)
	completiontest.Release()
	checkCall(t, add)
	if err != nil {
		t.Fatal(err)
	}
	var submitErr *SubmitError
	_, err = s.Request(NewRoutingIDString("target")).Bytes([]byte("orphan")).Submit(context.Background())
	if !errors.As(err, &submitErr) || submitErr.Result != SubmitInvalidState {
		t.Fatalf("disabled owner: %v", err)
	}
}

func TestLockFreeDelayedModify(t *testing.T) {
	p, s := pollerFixture(t)
	if err := p.AddSocket(s, PollIn, 1); err != nil {
		t.Fatal(err)
	}
	first := pausedCall(t, completiontest.AfterModify, func() error { return p.ModifySocket(s, PollCompletion) })
	err := p.ModifySocket(s, PollIn)
	completiontest.Release()
	checkCall(t, first)
	if err != nil {
		t.Fatal(err)
	}
	var submitErr *SubmitError
	_, err = s.Request(NewRoutingIDString("target")).Bytes([]byte("orphan")).Submit(context.Background())
	if !errors.As(err, &submitErr) || submitErr.Result != SubmitInvalidState {
		t.Fatalf("superseded modify restored ownership: %v", err)
	}
}

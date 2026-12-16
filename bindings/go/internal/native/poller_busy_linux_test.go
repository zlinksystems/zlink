//go:build linux

// SPDX-License-Identifier: MPL-2.0

package native

import (
	"errors"
	"os"
	"syscall"
	"testing"
	"time"

	"zlink.systems/zlink/internal/native/completiontest"
)

func TestPollerCloseDuringWaitReportsBusyAndCanRetry(t *testing.T) {
	poller, err := NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	defer poller.Close()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	probe, probeWriter, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	defer probeWriter.Close()
	if err := poller.AddFd(int(reader.Fd()), PollIn, 1); err != nil {
		t.Fatal(err)
	}
	woken := make(chan pollerWaitResult, 1)
	go func() {
		n, err := poller.Wait(make([]PollEvent, 1), 10*time.Second)
		woken <- pollerWaitResult{n: n, err: err}
	}()
	for {
		err := poller.AddFd(int(probe.Fd()), PollIn, 2)
		var configErr *ConfigError
		if errors.As(err, &configErr) && configErr.Result == ConfigBusy {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := poller.RemoveFd(int(probe.Fd())); err != nil {
			if errors.As(err, &configErr) && configErr.Result == ConfigBusy {
				break
			}
			t.Fatal(err)
		}
	}
	var removeErr *ConfigError
	if err := poller.RemoveFd(int(reader.Fd())); !errors.As(err, &removeErr) || removeErr.Result != ConfigBusy {
		t.Fatalf("remove during wait: %v", err)
	}
	var waitErr *ConfigError
	if _, err := poller.Wait(make([]PollEvent, 1), 0); !errors.As(err, &waitErr) || waitErr.Result != ConfigBusy || !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("overlapping Wait = %v, want Core ConfigBusy/EBUSY", err)
	}
	before := completiontest.Destroys()
	var closeErr *CloseError
	if err := poller.Close(); !errors.As(err, &closeErr) || closeErr.Result != CloseBusy || !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("Close during Wait = %v, want CloseBusy/EBUSY", err)
	}
	if completiontest.Destroys() != before+1 {
		t.Fatal("Busy must come from native destroy")
	}
	size := pausedCall(t, completiontest.AfterSize, func() error {
		_, err := poller.Size()
		var busy *ConfigError
		if !errors.As(err, &busy) || busy.Result != ConfigBusy {
			return errors.New("expected native size Busy")
		}
		return nil
	})
	before = completiontest.Destroys()
	closing := pendingCall(t, poller.Close)
	if completiontest.Destroys() != before {
		t.Fatal("destroy while Size still holds the handle")
	}
	checkCall(t, concurrentCall(func() error {
		_, err := poller.Size()
		var busy *ConfigError
		if !errors.As(err, &busy) || busy.Result != ConfigBusy || !errors.Is(err, syscall.EBUSY) {
			return errors.New("Size during Close must reach the active Core wait")
		}
		return nil
	}))
	completiontest.Release()
	checkCall(t, size)
	requireCloseBusy(t, closing)
	if completiontest.Destroys() != before+1 {
		t.Fatal("Close during Wait and Size must call native destroy once")
	}

	before = completiontest.Destroys()
	first := pausedCall(t, completiontest.BeforeDestroy, poller.Close)
	defer completiontest.Release()
	second := pendingCall(t, poller.Close)
	calls := completiontest.PollerCalls()
	add := pendingCall(t, func() error { return poller.AddFd(int(probe.Fd()), PollIn, 2) })
	sizeDuring := pendingCall(t, func() error { _, err := poller.Size(); return err })
	if completiontest.PollerCalls() != calls {
		t.Fatal("native call during destroy")
	}
	completiontest.Release()
	requireCloseBusy(t, first)
	requireCloseBusy(t, second)
	requirePollerError(t, awaitPollerResult(t, add, "AddFd after Busy destroy"), ConfigBusy, syscall.EBUSY)
	requirePollerError(t, awaitPollerResult(t, sizeDuring, "Size after Busy destroy"), ConfigBusy, syscall.EBUSY)
	if got := completiontest.PollerCalls() - calls; got != 2 {
		t.Fatalf("native AddFd and Size calls after Busy = %d, want 2", got)
	}
	if completiontest.Destroys() != before+1 {
		t.Fatal("overlapping closes must share one native destroy")
	}
	var sizeErr *ConfigError
	if _, err := poller.Size(); !errors.As(err, &sizeErr) || sizeErr.Result != ConfigBusy {
		t.Fatalf("Size after Busy close = %v, want ConfigBusy from the live poller", err)
	}
	if _, err := writer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	if got := awaitPollerResult(t, woken, "Wait after pipe write"); got.err != nil || got.n != 1 {
		t.Fatalf("Wait = (%d, %v), want one event", got.n, got.err)
	}
	if err := poller.Close(); err != nil {
		t.Fatalf("Close after Wait = %v", err)
	}
}

func requirePollerError(t *testing.T, err error, result ConfigResult, errno syscall.Errno) {
	t.Helper()
	var config *ConfigError
	if !errors.As(err, &config) || config.Result != result || !errors.Is(err, errno) {
		t.Fatalf("poller error = %v, want %v/%v", err, result, errno)
	}
}

func TestPollerCallsDuringSuccessfulDestroy(t *testing.T) {
	p, s := pollerFixture(t)
	before := completiontest.Destroys()
	first := pausedCall(t, completiontest.AfterDestroy, p.Close)
	second := pendingCall(t, p.Close)
	calls := completiontest.PollerCalls()
	add := pendingCall(t, func() error { return p.AddSocket(s, PollIn, 1) })
	size := pendingCall(t, func() error { _, err := p.Size(); return err })
	completiontest.Release()
	checkCall(t, first)
	checkCall(t, second)
	requirePollerError(t, awaitPollerResult(t, add, "AddSocket after successful destroy"), ConfigInvalidHandle, syscall.EFAULT)
	requirePollerError(t, awaitPollerResult(t, size, "Size after successful destroy"), ConfigInvalidHandle, syscall.EFAULT)
	if completiontest.PollerCalls() != calls || completiontest.Destroys() != before+1 {
		t.Fatalf("after destroy: %d native calls, %d destroys", completiontest.PollerCalls()-calls, completiontest.Destroys()-before)
	}
}

func TestPollerClosedDoesNotCallCore(t *testing.T) {
	p, s := pollerFixture(t)
	timer, err := NewTimer()
	if err != nil {
		t.Fatal(err)
	}
	defer timer.Close()
	before := completiontest.Destroys()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	calls := completiontest.PollerCalls()
	_, sizeErr := p.Size()
	_, waitErr := p.Wait(make([]PollEvent, 1), 0)
	for _, err := range []error{
		sizeErr, waitErr, p.AddSocket(s, PollIn, 1), p.ModifySocket(s, PollIn), p.RemoveSocket(s),
		p.AddFd(0, PollIn, 1), p.ModifyFd(0, PollIn), p.RemoveFd(0), p.AddTimer(timer, 1), p.RemoveTimer(timer),
	} {
		requirePollerError(t, err, ConfigInvalidHandle, syscall.EFAULT)
	}
	if err := p.Close(); err != nil || completiontest.Destroys() != before+1 {
		t.Fatalf("repeated Close = %v, destroys = %d", err, completiontest.Destroys()-before)
	}
	if got := completiontest.PollerCalls() - calls; got != 0 {
		t.Fatalf("native calls after successful close = %d, want 0", got)
	}
}

func TestNewPollerIndependentOfDestroy(t *testing.T) {
	p, _ := pollerFixture(t)
	closing := pausedCall(t, completiontest.BeforeDestroy, p.Close)
	checkCall(t, concurrentCall(func() error {
		other, err := NewPoller()
		if err != nil {
			return err
		}
		return other.Close()
	}))
	completiontest.Release()
	checkCall(t, closing)
}

func TestPollerWaitEmptyBufferPreservesNativeResult(t *testing.T) {
	poller, err := NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	defer poller.Close()
	completiontest.OverrideEmptyPollerWaitOnce()
	var configErr *ConfigError
	if _, err := poller.Wait(nil, 0); !errors.As(err, &configErr) || configErr.Result != ConfigBusy || !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("empty Wait = %v, want native ConfigBusy/EBUSY", err)
	}
	if _, err := poller.Wait(nil, 0); !errors.As(err, &configErr) || configErr.Result != ConfigInvalidArgument || !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("empty Wait = %v, want Core ConfigInvalidArgument/EINVAL", err)
	}
}

func TestPollerModifyMissingSourceUsesNativeResult(t *testing.T) {
	ctx, err := NewContext()
	if err != nil {
		t.Fatal(err)
	}
	defer ctx.Close()
	socket, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	poller, err := NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	defer poller.Close()
	completiontest.OverrideMissingPollerModifyOnce()
	var configErr *ConfigError
	if err := poller.ModifySocket(socket, PollIn); !errors.As(err, &configErr) || configErr.Result != ConfigBusy || !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("ModifySocket missing source = %v, want native ConfigBusy/EBUSY", err)
	}
	if err := poller.ModifySocket(socket, PollIn); !errors.As(err, &configErr) || configErr.Result != ConfigNotFound || !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("ModifySocket missing source = %v, want Core ConfigNotFound/ENOENT", err)
	}
}

func TestPollPreservesNativeErrorOutWithoutErrnoClassification(t *testing.T) {
	completiontest.OverridePollFailureOnce()
	var configErr *ConfigError
	if _, err := Poll(nil, 0); !errors.As(err, &configErr) || configErr.Result != ConfigOK || !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("Poll failure = %v, want unmodified native ConfigOK/EBUSY", err)
	}
}

func awaitPollerResult[T any](t *testing.T, done <-chan T, operation string) T {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", operation)
		var zero T
		return zero
	}
}

// The fixture holds the first call at a native boundary. A concurrent caller
// must wait until the native result is known.
func pendingCall(t *testing.T, fn func() error) <-chan error {
	t.Helper()
	started := make(chan struct{})
	done := concurrentCall(func() error {
		close(started)
		return fn()
	})
	awaitPollerResult(t, started, "concurrent call to start")
	select {
	case err := <-done:
		completiontest.Release()
		t.Fatalf("call returned before native release: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	return done
}

func closeAfterBorrow(t *testing.T, p *Poller, call <-chan error, before int) {
	t.Helper()
	closing := pendingCall(t, p.Close)
	if completiontest.Destroys() != before {
		t.Fatal("destroy while handle is borrowed")
	}
	checkCall(t, concurrentCall(func() error { _, err := p.Size(); return err }))
	completiontest.Release()
	checkCall(t, call)
	checkCall(t, closing)
	if completiontest.Destroys() != before+1 {
		t.Fatal("Close did not destroy exactly once")
	}
}

func requireCloseBusy(t *testing.T, call <-chan error) {
	t.Helper()
	select {
	case err := <-call:
		var busy *CloseError
		if !errors.As(err, &busy) || busy.Result != CloseBusy || !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("Close = %v, want CloseBusy/EBUSY", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing Close result")
	}
}

func TestOverlappingSocketCloseSharesBusy(t *testing.T) {
	_, s := pollerFixture(t)
	completiontest.OverrideCloseBusyOnce()
	first := pausedCall(t, completiontest.BeforeCloseBusy, s.Close)
	second := pendingCall(t, s.Close)
	completiontest.Release()
	requireCloseBusy(t, first)
	requireCloseBusy(t, second)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOverlappingContextCloseWaitsForTerm(t *testing.T) {
	ctx, err := NewContext()
	if err != nil {
		t.Fatal(err)
	}
	completiontest.Start(nil)
	defer completiontest.Stop()
	completiontest.WatchContext(ctx.raw())
	first := pausedCall(t, completiontest.BeforeTerm, ctx.Close)
	second := pendingCall(t, ctx.Close)
	completiontest.Release()
	checkCall(t, first)
	checkCall(t, second)
	if trace := completiontest.Trace(); trace != "ST" {
		t.Fatalf("context shutdown/term trace = %q", trace)
	}
}

func TestPollerCloseBeforeBlockingWaitEntersCore(t *testing.T) {
	p, err := NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	if err := p.AddFd(int(reader.Fd()), PollIn, 1); err != nil {
		t.Fatal(err)
	}
	before := completiontest.Destroys()
	wait := pausedCall(t, completiontest.BeforeWait, func() error {
		n, err := p.Wait(make([]PollEvent, 1), 5*time.Second)
		if err == nil && n != 1 {
			return errors.New("missing wake after Busy close")
		}
		return err
	})
	defer completiontest.Release()
	closing := pendingCall(t, p.Close)
	if completiontest.Destroys() != before {
		t.Fatal("premature destroy before blocking wait entered Core")
	}
	checkCall(t, concurrentCall(func() error { _, err := p.Size(); return err }))
	completiontest.Release()
	requireCloseBusy(t, closing)
	if completiontest.Destroys() != before+1 {
		t.Fatal("expected one native destroy after blocking wait entered Core")
	}
	if _, err := writer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	checkCall(t, wait)
	if err := p.Close(); err != nil || completiontest.Destroys() != before+2 {
		t.Fatalf("close after blocking wait: %v, destroys %d", err, completiontest.Destroys()-before)
	}
}

func TestPollerCloseRechecksReplacedWait(t *testing.T) {
	p, _ := pollerFixture(t)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	if err := p.AddFd(int(reader.Fd()), PollIn, 1); err != nil {
		t.Fatal(err)
	}
	wait := concurrentCall(func() error {
		_, err := p.Wait(make([]PollEvent, 1), 5*time.Second)
		return err
	})
	waitUntilEarlyJoin(t, func() bool {
		_, err := p.Size()
		return errors.Is(err, syscall.EBUSY)
	})
	before := completiontest.Destroys()
	closing := pausedCall(t, completiontest.AfterSize, p.Close)
	if _, err := writer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	checkCall(t, wait)

	// Hold a replacement Wait between borrowing the handle and entering Core.
	// The count is identical, but the paused Busy result belongs to the old Wait.
	early := func() int {
		if _, err := p.enter(blockingWait); err != nil {
			t.Fatal(err)
		}
		defer p.leave(blockingWait)
		calls := completiontest.PollerCalls()
		completiontest.Release()
		waitUntilEarlyJoin(t, func() bool {
			return completiontest.PollerCalls() != calls || completiontest.Destroys() != before
		})
		return completiontest.Destroys() - before
	}()
	checkCall(t, closing)
	if early != 0 || completiontest.Destroys() != before+1 {
		t.Fatalf("destroys before replacement entered Core = %d, total = %d", early, completiontest.Destroys()-before)
	}
}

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
	closing := pendingClose(t, poller.Close)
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
	second := pendingClose(t, poller.Close)
	checkCall(t, concurrentCall(func() error {
		_, err := poller.Size()
		var during *ConfigError
		if !errors.As(err, &during) || during.Result != ConfigBusy || !errors.Is(err, syscall.EBUSY) {
			return errors.New("Size during native destroy must reach the active Core wait")
		}
		return nil
	}))
	completiontest.Release()
	requireCloseBusy(t, first)
	requireCloseBusy(t, second)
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
	if got := <-woken; got.err != nil || got.n != 1 {
		t.Fatalf("Wait = (%d, %v), want one event", got.n, got.err)
	}
	if err := poller.Close(); err != nil {
		t.Fatalf("Close after Wait = %v", err)
	}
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

// The fixture holds the first call at a native boundary. A concurrent Close
// cannot report success or failure until the native result is known.
func pendingClose(t *testing.T, fn func() error) <-chan error {
	t.Helper()
	started := make(chan struct{})
	done := concurrentCall(func() error {
		close(started)
		return fn()
	})
	<-started
	select {
	case err := <-done:
		completiontest.Release()
		t.Fatalf("Close returned before native call was released: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	return done
}

func closeAfterBorrow(t *testing.T, p *Poller, call <-chan error, before int) {
	t.Helper()
	closing := pendingClose(t, p.Close)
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
	second := pendingClose(t, s.Close)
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
	second := pendingClose(t, ctx.Close)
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
	closing := pendingClose(t, p.Close)
	if completiontest.Destroys() != before {
		t.Fatal("premature destroy before blocking wait entered Core")
	}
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

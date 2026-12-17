package main

import (
	"context"
	"sync"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type barrierRequest struct {
	arrived chan<- struct{}
	release <-chan struct{}
	payload []byte
}

func (r *barrierRequest) Message(*zlink.Message) zlink.RequestSubmitOp { return r }
func (r *barrierRequest) Bytes(data []byte) zlink.RequestSubmitOp {
	if r.payload == nil {
		r.payload = data
	}
	return r
}
func (r *barrierRequest) Timeout(time.Duration) zlink.RequestSubmitOp { return r }
func (r *barrierRequest) Submit(context.Context) (zlink.RequestSubmission, error) {
	select {
	case r.arrived <- struct{}{}:
	default:
	}
	return &barrierSubmission{release: r.release, payload: r.payload}, nil
}

type barrierSubmission struct {
	release <-chan struct{}
	payload []byte
}

func (s *barrierSubmission) Result() zlink.SubmitResult { return zlink.SubmitBackpressured }
func (s *barrierSubmission) Admitted(context.Context) error {
	<-s.release
	return nil
}
func (s *barrierSubmission) Reply(context.Context) ([]*zlink.Message, error) {
	<-s.release
	body, err := zlink.NewMessage(s.payload)
	if err != nil {
		return nil, err
	}
	tail, err := zlink.NewMessageWithSize(0)
	if err != nil {
		body.Close()
		return nil, err
	}
	return []*zlink.Message{body, tail}, nil
}

type barrierPoller struct {
	release <-chan struct{}
	wait    chan time.Duration
}

func (p barrierPoller) Wait(events []zlink.PollEvent, timeout time.Duration) (int, error) {
	select {
	case p.wait <- timeout:
	default:
	}
	<-p.release
	for index := range events {
		events[index] = zlink.PollEvent{Slot: uintptr(index), Revents: zlink.PollCompletion}
	}
	return len(events), nil
}

func TestReqRepSocketsSubmitConcurrentlyAndExcludeLateReplies(t *testing.T) {
	t.Setenv("PERF_PART_COUNT", "2")
	const count = 8
	arrived := make(chan struct{}, count)
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	clients := make([]requestSlot, count)
	poller := barrierPoller{release, make(chan time.Duration, 1)}
	for i := range clients {
		clients[i].request = func() zlink.RequestOp { return &barrierRequest{arrived: arrived, release: release} }
		clients[i].payload = perfcommon.PreparePayload(64)
	}
	cfg := multiConfig{pattern: "DEALER_ROUTER_REQREP", transport: "tcp", clients: count, msgSize: 64, duration: 100 * time.Millisecond}

	done := make(chan perfcommon.Result, 1)
	go func() {
		_, _, result := runMultiReqRepWindow(cfg, clients, poller, time.Second, nil)
		done <- result
	}()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for i := 0; i < count; i++ {
		select {
		case <-arrived:
		case <-deadline.C:
			t.Fatalf("only %d/%d sockets submitted before any reply was released", i, count)
		}
	}
	// All terminals are in flight. Return their replies after the measurement
	// deadline; a completed request in the drain must not inflate throughput.
	select {
	case wait := <-poller.wait:
		if wait <= 0 {
			t.Fatal("blocked submissions must not select poll(0)")
		}
	case <-deadline.C:
		t.Fatal("missing completion wait")
	}
	time.Sleep(cfg.duration)
	releaseOnce.Do(func() { close(release) })
	select {
	case result := <-done:
		if result.Valid || result.Throughput != 0 {
			t.Fatalf("late replies counted: %+v", result)
		}
	case <-deadline.C:
		t.Fatal("workers did not join after reply completion")
	}
}

package main

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type drainObservation struct {
	paced           atomic.Bool
	delayed         bool
	lateActive      int
	fences          int
	checkTimeouts   bool
	activeSuccesses int
	activeTimeouts  int
	pacedTimeouts   int
}

func observeDrainServer(server *zlink.RouterSocket, route zlink.RoutingID, stop <-chan struct{}, stall bool, observation *drainObservation, echo func(*zlink.Received) error) error {
	var firstActive time.Time
	var stalledActive, stalledPaced bool
	var received zlink.Received
	defer received.Close()
	for {
		select {
		case <-stop:
			return nil
		default:
		}
		if stall && !observation.delayed && !firstActive.IsZero() && time.Since(firstActive) >= 800*time.Millisecond {
			observation.delayed = true
			time.Sleep(900 * time.Millisecond)
		}
		if observation.checkTimeouts && !stalledActive && !firstActive.IsZero() {
			stalledActive = true
			time.Sleep(300 * time.Millisecond)
		}
		ok, err := server.Recv(&received, zlink.RecvFlagsDontWait)
		if err != nil {
			return err
		}
		if !ok {
			time.Sleep(time.Millisecond)
			continue
		}
		part, err := perfcommon.MeasurementPayload(received.Parts())
		if err != nil {
			return err
		}
		header, valid := perfcommon.DecodeMetricHeader(part.Data())
		if !valid || !received.HasRoutingID() || !received.RoutingID().Equal(route) {
			return fmt.Errorf("unexpected benchmark payload or route: valid header=%t, route=%q, want %q", valid, received.RoutingID(), route)
		}
		switch header.Phase {
		case perfcommon.PhaseActive:
			if firstActive.IsZero() {
				firstActive = time.Now()
			}
			if observation.paced.Load() {
				observation.lateActive++
			}
		case 4: // C measurement phase_drain_fence
			observation.fences++
		}
		if observation.checkTimeouts && !stalledPaced && header.Phase == perfcommon.PhaseLatency {
			stalledPaced = true
			time.Sleep(300 * time.Millisecond)
		}
		err = echo(&received)
		_ = received.Close()
		if err != nil {
			return err
		}
	}
}

func testDrainFence(t *testing.T, pattern string, echo func(*zlink.Received) error, run func(*zlink.DealerSocket, multiConfig, *drainObservation)) {
	t.Helper()
	for _, tc := range []struct {
		name          string
		stall         bool
		checkTimeouts bool
	}{{"control", false, false}, {"receive_stall", true, false}, {"phase_timeouts", false, true}} {
		if tc.checkTimeouts && pattern != "DEALER_ROUTER_REQREP" {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			ctx, err := zlink.NewContext()
			if err != nil {
				t.Fatal(err)
			}
			defer ctx.Close()
			server, err := ctx.RouterSocket()
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			client, err := ctx.DealerSocket()
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			route := zlink.NewRoutingID([]byte("drain-client"))
			endpoint := "inproc://perf-drain-fence"
			for _, err := range []error{client.SetRoutingID(route), server.Bind(endpoint), client.Connect(endpoint)} {
				if err != nil {
					t.Fatal(err)
				}
			}

			stop := make(chan struct{})
			done := make(chan error, 1)
			observation := &drainObservation{checkTimeouts: tc.checkTimeouts}
			go func() { done <- observeDrainServer(server, route, stop, tc.stall, observation, echo) }()
			defer func() {
				close(stop)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				t.Logf("paced admission=%t, late active on same routing ID=%d, fences received=%d",
					observation.paced.Load(), observation.lateActive, observation.fences)
				if !observation.paced.Load() || observation.delayed != tc.stall || observation.lateActive != 0 {
					t.Error("active-to-paced receive boundary violated")
				}
				if tc.stall && observation.fences != 1 {
					t.Errorf("server received %d drain fences, want one", observation.fences)
				}
			}()
			run(client, multiConfig{pattern: pattern, transport: "inproc", clients: 1, msgSize: 64, duration: time.Second}, observation)
			if tc.checkTimeouts {
				t.Logf("300 ms delay: active successes=%d, active timeouts=%d, paced timeouts=%d",
					observation.activeSuccesses, observation.activeTimeouts, observation.pacedTimeouts)
				if observation.activeSuccesses == 0 || observation.activeTimeouts != 0 || observation.pacedTimeouts == 0 {
					t.Error("unexpected phase timeout outcomes")
				}
			}
		})
	}
}

type observedDrainRequest struct {
	zlink.RequestOp
	zlink.RequestSubmitOp
	observation *drainObservation
	phase       uint8
}

func (r *observedDrainRequest) Message(message *zlink.Message) zlink.RequestSubmitOp {
	r.RequestSubmitOp = r.RequestOp.Message(message)
	return r
}

func (r *observedDrainRequest) Bytes(payload []byte) zlink.RequestSubmitOp {
	if r.RequestSubmitOp == nil {
		header, _ := perfcommon.DecodeMetricHeader(payload)
		r.phase = header.Phase
		r.RequestSubmitOp = r.RequestOp.Bytes(payload)
	} else {
		r.RequestSubmitOp = r.RequestSubmitOp.Bytes(payload)
	}
	return r
}

func (r *observedDrainRequest) Timeout(timeout time.Duration) zlink.RequestSubmitOp {
	r.RequestSubmitOp = r.RequestSubmitOp.Timeout(timeout)
	return r
}

func (r *observedDrainRequest) Submit(ctx context.Context) (zlink.RequestSubmission, error) {
	submission, err := r.RequestSubmitOp.Submit(ctx)
	if err == nil && submission.Result() == zlink.SubmitOK {
		if r.phase == perfcommon.PhaseLatency {
			r.observation.paced.Store(true)
		} else if r.phase == perfcommon.PhaseActive {
			// Keep the fixture below HWM while the server is stalled.
			time.Sleep(time.Millisecond)
		}
	}
	if err == nil && r.observation.checkTimeouts {
		submission = observedReply{submission, r.observation, r.phase}
	}
	return submission, err
}

type observedReply struct {
	zlink.RequestSubmission
	observation *drainObservation
	phase       uint8
}

func (r observedReply) Reply(ctx context.Context) ([]*zlink.Message, error) {
	parts, err := r.RequestSubmission.Reply(ctx)
	var requestErr *zlink.RequestError
	timedOut := errors.As(err, &requestErr) && requestErr.Result == zlink.RequestTimedOut
	if r.phase == perfcommon.PhaseActive && err == nil {
		r.observation.activeSuccesses++
	}
	if r.phase == perfcommon.PhaseActive && timedOut {
		r.observation.activeTimeouts++
	}
	if r.phase == perfcommon.PhaseLatency && timedOut {
		r.observation.pacedTimeouts++
	}
	return parts, err
}

func TestReqRepDrainFence(t *testing.T) {
	testDrainFence(t, "DEALER_ROUTER_REQREP", perfcommon.ReplyMeasurement, func(client *zlink.DealerSocket, cfg multiConfig, observation *drainObservation) {
		poller := perfcommon.NewSocketPoller(client, zlink.PollCompletion)
		defer poller.Close()
		slots := []requestSlot{{
			request: func() zlink.RequestOp {
				return &observedDrainRequest{RequestOp: client.Request(), observation: observation}
			},
			payload: perfcommon.PreparePayload(cfg.msgSize),
		}}
		timeout := 200 * time.Millisecond
		_, _, active := runMultiReqRepWindow(cfg, slots, poller, timeout, nil)
		schedule := newMultiSchedule(time.Now(), active.Count, cfg.duration)
		runMultiReqRepWindow(cfg, slots, poller, timeout, schedule)

	})
}

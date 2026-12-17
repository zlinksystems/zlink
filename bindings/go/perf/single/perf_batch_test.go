package main

import (
	"context"
	"encoding/binary"
	"runtime"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

func TestResolveBatch(t *testing.T) {
	for _, tc := range []struct {
		size, oneWay, reqRep int
	}{
		{64, 1024, 1024},
		{256, 1024, 1024},
		{1024, 1024, 1024},
		{4096, 1024, 466},
		{16384, 256, 7},
		{65536, 64, 1},
	} {
		for pattern, want := range map[string]int{
			"PAIR": tc.oneWay, "DEALER_ROUTER_REQREP": tc.reqRep, "ROUTER_ROUTER_REQREP": tc.reqRep,
		} {
			got, err := resolveBatch(pattern, tc.size, "")
			if err != nil || got != want {
				t.Errorf("%s %d B batch = %d, %v, want %d", pattern, tc.size, got, err, want)
			}
			got, err = resolveBatch(pattern, tc.size, "2048")
			if err != nil || got != 2048 {
				t.Errorf("%s %d B override = %d, %v, want 2048", pattern, tc.size, got, err)
			}
		}
	}
	for _, override := range []string{"", "3"} {
		if _, err := resolveBatch("ROUTER_ROUTER_REQREP", 2048, override); err == nil {
			t.Errorf("unsupported REQREP size with override %q succeeded", override)
		}
	}
	for _, override := range []string{"zero", "0", "-3"} {
		if _, err := resolveBatch("PAIR", 64, override); err == nil {
			t.Errorf("invalid batch override %q succeeded", override)
		}
	}
}

func TestBatchWindowCountsOnlyValidActiveMessages(t *testing.T) {
	const size = 64
	const start, end = 100, 200
	stats := perfcommon.NewSingleStats()
	window := batchWindow{start: start, end: end, msgSize: size, stats: stats}
	record := func(received, sent, requestStart int64, phase uint8, mutate func([][]byte) [][]byte) {
		t.Helper()
		payload := perfcommon.PrepareMeasurementPayload(size)
		perfcommon.StampPayloadPhaseAtSequence(payload, phase, sent, 0)
		frames := [][]byte{payload}
		if perfcommon.MeasurementPartCount() == 2 {
			frames = append(frames, nil)
		}
		if mutate != nil {
			frames = mutate(frames)
		}
		parts := make([]*zlink.Message, 0, len(frames))
		defer func() { zlink.MultipartClose(parts) }()
		for _, frame := range frames {
			part, err := zlink.NewMessage(frame)
			if err != nil {
				t.Fatal(err)
			}
			parts = append(parts, part)
		}
		window.record(parts, received, requestStart)
	}
	record(end, 160, 0, perfcommon.PhaseActive, nil)
	record(210, 201, 0, perfcommon.PhaseActive, nil)
	record(110, 99, start, perfcommon.PhaseActive, nil)
	record(170, end, start, perfcommon.PhaseActive, nil)
	record(170, 171, start, perfcommon.PhaseActive, nil)
	record(170, 160, 0, perfcommon.PhaseWarmup, nil)
	record(170, 160, 0, perfcommon.PhaseActive, func(frames [][]byte) [][]byte {
		binary.LittleEndian.PutUint32(frames[0][4:8], perfcommon.MetricRunID+1)
		return frames
	})
	record(170, 160, 0, perfcommon.PhaseActive, func(frames [][]byte) [][]byte {
		frames[0] = frames[0][:size-1]
		return frames
	})
	record(170, 160, 0, perfcommon.PhaseActive, func(frames [][]byte) [][]byte {
		return append(frames, nil)
	})
	if perfcommon.MeasurementPartCount() == 2 {
		record(170, 160, 0, perfcommon.PhaseActive, func(frames [][]byte) [][]byte {
			frames[1] = []byte("unexpected tail")
			return frames
		})
	}
	if result := stats.Snapshot(time.Second, size); result.Valid || result.Count != 0 {
		t.Fatalf("invalid input contributed to the result: %+v", result)
	}
	record(170, 160, start, perfcommon.PhaseActive, nil)
	result := stats.Snapshot(time.Second, size)
	if !result.Valid || result.Throughput != 1 || result.LatencyNs != 10 || result.LatencyP95Ns != 10 || result.LatencyP99Ns != 10 {
		t.Fatalf("valid messages should still contribute after invalid input: %+v", result)
	}
	record(110, 99, 0, perfcommon.PhaseActive, func(frames [][]byte) [][]byte {
		binary.LittleEndian.PutUint64(frames[0][13:21], 42)
		return frames
	})
	record(170, 171, 0, perfcommon.PhaseActive, nil)
	if result := stats.Snapshot(time.Second, size); result.Count != 3 || result.LatencyNs != 7 {
		t.Fatalf("one-way active receive should count regardless of sequence or send time: %+v", result)
	}
}

func TestRunBatchesFinishesCurrentBatchAtDeadline(t *testing.T) {
	cfg := benchmarkConfig{
		SingleConfig: perfcommon.SingleConfig{MsgSize: 64, Duration: 100 * time.Millisecond},
		batch:        3,
	}
	var submitted, drained int
	result := runBatches(cfg, func(payload []byte) {
		header, _ := perfcommon.DecodeMetricHeader(payload)
		if header.Phase == perfcommon.PhaseActive {
			submitted++
		}
	}, func(window batchWindow) {
		if window.stats == nil {
			time.Sleep(time.Duration(window.end - perfcommon.MonotonicNowNs()))
			return
		}
		time.Sleep(time.Duration(window.end - perfcommon.MonotonicNowNs()))
		for range cfg.batch {
			drained++
			window.record(nil, perfcommon.MonotonicNowNs(), 0)
		}
	})
	if submitted != cfg.batch || drained != cfg.batch || result.Valid || result.Count != 0 {
		t.Fatalf("submitted %d, drained %d, result %+v, want one finished batch with no active samples", submitted, drained, result)
	}
}

func TestReceiveBatchDrainsBeforeBlockingAndSharesFinishBudget(t *testing.T) {
	ctx, err := perfcommon.NewSingleContext()
	if err != nil {
		t.Fatal(err)
	}
	defer ctx.Close()
	receiver, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	options := receiver.CommonOptions()
	if err := options.SetReceiveTimeout(-1); err != nil {
		t.Fatal(err)
	}

	const finishTimeout = 200 * time.Millisecond
	window := batchWindow{
		end:   perfcommon.MonotonicNowNs() + int64(350*time.Millisecond),
		stats: perfcommon.NewSingleStats(),
	}
	wants := []zlink.RecvFlags{
		zlink.RecvFlagsNone,                          // First active receive blocks.
		zlink.RecvFlagsDontWait,                      // Second message is ready.
		zlink.RecvFlagsDontWait, zlink.RecvFlagsNone, // Third message waits in active.
		zlink.RecvFlagsDontWait, zlink.RecvFlagsNone, // Fourth waits in batch finish.
		zlink.RecvFlagsDontWait, zlink.RecvFlagsNone, // Fifth gets the remaining budget.
	}
	calls := 0
	var firstFinishWait time.Duration
	window.receiveBatch(5, options, finishTimeout, func(flags zlink.RecvFlags) (bool, error) {
		if calls >= len(wants) || flags != wants[calls] {
			t.Fatalf("unexpected receive flags %v at call %d", flags, calls)
		}
		calls++
		if flags == zlink.RecvFlagsDontWait {
			return calls == 2, nil
		}
		wait, err := options.ReceiveTimeout()
		if err != nil {
			t.Fatal(err)
		}
		switch calls {
		case 1, 4:
			if wait != -time.Millisecond {
				t.Fatalf("active receive %d has timeout %v", calls, wait)
			}
			if calls == 4 {
				time.Sleep(time.Duration(window.end - perfcommon.MonotonicNowNs()))
			}
		case 6:
			if wait <= 0 || wait > finishTimeout {
				t.Fatalf("first finish receive has timeout %v", wait)
			}
			firstFinishWait = wait
			time.Sleep(20 * time.Millisecond)
		case 8:
			if wait <= 0 || wait > firstFinishWait-19*time.Millisecond {
				t.Fatalf("second finish receive has timeout %v after first got %v", wait, firstFinishWait)
			}
		}
		return true, nil
	}, nil)
	if calls != len(wants) {
		t.Fatalf("batch performed %d receives, want %d", calls, len(wants))
	}

	if wait, err := options.ReceiveTimeout(); err != nil || wait != -time.Millisecond {
		t.Fatalf("blocking timeout not restored: %v, %v", wait, err)
	}
	window.end = perfcommon.MonotonicNowNs() - int64(40*time.Millisecond)
	firstReceives := []zlink.RecvFlags{zlink.RecvFlagsDontWait, zlink.RecvFlagsNone}
	calls = 0
	window.receiveBatch(1, options, finishTimeout, func(flags zlink.RecvFlags) (bool, error) {
		if calls >= len(firstReceives) || flags != firstReceives[calls] {
			t.Fatalf("first receive after deadline tried flags %v at call %d", flags, calls)
		}
		calls++
		if flags == zlink.RecvFlagsDontWait {
			return false, nil
		}
		if wait, err := options.ReceiveTimeout(); err != nil ||
			wait <= 0 || wait > finishTimeout-40*time.Millisecond {
			t.Fatalf("first blocking receive after deadline: RCVTIMEO %v, %v", wait, err)
		}
		return true, nil
	}, nil)
	if calls != len(firstReceives) {
		t.Fatalf("first receive after deadline performed %d calls, want %d", calls, len(firstReceives))
	}

	window.end = perfcommon.MonotonicNowNs() - finishTimeout.Nanoseconds()
	drained := 0
	window.receiveBatch(2, options, finishTimeout, func(flags zlink.RecvFlags) (bool, error) {
		if flags != zlink.RecvFlagsDontWait {
			t.Fatalf("receive with exhausted budget tried flags %v", flags)
		}
		drained++
		return true, nil
	}, nil)
	if drained != 2 {
		t.Fatalf("drained %d queued messages with exhausted budget, want 2", drained)
	}
	if wait := window.receiveWait(window.end+finishTimeout.Nanoseconds(), finishTimeout); wait != 0 {
		t.Fatalf("receive budget at deadline plus RCVTIMEO: %v", wait)
	}
}

func TestReadSocketTimeoutRejectsInvalidValues(t *testing.T) {
	const name = "PERF_SINGLE_RCVTIMEO_MS"
	const defaultTimeout = singleSocketTimeoutMS * time.Millisecond
	for _, value := range []string{"0", "-1", "invalid", "2147483648"} {
		t.Setenv(name, value)
		if got, err := readSocketTimeout(name, defaultTimeout); err == nil {
			t.Errorf("%s=%q returned %v with no usage error", name, value, got)
		}
	}

	t.Setenv(name, "")
	if got, err := readSocketTimeout(name, defaultTimeout); err != nil || got != defaultTimeout {
		t.Fatalf("unset %s returned %v, %v, want %v", name, got, err, defaultTimeout)
	}
	t.Setenv(name, "001")
	if got, err := readSocketTimeout(name, defaultTimeout); err != nil || got != time.Millisecond {
		t.Fatalf("%s=001 returned %v, %v, want 1ms", name, got, err)
	}
}

type orderedSubmission struct {
	zlink.RequestSubmission
	index int
}

func TestRunRequestBatchesUsesThreeStages(t *testing.T) {
	cfg := benchmarkConfig{
		SingleConfig: perfcommon.SingleConfig{MsgSize: 64, Duration: 50 * time.Millisecond},
		batch:        3,
	}
	// Reuse the fake submissions across batches. Each stage must finish all
	// three operations before the next stage starts.
	submissions := make([]orderedSubmission, cfg.batch)
	for i := range submissions {
		submissions[i].index = i
	}
	var step, batches int
	result := runRequestBatches(cfg, func([]byte) zlink.RequestSubmission {
		if step >= cfg.batch {
			t.Fatalf("submission at step %d", step)
		}
		submission := &submissions[step]
		step++
		return submission
	}, func(_ batchWindow, count int) {
		if step != cfg.batch || count != cfg.batch {
			t.Fatalf("receive/reply at step %d with %d requests", step, count)
		}
		step += count
	}, func(_ batchWindow, submission zlink.RequestSubmission) ([]*zlink.Message, error) {
		if index := submission.(*orderedSubmission).index; step != 2*cfg.batch+index {
			t.Fatalf("completion %d at step %d", index, step)
		}
		step++
		if step == 3*cfg.batch {
			step = 0
			batches++
			time.Sleep(time.Millisecond)
		}
		return nil, nil
	})
	if step != 0 || batches == 0 {
		t.Fatalf("finished %d batches, ended at step %d", batches, step)
	}
	if result.Valid || result.Count != 0 {
		t.Fatalf("REQREP without valid completions returned %+v", result)
	}
}

type pendingReply struct {
	zlink.RequestSubmission
	parts []*zlink.Message
}

type completionPollFunc func(time.Duration) (int, error)

func (poll completionPollFunc) Wait(_ []zlink.PollEvent, timeout time.Duration) (int, error) {
	return poll(timeout)
}

func (s *pendingReply) Reply(ctx context.Context) ([]*zlink.Message, error) {
	if s.parts != nil {
		return s.parts, nil
	}
	return nil, ctx.Err()
}

func TestCompleteRequestPollsWithExhaustedBudget(t *testing.T) {
	ready, cancel := context.WithCancel(context.Background())
	cancel()
	const finishTimeout = 200 * time.Millisecond
	window := batchWindow{
		end:   perfcommon.MonotonicNowNs() - finishTimeout.Nanoseconds(),
		stats: perfcommon.NewSingleStats(),
	}

	for _, tc := range []struct {
		name   string
		queued bool
	}{
		{"queued reply", true},
		{"no completion", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			submission := &pendingReply{}
			reply, err := zlink.NewMessage([]byte("reply"))
			if err != nil {
				t.Fatal(err)
			}
			defer reply.Close()
			polls := 0
			poll := completionPollFunc(func(wait time.Duration) (int, error) {
				polls++
				if polls != 1 || wait != 0 {
					t.Fatalf("poll %d waited %v, want exactly one nonblocking poll", polls, wait)
				}
				if tc.queued {
					submission.parts = []*zlink.Message{reply}
					return 1, nil
				}
				return 0, nil
			})
			completion := requestCompletion{poller: poll, ready: ready, finishTimeout: finishTimeout}
			parts, err := completion.reply(window, submission)
			if polls != 1 {
				t.Fatalf("performed %d polls, want 1", polls)
			}
			if tc.queued {
				if err != nil || len(parts) != 1 || parts[0] != reply {
					t.Fatalf("queued completion = %v, %v", parts, err)
				}
			} else if len(parts) != 0 || err == nil || err.Error() != "single batch completion timed out" {
				t.Fatalf("empty queue = %v, %v, want batch timeout", parts, err)
			}
		})
	}
}

func TestRunReqRepCompletesMalformedRequestsAndCountsValidReplies(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	cfg := benchmarkConfig{
		SingleConfig: perfcommon.SingleConfig{
			Pattern: "DEALER_ROUTER_REQREP", Transport: "inproc", MsgSize: 64, Duration: 200 * time.Millisecond,
		},
		batch:          2,
		sendTimeout:    singleSocketTimeoutMS * time.Millisecond,
		receiveTimeout: singleSocketTimeoutMS * time.Millisecond,
	}
	ctx, err := perfcommon.NewSingleContext()
	if err != nil {
		t.Fatal(err)
	}
	defer ctx.Close()
	dealer, err := ctx.DealerSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer dealer.Close()
	router, err := ctx.RouterSocket()
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	if err := dealer.SetRoutingID(senderID); err != nil {
		t.Fatal(err)
	}
	connectSockets(cfg, router, dealer, "receiver", router)

	malformed := true
	result := runReqRep(cfg, dealer, router, func() zlink.RequestOp {
		request := dealer.Request()
		malformed = !malformed
		if malformed {
			return request.Bytes(nil) // Add an extra application part.
		}
		return request
	})
	if !result.Valid || result.Count == 0 {
		t.Fatalf("no valid replies after malformed requests: %+v", result)
	}
}

func TestBoundedCompletionWaitStopsOnEmptyPoll(t *testing.T) {
	ready, cancel := context.WithCancel(context.Background())
	cancel()
	polls := 0
	poll := completionPollFunc(func(wait time.Duration) (int, error) {
		polls++
		if polls > 1 {
			t.Fatal("empty bounded poll repeated")
		}
		return 0, nil
	})
	c := requestCompletion{poller: poll, ready: ready, finishTimeout: time.Second}
	window := batchWindow{end: perfcommon.MonotonicNowNs(), stats: perfcommon.NewSingleStats()}
	if _, err := c.reply(window, &pendingReply{}); err == nil || polls != 1 {
		t.Fatalf("polls %d, err %v", polls, err)
	}
}

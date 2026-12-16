// SPDX-License-Identifier: MPL-2.0

package native

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"syscall"
	"testing"
	"time"
)

const requestWritableRegressionRuns = 5

func TestPublicRequestRetriesExactPacketAfterWritable(t *testing.T) {
	for run := 0; run < requestWritableRegressionRuns; run++ {
		t.Run(fmt.Sprintf("run-%d", run), func(t *testing.T) {
			testPublicRequestRetriesExactPacketAfterWritable(t, run)
		})
	}
}

func testPublicRequestRetriesExactPacketAfterWritable(t *testing.T, run int) {
	ctx, err := NewContext()
	if err != nil {
		t.Fatalf("NewContext() error = %v", err)
	}
	defer ctx.Close()
	if err := ctx.Options().SetAutoHwmEnabled(false); err != nil {
		t.Fatalf("SetAutoHwmEnabled(false) error = %v", err)
	}

	router, _ := ctx.RouterSocket()
	dealer, _ := ctx.DealerSocket()
	defer router.Close()
	defer dealer.Close()
	if err := dealer.SetSendHighWaterMark(1); err != nil {
		t.Fatalf("dealer SetSendHighWaterMark(1) error = %v", err)
	}
	if err := router.SetReceiveHighWaterMark(1); err != nil {
		t.Fatalf("router SetReceiveHighWaterMark(1) error = %v", err)
	}

	endpoint := fmt.Sprintf("inproc://go-request-writable-%p-%d", ctx, run)
	if err := router.Bind(endpoint); err != nil {
		t.Fatalf("Bind() error = %v", err)
	}
	if err := dealer.Connect(endpoint); err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	clientPoller, err := NewPoller()
	if err != nil {
		t.Fatalf("client NewPoller() error = %v", err)
	}
	defer clientPoller.Close()
	if err := clientPoller.AddSocket(dealer, PollOut|PollCompletion, 2); err != nil {
		t.Fatalf("client AddSocket(PollOut|PollCompletion) error = %v", err)
	}
	// The admitted prime exchange is the readiness barrier. Before the inproc
	// pipe attaches the prime waits for its WRITABLE, which the dealer's
	// completion owner delivers from Wait until the prime is admitted.
	clientEvents := make([]PollEvent, 1)
	primeDone := make(chan error, 1)
	go func() {
		primeDone <- submitNativeSend(context.Background(), dealer.Send().Bytes([]byte("route-prime")))
	}()
	for admitted := false; !admitted; {
		select {
		case err := <-primeDone:
			if err != nil {
				t.Fatalf("prime Submit() error = %v", err)
			}
			admitted = true
		default:
			if _, err := clientPoller.Wait(clientEvents, 10*time.Millisecond); err != nil {
				t.Fatalf("prime WRITABLE Wait() error = %v", err)
			}
		}
	}
	var prime Received
	if ok, err := router.Recv(&prime, RecvFlagsNone); err != nil || !ok {
		t.Fatalf("prime Recv() = (%v, %v), want (true, nil)", ok, err)
	}
	_ = prime.Close()

	serverPoller, err := NewPoller()
	if err != nil {
		t.Fatalf("server NewPoller() error = %v", err)
	}
	defer serverPoller.Close()
	if err := serverPoller.AddSocket(router, PollIn, 1); err != nil {
		t.Fatalf("server AddSocket(PollIn) error = %v", err)
	}
	requestPayloads := []string{"request-0"}
	requestResults := []chan requestTestResult{make(chan requestTestResult, 1)}
	firstSubmission, err := dealer.Request().Bytes([]byte(requestPayloads[0])).Timeout(5 * time.Second).Submit(context.Background())
	if err != nil {
		t.Fatalf("first request Submit() error = %v", err)
	}
	go func() {
		parts, err := firstSubmission.Reply(context.Background())
		requestResults[0] <- requestTestResult{parts: parts, err: err}
	}()
	if firstSubmission.Result() == SubmitBackpressured {
		deadline := time.Now().Add(5 * time.Second)
		for {
			readyContext, cancel := context.WithCancel(context.Background())
			cancel()
			admissionErr := firstSubmission.Admitted(readyContext)
			if admissionErr == nil {
				break
			}
			if !errors.Is(admissionErr, context.Canceled) {
				t.Fatalf("first request Admitted() error = %v", admissionErr)
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				t.Fatal("first request admission did not complete")
			}
			if _, err := clientPoller.Wait(clientEvents, remaining); err != nil {
				t.Fatalf("first request Poller.Wait() error = %v", err)
			}
		}
	}
	if err := firstSubmission.Admitted(context.Background()); err != nil {
		t.Fatalf("first request Admitted() error = %v", err)
	}
	if err := clientPoller.ModifySocket(dealer, PollOut|PollCompletion); err != nil {
		t.Fatalf("client ModifySocket(PollOut|PollCompletion) error = %v", err)
	}
	serverEvents := make([]PollEvent, 1)
	if n, err := serverPoller.Wait(serverEvents, 5*time.Second); err != nil || n != 1 || serverEvents[0].Revents&PollIn == 0 {
		t.Fatalf("first request readiness = (%d, %+v, %v)", n, serverEvents[0], err)
	}

	var entry *completionEntry
	for requestIndex := 1; requestIndex < 32; requestIndex++ {
		payload := fmt.Sprintf("request-%d", requestIndex)
		done := make(chan requestTestResult, 1)
		requestPayloads = append(requestPayloads, payload)
		requestResults = append(requestResults, done)
		submission, err := dealer.Request().Bytes([]byte(payload)).Timeout(5 * time.Second).Submit(context.Background())
		if err != nil {
			t.Fatalf("request %d Submit() error = %v", requestIndex, err)
		}
		go func() {
			parts, err := submission.Reply(context.Background())
			done <- requestTestResult{parts: parts, err: err}
		}()
		if submission.Result() == SubmitBackpressured {
			entry = submission.(*requestSubmission).entry
			break
		}
	}
	if entry == nil {
		t.Fatal("request HWM did not produce backpressure within 32 submissions")
	}

	waitToken := entry.state.Load().id

	if waitToken == 0 || entry.request == nil || entry.request.payload == nil {
		t.Fatalf("backpressured request state = (token %d, retry %v)", waitToken, entry.request)
	}
	lastPayload := []byte(requestPayloads[len(requestPayloads)-1])
	if len(entry.request.payload.owned) != 1 || !bytes.Equal(entry.request.payload.owned[0].Data(), lastPayload) {
		t.Fatal("managed request did not retain the exact logical packet")
	}

	writableSeen := false
	for requestIndex := 0; requestIndex+1 < len(requestPayloads); requestIndex++ {
		reply := fmt.Sprintf("reply-%d", requestIndex)
		serverReply(t, router, requestPayloads[requestIndex], reply)
		if n, err := clientPoller.Wait(clientEvents, 5*time.Second); err != nil || n != 1 {
			t.Fatalf("reply %d Wait() = (%d, %v)", requestIndex, n, err)
		}
		writableSeen = writableSeen || clientEvents[0].Revents&PollOut != 0
		assertRequestTestResult(t, <-requestResults[requestIndex], reply)
	}
	if !writableSeen {
		t.Fatal("peer drain did not surface the request WRITABLE as POLLOUT")
	}
	lastIndex := len(requestPayloads) - 1
	lastReply := fmt.Sprintf("reply-%d", lastIndex)
	serverReply(t, router, requestPayloads[lastIndex], lastReply)
	if n, err := clientPoller.Wait(clientEvents, 5*time.Second); err != nil || n != 1 || clientEvents[0].Revents&PollCompletion == 0 {
		t.Fatalf("retried reply Wait() = (%d, %+v, %v)", n, clientEvents[0], err)
	}
	assertRequestTestResult(t, <-requestResults[lastIndex], lastReply)
}

func TestPublicRequestConnectBeforeBindUsesWritable(t *testing.T) {
	for run := 0; run < requestWritableRegressionRuns; run++ {
		ctx, _ := NewContext()
		router, _ := ctx.RouterSocket()
		dealer, _ := ctx.DealerSocket()
		poller, _ := NewPoller()
		if err := poller.AddSocket(dealer, PollCompletion, 1); err != nil {
			t.Fatalf("AddSocket(PollCompletion) error = %v", err)
		}
		endpoint := fmt.Sprintf("inproc://go-request-connect-before-bind-%p-%d", ctx, run)
		if err := dealer.Connect(endpoint); err != nil {
			t.Fatalf("Connect() error = %v", err)
		}
		done := make(chan requestTestResult, 1)
		go submitTestRequest(dealer, []byte("before-bind"), done)
		waitForManagedRequestToken(t, dealer.socketCore.completion)
		if err := router.Bind(endpoint); err != nil {
			t.Fatalf("Bind() error = %v", err)
		}
		events := make([]PollEvent, 1)
		if _, err := poller.Wait(events, 5*time.Second); err != nil {
			t.Fatalf("WRITABLE Wait() error = %v", err)
		}
		serverReply(t, router, "before-bind", "after-bind")
		if _, err := poller.Wait(events, 5*time.Second); err != nil {
			t.Fatalf("reply Wait() error = %v", err)
		}
		assertRequestTestResult(t, <-done, "after-bind")
		_ = poller.Close()
		_ = dealer.Close()
		_ = router.Close()
		_ = ctx.Close()
	}
}

func TestPublicRequestCloseCleansWritableToken(t *testing.T) {
	for run := 0; run < requestWritableRegressionRuns; run++ {
		ctx, _ := NewContext()
		dealer, _ := ctx.DealerSocket()
		poller, _ := NewPoller()
		if err := poller.AddSocket(dealer, PollCompletion, 1); err != nil {
			t.Fatalf("AddSocket(PollCompletion) error = %v", err)
		}
		endpoint := fmt.Sprintf("inproc://go-request-close-token-%p-%d", ctx, run)
		if err := dealer.Connect(endpoint); err != nil {
			t.Fatalf("Connect() error = %v", err)
		}
		submission, err := dealer.Request().Bytes([]byte("close-token")).Timeout(5 * time.Second).Submit(context.Background())
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}
		if submission.Result() != SubmitBackpressured {
			t.Fatalf("Submit() result = %v, want SubmitBackpressured", submission.Result())
		}
		waitForManagedRequestToken(t, dealer.socketCore.completion)
		if err := dealer.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		admittedErr := submission.Admitted(context.Background())
		parts, replyErr := submission.Reply(context.Background())
		var admittedRequestErr *RequestError
		var replyRequestErr *RequestError
		if parts != nil || !errors.As(admittedErr, &admittedRequestErr) || admittedRequestErr.Result != RequestTerminated ||
			!errors.As(replyErr, &replyRequestErr) || replyRequestErr.Result != RequestTerminated {
			t.Fatalf("closed request = admitted %v, reply (%v, %v), want RequestTerminated", admittedErr, parts, replyErr)
		}
		if admittedErr != replyErr {
			t.Fatalf("admitted and reply errors are different objects: %p != %p", admittedRequestErr, replyRequestErr)
		}
		if !errors.Is(admittedErr, syscall.ESHUTDOWN) || !errors.Is(replyErr, syscall.ESHUTDOWN) {
			t.Fatalf("closed request errors = (%v, %v), want ESHUTDOWN", admittedErr, replyErr)
		}

		remaining := len(dealer.socketCore.completion.pending())

		if remaining != 0 {
			t.Fatalf("completion entries after close = %d, want 0", remaining)
		}
		_ = poller.Close()
		_ = ctx.Close()
	}
}

func TestPublicRequestAndSendWritableTokensCoexist(t *testing.T) {
	for run := 0; run < requestWritableRegressionRuns; run++ {
		ctx, _ := NewContext()
		router, _ := ctx.RouterSocket()
		dealer, _ := ctx.DealerSocket()
		poller, _ := NewPoller()
		if err := poller.AddSocket(dealer, PollCompletion, 1); err != nil {
			t.Fatalf("AddSocket(PollCompletion) error = %v", err)
		}
		endpoint := fmt.Sprintf("inproc://go-request-send-mixed-%p-%d", ctx, run)
		if err := dealer.Connect(endpoint); err != nil {
			t.Fatalf("Connect() error = %v", err)
		}

		requestDone := make(chan requestTestResult, 1)
		go submitTestRequest(dealer, []byte("mixed-request"), requestDone)
		sendDone := make(chan error, 1)
		go func() { sendDone <- submitNativeSend(context.Background(), dealer.Send().Bytes([]byte("mixed-send"))) }()
		requestEntry, requestToken := waitForManagedRequestToken(t, dealer.socketCore.completion)
		sendEntry, sendToken := waitForManagedSendToken(t, dealer.socketCore.completion)
		if requestEntry.handleKey == sendEntry.handleKey || requestToken == sendToken {
			t.Fatalf("mixed tokens alias: request=(%d,%d) send=(%d,%d)", requestEntry.handleKey, requestToken, sendEntry.handleKey, sendToken)
		}

		if err := router.Bind(endpoint); err != nil {
			t.Fatalf("Bind() error = %v", err)
		}
		events := make([]PollEvent, 1)
		if _, err := poller.Wait(events, 5*time.Second); err != nil {
			t.Fatalf("mixed WRITABLE Wait() error = %v", err)
		}
		seenRequest := false
		seenSend := false
		for receivedCount := 0; receivedCount < 2; receivedCount++ {
			var received Received
			if ok, err := router.Recv(&received, RecvFlagsNone); err != nil || !ok {
				t.Fatalf("mixed Recv() = (%v, %v)", ok, err)
			}
			part, err := received.SinglePartOrError()
			if err != nil {
				t.Fatalf("mixed SinglePartOrError() = %v", err)
			}
			switch string(part.Data()) {
			case "mixed-request":
				seenRequest = true
				if err := received.Reply().Message(testMessage(t, "mixed-reply")).Submit(context.Background()); err != nil {
					t.Fatalf("mixed Reply() error = %v", err)
				}
			case "mixed-send":
				seenSend = true
			default:
				t.Fatalf("unexpected mixed payload %q", part.Data())
			}
			_ = received.Close()
		}
		if !seenRequest || !seenSend {
			t.Fatalf("mixed delivery = request:%v send:%v", seenRequest, seenSend)
		}
		if _, err := poller.Wait(events, 5*time.Second); err != nil {
			t.Fatalf("mixed reply Wait() error = %v", err)
		}
		assertRequestTestResult(t, <-requestDone, "mixed-reply")
		if err := <-sendDone; err != nil {
			t.Fatalf("mixed send error = %v", err)
		}
		_ = poller.Close()
		_ = dealer.Close()
		_ = router.Close()
		_ = ctx.Close()
	}
}

type requestTestResult struct {
	parts []*Message
	err   error
}

func submitTestRequest(dealer *DealerSocket, payload []byte, done chan<- requestTestResult) {
	submission, err := dealer.Request().Bytes(payload).Timeout(5 * time.Second).Submit(context.Background())
	var parts []*Message
	if err == nil {
		parts, err = submission.Reply(context.Background())
	}
	done <- requestTestResult{parts: parts, err: err}
}

func waitForManagedRequestToken(t testing.TB, owner *completionOwner) (*completionEntry, uint64) {
	t.Helper()
	for attempt := 0; attempt < 100_000; attempt++ {
		var waiting *completionEntry

		for _, entry := range owner.pending() {
			if entry.kind == completionRequest && entry.state.Load().phase == waitingWritable && entry.request != nil {
				waiting = entry
				break
			}
		}
		if waiting != nil {

			published := waiting.state.Load().phase == waitingWritable
			token := waiting.state.Load().id

			if published && token != 0 {
				return waiting, token
			}
			runtime.Gosched()
			continue
		}

		runtime.Gosched()
	}
	t.Fatal("managed request did not reach a backpressured WRITABLE wait")
	return nil, 0
}

func serverReply(t testing.TB, router *RouterSocket, wantRequest, reply string) {
	t.Helper()
	var received Received
	if ok, err := router.Recv(&received, RecvFlagsNone); err != nil || !ok {
		t.Fatalf("server Recv() = (%v, %v)", ok, err)
	}
	defer received.Close()
	part, err := received.SinglePartOrError()
	if err != nil || string(part.Data()) != wantRequest {
		t.Fatalf("server request = (%q, %v), want %q", partData(part), err, wantRequest)
	}
	if err := received.Reply().Message(testMessage(t, reply)).Submit(context.Background()); err != nil {
		t.Fatalf("server Reply() error = %v", err)
	}
}

func assertRequestTestResult(t testing.TB, result requestTestResult, want string) {
	t.Helper()
	if result.err != nil {
		t.Fatalf("Request() error = %v", result.err)
	}
	defer MultipartClose(result.parts)
	if len(result.parts) != 1 || string(result.parts[0].Data()) != want {
		t.Fatalf("reply = %v, want %q", result.parts, want)
	}
}

func testMessage(t testing.TB, value string) *Message {
	t.Helper()
	message, err := NewMessage([]byte(value))
	if err != nil {
		t.Fatalf("NewMessage() error = %v", err)
	}
	return message
}

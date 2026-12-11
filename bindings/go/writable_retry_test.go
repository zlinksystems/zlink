package zlink_test

import (
	"bytes"
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
)

func TestPublicSendRetriesExactPacketAfterWritable(t *testing.T) {
	testPublicSendRetryAfterWritable(t, zlink.PollOut|zlink.PollCompletion)
}

func TestPollCompletionReportsWritableOnlyDrainProgress(t *testing.T) {
	testPublicSendRetryAfterWritable(t, zlink.PollCompletion)
}

func testPublicSendRetryAfterWritable(t *testing.T, interest zlink.PollEventFlag) {
	t.Helper()
	ctx := newContext(t)
	defer ctx.Close()
	if err := ctx.Options().SetAutoHwmEnabled(false); err != nil {
		t.Fatalf("SetAutoHwmEnabled(false) error = %v", err)
	}

	router, err := ctx.RouterSocket()
	if err != nil {
		t.Fatalf("RouterSocket() error = %v", err)
	}
	defer router.Close()
	dealer, err := ctx.DealerSocket()
	if err != nil {
		t.Fatalf("DealerSocket() error = %v", err)
	}
	defer dealer.Close()
	if err := router.SetLinger(0); err != nil {
		t.Fatalf("router SetLinger(0) error = %v", err)
	}
	if err := dealer.SetLinger(0); err != nil {
		t.Fatalf("dealer SetLinger(0) error = %v", err)
	}
	if err := router.SetSendHighWaterMark(1); err != nil {
		t.Fatalf("router SetSendHighWaterMark(1) error = %v", err)
	}
	if err := dealer.SetReceiveHighWaterMark(1); err != nil {
		t.Fatalf("dealer SetReceiveHighWaterMark(1) error = %v", err)
	}

	dealerRID := zlink.NewRoutingID([]byte("go-public-writable-peer"))
	if err := dealer.SetRoutingID(dealerRID); err != nil {
		t.Fatalf("dealer SetRoutingID() error = %v", err)
	}
	endpoint := inprocEndpoint("public-writable-retry")
	if err := router.Bind(endpoint); err != nil {
		t.Fatalf("router Bind() error = %v", err)
	}
	if err := dealer.Connect(endpoint); err != nil {
		t.Fatalf("dealer Connect() error = %v", err)
	}

	// This blocking exchange is the route-adoption barrier; no scheduling
	// delay is needed before the routed send.
	primeSubmission, err := dealer.Send().Bytes([]byte("route-prime")).Submit(context.Background())
	if err != nil {
		t.Fatalf("dealer prime Submit() error = %v", err)
	}
	if err := primeSubmission.Admitted(context.Background()); err != nil {
		t.Fatalf("dealer prime Admitted() error = %v", err)
	}
	var prime zlink.Received
	if ok, err := router.Recv(&prime, zlink.RecvFlagsNone); err != nil || !ok {
		t.Fatalf("router prime Recv() = (%v, %v), want (true, nil)", ok, err)
	}
	if !prime.RoutingID().Equal(dealerRID) {
		t.Fatalf("prime routing id = %v, want %v", prime.RoutingID(), dealerRID)
	}
	_ = prime.Close()

	filler := bytes.Repeat([]byte{'f'}, 64)
	fillerSubmission, err := router.SendTo(dealerRID).Bytes(filler).Submit(context.Background())
	if err != nil {
		t.Fatalf("HWM filler Submit() error = %v", err)
	}
	if err := fillerSubmission.Admitted(context.Background()); err != nil {
		t.Fatalf("HWM filler Admitted() error = %v", err)
	}

	poller, err := zlink.NewPoller()
	if err != nil {
		t.Fatalf("NewPoller() error = %v", err)
	}
	defer poller.Close()
	const pollSlot = uintptr(91)
	if err := poller.AddSocket(router, interest, pollSlot); err != nil {
		t.Fatalf("AddSocket(%#x) error = %v", interest, err)
	}

	retryPayload := bytes.Repeat([]byte{'r'}, 64)
	retrySubmission, err := router.SendTo(dealerRID).Bytes(retryPayload).Submit(context.Background())
	if err != nil {
		t.Fatalf("backpressured Submit() error = %v", err)
	}
	if retrySubmission.Result() != zlink.SubmitBackpressured {
		t.Fatalf("backpressured Submit() result = %v", retrySubmission.Result())
	}
	pendingCtx, cancelPending := context.WithCancel(context.Background())
	cancelPending()
	if err := retrySubmission.Admitted(pendingCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Admitted() before peer drain error = %v, want context.Canceled", err)
	}

	events := make([]zlink.PollEvent, 1)
	if n, err := poller.Wait(events, 0); err != nil || n != 0 {
		t.Fatalf("Wait() before peer drain = (%d, %v), want (0, nil)", n, err)
	}

	assertReceivedPayload(t, dealer, filler)
	n, err := poller.Wait(events, routeWaitLimit)
	if err != nil {
		t.Fatalf("Wait() after peer drain error = %v", err)
	}
	if n != 1 || events[0].Slot != pollSlot || events[0].Revents&interest != interest {
		t.Fatalf("Wait() after peer drain = (%d, %+v), want one event for slot %d with flags %#x", n, events[0], pollSlot, interest)
	}

	if err := retrySubmission.Admitted(context.Background()); err != nil {
		t.Fatalf("retried Admitted() error = %v", err)
	}
	assertReceivedPayload(t, dealer, retryPayload)
	var duplicate zlink.Received
	if ok, err := dealer.Recv(&duplicate, zlink.RecvFlagsDontWait); err != nil || ok {
		t.Fatalf("Recv(DontWait) after exact retry = (%v, %v), want no duplicate", ok, err)
	}
}

func TestPublicBackpressuredSendReportsRouteRemoval(t *testing.T) {
	ctx := newContext(t)
	defer ctx.Close()
	if err := ctx.Options().SetAutoHwmEnabled(false); err != nil {
		t.Fatalf("SetAutoHwmEnabled(false) error = %v", err)
	}

	router, _ := ctx.RouterSocket()
	dealer, _ := ctx.DealerSocket()
	defer router.Close()
	defer dealer.Close()
	if err := router.SetLinger(0); err != nil {
		t.Fatalf("router SetLinger(0) error = %v", err)
	}
	if err := dealer.SetLinger(0); err != nil {
		t.Fatalf("dealer SetLinger(0) error = %v", err)
	}
	if err := router.SetSendHighWaterMark(1); err != nil {
		t.Fatalf("router SetSendHighWaterMark(1) error = %v", err)
	}
	if err := dealer.SetReceiveHighWaterMark(1); err != nil {
		t.Fatalf("dealer SetReceiveHighWaterMark(1) error = %v", err)
	}

	dealerRID := zlink.NewRoutingID([]byte("go-public-terminal-peer"))
	if err := dealer.SetRoutingID(dealerRID); err != nil {
		t.Fatalf("dealer SetRoutingID() error = %v", err)
	}
	endpoint := inprocEndpoint("public-writable-terminal")
	if err := router.Bind(endpoint); err != nil {
		t.Fatalf("router Bind() error = %v", err)
	}
	if err := dealer.Connect(endpoint); err != nil {
		t.Fatalf("dealer Connect() error = %v", err)
	}
	primeSubmission, err := dealer.Send().Bytes([]byte("route-prime")).Submit(context.Background())
	if err != nil {
		t.Fatalf("dealer prime Submit() error = %v", err)
	}
	if err := primeSubmission.Admitted(context.Background()); err != nil {
		t.Fatalf("dealer prime Admitted() error = %v", err)
	}
	var prime zlink.Received
	if ok, err := router.Recv(&prime, zlink.RecvFlagsNone); err != nil || !ok {
		t.Fatalf("router prime Recv() = (%v, %v), want (true, nil)", ok, err)
	}
	_ = prime.Close()
	fillerSubmission, err := router.SendTo(dealerRID).Bytes(bytes.Repeat([]byte{'f'}, 64)).Submit(context.Background())
	if err != nil {
		t.Fatalf("HWM filler Submit() error = %v", err)
	}
	if err := fillerSubmission.Admitted(context.Background()); err != nil {
		t.Fatalf("HWM filler Admitted() error = %v", err)
	}
	poller, err := zlink.NewPoller()
	if err != nil {
		t.Fatal(err)
	}
	defer poller.Close()
	if err := poller.AddSocket(router, zlink.PollOut|zlink.PollCompletion, 1); err != nil {
		t.Fatalf("AddSocket(PollCompletion) error = %v", err)
	}

	retrySubmission, err := router.SendTo(dealerRID).Bytes([]byte("must-not-send")).Submit(context.Background())
	if err != nil {
		t.Fatalf("backpressured Submit() error = %v", err)
	}
	if retrySubmission.Result() != zlink.SubmitBackpressured {
		t.Fatalf("backpressured Submit() result = %v", retrySubmission.Result())
	}
	if err := router.DisconnectRID(dealerRID); err != nil {
		t.Fatalf("DisconnectRID() error = %v", err)
	}
	events := make([]zlink.PollEvent, 1)
	if _, err := poller.Wait(events, 5*time.Second); err != nil {
		t.Fatalf("terminal completion Wait() error = %v", err)
	}

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelWait()
	err = retrySubmission.Admitted(waitCtx)
	var submitErr *zlink.SubmitError
	if !errors.As(err, &submitErr) || submitErr.Result != zlink.SubmitNotFound {
		t.Fatalf("terminal send error = %v, want SubmitNotFound", err)
	}
	if !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("terminal send error = %v, want ENOENT", err)
	}
}

func TestDisconnectRIDReturnsConnectNotFoundAfterPeerRemoval(t *testing.T) {
	ctx := newContext(t)
	defer ctx.Close()

	router, err := ctx.RouterSocket()
	if err != nil {
		t.Fatalf("RouterSocket() error = %v", err)
	}
	defer router.Close()
	dealer, err := ctx.DealerSocket()
	if err != nil {
		t.Fatalf("DealerSocket() error = %v", err)
	}
	defer dealer.Close()

	dealerRID := zlink.NewRoutingID([]byte("go-disconnect-result-peer"))
	if err := dealer.SetRoutingID(dealerRID); err != nil {
		t.Fatalf("dealer SetRoutingID() error = %v", err)
	}
	endpoint := inprocEndpoint("disconnect-rid-result")
	if err := router.Bind(endpoint); err != nil {
		t.Fatalf("router Bind() error = %v", err)
	}
	if err := dealer.Connect(endpoint); err != nil {
		t.Fatalf("dealer Connect() error = %v", err)
	}

	prime, err := dealer.Send().Bytes([]byte("route-prime")).Submit(context.Background())
	if err != nil {
		t.Fatalf("dealer prime Submit() error = %v", err)
	}
	if err := prime.Admitted(context.Background()); err != nil {
		t.Fatalf("dealer prime Admitted() error = %v", err)
	}
	var received zlink.Received
	if ok, err := router.Recv(&received, zlink.RecvFlagsNone); err != nil || !ok {
		t.Fatalf("router prime Recv() = (%v, %v), want (true, nil)", ok, err)
	}
	defer received.Close()
	peerRID := received.RoutingID()
	if !peerRID.Equal(dealerRID) {
		t.Fatalf("prime routing id = %v, want %v", peerRID, dealerRID)
	}
	monitor, err := zlink.OpenSocketMonitor(router, zlink.MonitorEventDisconnected)
	if err != nil {
		t.Fatalf("OpenSocketMonitor(DISCONNECTED) error = %v", err)
	}
	defer monitor.Close()

	if err := router.DisconnectRID(peerRID); err != nil {
		t.Fatalf("DisconnectRID() for connected peer error = %v", err)
	}
	event := waitForMonitorEvent(t, monitor, routeWaitLimit)
	if !event.IsDisconnected() || !event.HasRoutingID() || !event.RoutingID.Equal(peerRID) {
		t.Fatalf("DISCONNECTED event = %#v, want peer %v", event, peerRID)
	}
	err = router.DisconnectRID(peerRID)
	var connectErr *zlink.ConnectError
	if !errors.As(err, &connectErr) {
		t.Fatalf("second DisconnectRID() error = %v, want *ConnectError", err)
	}
	if connectErr.Result != zlink.ConnectNotFound || connectErr.Code() != 605 {
		t.Fatalf("second DisconnectRID() result = %v (code %d), want ConnectNotFound (605)",
			connectErr.Result, connectErr.Code())
	}
}

func TestOwnerlessBackpressuredSendFailsFast(t *testing.T) {
	ctx := newContext(t)
	defer ctx.Close()
	if err := ctx.Options().SetAutoHwmEnabled(false); err != nil {
		t.Fatalf("SetAutoHwmEnabled(false) error = %v", err)
	}

	dealer, _ := ctx.DealerSocket()
	router, _ := ctx.RouterSocket()
	defer dealer.Close()
	defer router.Close()
	if err := dealer.SetLinger(0); err != nil {
		t.Fatalf("dealer SetLinger(0) error = %v", err)
	}
	if err := router.SetLinger(0); err != nil {
		t.Fatalf("router SetLinger(0) error = %v", err)
	}
	if err := dealer.SetSendHighWaterMark(1); err != nil {
		t.Fatalf("dealer SetSendHighWaterMark(1) error = %v", err)
	}
	if err := router.SetReceiveHighWaterMark(1); err != nil {
		t.Fatalf("router SetReceiveHighWaterMark(1) error = %v", err)
	}

	endpoint := inprocEndpoint("ownerless-backpressure")
	if err := router.Bind(endpoint); err != nil {
		t.Fatalf("router Bind() error = %v", err)
	}
	if err := dealer.Connect(endpoint); err != nil {
		t.Fatalf("dealer Connect() error = %v", err)
	}
	setupCompletions := startCompletionPoller(t, ctx, dealer)

	prime, err := dealer.Send().Bytes([]byte("route-prime")).Submit(context.Background())
	if err != nil {
		t.Fatalf("prime Submit() error = %v", err)
	}
	if err := prime.Admitted(context.Background()); err != nil {
		t.Fatalf("prime Admitted() error = %v", err)
	}
	var received zlink.Received
	if ok, err := router.Recv(&received, zlink.RecvFlagsNone); err != nil || !ok {
		t.Fatalf("prime Recv() = (%v, %v), want (true, nil)", ok, err)
	}
	_ = received.Close()

	filler, err := dealer.Send().Bytes([]byte("fill-hwm")).Submit(context.Background())
	if err != nil {
		t.Fatalf("filler Submit() error = %v", err)
	}
	if err := filler.Admitted(context.Background()); err != nil {
		t.Fatalf("filler Admitted() error = %v", err)
	}
	setupCompletions.close(t)
	message := newMessage(t, "ownerless-send")
	defer message.Close()

	submission, err := dealer.Send().Message(message).Submit(context.Background())
	var submitErr *zlink.SubmitError
	if submission != nil || !errors.As(err, &submitErr) || submitErr.Result != zlink.SubmitInvalidState {
		t.Fatalf("ownerless backpressured Submit() = (%v, %v), want SubmitInvalidState", submission, err)
	}
	if got := string(message.Data()); got != "ownerless-send" {
		t.Fatalf("ownerless backpressured send consumed message = %q", got)
	}
}

func assertReceivedPayload(t testing.TB, socket *zlink.DealerSocket, want []byte) {
	t.Helper()
	var received zlink.Received
	if ok, err := socket.Recv(&received, zlink.RecvFlagsNone); err != nil || !ok {
		t.Fatalf("dealer Recv() = (%v, %v), want (true, nil)", ok, err)
	}
	defer received.Close()
	part, err := received.SinglePartOrError()
	if err != nil || !bytes.Equal(part.Data(), want) {
		t.Fatalf("received payload = (%q, %v), want %q", partDataForTest(part), err, want)
	}
}

func partDataForTest(part *zlink.Message) []byte {
	if part == nil {
		return nil
	}
	return part.Data()
}

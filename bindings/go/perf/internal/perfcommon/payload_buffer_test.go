package perfcommon

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	zlink "zlink.systems/zlink"
)

func TestActiveMeasurementCopiesStampedPayload(t *testing.T) {
	payload := bytes.Repeat([]byte{'a'}, 80)
	const sequence = 42
	sender, receiver := measurementTestPair(t)
	StampActivePayload(payload, sequence)
	sendTestMeasurement(t, sender.Send(), payload)
	message := receiveTestMeasurement(t, receiver).Parts()[0]

	got := message.Data()
	if len(got) != len(payload) {
		t.Fatalf("message length = %d, want %d", len(got), len(payload))
	}
	header, ok := DecodeMetricHeader(got)
	if !ok || header.Phase != PhaseActive || header.Sequence != sequence || int(header.MsgSize) != len(payload) {
		t.Fatalf("message header = %+v, valid=%v", header, ok)
	}
	if !bytes.Equal(got[MetricHeaderSize:], payload[MetricHeaderSize:]) {
		t.Fatalf("message padding = %q, want prefilled bytes %q", got[MetricHeaderSize:], payload[MetricHeaderSize:])
	}
}

func TestWindowMeasurementCopiesStampedPayload(t *testing.T) {
	payload := bytes.Repeat([]byte{'a'}, 80)
	sender, receiver := measurementTestPair(t)
	StampWindowPayload(payload, time.Now().Add(-time.Second))
	sendTestMeasurement(t, sender.Send(), payload)
	message := receiveTestMeasurement(t, receiver).Parts()[0]

	got := message.Data()
	if len(got) != len(payload) {
		t.Fatalf("message length = %d, want %d", len(got), len(payload))
	}
	header, ok := DecodeMetricHeader(got)
	if !ok || header.Phase != PhaseActive {
		t.Fatalf("message header = %+v, valid=%v", header, ok)
	}
	if !bytes.Equal(got[MetricHeaderSize:], payload[MetricHeaderSize:]) {
		t.Fatalf("message padding differs from prefilled payload")
	}
}

func TestActiveMeasurementReturnsIndependentCopies(t *testing.T) {
	payload := bytes.Repeat([]byte{'a'}, 80)
	sender, receiver := measurementTestPair(t)
	StampActivePayload(payload, 1)
	sendTestMeasurement(t, sender.Send(), payload)
	StampActivePayload(payload, 2)
	sendTestMeasurement(t, sender.Send(), payload)
	first := receiveTestMeasurement(t, receiver).Parts()[0]
	second := receiveTestMeasurement(t, receiver).Parts()[0]

	first.Data()[MetricHeaderSize] = 'x'
	if second.Data()[MetricHeaderSize] != 'a' {
		t.Fatal("messages share payload storage")
	}
	if payload[MetricHeaderSize] != 'a' {
		t.Fatal("message shares storage with reusable sender buffer")
	}
}

func TestMeasurementSendWire(t *testing.T) {
	sender, receiver := measurementTestPair(t)
	payload := PrepareMeasurementPayload(64)
	StampPayloadPhaseAtSequence(payload, PhaseActive, 0x1716151413121110, 0x0807060504030201)
	want := append([]byte{
		0x4b, 0x4e, 0x4c, 0x5a, 1, 0, 0, 0, 1, 64, 0, 0, 0,
		1, 2, 3, 4, 5, 6, 7, 8, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
	}, bytes.Repeat([]byte{'a'}, 35)...)
	sendTestMeasurement(t, sender.Send(), payload)
	clear(payload)

	received := receiveTestMeasurement(t, receiver)
	parts := received.Parts()
	wantParts := 2
	if os.Getenv("PERF_PART_COUNT") == "1" {
		wantParts = 1
	}
	if len(parts) != wantParts {
		t.Fatalf("wire part count = %d, want %d", len(parts), wantParts)
	}
	if !bytes.Equal(parts[0].Data(), want) {
		t.Fatalf("wire payload = %x, want %x", parts[0].Data(), want)
	}
	if len(parts) == 2 && len(parts[1].Data()) != 0 {
		t.Fatalf("wire tail = %x, want empty", parts[1].Data())
	}
}

func measurementTestPair(t *testing.T) (*zlink.PairSocket, *zlink.PairSocket) {
	t.Helper()
	ctx, err := NewSingleContext()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ctx.Close() })
	sender, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sender.Close() })
	receiver, err := ctx.PairSocket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = receiver.Close() })
	const endpoint = "inproc://measurement-wire"
	if err := receiver.Bind(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := sender.Connect(endpoint); err != nil {
		t.Fatal(err)
	}
	if err := receiver.SetReceiveTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	return sender, receiver
}

func sendTestMeasurement(t *testing.T, op zlink.SendOp, payload []byte) {
	t.Helper()
	submission, err := MeasurementParts(op, payload).Submit(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if submission.Result() != zlink.SubmitOK {
		t.Fatalf("send result = %v, want SubmitOK", submission.Result())
	}
}

func receiveTestMeasurement(t *testing.T, receiver *zlink.PairSocket) *zlink.Received {
	t.Helper()
	received := &zlink.Received{}
	t.Cleanup(func() { _ = received.Close() })
	ok, err := receiver.Recv(received, zlink.RecvFlagsNone)
	if err != nil || !ok {
		t.Fatalf("receive measurement = %v, %v", ok, err)
	}
	return received
}

package perfcommon

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync/atomic"

	zlink "zlink.systems/zlink"
)

const (
	MetricMagic      uint32 = 0x5A4C4E4B
	MetricHeaderSize        = 29
	MetricRunID      uint32 = 1
	PhaseWarmup      uint8  = 0
	PhaseActive      uint8  = 1
	PhaseCooldown    uint8  = 2
	PhaseLatency     uint8  = 3
)

var metricSequence uint64

// Read once because this helper is on every measured-message path.
var measurementParts = func() int {
	if os.Getenv("PERF_PART_COUNT") == "1" {
		return 1
	}
	return 2
}()

// MeasurementPartCount controls the benchmark wire shape.  STREAM owns its
// own packet framing and does not call these helpers.
func MeasurementPartCount() int {
	return measurementParts
}

// MeasurementParts appends an already stamped payload and the benchmark tail.
func MeasurementParts[S interface{ Bytes([]byte) S }](op interface{ Bytes([]byte) S }, payload []byte) S {
	submit := op.Bytes(payload)
	if MeasurementPartCount() == 2 {
		submit = submit.Bytes(nil)
	}
	return submit
}

// ReplyMeasurement echoes the validated request parts through the reply token.
func ReplyMeasurement(received *zlink.Received) error {
	parts := received.Parts()
	reply := received.Reply().Message(parts[0])
	for _, part := range parts[1:] {
		reply = reply.Message(part)
	}
	return reply.Submit(context.Background())
}

func AdmitSubmission(poller *zlink.Poller, events []zlink.PollEvent, submission zlink.SendSubmission) error {
	if submission == nil {
		return fmt.Errorf("send returned no submission")
	}
	if submission.Result() == zlink.SubmitOK {
		return nil
	}
	if submission.Result() != zlink.SubmitBackpressured {
		return fmt.Errorf("send returned submit result %d", submission.Result())
	}
	readyContext, cancelReady := context.WithCancel(context.Background())
	cancelReady()
	for {
		err := submission.Admitted(readyContext)
		if !errors.Is(err, context.Canceled) {
			return err
		}
		if _, err := poller.Wait(events, -1); err != nil {
			return err
		}
	}
}

func SubmitSend(poller *zlink.Poller, events []zlink.PollEvent, submit zlink.SendSubmitOp) error {
	submission, err := submit.Submit(context.Background())
	if err != nil {
		return err
	}
	return AdmitSubmission(poller, events, submission)
}

func MeasurementPayload(parts []*zlink.Message) (*zlink.Message, error) {
	if len(parts) != MeasurementPartCount() {
		return nil, fmt.Errorf("expected %d benchmark parts, got %d", MeasurementPartCount(), len(parts))
	}
	if MeasurementPartCount() == 2 && (parts[1] == nil || len(parts[1].Data()) != 0) {
		return nil, fmt.Errorf("benchmark trailing part must be empty")
	}
	return parts[0], nil
}

func StampPayload(payload []byte) {
	StampPayloadPhase(payload, PhaseActive)
}

func StampActivePayload(payload []byte, sequence uint64) {
	StampPayloadPhaseAtSequence(payload, PhaseActive, MonotonicNowNs(), sequence)
}

func StampProbePayload(payload []byte) {
	StampPayloadPhase(payload, PhaseWarmup)
}

func StampCooldownPayload(payload []byte) {
	StampPayloadPhase(payload, PhaseCooldown)
}

func StampPayloadPhase(payload []byte, phase uint8) {
	StampPayloadPhaseAt(payload, phase, MonotonicNowNs())
}

func StampPayloadPhaseAt(payload []byte, phase uint8, nowNs int64) {
	StampPayloadPhaseAtSequence(payload, phase, nowNs, NextMetricSequence())
}

func NextMetricSequence() uint64 {
	return atomic.AddUint64(&metricSequence, 1)
}

func StampPayloadPhaseAtSequence(payload []byte, phase uint8, nowNs int64, sequence uint64) {
	stampMetricHeader(payload, len(payload), phase, nowNs, sequence)
}

func StampPhaseMarker(payload []byte, msgSize int, phase uint8) {
	stampMetricHeader(payload, msgSize, phase, 0, 0)
}

func stampMetricHeader(payload []byte, msgSize int, phase uint8, nowNs int64, sequence uint64) {
	if len(payload) < MetricHeaderSize {
		Must(&invalidMetricPayloadError{Size: len(payload)})
	}
	binary.LittleEndian.PutUint32(payload[0:4], MetricMagic)
	binary.LittleEndian.PutUint32(payload[4:8], MetricRunID)
	payload[8] = phase
	binary.LittleEndian.PutUint32(payload[9:13], uint32(msgSize))
	binary.LittleEndian.PutUint64(payload[13:21], sequence)
	binary.LittleEndian.PutUint64(payload[21:29], uint64(nowNs))
}

type MetricHeader struct {
	Magic    uint32
	RunID    uint32
	Phase    uint8
	MsgSize  uint32
	Sequence uint64
	SentTsNs int64
}

func DecodeMetricHeader(data []byte) (MetricHeader, bool) {
	if len(data) < MetricHeaderSize {
		return MetricHeader{}, false
	}
	return MetricHeader{
		Magic:    binary.LittleEndian.Uint32(data[0:4]),
		RunID:    binary.LittleEndian.Uint32(data[4:8]),
		Phase:    data[8],
		MsgSize:  binary.LittleEndian.Uint32(data[9:13]),
		Sequence: binary.LittleEndian.Uint64(data[13:21]),
		SentTsNs: int64(binary.LittleEndian.Uint64(data[21:29])),
	}, true
}

func validHeaderPhase(header MetricHeader, expectedMsgSize int, phase uint8) bool {
	return header.Magic == MetricMagic &&
		header.RunID == MetricRunID &&
		header.Phase == phase &&
		int(header.MsgSize) == expectedMsgSize
}

func SentTimestampNsFromBytesPhase(data []byte, expectedMsgSize int, phase uint8) (int64, bool) {
	if len(data) != max(expectedMsgSize, MetricHeaderSize) {
		return 0, false
	}
	header, ok := DecodeMetricHeader(data)
	if !ok || !validHeaderPhase(header, expectedMsgSize, phase) {
		return 0, false
	}
	return header.SentTsNs, true
}

func HasMetricHeaderPhase(data []byte, expectedMsgSize int, phase uint8) bool {
	header, ok := DecodeMetricHeader(data)
	return ok && validHeaderPhase(header, expectedMsgSize, phase)
}

func SentTimestampNsFromMessagePhase(part *zlink.Message, expectedMsgSize int, phase uint8) (int64, bool) {
	if part == nil {
		return 0, false
	}
	return SentTimestampNsFromBytesPhase(part.Data(), expectedMsgSize, phase)
}

func LatencyNsFromMessageAt(part *zlink.Message, expectedMsgSize int, phase uint8, nowNs int64) (float64, bool) {
	sentTsNs, ok := SentTimestampNsFromMessagePhase(part, expectedMsgSize, phase)
	if !ok {
		return 0, false
	}
	if nowNs < sentTsNs {
		return 0, false
	}
	return float64(nowNs - sentTsNs), true
}

func LatencyNsFromBytesAt(payload []byte, expectedMsgSize int, phase uint8, nowNs int64) (float64, bool) {
	sentTsNs, ok := SentTimestampNsFromBytesPhase(payload, expectedMsgSize, phase)
	if !ok {
		return 0, false
	}
	if nowNs < sentTsNs {
		return 0, false
	}
	return float64(nowNs - sentTsNs), true
}

func percentile(values []float64, pct float64) float64 {
	if len(values) == 0 {
		return 0
	}
	if pct <= 0 {
		return values[0]
	}
	if pct >= 100 {
		return values[len(values)-1]
	}
	position := (pct / 100.0) * float64(len(values)-1)
	lower := int(position)
	upper := lower + 1
	if upper >= len(values) {
		return values[lower]
	}
	fraction := position - float64(lower)
	return values[lower] + (values[upper]-values[lower])*fraction
}

type invalidMetricPayloadError struct {
	Size int
}

func (e *invalidMetricPayloadError) Error() string {
	return "perf payload must be >= 29 bytes"
}

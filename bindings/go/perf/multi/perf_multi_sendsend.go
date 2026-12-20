package main

import (
	"fmt"
	"time"

	zlink "zlink.systems/zlink"
	"zlink.systems/zlink/perf/internal/perfcommon"
)

type multiEchoSocket interface {
	zlink.SocketTarget
	Recv(*zlink.Received, zlink.RecvFlags) (bool, error)
}

func replyTurn(replies *int) bool {
	*replies++
	if *replies < maxBurstPerSender {
		return false
	}
	*replies = 0
	return true
}

func expectedPhase(schedule *multiSchedule) uint8 {
	if schedule != nil {
		return perfcommon.PhaseLatency
	}
	return perfcommon.PhaseActive
}

func runMultiEcho(cfg multiConfig, sockets []multiEchoSocket, send func(int, []byte) (zlink.SendSubmission, error)) perfcommon.Result {
	payload := perfcommon.PreparePayload(cfg.msgSize)
	run := func(window perfcommon.BenchmarkWindow, schedule *multiSchedule) (uint64, uint64, perfcommon.Result) {
		poller, err := zlink.NewPoller()
		perfcommon.Must(err)
		defer poller.Close()
		events := make([]zlink.PollEvent, len(sockets))
		for i, socket := range sockets {
			perfcommon.Must(poller.AddSocket(socket, perfcommon.ZLinkPollIn|zlink.PollCompletion, uintptr(i)))
		}
		stats := perfcommon.NewMultiStats()
		payloads := make([][]byte, len(sockets))
		for index := range payloads {
			payloads[index] = payload
			if cfg.transport == "tcp" {
				payloads[index] = append([]byte(nil), payload...)
			}
		}
		phase := expectedPhase(schedule)
		var sequence uint64
		pending := make([]int, len(sockets))

		submit := func(index int) (zlink.SendSubmission, error) {
			sequence++
			payload := payloads[index]
			perfcommon.StampPayloadPhaseAtSequence(payload, phase, perfcommon.MonotonicNowNs(), sequence)
			pending[index]++
			return send(index, payload)
		}

		var pacedReceived uint64
		progress := func(wait time.Duration, submitDue func() error) error {
			n, err := poller.Wait(events, wait)
			if err != nil && !perfcommon.IsTransient(err) {
				return err
			}
			replies := 0
			for _, event := range events[:n] {
				if event.Revents&perfcommon.ZLinkPollIn == 0 || int(event.Slot) >= len(sockets) {
					continue
				}
				var received zlink.Received
				for {
					ok, err := sockets[event.Slot].Recv(&received, zlink.RecvFlagsDontWait)
					if err != nil && !perfcommon.IsTransient(err) {
						return err
					}
					if !ok || err != nil {
						break
					}
					part, err := perfcommon.MeasurementPayload(received.Parts())
					if err != nil {
						_ = received.Close()
						return err
					}
					if _, token := received.ReplyToken(); token || (cfg.pattern == "DEALER_ROUTER_SENDSEND" && received.HasRoutingID()) {
						_ = received.Close()
						return fmt.Errorf("invalid echo metadata")
					}
					header, valid := perfcommon.DecodeMetricHeader(part.Data())
					if valid && header.Magic == perfcommon.MetricMagic && header.RunID == perfcommon.MetricRunID && header.Phase == phase && header.MsgSize == uint32(cfg.msgSize) {
						if pending[event.Slot] == 0 {
							_ = received.Close()
							return fmt.Errorf("unexpected echo on socket %d", event.Slot)
						}
						pending[event.Slot]--
						if phase == perfcommon.PhaseDrainFence {
							_ = received.Close()
							continue
						}
						now := perfcommon.MonotonicNowNs()
						if schedule == nil {
							if now < window.StopAtNs {
								stats.AddCount()
							}
						} else if recordLatency(stats, header, now, window, 2) {
							pacedReceived++
						}
					}
					_ = received.Close()
					if schedule != nil && replyTurn(&replies) {
						if err := submitDue(); err != nil {
							return err
						}
					}
				}
			}
			return nil
		}
		hasEchoes := func() bool {
			for _, n := range pending {
				if n > 0 {
					return true
				}
			}
			return false
		}
		finish := func(coordinator *multiSendTurnCoordinator) error {
			deadline := window.StopAt.Add(phaseDrainLimit)
			if schedule != nil {
				deadline = time.Now().Add(max(multiSendDrainTimeout(), 3*window.StopAt.Sub(window.ActiveAt)))
			}
			if err := coordinator.drain(deadline, cfg.pattern, progress, hasEchoes); err != nil || schedule != nil {
				return err
			}
			phase = perfcommon.PhaseDrainFence
			for index := range sockets {
				if !time.Now().Before(deadline) {
					return fmt.Errorf("%s drain fence deadline expired before socket %d", cfg.pattern, index)
				}
				if err := coordinator.submitOne(index, submit); err != nil {
					return err
				}
			}
			if err := coordinator.drain(deadline, cfg.pattern+" fence", progress, hasEchoes); err != nil {
				return err
			}
			if !time.Now().Before(deadline) {
				return fmt.Errorf("%s drain fence deadline expired", cfg.pattern)
			}
			return nil
		}
		accepted, err := runMultiSendTurns(len(sockets), window, schedule, cfg.pattern, submit, progress, finish)
		perfcommon.Must(err)
		return accepted, pacedReceived, stats.Snapshot(cfg.duration, cfg.msgSize)
	}

	activeSends, _, active := run(activeDeadline(cfg.duration), nil)
	if active.Count == 0 {
		return active
	}
	window := activeDeadline(settle + multiLatencyDuration(cfg.duration))
	schedule := newMultiSchedule(window.ActiveAt, active.Count, cfg.duration)
	_, pacedReceived, paced := run(window, schedule)
	schedule.print(cfg, activeSends, active.Count, pacedReceived)
	paced.Throughput, paced.Bandwidth = active.Throughput, active.Bandwidth
	return paced
}

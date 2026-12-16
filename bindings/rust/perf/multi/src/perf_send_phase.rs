use super::{
    ConcurrentTasks, HEADER_SIZE, LatencyStats, MultiArgs, PHASE_ACTIVE, PHASE_LATENCY,
    PHASE_WARMUP, SETTLE_NS, Schedule, SenderRotation, decode_phase, encode_header,
    is_valid_message, message_payload, now_ns, record_measurement_receive, reply_turn, wait_ms,
};
use zlink::{Message, POLLIN, PollEvent, Poller, Received, SendSubmission, SubmitResult};

pub struct SendPhase<'a> {
    pub end: u64,
    pub echo: bool,
    pub schedule: Option<&'a mut Schedule>,
}

impl SendPhase<'_> {
    fn submit_due(&self, now: u64) -> bool {
        now < self.end && self.schedule.as_ref().is_none_or(|s| s.due(now))
    }

    fn phase(&self, now: u64) -> u8 {
        match &self.schedule {
            None => PHASE_ACTIVE,
            Some(schedule) if now < schedule.epoch + SETTLE_NS => PHASE_WARMUP,
            Some(_) => PHASE_LATENCY,
        }
    }
}

pub fn run_send_phase(
    args: &MultiArgs,
    poller: &Poller,
    slots: usize,
    drain_ns: u64,
    mut phase: SendPhase<'_>,
    mut submit: impl FnMut(usize, Message) -> SendSubmission,
    mut receive: impl FnMut(usize, &mut Received) -> bool,
    stats: &mut LatencyStats,
) -> (u64, u64) {
    let mut tasks = ConcurrentTasks::new(slots);
    let mut events = vec![PollEvent::default(); slots.max(1)];
    let mut received = Received::empty();
    let mut accepted = 0;
    let mut sequence = 0;
    let mut rotation = SenderRotation::default();
    let mut outstanding = vec![0u64; slots];
    let drain_end = phase.end + drain_ns;
    let end = phase.end;
    let paced = phase.schedule.is_some();
    let sample_start = phase
        .schedule
        .as_ref()
        .map(|schedule| schedule.epoch + SETTLE_NS);
    let mut paced_received = 0;
    let mut payload = vec![0u8; args.msg_size.max(HEADER_SIZE)];
    let mut advance = |phase: &mut SendPhase<'_>, outstanding: &mut [u64], send: bool| {
        let mut admitted = |slot: usize, phase: &mut SendPhase<'_>| {
            let now = now_ns();
            if phase.echo {
                outstanding[slot] += 1;
            }
            if let Some(schedule) = &mut phase.schedule {
                schedule.admit(now);
            } else if now < end {
                accepted += 1;
            }
        };
        let mut progress = false;
        let mut visited = 0;
        if tasks.any_pending() && (phase.submit_due(now_ns()) || now_ns() >= end) {
            tasks.poll_ready_while(|slot, result: Result<(), zlink::SubmitError>| {
                result.expect("send admission");
                admitted(slot, phase);
                progress = true;
                phase.submit_due(now_ns()) || now_ns() >= end
            });
        }
        while send && visited < slots {
            let now = now_ns();
            if !phase.submit_due(now) {
                break;
            }
            let slot = rotation.slot;
            if rotation.can_submit() && !tasks.is_pending(slot) {
                sequence += 1;
                encode_header(
                    &mut payload,
                    phase.phase(now),
                    args.msg_size as u32,
                    sequence,
                );
                let message = Message::try_from(payload.as_slice()).expect("message");
                let submission = submit(slot, message);
                if submission.result == SubmitResult::Backpressured {
                    tasks.insert(slot, submission.admitted);
                } else {
                    rotation.submitted();
                    progress = true;
                    admitted(slot, phase);
                }
            } else {
                rotation.advance(slots);
                visited += 1;
            }
        }
        (progress, tasks.any_pending())
    };

    loop {
        let (progress, pending) = advance(&mut phase, &mut outstanding, true);
        let now = now_ns();
        if now >= end && !pending && outstanding.iter().all(|&n| n == 0) {
            break;
        }
        assert!(now < drain_end, "send or echo drain timed out");
        let next = if now >= end {
            drain_end
        } else if let Some(schedule) = &phase.schedule {
            if schedule.due(now) {
                end
            } else {
                end.min(schedule.next())
            }
        } else {
            end
        };
        let wait = if progress { 0 } else { wait_ms(now, next) };
        let count = poller.wait(&mut events, wait).expect("poller wait");
        if pending && count > 0 {
            // Poller::wait can complete admissions and return their echoes together.
            advance(&mut phase, &mut outstanding, false);
        }
        let mut replies = 0;
        for event in &events[..count] {
            if event.revents & POLLIN == 0 || event.slot >= slots {
                continue;
            }
            loop {
                if !receive(event.slot, &mut received) {
                    break;
                }
                let now = now_ns();
                assert!(now < drain_end, "reply drain timed out");
                let data = message_payload(received.parts());
                assert!(!data.is_empty(), "invalid echo parts");
                let expected = if paced {
                    matches!(decode_phase(data), PHASE_LATENCY | PHASE_WARMUP)
                } else {
                    decode_phase(data) == PHASE_ACTIVE
                };
                if !expected || !is_valid_message(data, args.msg_size) {
                    continue;
                }
                let pending = &mut outstanding[event.slot];
                *pending = pending.checked_sub(1).expect("unexpected echo");
                paced_received += u64::from(record_measurement_receive(
                    data,
                    args.msg_size,
                    now,
                    end,
                    sample_start,
                    2.0,
                    stats,
                ));
                if paced && reply_turn(&mut replies) {
                    advance(&mut phase, &mut outstanding, true);
                }
            }
        }
    }
    (accepted, paced_received)
}

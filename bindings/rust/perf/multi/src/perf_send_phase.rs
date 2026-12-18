use super::{
    ConcurrentTasks, HEADER_SIZE, LatencyStats, MultiArgs, PHASE_ACTIVE, PHASE_DRAIN_FENCE,
    PHASE_LATENCY, ReceivePath, SETTLE_NS, Schedule, SenderRotation, encode_header_at,
    is_drain_fence, message_payload, now_ns, one_way_phase, record_measurement_receive, reply_turn,
    wait_ms,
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
            Some(schedule) if !self.echo => one_way_phase(now, schedule.epoch),
            Some(_) => PHASE_LATENCY,
        }
    }
}

enum SendTurn {
    Drain,
    Measure,
    Fence,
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
    let active_echo = phase.echo && !paced;
    let mut fencing = false;
    let sample_start = phase
        .schedule
        .as_ref()
        .map(|schedule| schedule.epoch + SETTLE_NS);
    let mut paced_received = 0;
    let mut payload = vec![0u8; args.msg_size.max(HEADER_SIZE)];
    let mut advance = |phase: &mut SendPhase<'_>, outstanding: &mut [u64], turn: SendTurn| {
        let submit_fences = matches!(turn, SendTurn::Fence);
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
        while !matches!(turn, SendTurn::Drain) && visited < slots {
            let now = now_ns();
            if submit_fences {
                assert!(now < drain_end, "echo fence drain timed out");
            } else if !phase.submit_due(now) {
                break;
            }
            let slot = if submit_fences {
                visited
            } else {
                rotation.slot
            };
            if submit_fences || (rotation.can_submit() && !tasks.is_pending(slot)) {
                sequence += 1;
                encode_header_at(
                    &mut payload,
                    if submit_fences {
                        PHASE_DRAIN_FENCE
                    } else {
                        phase.phase(now)
                    },
                    args.msg_size as u32,
                    sequence,
                    now,
                );
                let message = Message::try_from(payload.as_slice()).expect("message");
                let submission = submit(slot, message);
                if submission.result == SubmitResult::Backpressured {
                    tasks.insert(slot, submission.admitted);
                } else {
                    if !submit_fences {
                        rotation.submitted();
                    }
                    progress = true;
                    admitted(slot, phase);
                }
            } else {
                rotation.advance(slots);
                visited += 1;
            }
            if submit_fences {
                visited += 1;
            }
        }
        (progress, tasks.any_pending())
    };

    loop {
        let (mut progress, mut pending) = advance(&mut phase, &mut outstanding, SendTurn::Measure);
        let now = now_ns();
        if now >= end && !pending && outstanding.iter().all(|&n| n == 0) {
            if !active_echo || fencing {
                assert!(!fencing || now < drain_end, "echo fence drain timed out");
                break;
            }
            // Use the same admission and echo drain for one fence per connection.
            fencing = true;
            (progress, pending) = advance(&mut phase, &mut outstanding, SendTurn::Fence);
        }
        assert!(now < drain_end, "send or echo drain timed out");
        let next = if now >= end {
            drain_end
        } else if let Some(schedule) = &phase.schedule {
            if phase.echo && schedule.due(now) {
                end
            } else {
                end.min(schedule.next())
            }
        } else {
            end
        };
        let wait = if progress && (phase.echo || !paced) {
            0
        } else {
            wait_ms(now, next)
        };
        let count = poller.wait(&mut events, wait).expect("poller wait");
        if pending && count > 0 {
            // Poller::wait can complete admissions and return their echoes together.
            advance(&mut phase, &mut outstanding, SendTurn::Drain);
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
                let matched = if fencing {
                    assert!(
                        is_drain_fence(data, args.msg_size),
                        "invalid echo fence reply"
                    );
                    Some(false)
                } else {
                    record_measurement_receive(
                        data,
                        args.msg_size,
                        now,
                        end,
                        sample_start,
                        ReceivePath::Echo,
                        stats,
                    )
                };
                if let Some(in_window) = matched {
                    let pending = &mut outstanding[event.slot];
                    *pending = pending.checked_sub(1).expect("unexpected echo");
                    paced_received += u64::from(in_window);
                }
                if paced && reply_turn(&mut replies) {
                    advance(&mut phase, &mut outstanding, SendTurn::Measure);
                }
            }
        }
    }
    (accepted, paced_received)
}

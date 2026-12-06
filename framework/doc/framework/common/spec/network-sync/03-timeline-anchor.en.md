---
title: "Timeline anchor"
---

[Network sync table of contents](README.en.md) · [Previous: 02. Time synchronization](02-time-synchronization.en.md) · [Next: 04. Tick loop](04-tick-loop.en.md)

# Timeline anchor

> This document defines the reference point (anchor) that the match Spot puts in snapshots and pongs, and the rule by which the client uses it to estimate the tick the server is currently executing. [Time synchronization](02-time-synchronization.en.md) owns RTT measurement.

> Items marked "(proposal)" are the parts that the interface redesign changes, and they are not implemented yet. Content without the mark is the same as the current implementation.

## 1. Anchor

Every snapshot and pong contains one anchor (`Anchor`). [wire v1](../../../../../../plugins/network-sync/protocol/README.md) owns the field names and notation, and the following is the meaning of each field.

- `match_id`: The identifier of the match Spot.
- `epoch`: The generation of the match time axis. It is 1 when the match starts and increases by 1 each time the server realigns the time axis.
- `tick`: The number of the last tick the server finished executing at the moment the anchor was built. It is 0 right after a generation starts.
- `tick_us`: The time one tick represents. The unit is microseconds, and it is `⌈1,000,000 / ticks per second⌉`. When the tick rate does not divide 1 second evenly, it is the rounded-up value.
- `since_tick_us`: The time that has elapsed from the logical start time of that tick to the time the anchor is built and sent. The unit is microseconds.
- `snapshot_us` (decided: 07:52 recommended decision, optional field; the wire rule is set by the wire-owning document [wire v1](../../../../../../plugins/network-sync/protocol/README.md); proposal, together with the wire document revision): The interval at which the server sends snapshots. The unit is microseconds, and it is `⌈1,000,000 / snapshots per second⌉`. The client uses this value to decide the interpolation delay and the hold time ([Prediction and rollback §3](06-prediction-and-rollback.en.md#3-interpolation)). If the anchor does not have this field (an anchor sent by a server that does not know the field), the client uses 50 milliseconds. The tick interval is already announced by `tick_us`, so no field for the tick rate is added.

## 2. Logical start time of a tick

- The origin of the match time axis is one per generation (epoch). The first origin is the time the match was created, and when the server realigns the time axis, that time becomes the new origin. The logical start time of tick `n` is the time that is `n × (clock frequency / ticks per second)`, rounded up to clock units, after the origin.
- The logical start time is not the time the tick was actually executed. Even if the server falls behind and executes late, the logical start time does not change.
- The logical start time is the time in the clock's representable units that equals or immediately follows the ideal tick boundary. The interval between `tick_us` and the logical start times can differ, because `tick_us` is rounded up. The client uses only `tick_us`, and the server uses only the logical start time.

## 3. Anchor acceptance and epoch transition

The client accepts only an anchor that satisfies all of the following. It ignores a packet that does not satisfy them as a whole.

- `match_id` equals the current match.
- It does not yet know the `epoch`, or the `epoch` of the anchor is greater than the known value, or the `epoch` is the same and `tick_us` is the same.

In addition to the conditions above, a pong and `input_feedback` must pass the sample conditions of [Time synchronization §4](02-time-synchronization.en.md#4-rtt-samples) to take effect. The anchor of a snapshot is used for epoch transition and snapshot storage once it passes the conditions above, regardless of the sample conditions.

When the `epoch` of an accepted anchor differs from the known value, the client rebuilds the time axis from the start. At this point it clears the sent ping and input records, the RTT samples, the snapshots, the prediction record and the last prediction snapshot tick, the last action number, the last sent target tick, the ready state, the input margin adjustment state, and the resynchronization-needed flag, resets the jitter to 0, and changes `tick_us` and `snapshot_us` (when present) to the values of the anchor. It sends the next ping immediately.

## 4. Server tick estimation

The client estimates the tick the server is currently executing as a fractional number.

- When an anchor is accepted once, the observed tick is `tick + (since_tick_us + downlink delay) / tick_us`. The downlink delay is the value defined in [Time synchronization §6](02-time-synchronization.en.md#6-reference-rtt-and-delay-estimation).
- For the first sample, the estimated tick is set to the observed tick. If an estimate already exists, the estimated tick moves by only 1/4 of the difference between the current estimated tick and the observed tick, clamped between −1 tick and 1 tick.
- The estimated tick at `now` is obtained by adding the elapsed time from the last update of the estimate to `now`, divided by `tick_us`.

The anchor is used each time an RTT sample is produced. A pong or snapshot that carries an anchor but whose sample was discarded is not used for the estimate.

## 5. Undecided

- `tick_us` is a rounded-up integer and the tick boundary is a rounded-up clock unit, so the two differ. Whether the difference accumulates in the client estimate, and whether to unify the definition into one, are not decided.
- Wire rule for `snapshot_us` (optional field): wire v1 makes every defined field required and ignores unknown fields. The omittable field and the definition of `snapshot_us` are written as a proposal in the wire-owning document [wire v1](../../../../../../plugins/network-sync/protocol/README.md), and this document follows it. Because unknown fields are ignored, an old client accepts an anchor that carries this field as is. When a new client receives an anchor without this field (from an old server), it uses 50 milliseconds. Whether to ignore an anchor with a different `snapshot_us` in the same `epoch`, as is done for `tick_us`, is not decided.

## 6. Verification requirements

This section is verified with only the wire v1 snapshots and pongs and the public surface of the client.

**Anchor fields**
- When the tick rate is 30 per second, `tick_us` is 33,334.
- The `epoch` of the first anchor right after the match starts is 1.
- The first anchor after the server realigns the time axis has an `epoch` greater by 1 and a `tick` of 0.

**Acceptance**
- A packet with an anchor of a different `match_id` is not reflected in samples or snapshots.
- An anchor with an `epoch` smaller than the known one is ignored.
- An anchor with a different `tick_us` in the same `epoch` is ignored.
- When a snapshot of a greater `epoch` is received, the previously stored snapshots and RTT samples are cleared, and only the received snapshot remains on the new time axis. The ready state arises only after one sample and two snapshots accumulate again.

**Snapshot interval (decided: 07:52 recommended decision; adding the wire field is a proposal, together with the wire document revision)**
- When the anchor has `snapshot_us`, the client decides the interpolation delay with that value, and when it does not, it uses 50 milliseconds.
- When snapshots per second is 20, `snapshot_us` is 50,000.

**Server tick estimation**
- At the first sample, the estimated tick is `tick + (since_tick_us + downlink delay) / tick_us`.
- From the second sample, the estimated tick moves at most 1/4 tick at a time.

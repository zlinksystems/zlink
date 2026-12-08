---
title: "Time synchronization"
---

[Network sync table of contents](README.en.md) · [Previous: 01. Scope and architecture](01-scope-and-architecture.en.md) · [Next: 03. Timeline anchor](03-timeline-anchor.en.md)

# Time synchronization

> This document defines how the match Spot and the client measure the round-trip time (RTT) between them, and how delay and jitter are estimated from that value. [Timeline anchor](03-timeline-anchor.en.md) owns the correspondence between server ticks and client time.

## 1. Measurement targets and times

- Every time is a value counted in microseconds by the monotonic clock of each side. Calculations use only the difference between two times measured on the same clock. The clock values of the client and the Spot are not compared with each other.
- Measurement runs over inputs and snapshots, and over ping and pong when there is no input. The Framework transport contract does not change.
- The measured path includes the relay from the session to the Actor and the wait time in the Spot handler queue. This time is not subtracted from the RTT. Only the time the server holds a packet between receiving it and sending the response is subtracted as `hold_us`.

## 2. Wire fields used for measurement

[wire v1](../../../../../../plugins/network-sync/protocol/README.md) owns the field names and notation. This section defines only the meaning of the fields used for measurement.

- Input (`Input`): `t1_us` is the time the client sent the input, and `target_tick` is the tick to which the input applies.
- ping (`Ping`): `probe_id` is a number the client assigns, and `t1_us` is the send time.
- pong (`Pong`): It returns `probe_id` and `t1_us` as received, and `hold_us` holds the time from when the Spot received the ping to when it built the pong. It also carries the anchor `anchor`.
- `input_feedback` of the snapshot: It carries the `target_tick`, `t1_us`, `hold_us` (the time from receiving the input to sending the snapshot), `arrival_margin_us`, and `disposition` of the last input the server received.

## 3. Spot response rules

- The Spot sends a pong only when the `match_id` of the ping equals its own match and the receiver of the sending Actor is registered.
- The Spot does not send a pong when a snapshot to send is pending or when the transmission acknowledgment of the previous packet sent to the same receiver has not finished. In this case the client's next probe replaces the sample.
- When it receives an input, the server puts `arrival_margin_us` (the arrival time subtracted from the logical start time of that input's tick) and `disposition` in the `input_feedback` of the next snapshot. If the logical start time of the tick has passed or equals the arrival time when the input arrives (`arrival_margin_us` is 0 or less), the server reports it as `Late`. [Input and snapshot](05-input-and-snapshot.en.md) owns the values and the decision of `disposition`.

## 4. RTT samples

- The client remembers up to 256 `(kind, number, t1)` entries for the inputs and pings it sent. The number of an input is `target_tick`, and the number of a ping is `probe_id`.
- When the client receives a pong or `input_feedback`, it calls the current time `now` and computes `RTT = now − t1 − hold_us`.
- It checks the conditions below in order and discards the sample if any one applies.
  - `now < t1`
  - `now − t1` is 2,000,000 microseconds or more
  - The same kind, number, and `t1` are not in the remembered records
  - `now − t1 ≤ hold_us`
- When the third condition passes and a record is found, that record and every record sent before it can no longer be reused. The same applies when the sample is discarded because of the fourth condition.
- `input_feedback` can be a sample whatever the `disposition` is.
- To accept a sample, the `anchor.match_id` of the pong and the snapshot must equal the current match. [Timeline anchor](03-timeline-anchor.en.md#3-anchor-acceptance-and-epoch-transition) owns the epoch condition.

## 5. probe interval

- Each time an input is sent, the next ping time is pushed to the `t1_us` of that input plus 500,000 microseconds. While inputs flow, no ping is sent.
- The initial value of the next ping time is 0. Right after joining a match and right after rebuilding the timeline from the start, the ping is sent immediately. A ping is sent when the current time is at or after the next ping time. After sending, the next ping time is 250,000 microseconds later if there is no sample at all, and 500,000 microseconds later if there is one.

## 6. Reference RTT and delay estimation

- The client keeps up to the 32 most recent samples. It uses only the samples received within 30,000,000 microseconds (30 seconds) of the `now` of the new sample.
- The reference RTT is the median of the smaller half (`⌈count / 2⌉` samples) of those samples sorted by RTT in ascending order. When the number in the half is even, it is the average of the middle two values.
- The downlink delay is half of the reference RTT.
- Jitter is 0 when the first sample arrives, and is updated for each later sample as `jitter += (|this RTT − previous RTT| − jitter) / 4`.

## 7. Ready state

- The client is not ready until it has at least one RTT sample and at least two stored snapshots. A snapshot whose tick number does not increase over the previous snapshot and a snapshot that is not of the current match and epoch are not counted. Before ready, it does not send inputs and does not interpolate.
- When the epoch changes or the connection reattaches, the samples and jitter are cleared and the client returns to not ready. [Timeline anchor](03-timeline-anchor.en.md#3-anchor-acceptance-and-epoch-transition) and [Reconnect](08-reconnect.en.md) own the detailed conditions.

## 8. Undecided

- How many pings to send right after joining, before samples accumulate, is not decided. For now, the client sends one every 250,000 microseconds while there is no sample.

## 9. Verification requirements

This section is verified with only the wire v1 packets and the public surface of the client.

**RTT samples**
- When a pong arrives that returns `t1` and `hold_us` unchanged, `RTT = now − t1 − hold_us` becomes a sample.
- A pong whose `t1` differs from the sent record or is not in the records does not add a sample.
- An echo received 2 seconds or more after sending does not add a sample.
- When `hold_us` is `now − t1` or more, no sample is added.
- When the echo of the same record is received twice, the second does not add a sample.

**Reference RTT**
- When the sample RTTs are 100, 200, 300, and 400 microseconds in order, the reference RTT is 150. It is the median of the smaller half.
- A sample older than 30 seconds does not enter the reference RTT.

**probe interval**
- While there is no sample, pings go out at 250,000-microsecond intervals, and once a sample exists they go out at 500,000-microsecond intervals.
- While inputs are being sent, no ping goes out.

**Spot response**
- A ping with a different `match_id` gets no pong.
- A ping received while a snapshot is pending gets no pong.

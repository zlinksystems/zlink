---
title: "Lag compensation"
---

[Network sync table of contents](README.en.md) · [Previous: 06. Prediction and rollback](06-prediction-and-rollback.en.md) · [Next: 08. Reconnect](08-reconnect.en.md)

# Lag compensation

> This document defines the rules by which the server validates the display time (view) that the client sends in a one-shot action, and the record that returns the past state at the validated time to the game. The game defines which validation it performs.

## 1. Display time

When the client sends a one-shot action, it puts in `view` the display time that was drawn on screen at the moment of the action.

- `view` is `from_tick`, `to_tick`, and `fraction_q16`. The screen was drawn by interpolating between the two snapshots `from_tick` and `to_tick`, and the ratio between them is `fraction_q16 / 65536`.
- `from_tick` must be smaller than `to_tick`. `fraction_q16` is 0 to 65,535. The client multiplies the ratio by 65,536, rounds down, and clamps to between 0 and 65,535. If the ratio is 1, it sends 65,535. [wire v1](../../../../../../plugins/network-sync/protocol/README.md) defines the notation.
- For each action, the client keeps the display time that was drawn at the moment it called `Fire` as that action's own `view` and puts it in the action. An action that is resent because it did not reach the server uses the `view` and `action_id` kept the first time. The server skips only actions with an already accepted `action_id` and processes new actions in the same packet. (decided: owner 09:06 · PM 09:08) Actions in one input packet can have different `view` values. A `Fire` called before ready, or when the two snapshots to draw are not of different ticks, is sent without `view`. The wire already has a `view` per action (`actions[].view`, optional), so there is no wire change ([wire v1](../../../../../../plugins/network-sync/protocol/README.md)).
- If a value of `view` is outside the field range or `from_tick` is `to_tick` or more, the server does not accept that packet.

## 2. Server validation

For each action that has `view`, the server decides the following and passes it to the game. It does not use the time the client sent. It uses only the server clock, tick numbers, and the record of snapshots the server sent.

**Evidence**
- The server records the tick and send time of the snapshots it sent for each receiver. It keeps the record for `200 milliseconds + allowed interpolation delay` and discards older records.
- The server builds RTT samples. Only when the snapshot that the `view.to_tick` of an action the client sent points to is one actually sent to this receiver in this epoch, and is greater than the snapshot tick of the previous sample, does it use `action packet arrival time − send time of that snapshot` as a sample. Without actions there is no sample. Lag compensation applies only to actions, so actions are the only place a sample is needed. If it is less than 0, it is set to 0. Only the tick of a sent record the server still keeps becomes a sample. A repeat of the same tick does not add a sample. Only samples within 200 milliseconds are used, and the smallest among them is the minimum RTT the server measured.
- The default allowed interpolation delay is 3 times the snapshot interval. It is an internal value the game cannot change ([Public interface §3](11-public-interface.en.md#3-server-match-options)).

**Acceptance conditions**

Let `A` be the server's last executed tick at the time the action arrived. If all of the following are satisfied, the result is `Accepted` and the `view` is passed to the game as is.

- There is at least one RTT sample the server measured.
- Both `from_tick` and `to_tick` are ticks of snapshots actually sent to this receiver.
- Both `from_tick` and `to_tick` are smaller than `A`.
- The ratio is 0 or more and less than 1.
- `from_tick + (to_tick − from_tick) × ratio` is at least `max(A − 200 milliseconds × ticks per second, A − minimum RTT × ticks per second − allowed interpolation delay × ticks per second)`.

The same formula applies when snapshots are at least two ticks apart. For example, `from_tick=100`, `to_tick=104`, and ratio `0.5` yield time 102.

**Failure policy**

If any acceptance condition is not satisfied, it follows the failure policy the game chose with the option `RewindFailure` ([Public interface §3](11-public-interface.en.md#3-server-match-options)). The default is `Current`.

- `Reject`: The result is `Rejected`. The time is `A`, with ratio 0.
- `Current`: The result is `Current`. The time is `A`, with ratio 0. The game decides with the current state.
- `Clamp`: The result is `Clamped`, with the time clamped to the possible span. The start of the span is `max(tick of the oldest record, ⌈the lower bound above⌉)`, and the end is `min(A − 1, the tick of the most recently sent snapshot)`. The time is the value of `from_tick + (to_tick − from_tick) × ratio` clamped into this span, and the two ticks of the result are the round-down and round-up of that time. For an integer tick, the two ticks are the same and the ratio is 0. If the span is empty, the result is `Current`. If there is no RTT sample or no sent record, the result is `Clamped` with `A` and ratio 0.

An action without `view` is not validated and has no validation result.

## 3. Past state record

The game can implement `INetworkSyncRewindable<TRewind>` on the match Spot and provide `CaptureRewind()`, which returns the state for each tick.

- Each time the server executes a tick, it stores the state of that tick with `CaptureRewind()`. The number of ticks kept is `⌈(200 milliseconds + allowed interpolation delay) × ticks per second⌉ + 1`. Older ticks are overwritten in the same slot.
- The game queries the record with `TryGetRewound` of the action (if `T` differs from the configured `TRewind`, the call throws `InvalidOperationException` (decided: PM ruling 2026-12-07). The validation result is visible as `NetworkSyncAction.Validation`; for the relation see [Public interface §4.2](11-public-interface.en.md#42-rewind-query)). Only when the result is `Accepted` or `Clamped` and the records of both `from_tick` and `to_tick` exist does it return the two states and the ratio. Otherwise the query fails.
- When the time axis is realigned, all records are cleared.
- The game must include in the value `CaptureRewind()` returns any object that affects validation, such as a moving wall or door. The server does not decide which objects those are.

## 4. Limits

- The maximum time that can be rewound is 200 milliseconds. The game cannot change it.
- The period over which RTT samples are used is 200 milliseconds. The value equals the rewind limit, but they are different rules.

## 5. Undecided

- How the game changes the maximum rewind time and the sample period is not decided.

## 6. Verification requirements

This section is verified with only the input packets of wire v1, the options (`NetworkSyncOptions`) of the server plugin, and the validation result query.

**Display time**
- An input that carries a `view` whose `from_tick` is `to_tick` or more is not accepted.
- An input packet with no actions does not carry `view`.

**Acceptance conditions**
- With no RTT sample, the acceptance conditions are not satisfied.
- A `view` that points to a tick the server never sent does not satisfy the acceptance conditions.
- When the ratio is 1, the acceptance conditions are not satisfied.
- When the time is more than 200 milliseconds in the past from `A`, the acceptance conditions are not satisfied.

**Failure policy**
- In the default setting, an action that does not satisfy the acceptance conditions is `Current`.
- When `Reject` is chosen, the same action is `Rejected`.
- When `Clamp` is chosen, it is `Clamped` clamped into the span, and with no sample it is `Clamped` at the current tick.

**Record**
- A query with a `Current` or `Rejected` result fails.
- When both ticks of an `Accepted` result are in the record, the two states and the ratio come out.
- A query with an `Accepted` result that points to a tick older than the record length fails.
- After the time axis is realigned, a query of a previous tick fails.

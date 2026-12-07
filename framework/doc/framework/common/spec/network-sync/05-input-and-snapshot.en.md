---
title: "Input and snapshot"
---

[Network sync table of contents](README.en.md) · [Previous: 04. Tick loop](04-tick-loop.en.md) · [Next: 06. Prediction and rollback](06-prediction-and-rollback.en.md)

# Input and snapshot

> This document defines the processing rules for the input the client sends to the server and the snapshot the server sends to the client. [wire v1](../../../../../../plugins/network-sync/protocol/README.md) owns the field names and notation, and this document defines only the meaning of the fields and the behavior of the server and client.

> Items marked "(proposal)" are the parts that the interface redesign changes, and they are not implemented yet. Content without the mark is the same as the current implementation.

## 1. Two kinds of input

One input packet (`NetworkSyncInputV1`) carries two things.

- Held input (`input`): The player's input state to apply at the target tick (`target_tick`). On a tick with no input, the previous value can be held.
- One-shot actions (`actions`): A list of actions that must execute only once, such as firing. The previous value is not held. Each action has an `action_id`.

The input packet also contains the current `match_id` and `epoch`, the time `t1_us` the client sent it, and the tick number `last_snapshot_tick` of the last snapshot received (which can be absent). A full resynchronization request sets this field to `null` ([Delta snapshot §5](12-delta-snapshot.ko.md#5-client-적용과-복구)).

## 2. Accepting input

When the server receives an input packet, it checks in the following order. If an earlier check catches the packet, the later checks are not run.

1. If the byte length of the packet is 0 or exceeds 4,096 bytes, the server drops the packet without forwarding it to the Spot. It does not respond either.
2. If `match_id` differs from this match, the result is `WrongMatch`.
3. If `epoch` differs from the server's current epoch, the result is `WrongEpoch`.
4. If the receiver of the sending Actor is not registered, the server drops the input and does not respond.
5. If `target_tick` is 0 or less, the result is `InvalidTick`.
6. If the same Actor sent 120 inputs within the last 1 second, the result is `RateLimited`. An input that arrived exactly 1 second ago is not counted. This count also includes inputs judged `Late` or `TooFarAhead` in the checks below.
7. If the target tick of the input has already started or equals the current time (the time remaining until the logical start time is 0 or less), the result is `Late`. [Overload and late actions](09-overload-and-late-actions.en.md) owns the details.
8. If the target tick is ahead of the server's last executed tick by more than one second's worth (as many ticks as ticks per second), the result is `TooFarAhead`.
9. If the same Actor already has an input for the same target tick, the result is `DuplicateTick`.
10. An action whose `action_id` was already accepted is skipped by itself. New `action_id` actions and the input in the same packet continue to be processed. If an `action_id` in the packet is not greater than that of the preceding action, the result is `DuplicateAction` and the whole input is not accepted. (decided: owner 09:06 · PM 09:08)
11. If the input passes all of the above, the result is `Accepted`. The server puts the input and actions that were not skipped in the pending list of that tick (decided: owner 09:06 · PM 09:08).

The server remembers only the largest `action_id` it has accepted. The actions in one input packet must be in increasing number order.

The wire carries only the following four results (`disposition`).

- `Accepted`: `Accepted`
- `Late`: `Late`
- `DuplicateTick`, `DuplicateAction`: `Duplicate`
- The rest (`WrongMatch`, `WrongEpoch`, `InvalidTick`, `RateLimited`, `TooFarAhead`): `Rejected`

A size check failure (`InvalidSize`) also corresponds to `Rejected` on the wire, but in the server plugin it is filtered out at step 1 and does not appear.

Inside the server, the result of accepting an input is one of eleven values (`InputDisposition`): `Accepted`, `WrongMatch`, `WrongEpoch`, `UnknownActor`, `InvalidSize`, `RateLimited`, `InvalidTick`, `TooFarAhead`, `Late`, `DuplicateTick`, and `DuplicateAction`. `UnknownActor`, which is not in the list above, is the result when the tick core receives an input from an Actor that is not in the match, and it corresponds to `Rejected` on the wire. The server plugin drops the input of an Actor without a receiver at step 4, so this result does not appear.

## 3. Deciding the input used for a tick

When the server executes a tick, it decides one input for each player.

- If an input was accepted for that tick, it uses that input and its actions.
- If not, and there is a tick at which an input was last applied and its difference from the current tick is within the hold time, it reuses that last input. The hold time is the option `InputHold`, which defaults to 150 milliseconds. In ticks it is `⌈InputHold / length of one tick⌉` (proposal; today it is a fixed 5 ticks). At 30 ticks per second, `⌈150 milliseconds / 33.33 milliseconds⌉ = 5` ticks, which is the same as today, and at 60 ticks per second it is 9 ticks.
- Otherwise, it uses the value that the game's missing-input callback (`MissingInput`) builds. The game does not have to implement this callback, and if it does not, `default(TInput)` is used (proposal; today it is `GetMissingInput` and must be implemented).

An input decided without an accepted input is a substitute input. The server does not record a tick that used a substitute input as the last applied tick. The `used_fallback_input` of the next snapshot reports whether the input was a substitute.

The server puts the input source `Source` in the input view of `Step` (proposal). It replaces today's `UsedFallbackInput` (true or false).

- `Received`: The input accepted for that tick.
- `Held`: The previous input held over.
- `Missing`: The value `MissingInput` built (`default(TInput)` if it is not implemented).

The wire's `used_fallback_input` does not change. It is true for `Held` and `Missing` and false for `Received`.

When the late action policy is `NextTick`, there are ticks where the input is dropped as `Late` and only the action is accepted. For such a tick too, the input decided by the rules above is passed together with that action. Under the default policy, actions are always accepted together with the input.

## 4. Snapshot

When it is time to send a snapshot, the server builds the whole game-made state once and sends the same state to all receivers. It does not send deltas. This is the behavior when the game has not implemented an optional interface. When the game implements a per-receiver state (`INetworkSyncInterest`, area of interest) or a delta (`INetworkSyncDeltaEncoder` and `INetworkSyncDeltaDecoder`, delta snapshot), the behavior changes as the proposals for those features define (proposal; the delta snapshot and area of interest drafts exist in Korean only). The snapshot (`NetworkSyncSnapshotV1`) contains the following.

- `anchor`: The reference point that [Timeline anchor](03-timeline-anchor.en.md) defines. `tick` is the tick of the state this snapshot carries.
- `state`: The state the game built.
- `last_action_id`: The last `action_id` the server had accepted from this receiver's Actor when the snapshot was built. It is the accepted number, not the applied number. If no action was accepted, it is none.
- `last_applied_input_tick`: The tick at which the input accepted from this receiver's Actor was last applied when the snapshot was built. If there is none, it is none.
- `used_fallback_input`: Whether this receiver's input was a substitute input in the last executed tick when the snapshot was built.
- `input_feedback`: The result of the last input the server processed from this receiver. If there is none, it is none.

`input_feedback` contains the `target_tick`, `t1_us`, `hold_us`, `arrival_margin_us`, and `disposition` of that input. `hold_us` is the time from when the server received that input to when it sent the snapshot. `arrival_margin_us` is the arrival time subtracted from the logical start time of the target tick, in microseconds, rounded away from 0. It is 0 for an input whose arrival time was not measured or was measured but not used (`WrongMatch`, `TooFarAhead`, and so on).

Only one snapshot is sent to a receiver at a time. If a new snapshot is built while a snapshot to send is pending, the new one replaces the pending one. If the transmission acknowledgment of a previously sent packet has not finished, the new snapshot is not sent and is held pending. `input_feedback` is sent once when a snapshot is sent and then cleared. It is also cleared when the time axis is realigned. If several inputs are processed before a snapshot is sent, only the result of the last processed input goes out.

If there is no receiver, no snapshot is built.

## 5. Limits for input and snapshot

- Size of one input packet: 4,096 bytes
- Number of inputs per Actor: 120 in the last 1 second
- Limit by which the target tick can be ahead: as many ticks as ticks per second

## 6. Undecided

- Duplicate sending of inputs and how the game changes the input limits are not decided. The delta snapshot and area of interest proposals are in the Korean-only drafts 12 and 13.
- The allowed range of `InputHold` (proposal), whether it is 0 or more or has an upper limit, and whether rounding up with `⌈ ⌉` is right are not decided. The default 150 milliseconds is 4.5 ticks at 30 ticks per second, so rounding up gives the current 5 ticks. Whether 9 ticks at 60 ticks per second is the right behavior has not been measured.
- The change of renaming `GetMissingInput` to `MissingInput` and making it optional (abstract to virtual) is in [Public interface §12](11-public-interface.en.md#12-differences-from-the-current-implementation-proposal). Whether most games use `default(TInput)` as "press nothing" has not been checked (unverified).
- The input size is checked in one place before the server plugin passes the input to the Spot. How the game changes the limit is not decided.

## 7. Verification requirements

This section is verified with only wire v1 packets and the public surface of the server plugin and the client.

**Acceptance order**
- An input packet of 4,097 bytes does not appear in the `input_feedback` of a snapshot.
- An input with a different `match_id` is `Rejected`.
- If an input is sent twice for the same target tick, the second is `Duplicate`.
- An input with an `action_id` whose number is equal or smaller is `Duplicate`.
- If the target tick is ahead of the server's last executed tick by more than one second's worth, it is `Rejected`.
- The 121st input within 1 second is `Rejected`.

**Tick input**
- On a tick with no input, the last input is reused within `InputHold` (5 ticks with the default at 30 ticks per second), and after that the value of `MissingInput` is used (proposal).
- A game that does not implement `MissingInput` receives `default(TInput)` after the hold time (proposal).
- `Source` of the input view is `Received` on a tick that received input, `Held` on a tick that held it, and `Missing` on a tick that substituted it (proposal).
- The snapshot after a tick that used a substitute input (`Held` or `Missing`) has `used_fallback_input` true.

**Snapshot**
- A snapshot of the same tick carries the same `state` for all receivers.
- If a new snapshot is built while a pending snapshot exists, only the new one goes out.
- The snapshot of an Actor with no accepted action has `last_action_id` none.
- If two inputs are processed before a snapshot is sent, only the result of the later processed input is in `input_feedback`.

---
title: "Input and snapshot"
---

[Network sync table of contents](README.en.md) · [Previous: 04. Tick loop](04-tick-loop.en.md) · [Next: 06. Prediction and rollback](06-prediction-and-rollback.en.md)

# Input and snapshot

> This document defines the processing rules for the input the client sends to the server and the snapshot the server sends to the client. [wire](../../../../../../plugins/network-sync/protocol/README.md) owns the field names and notation, and this document defines only the meaning of the fields and the behavior of the server and client.

## 1. Two kinds of input

The client sends input as two packets (UDP channel assignment is in §6).

- Held input (`input` of `NetworkSyncInputV1`): The player's input state to apply at the target tick (`target_tick`). On a tick with no input, the previous value can be held.
- One-shot actions (`actions` of `NetworkSyncActionsV1`): A list of actions that must execute only once, such as firing. The previous value is not held. Each action has an `action_id`. Each action keeps the view at the moment it occurred and sends it, and a resend uses the first view ([Lag compensation §1](07-lag-compensation.en.md#1-display-time)).

The action packet contains `match_id`, `epoch`, `target_tick`, and a non-empty action array. The `actions` of a held input packet is always an empty array. If it is not empty, the server treats the packet as a decode error and drops it. The action packet is the only path for actions (0.36.0, no compatibility).

The input packet also contains the current `match_id` and `epoch`, and the time `t1_us` the client sent it.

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

A held input packet carries no actions, so check 10 is skipped for it. An action packet is checked in the same order, with three differences. Check 6 counts action packets separately from held input (120 each in the last 1 second). Check 9 does not apply, so held input and actions for the same target tick are accepted in either arrival order and merged on that tick. If no action remains after check 10 skips accepted ones, the result is `DuplicateAction`. For check 7 (`Late`), actions follow the late action policy ([Overload and late actions](09-overload-and-late-actions.en.md)).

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
- If not, and there is a tick at which an input was last applied and its difference from the current tick is within the hold time, it reuses that last input. The hold time is the option `InputHold`, which defaults to 150 milliseconds. In ticks it is `⌈InputHold / length of one tick⌉`. At 30 ticks per second, `⌈150 milliseconds / 33.33 milliseconds⌉ = 5` ticks, and at 60 ticks per second it is 9 ticks.
- Otherwise, it uses the value that the game's missing-input callback (`MissingInput`) builds. The game does not have to implement this callback, and if it does not, `default(TInput)` is used.

An input decided without an accepted input is a substitute input. The server does not record a tick that used a substitute input as the last applied tick. The `used_fallback_input` of the next snapshot reports whether the input was a substitute.

The server puts the input source `Source` in the input view of `Step`.

- `Received`: The input accepted for that tick.
- `Held`: The previous input held over.
- `Missing`: The value `MissingInput` built (`default(TInput)` if it is not implemented).

The wire's `used_fallback_input` does not change. It is true for `Held` and `Missing` and false for `Received`.

When the late action policy is `NextTick`, there are ticks where the input is dropped as `Late` and only the action is accepted. For such a tick too, the input decided by the rules above is passed together with that action. Under the default policy, actions are always accepted together with the input.

## 4. Snapshot

Game state is a set of objects. An object has an ID the game assigns (`NetworkSyncObjectId`, unsigned 32-bit) and a value. Global state such as a scoreboard is also an object with a fixed ID the game chooses.

At each snapshot opportunity (`SnapshotRate`), the server calls `CaptureObjects` once and receives the (ID, value) of every object that exists at that moment. Each value is encoded once per opportunity. For each receiver, the object selector (§4.1) chooses the objects to send and sends them as fragments (§4.2). Values are absolute per object; there are no deltas ([10 §5.1](10-techniques-and-coverage.en.md#51-delta-snapshot)).

`CaptureObjects` `Put`s **every** object that exists at that moment. An ID that was `Put` at an earlier opportunity and is absent this time means the object was removed. There is no separate removal API. `Put`ting the same ID twice at one opportunity is an `ArgumentException`. `Put`ting an ID again before the reliable packet carrying its removal (§4.3) has finished sending to every receiver at that moment is an `ArgumentException`. Finished sending means that, for each receiver, the send call for that packet has completed regardless of its result. A receiver without a binding restarts from a reliable full packet when it is bound again, and a receiver that left is not waited for. The server remembers only removals still being sent; reuse after that is applied as a new object by the client's per-object tick rule (§4.4).

The snapshot packet (`NetworkSyncObjectsV2`) contains the following.

- `anchor`: The reference point that [Timeline anchor](03-timeline-anchor.en.md) defines. `tick` is the tick of the values this packet carries.
- `fragment`: The number (`index`) of this fragment among the fragments sent to that receiver at that opportunity. Fragments are applied independently, so the fragment count is not carried (Core queues a fragment that fits right away, so the total is unknown when the first fragment is sent).
- `records`: A list of (object ID, value).
- `removed`: A list of removed object IDs. Carried only in reliable packets (§4.3).
- `reliable`: Marks that this packet was sent with a reliable Send. The server sets it only on reliable packets (§4.3), never on unreliable fragments. Connector receive does not report the channel a packet arrived on, so the client uses this mark alone to decide whether the retention-window rule of §4.4 applies. On the wire it is bit 5 of the envelope flags and carries no value field.
- `last_action_id`: The last `action_id` the server had accepted from this receiver's Actor when the snapshot was built. It is the accepted number, not the applied number. If no action was accepted, it is none.
- `last_applied_input_tick`: The tick at which the input accepted from this receiver's Actor was last applied when the snapshot was built. If there is none, it is none.
- `used_fallback_input`: Whether this receiver's input was a substitute input in the last executed tick when the snapshot was built.
- `input_feedback`: The result of the last input the server processed from this receiver. If there is none, it is none.

`input_feedback` contains the `target_tick`, `t1_us`, `hold_us`, `arrival_margin_us`, and `disposition` of that input. `hold_us` is the time from when the server received that input to when it sent the snapshot. `arrival_margin_us` is the arrival time subtracted from the logical start time of the target tick, in microseconds, rounded away from 0. It is 0 for an input whose arrival time was not measured or was measured but not used (`WrongMatch`, `TooFarAhead`, and so on).

`last_action_id`, `last_applied_input_tick`, `used_fallback_input`, and `input_feedback` are carried only on the first fragment (`index` 0) sent to that receiver at that opportunity, once even if there are several fragments.

Periodic fragments are sent on unreliable channels and are not held back. A later fragment replacing an earlier one on the same channel is decided by the Core latest-per-channel rule ([STREAM socket](../../../../../../core/doc/spec/core/socket/08-stream.en.md), one latest per channel on each UDP connection). Reliable packets (§4.3) go to each receiver in the order sent. `input_feedback` is carried on the first fragment and cleared once that fragment is accepted. It is also cleared when the time axis is realigned. If several inputs are processed before the first fragment is sent, only the result of the last processed input goes out.

If there is no receiver, `CaptureObjects` is not called. A receiver whose fragment submission from the previous opportunity has not finished skips selection at that opportunity. Its scores keep accumulating, and the first-place priority of a newly visible object carries over to the next opportunity.

### 4.1 Object selector

For each receiver r and each object o visible to it, the server keeps an accumulated score s(r,o). At each opportunity every visible o adds priority × interest weight to s. `Put` gives the priority, default 1. The priority and the interest weight must be finite values greater than 0; otherwise it is an `ArgumentOutOfRangeException` (a tick processing error). The area of interest ([13](13-area-of-interest.ko.md), Korean only) gives the interest weight; without an area of interest every object is visible with weight 1. An o that has just become visible is packed first at that opportunity. Within the per-opportunity fragment budget K (option `SnapshotFragments`, default 4), objects are packed in descending s, and each packed o has the score it had when packed subtracted from s (score accumulated while sending remains). The packing order is newly visible o first, then descending s, and ascending ID when s is equal. Fragments are filled in this order from the first fragment, so when the newly visible objects do not all fit in the first fragment, the rest continue in the next fragments of the same opportunity. A newly visible o that does not fit in the K fragments is packed first again, still as newly visible, at the next opportunity until its send is accepted (#78, user decision 2026-12-13).

s(r,o) is created at 0 when o first becomes visible to r and is removed when o is removed, when o leaves r's area of interest, when r leaves or reconnects, or when the epoch changes. After a reconnect or epoch change, the receiver restarts from a reliable full packet (§4.3).

The number of score entries never exceeds (number of receivers × objects visible to each receiver). The `Put` count per opportunity is capped by the internal constant `MaxObjects` = 16,384; beyond it, `Put` throws `InvalidOperationException` (a tick processing error, [Public interface §2.1](11-public-interface.en.md#21-callback-timing-and-contract)). 16,384 is 16 times the largest measured object count of 1,000, and with 100 receivers it bounds score entries to about 1.6 million. This value is not exposed as an option.

### 4.2 Fragments

The fragmenter cuts only at object boundaries and fits each fragment within the Core unreliable limit. Core owns the limit value; the plugin learns it only from the rejection result. For each receiver, the fragmenter uses the largest accepted fragment size as the starting size of the next fragment (starting without a bound at first and after a rebind, reconnect, or epoch change), and only when Core rejects a fragment for size does it split that fragment's object list in half and send again. Periodic fragment k (0 ≤ k < K) goes on unreliable channel `1 + k` (§6). Fragments do not wait for each other and are applied independently.

If a single object exceeds the unreliable limit, that object is sent in the next reliable packet and `zlink.network_sync.objects.too_large` increases by 1.

If the encoding of a single object value exceeds 60 KiB (61,440 bytes), `Put` throws `ArgumentException` regardless of transport and the tick processing error rule (closing the Spot) applies. The connector does not limit message size, and the only physical limit is the 64 KiB UDP reliable message ([STREAM connector](../stream-connector/32-stream-connector.en.md); TCP, TLS, and WebSocket have no limit, and the server `MaxMessageSize` applies only from client to server). Because receivers in one match use different transports, the plugin applies one value limit based on the smallest physical limit, 64 KiB, to every receiver alike so that the same game state does not fail differently by transport. Of the 64 KiB, 4 KiB is reserved for the STREAM header and the envelope (anchor, feedback, record lengths).

### 4.3 Reliable packets

The following are sent as reliable `NetworkSyncObjectsV2`, possibly in several fragments.

- Receiver join, reconnect, or epoch change: every object visible to that receiver (initial state)
- Removal and leaving the area of interest: the `removed` list. Leaving means the object disappeared for that receiver, so to the client it is the same as removal. When it becomes visible again, its absolute value is sent as on join.
- An object over the unreliable limit (§4.2)

The size bound of reliable packets is the 64 KiB physical limit (UDP reliable message), kept separate from the starting size of unreliable fragments (§4.2). If the first fragment of the initial-state packet is not accepted, that receiver sends the initial state again at the next opportunity. If a reliable packet carrying `removed` is not accepted, that receiver sends those IDs as `removed` again at the next opportunity and repeats until accepted. An ID that has become visible to that receiver again in the meantime is left out and its absolute value is sent as on join (#78, user decision 2026-12-13). A send failure for one receiver is recorded as that receiver's send failure only and does not close the Spot (it is not a tick processing error).

### 4.4 Client application

The client records, for each object, the last (tick, value) or (removal tick). A received record or removal whose tick is at or below that object's recorded tick is dropped, only that entry, and raises no `Appeared` or `Removed` event. A removal with a lower tick that arrives after a value with a larger tick was applied is dropped the same way: the latest tick wins (#78, user decision 2026-12-13). Fragments do not wait for each other and are applied independently. So a late unreliable value cannot revive a removed object, and an object that becomes visible again is applied with an absolute value of a larger tick.

The client drops, regardless of object, records in unreliable fragments whose tick is below the retention bound. The retention bound is (latest received anchor tick − the client's current interpolation delay rounded up to ticks) and never decreases — when the interpolation delay grows, the bound does not move below a bound already set. This rule applies only to accepting arriving records — the last value already accepted and stored for an object stays its current value after the bound passes, until a value with a larger tick or a removal arrives (an object the selector has not resent for a while does not disappear). The client's interpolation delay is the only owner of this value; it is not matched to the server's internal `MaxInterpolationDelay`. So a removal record is deleted once its removal tick is older than that bound — an older unreliable value is dropped first and cannot revive the object. Packets with the `reliable` mark (initial state, removal, leaving, objects over the limit) are exempt from this rule, and the records are all cleared on an epoch change or reconnect.

## 6. Transport channels

On a STREAM UDP connection, packets take the paths below (the UDP contract is owned by [STREAM socket §4](../../../../../../core/doc/spec/core/socket/08-stream.en.md#4-routed-send) and docs `zlink/draft/framework/server/02-udp-transport.md`).

| Packet | Path |
|---|---|
| Held input (`NetworkSyncInputV1`) | Unreliable channel 0 |
| Periodic snapshot fragment k (0 ≤ k < K, §4.2) | Unreliable channel `1 + k` |
| Actions (`NetworkSyncActionsV1`) | Reliable Send |
| Every visible object after join, reconnect, or epoch change; removal; leaving the area of interest; objects over the unreliable limit (§4.3) | Reliable Send |
| Ping and Pong | Reliable Send |

- If held input is lost, the server fills the tick with the hold rule in §3. Actions use reliable Send and are not lost.
- Because periodic fragments use unreliable channels, they can reach the client reordered or duplicated. The client drops only stale entries with the per-object tick rule in §4.4.
- If the UDP layer rejects held input for size (header plus payload over the Core limit), the client sends the same packet with reliable Send. The decision uses only the size rejection result returned by Core and does not compare against a copied limit. Snapshots are cut at object boundaries by the fragmenter to fit the limit, and only an object over the limit goes in a reliable packet (§4.2).
- On a connection that downgrades the unreliable modifier to plain Send (TCP, TLS, WebSocket, remote relay), every packet goes through plain Send.

## 5. Limits for input and snapshot

- Size of one input packet or action packet: 4,096 bytes
- Number of inputs and of action packets per Actor: 120 each in the last 1 second
- Limit by which the target tick can be ahead: as many ticks as ticks per second

## 7. Undecided

- Duplicate sending of inputs and how the game changes the input limits are not decided. There are no deltas ([10 §5.1](10-techniques-and-coverage.en.md#51-delta-snapshot)). The area of interest is defined in the Korean-only document 13.
- The upper limit of `InputHold` and whether rounding up with `⌈ ⌉` is right are not decided (the 0-or-more check is in [Public interface §3](11-public-interface.en.md#3-server-match-options)). The default 150 milliseconds is 4.5 ticks at 30 ticks per second, so rounding up gives 5 ticks. Whether 9 ticks at 60 ticks per second is the right behavior has not been measured.
- The change of renaming `GetMissingInput` to `MissingInput` and making it optional (abstract to virtual) is in [Public interface §12](11-public-interface.en.md#12-changes). Whether most games use `default(TInput)` as "press nothing" has not been checked (unverified).
- The input size is checked in one place before the server plugin passes the input to the Spot. How the game changes the limit is not decided.

## 7. Verification requirements

This section is verified with only wire packets and the public surface of the server plugin and the client.

**Acceptance order**
- An input packet of 4,097 bytes does not appear in the `input_feedback` of a snapshot.
- An input with a different `match_id` is `Rejected`.
- If an input is sent twice for the same target tick, the second is `Duplicate`.
- An input with an `action_id` whose number is equal or smaller is `Duplicate`.
- If the target tick is ahead of the server's last executed tick by more than one second's worth, it is `Rejected`.
- The 121st input within 1 second is `Rejected`.

**Tick input**
- On a tick with no input, the last input is reused within `InputHold` (5 ticks with the default at 30 ticks per second), and after that the value of `MissingInput` is used.
- A game that does not implement `MissingInput` receives `default(TInput)` after the hold time.
- `Source` of the input view is `Received` on a tick that received input, `Held` on a tick that held it, and `Missing` on a tick that substituted it.
- The snapshot after a tick that used a substitute input (`Held` or `Missing`) has `used_fallback_input` true.

**Snapshot**
- Leaving out an ID `Put` at an earlier opportunity removes that object on the client.
- `Put`ting the same ID twice at one opportunity is an `ArgumentException`.
- Fragments are applied independently (losing one fragment still updates the objects in the others).
- A late unreliable value arriving after removal does not revive the removed object.
- Only reliable packets carry the `reliable` mark. A late `reliable` initial state that arrives after the latest anchor has moved past the retention window is applied, while an unreliable fragment record with the same tick is dropped.
- After a removal record is cleared, growing the interpolation delay does not lower the retention bound, and a late unreliable value at or below that removal tick does not revive the object.
- An object over the unreliable limit goes in a reliable packet and `zlink.network_sync.objects.too_large` increases by 1.
- `Put`ting an object whose value encoding exceeds 60 KiB is an `ArgumentException` and closes the Spot.
- `last_action_id`, `last_applied_input_tick`, `used_fallback_input`, and `input_feedback` appear only on the first fragment (`index` 0).
- The snapshot of an Actor with no accepted action has `last_action_id` none.
- If two inputs are processed before a snapshot is sent, only the result of the later processed input is in `input_feedback`.

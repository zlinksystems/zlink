---
title: "Prediction and rollback"
---

[Network sync table of contents](README.en.md) · [Previous: 05. Input and snapshot](05-input-and-snapshot.en.md) · [Next: 07. Lag compensation](07-lag-compensation.en.md)

# Prediction and rollback

> This document defines the rule by which the client sends input ahead of the server tick, tick rate adjustment, snapshot interpolation, local prediction, and the rewind that aligns with server state. [Time synchronization](02-time-synchronization.en.md) and [Timeline anchor](03-timeline-anchor.en.md) own time estimation.

> Items marked "(proposal)" are the parts that the interface redesign changes, and they are not implemented yet. Content without the mark is the same as the current implementation.

## 1. Target tick of an input

The target tick the client decides when it sends an input is as follows.

- If there is no prediction record, it is `max(tick of the last received snapshot + 1, ⌈estimated server tick + lead / tick_us⌉)`.
- If there is a prediction record, it is the last predicted tick + 1.
- If it is equal to or smaller than an already sent target tick, the input is not sent. The same target tick is not sent twice.
- If prediction is on, the client first executes that target tick with `RunTick(in tick)` before sending the input.
- Before ready ([Time synchronization §7](02-time-synchronization.en.md#7-ready-state)), no input is sent.

The lead is the time by which the input is sent ahead of the server tick. Its initial value is `downlink delay + jitter + tick_us`, and until the first `Accepted` or `Late` margin is received, it is recomputed with this formula for each sample. After that, it is adjusted only when the `arrival_margin_us` the server reports through `input_feedback` is `Accepted` or `Late`.

- The target margin is `tick_us + max(jitter, margin variation)`. The margin variation is the value estimated from the absolute difference of consecutive `arrival_margin_us` values as `margin variation += (difference − margin variation) / 4`.
- The adjustment amount is `(target margin − arrival_margin_us)` clamped between −`tick_us` and `tick_us`, then divided by 4.
- The lead does not become smaller than `tick_us`.

## 2. Tick rate adjustment

A client with prediction on does not skip or repeat simulation tick numbers. Without prediction, the target tick of an input is recomputed with the formula above, so tick numbers can skip. The simulation time that one tick represents is fixed, and only the real time to wait until the next tick is adjusted.

- The difference is `lead / tick_us − (next client tick − estimated server tick)`.
- If the absolute value of the difference is 10 or more, the wait time is `tick_us`, and the client sets the resynchronization-needed flag (`RequiresResynchronization`) to true. Otherwise it sets the resynchronization-needed flag to false. This flag is always valid regardless of `HasState`; when true, dispose the client and create a new client and attach it (decided: PM ruling 2026-12-07).
- Otherwise the wait time is `tick_us × (1 − difference)`. The difference is clamped between −0.05 and 0.05. That is, it adjusts within ±5%.
- The resynchronization-needed flag is updated only when time synchronization samples exist and `tick_us` is known. When the timeline is rebuilt from the start, it returns to false.

### 2.1 Frame call `Advance` (proposal)

Today the game calls `Update`, `SendInputAsync`, `TryGetClientTickInterval`, and `TryGetInterpolation` (and `TryGetPredictionTickInterval` when prediction is on) every frame in the right order, and it waits for the tick interval and keeps the sent actions itself. The proposal merges them into one `Advance(deltaTime, input)` ([Public interface §6](11-public-interface.en.md#6-client)).

- `Advance` is called once per frame after the connector's dispatch is processed. Inside, it sends a ping that is due (time synchronization), gets the wait time of §2 above, catches up at most 4 pending ticks in one call when the accumulated `deltaTime` is at or above the wait time, sends input for each tick at the target tick of §1 above, and returns the interpolation result of §3. If more than 4 ticks are behind, it runs no more and follows the resynchronization rule of §2. (decided: owner 09:06 · PM 09:08)
- The first input and the input right after the time axis (epoch) is reset are sent at once, regardless of the accumulated time (proposal; a client implementation rule).
- At most 4 pending tick inputs are sent per call (decided: owner 09:06 · PM 09:08). In a frame that sends no input, `input` is not used, so the game can pass the current input every frame.
- A one-shot action is submitted with `Fire(action)`. The client keeps an action that has not reached the server and puts it in the next input it sends. The client assigns the `action_id` as it does today and keeps the increasing order ([Input and snapshot §2](05-input-and-snapshot.en.md#2-accepting-input)).
- When prediction is on, the rule of §1 that runs the target tick with `RunTick(in tick)` before sending the input is also kept inside `Advance`. The game does not compute the prediction tick interval separately.
- The returned value (`NetworkSyncFrame`) holds the ready state, the two snapshots to interpolate and the ratio, the hold state, and the resynchronization-needed flag.

## 3. Interpolation

The client interpolates between server snapshots to decide the state to draw. Snapshots are stored up to 128, only when the tick number increases.

- The interpolation delay is `2 × snapshot interval + downlink delay + jitter`. The server announces the snapshot interval through `snapshot_us` of the anchor ([Timeline anchor §1](03-timeline-anchor.en.md#1-anchor), decided: 07:52 recommended decision). If the anchor does not have it, it is 50 milliseconds. The client constructor does not take the snapshot interval (decided: approved 07:05; today it is a constructor argument that must be matched by hand with the server's snapshots per second).
- The draw tick is `estimated server tick − interpolation delay / tick_us`.
- If the draw tick is between two stored snapshots, it returns the ticks of the two snapshots and the ratio between them.
- If the draw tick is after the most recent snapshot, it returns the last snapshot with ratio 0. This hold lasts only up to `2 × snapshot interval` from when the draw tick passed the most recent snapshot. After that there is no value to return.
- If the draw tick is before the oldest snapshot, it returns the last snapshot with ratio 0 for `2 × snapshot interval` from when the client became ready. After that there is no value to return.
- Before ready there is no value to return.

## 4. Prediction

The game turns on prediction with one call, `client.EnablePrediction(predictor, maxRecordBytes)`, which registers the four callbacks (`predictor`) (decided: 07:52 recommended decision; today `Prediction(predictor)` returns a builder and `Enable()` must be called to turn it on).

- `Save`: Returns a byte array that stores the state after one tick executes. The client keeps it, so it is not reused.
- `Restore`: Restores to the server state.
- `RunTick(in NetworkSyncPredictionTick<TInput,TAction> tick)`: Executes one tick. `tick` is valid only during the call and provides `Tick`, `Input`, `Actions` (`ReadOnlySpan<TAction>`), `DeltaTime`, and `IsReplay`. (decided: owner 09:06 · PM 09:08)
- `Matches(server, predicted)`: Decides whether the server state and the stored predicted state are the same, using a tolerance the game defines.

The maximum bytes of the prediction record are set by the optional argument `maxRecordBytes` of `EnablePrediction`, include input, actions, and saved state bytes, and default to 1 MiB (decided: owner 09:06 · PM 09:08). A value of 0 or less throws `ArgumentOutOfRangeException`. It replaces today's `MaxRecordBytes(bytes)`. Prediction can be turned on only once; calling it again throws `InvalidOperationException`.

Prediction starts when the client receives the first snapshot. At this point it restores to the server state and clears the record. Alignment with the server state is as follows.

- If there has never been a prediction record, or it was just cleared, or the snapshot tick is before the tick of the first prediction record, it is ignored.
- If the snapshot tick is after the last predicted tick, or the record for that tick does not exist, it restores to the server state and clears the record.
- If the server state and the predicted state of that tick are `Matches`, it does nothing.
- If they do not match, it restores to the server state, executes `RunTick(in tick)` again with the recorded inputs and actions from snapshot tick + 1 to the last predicted tick, supplies the same tick duration, and stores the state of each tick. (decided: owner 09:06 · PM 09:08) If the number of ticks to re-execute exceeds 10, or the record of a tick to re-execute is missing, or the re-executed record exceeds the maximum bytes, it restores to the server state and clears the record.
- A snapshot whose tick number is at or below an already processed snapshot is not used for alignment.

Prediction tick execution must be consecutive. Executing a tick at or below an already executed tick is an error, and skipping a tick while records remain is also an error.

If the combined size of the input, actions, and stored state of one tick execution exceeds the maximum bytes, the `RunTick` of that tick stays executed, that tick is not left in the record, and the record is cleared. Accumulation starts anew from the next tick.

The prediction record keeps `⌈(lead + interpolation delay + 1,000,000 microseconds) / tick_us⌉` ticks. If the tick difference between the current tick and the oldest record is at or above the number of ticks to keep, or the stored bytes exceed the maximum bytes, it discards from the oldest. When the lead or the interpolation delay changes, the number of ticks to keep is recomputed.

## 5. Undecided

- How the client sends input in the span where the prediction record is empty and accumulation restarts from the lead is not decided.
- Calling a second `Advance` while one is still running throws `InvalidOperationException`. Calling `Advance` during `Dispose` throws `ObjectDisposedException` (decided: PM ruling 2026-12-07). Behavior when `deltaTime` is 0 or less, whether `Advance` calls connector dispatch, and the one-shot action storage limit are not decided.
- The resynchronization-needed flag in the value `Advance` returns keeps today's name `RequiresResynchronization`, because it means a mismatch of the tick lead, not a disconnection.

## 6. Verification requirements

This section is verified with only the public surface of the client (`Advance`, `Fire`, `EnablePrediction`) and wire v1 packets. `Advance` and `Fire` are proposals.

**Target tick**
- An `Advance` call that results in the same target tick does not send an input. The same target tick is not sent twice.
- Before ready, `Advance` does not send an input and the ready state of the returned value is false.
- An action of `Fire` that did not reach the server goes in the next input sent, keeping the increasing number order.

**Tick rate**
- `Advance` catches up at most 4 pending ticks in one call. If more than 4 ticks are behind, it runs no more and follows the resynchronization rule. (decided: owner 09:06 · PM 09:08)
- When the difference is 0.2, the wait time is `tick_us × 0.95`. When the difference is −0.2, it is `tick_us × 1.05`.
- When the difference is 10, the wait time is `tick_us` and the resynchronization-needed flag is true. When the difference is 9.99, it is false.
- When there is no sample, the wait time cannot be computed, so `Advance` does not send an input.

**Interpolation**
- When the draw tick is between two stored snapshots, it returns the two ticks and the ratio.
- When `2 × snapshot interval` has passed after the most recent snapshot, the ready state of the returned value is false.
- `snapshot_us` of the anchor is used for the interpolation delay and the hold time. If the anchor does not have it, it is 50 milliseconds (decided: 07:52 recommended decision; adding the wire field is a proposal, together with the wire document revision).

**Prediction**
- When the server state is `Matches`, `RunTick` is not called again.
- When the server state does not match and there are 10 ticks to re-execute, it re-executes, and when there are 11, it only restores.
- `RunTick` with `IsReplay` true is called only during alignment.
- Calling `EnablePrediction(predictor)` again on a client that already turned prediction on throws `InvalidOperationException` (proposal).
- `EnablePrediction` throws `ArgumentNullException` when `predictor` is `null`, and `ArgumentOutOfRangeException` when the maximum record bytes is 0 or less (proposal).

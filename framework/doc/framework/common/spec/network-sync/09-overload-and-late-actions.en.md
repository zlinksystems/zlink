---
title: "Overload and late actions"
---

[Network sync table of contents](README.en.md) · [Previous: 08. Reconnect](08-reconnect.en.md) · [Next: 10. Techniques and coverage](10-techniques-and-coverage.en.md)

# Overload and late actions

> This document defines the default behavior when the server cannot keep up with ticks and when a one-shot action arrives after its target tick has passed, and the policies the game can choose.

## 1. Overload

When the server accumulates more backlog ticks than the allowed lag in [Tick loop §2](04-tick-loop.en.md#2-what-happens-on-each-wake-up), it applies the overload policy.

- The overload policy has one value, resynchronization (`Resync`). It is the default. Because there is only one choice, it is an internal value the game cannot choose (proposal, [Public interface §3](11-public-interface.en.md#3-server-match-options); today `OverloadPolicy` of the builder).
- Resynchronization skips the backlog ticks without executing them. The server does the following.
  - It realigns the time axis. It raises the epoch by 1, sets the tick number to 0, and makes the current time the new origin.
  - It clears the input buffer. It deletes the pending inputs, the last input and last applied tick, and the last `action_id` record of every Actor.
  - It clears the lag compensation record.
  - It clears each receiver's RTT samples, sent snapshot record, last applied input, and input feedback.
  - It sends a snapshot in this wake-up.
- When the client receives an anchor of the new epoch, it rebuilds the time axis from the start as in [Timeline anchor §3](03-timeline-anchor.en.md#3-anchor-acceptance-and-epoch-transition).
- The number of skipped ticks is used only inside the server as the result of the wake-up. It is not carried on the wire.

## 2. Late one-shot actions

When the target tick of an input has already started or equals the current time, that input is `Late`. The held input value of the input is dropped under any policy. One-shot actions are processed according to the policy. The game chooses it with the option `LateAction` ([Public interface §3](11-public-interface.en.md#3-server-match-options)) (proposal; today `LateActionPolicy` of the builder).

- `Drop` (default): The action is dropped. The server counts the number of dropped actions. The counted value includes only actions whose `action_id` is greater than the last number this Actor accepted.
- `NextTick`: If the action passes the `action_id` check, the server merges only the action into the pending input of the server's last executed tick + 1. If no held input was received for that tick, the substitute input of [Input and snapshot §3](05-input-and-snapshot.en.md#3-deciding-the-input-used-for-a-tick) is used. If the `action_id` is a duplicate, the action is not merged and the result of the input is `Duplicate`.

Under both policies, the result of the input is `Late` and `arrival_margin_us` is a value of 0 or less. However, under `NextTick`, if the `action_id` of the action is a duplicate, the result is `Duplicate`.

## 3. Observation metrics

The server plugin exports the following one metric.

- The Counter `zlink.network_sync.actions.late_dropped` of the Meter `zlink.network_sync`. The unit is `{action}`. It counts the number of one-shot actions the `Drop` policy dropped.

## 4. Undecided

- Overload policies other than resynchronization (slowing the match time, ending the match) are not decided.
- Whether to export the number of backlog ticks and the number of skipped ticks as metrics is not decided.

## 5. Verification requirements

This section is verified with only the options (`NetworkSyncOptions`) of the server plugin and wire v1 snapshots.

**Overload**
- The overload policy of a match with no settings is `Resync`.
- When the backlog ticks exceed the allowed lag, no ticks execute, and the next snapshot has an `epoch` greater by 1 and a `tick` of 0.
- After resynchronization, an input of the previous epoch is rejected with `WrongEpoch`.
- After resynchronization, the `last_action_id` of the first snapshot is none.

**Late actions**
- In a match with no settings, the actions of a late-arriving input are not executed. The input result is `Late`.
- When `NextTick` is chosen, a late-arriving action executes at the tick after the server's last executed tick.
- Under `Drop`, an action at or below an already accepted number is not counted in the metric.
- The policy is fixed by reading `Options` once in the configuration phase. There is no rule of setting each option only once (proposal).

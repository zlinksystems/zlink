---
title: "Tick loop"
---

[Network sync table of contents](README.en.md) · [Previous: 03. Timeline anchor](03-timeline-anchor.en.md) · [Next: 05. Input and snapshot](05-input-and-snapshot.en.md)

# Tick loop

> This document defines the rules by which the server plugin counts and executes simulation ticks. [Overload and late actions](09-overload-and-late-actions.en.md) owns the default behavior when the server cannot keep up with ticks.

> Items marked "(proposal)" are the parts that the interface redesign changes, and they are not implemented yet. Content without the mark is the same as the current implementation.

## 1. Ownership of the tick number

- The server plugin counts the simulation tick number itself. The number of Spot timer calls is not the tick number. The timer is used only to wake the plugin.
- The timer name is `network-sync-tick` and its period is `1 / ticks per second` seconds. If an unhandled exception occurs, the timer stops.
- If an unhandled exception occurs during tick processing or snapshot preparation, the server requests closing the Spot and rethrows the exception. It does not wait for the close to finish.

## 2. What happens on each wake-up

Each time the timer wakes the plugin, the server processes in the following order.

1. The server sets the number of backlog ticks to the difference between the number of ticks that should have passed from the origin of the match time axis until now and the number of the last tick it finished executing. The number of ticks that should have passed is `(now − origin) × ticks per second / clock frequency`, rounded down.
2. If the number of backlog ticks exceeds the allowed lag (`max(1, floor(500 milliseconds × ticks per second))` ticks), the server does not execute ticks and applies the overload policy.
3. Otherwise it executes ticks in order, up to `min(backlog ticks, maximum ticks per wake-up)`, until the execution budget below is exceeded. The budget is checked only before a tick starts. Once a tick starts, it runs to the end even if the budget is exceeded.
4. When the number of the tick finished this time exceeds the snapshot point, it is time to send a snapshot. The snapshot point is when the value of `tick number × snapshots per second / ticks per second`, rounded down, increases.

The defaults and ranges are as follows. The values the game changes through the options (`NetworkSyncOptions`, [Public interface §3](11-public-interface.en.md#3-server-match-options)) are ticks per second and snapshots per second. The rest are fixed or internal values that the game cannot change.

- Ticks per second: 30. Greater than 0, at most 1,000,000, and at most the clock frequency.
- Snapshots per second: 20. Greater than 0 and at most ticks per second (proposal; the current spec does not define an upper limit).
- Maximum ticks per wake-up: 4 (fixed).
- Execution budget: half the length of one tick. It is an internal value and is not public (proposal; today the builder can change it).
- Allowed lag: 500 milliseconds (fixed). The allowed tick count is `max(1, floor(500 milliseconds × ticks per second))`, so at least one tick can always execute (decided: PM ruling 2026-12-07, Codex spec review finding).

The option values are checked once right after the configuration step reads the game's `Options` (proposal). A value out of range throws `ArgumentOutOfRangeException`. There is no rule that each option can be set only once (proposal).

## 3. Start time of a tick

[Timeline anchor §2](03-timeline-anchor.en.md#2-logical-start-time-of-a-tick) defines the logical start time of tick `n`. The server uses this time to decide whether an input is late.

## 4. Simulation calls

- The simulation's one-tick execution (`Step`) is a synchronous call. It does not wait inside the call.
- The server also passes the length of one tick (`DeltaTime`) in the input view (proposal). The value is `1 / ticks per second` seconds, rounded down to 100-nanosecond units (decided: PM ruling 2026-12-07). The game does not need to know the ticks per second separately.
- When it executes a tick, the server decides each player's input and passes it in. The input is one of the input received for that tick, the previous input held over, and the missing-input substitute value, and the input source (`Source`) tells which one (proposal). [Input and snapshot](05-input-and-snapshot.en.md) owns the rules for deciding it.
- If the game uses a lag compensation record (it implements `INetworkSyncRewindable`, proposal; today it registers `RewindHistory` on the builder), the server records that tick immediately after executing one tick ([Lag compensation](07-lag-compensation.en.md)).

## 5. Spot registration

- The match Spot must be registered with the SpotWide execution mode and have relocation turned off. The server plugin does not check this.
- Input and ping packets are registered as per-Actor handlers. The input handler validates the input, puts it in the buffer, and records feedback, and the ping handler sends the pong. Neither handler changes game state. Only the tick callback changes state.
- The packet names are `NetworkSyncInputV1` for input, `NetworkSyncPingV1` for ping, and `NetworkSyncPongV1` for pong. The server receives input and ping and sends pong. The snapshot packet is named `NetworkSyncSnapshotV1`.

## 6. Undecided

- Whether to export tick execution time, the number of backlog ticks, and the number of skipped ticks as observation metrics is not decided. The only metric exported now is the one that [Overload and late actions](09-overload-and-late-actions.en.md) lists.
- `DeltaTime` is a `TimeSpan` representing `1 / ticks per second` seconds, rounded down to 100-nanosecond units (decided: PM ruling 2026-12-07). Anchor `tick_us` remains rounded up to microseconds.

## 7. Verification requirements

This section is verified with only the public options of the server plugin and wire v1 snapshots.

**Defaults**
- A match with no settings runs with 30 ticks per second, 20 snapshots per second, at most 4 ticks per wake-up, and an allowed lag of 500 milliseconds.
- The `Options` check in the configuration step rejects ticks per second of 0 or greater than 1,000,000.
- Snapshots per second greater than ticks per second is rejected (proposal).
- `DeltaTime` of the `Step` input view is `1 / ticks per second` seconds, rounded down to 100-nanosecond units (decided: PM ruling 2026-12-07).

**Wake-up**
- When the backlog ticks do not exceed 4 and fit in the budget, all backlog ticks execute in one wake-up.
- When the backlog ticks exceed 4, at most 4 ticks execute in one wake-up and the remaining ticks execute on the next wake-up.
- At 30 ticks per second, a backlog of 15 ticks executes and a backlog of 16 executes no ticks. At 1 tick per second, the allowed lag is 1 tick, so one backlog tick executes.

**Snapshot point**
- With 30 ticks per second and 20 snapshots per second, when one tick executes on each wake-up, 2 snapshots go out for every 3 ticks.
- Even when several ticks execute at once, at most one snapshot goes out in that wake-up.

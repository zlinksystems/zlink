---
title: "Reconnect"
---

[Network sync table of contents](README.en.md) · [Previous: 07. Lag compensation](07-lag-compensation.en.md) · [Next: 09. Overload and late actions](09-overload-and-late-actions.en.md)

# Reconnect

> This document defines what the server and the client do when the client's connection drops during a match and reattaches. [Stream Connector](../stream-connector/README.en.md) owns the reconnect of the connection and the session itself.

## 1. While disconnected

- The connector does not keep messages sent during reconnect and fails them. The plugin does not collect and resend inputs from before the disconnect.
- The player of the disconnected Actor stays in the match. The server fills the ticks where that player has no input with the rules of [Input and snapshot §3](05-input-and-snapshot.en.md#3-deciding-the-input-used-for-a-tick).
- The server calls the hook `OnDisconnectActorAsync(actor, ct)` ([Public interface §2.1](11-public-interface.en.md#21-callback-timing-and-contract)) on the game to report the disconnect. The game decides, inside this hook, the time policy for pausing or removing the disconnected player. The plugin has no timer.
- If a new connection is connected to the same Actor first, the disconnect of the old connection is not reported to the game.

## 2. When reattaching

When the connection state changes to reconnecting or from disconnected to connected and the client already knows the epoch, the client rebuilds the time axis from the start. The items it clears are the same as in [Timeline anchor §3](03-timeline-anchor.en.md#3-anchor-acceptance-and-epoch-transition).

- A reattached client does not send inputs until it has at least one time synchronization sample and at least two stored snapshots. This is because it is not ready.
- The server does not remove the Actor's player from the match at a disconnect. It does not clear the last accepted `action_id`.
- A reattached client receives `last_action_id` from the first snapshot and sends `action_id` starting from that value + 1. If there is no `last_action_id`, it sends starting from 0. It does not create a new epoch for each reconnect.
- The client rebuilds the prediction and interpolation buffers starting from the first snapshot. The server sends every object visible to the new binding with reliable Send and then continues periodic fragments ([Input and snapshot §4.3](05-input-and-snapshot.en.md#43-reliable-packets), [Input and snapshot §6](05-input-and-snapshot.en.md#6-transport-channels)).
- The client drops actions it could not send on the previous connection instead of submitting them again. Numbering continues by the `last_action_id` rule above.
- If the server realigned the time axis ([Overload and late actions §1](09-overload-and-late-actions.en.md#1-overload)) while disconnected, the server's `action_id` record is cleared and the epoch has increased. The reattached client rebuilds the time axis from the start at the snapshot of the new epoch, and if there is no `last_action_id`, it sends starting from 0.

## 3. When leaving a match and rejoining

- When a player leaves the match (the hook the game receives is `OnLeaveActorAsync`), the server clears that player's last `action_id` record and snapshot receive state.
- When the player rejoins, the server has no `action_id` record for that Actor, so it accepts any number. The client clears the number only when the connection changes or the epoch changes, and if it only moved matches on the same connection, it continues counting the number. Either way it is not judged a duplicate.
- A disconnect does not go through this path.

## 4. Undecided

- Reconnect after the Spot has closed is not decided.
- What the match does when the Framework automatically expires a disconnected Actor is not decided.

## 5. Verification requirements

This section is verified with only the client's connection state changes, the input and snapshot packets of wire v1, and the hooks of the server plugin.

**Disconnect and reconnect**
- An input sent while disconnected does not arrive at the server after the connection returns.
- The `last_action_id` of the first snapshot after the same Actor reattaches is the last number accepted before the disconnect.
- The `action_id` of the first action the reattached client sends is that value + 1. It is not judged a duplicate.
- A reattached client does not send inputs until one time sample and two snapshots have accumulated.
- When a new connection is connected first, the disconnect hook of the old connection is not called.

**Leave and rejoin**
- The first snapshot of an Actor that left and rejoined has `last_action_id` none.
- An action the rejoined Actor sends with any `action_id` is not judged a duplicate.

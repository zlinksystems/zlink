---
title: "Techniques and coverage"
---

[Network sync table of contents](README.en.md) · [Previous: 09. Overload and late actions](09-overload-and-late-actions.en.md)

# Techniques and coverage

> This document defines the verdict (adopted, excluded, or deferred) and the reason for each technique that network sync covers, the implementation location and current status, the start condition of each deferred technique, and the distinction between the lower layer and the upper layer. The behavior of each technique is owned by the corresponding document.

> Items marked "(proposal)" are not implemented yet. Content without the mark matches the 0.36.0 implementation (server #6672, Unity client #6711).

## 1. Verdict summary

Product-scope features (per-engine clients, matchmaking, and so on) are not covered by this document.

There are four verdicts. Adopted means this package defined and implemented it. Excluded means this package decided not to do it. Required means this package is to provide it but has not implemented it yet. Deferred means it is to be started when the need is confirmed and is not implemented now. A technique with no verdict is written as "Not decided".

| Technique | Verdict | Current status | Details |
|---|---|---|---|
| State synchronization and interpolation | Adopted | Per-object synchronization being implemented in 0.37.0 (#6862) | [§3.1](#31-state-synchronization-and-interpolation) |
| Prediction and rollback | Adopted | Implemented and tested | [§3.2](#32-prediction-and-rollback) |
| Lag compensation | Adopted | Implemented and tested | [§3.3](#33-lag-compensation) |
| Hitbox record | Adopted (record keeping only) | Implemented and tested | [§3.4](#34-hitbox-record) |
| Reconnect | Adopted | Implemented and tested (server has only the disconnect hook) | [§3.5](#35-reconnect) |
| Deterministic lockstep | Excluded | None | [§4.1](#41-deterministic-lockstep) |
| Built-in physics engine | Excluded | None | [§4.2](#42-built-in-physics-engine) |
| Delta snapshot | Deferred | None (the 0.36.0 state delta was removed) | [§5.1](#51-delta-snapshot) |
| State definition code generation | Deferred | None | [§5.2](#52-state-definition-code-generation) |
| Server physics integration | Deferred | None | [§5.3](#53-server-physics-integration) |
| UDP unreliable transport | Adopted | Implemented and tested (devices unverified) | [§5.4](#54-udp-unreliable-transport) |
| Area of interest | Adopted | Object selection being implemented in 0.37.0 (#6863) | [§5.5](#55-area-of-interest) |
| Desync checksum | Required | None | [§5.6](#56-desync-checksum) |
| Network condition simulator | Required | None | [§5.7](#57-network-condition-simulator) |
| Common types and quantization | Not decided | Partial (quantization only in `fraction_q16`) | [§6](#6-techniques-with-no-verdict) |

"Implemented and tested" in the current status means that an implementation exists in the server plugin or the Unity connector and a test exists in the same repository.

## 2. Lower layer and upper layer

- The lower layer does not know what the game state is and handles only bytes and tick numbers. Time synchronization, the match timeline, the tick loop, the input buffer, the snapshot record, the interpolation ratio, the rollback loop, and the lag compensation record are the lower layer. Sections 01 to 09 of this package define it.
- The upper layer is a convenience feature that a game chooses to use. State definition code generation, common types and quantization, and the pattern that records hitbox shapes are upper layer candidates. The record keeping used for lag compensation is the lower layer ([§3.4](#34-hitbox-record)). If the upper layer is removed, the behavior of the lower layer stays the same. The upper layer only builds the lower layer's callbacks on its behalf.
- A game can use every feature with the lower layer alone.

## 3. Adopted techniques

### 3.1 State synchronization and interpolation

- Definition: The server sends the object values it decided as snapshots, and the client draws each object continuously between snapshots.
- Reason: It is the basic technique that makes other players look smooth.
- Implementation: At each snapshot opportunity, [`NetworkSyncSpot`](../../../../../../plugins/network-sync/server/Server/NetworkSyncSpot.cs) encodes the object values once through `CaptureObjects`, and for each receiver the object selector picks objects by priority and sends them as fragments ([Input and snapshot §4.1, §4.2](05-input-and-snapshot.en.md#41-object-selector)), and the client's [`NetworkSyncClient`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Runtime/NetworkSyncClient.cs) calculates the interpolation ratio. The test is in [`TimelineTests`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Tests/Managed~/TimelineTests.cs).
- Behavior documents: [Input and snapshot](05-input-and-snapshot.en.md), [Prediction and rollback §3](06-prediction-and-rollback.en.md#3-interpolation)
- Performance target: with 1,000 objects, half of them changed per opportunity, and 100 receivers, the server thread CPU for one snapshot opportunity averages under 33 milliseconds (one tick at 30 ticks per second). Measurement method and the information kept with results follow [gRPC bench README §7.1, §7.2](../../../../../bench/grpc/README.en.md), and measurement records are kept in the network-sync test folder. The baseline is 110.74 milliseconds for the 0.36.0 full-state method under the same conditions (`bcfa208238`).

### 3.2 Prediction and rollback

- Definition: The client runs an input immediately without waiting for the server response, and if the server state differs, it rewinds and runs again. If it cannot run again (the replay limit is exceeded or a record is missing), it restores the server state and clears the records.
- Reason: It makes my character respond to input immediately.
- Implementation: The client's [`NetworkSyncPrediction`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Runtime/NetworkSyncPrediction.cs) handles it. The tests are in [`PredictionTests`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Tests/Managed~/PredictionTests.cs) and [`PredictionConvergenceTests`](../../../../../../plugins/network-sync/tests/stream/PredictionConvergenceTests.cs).
- Behavior document: [Prediction and rollback §4](06-prediction-and-rollback.en.md#4-prediction)

### 3.3 Lag compensation

- Definition: The server judges a hit based on the moment the attacking player saw on screen.
- Reason: A player shoots at other players seen at a slightly past position. If the server judges only by the current position, an attack that hit on screen misses.
- Implementation: The server plugin's internal [`RewindValidator`](../../../../../../plugins/network-sync/server/Server/RewindValidator.cs) validates the display time and [`NetworkSyncRewindHistory`](../../../../../../plugins/network-sync/server/Server/NetworkSyncRewindHistory.cs) looks up the record. The game makes the judgment itself. The tests are in [`RewindValidationTests`](../../../../../../plugins/network-sync/server/Server.Tests/RewindValidationTests.cs) and [`LagCompensationTests`](../../../../../../plugins/network-sync/tests/stream/LagCompensationTests.cs).
- Behavior document: [Lag compensation](07-lag-compensation.en.md)

### 3.4 Hitbox record

- Definition: A pattern that records the state of the judged targets every tick for use in lag compensation judgment.
- Verdict: The server plugin handles record keeping, and the game registers only the function (capture) that produces the value to record every tick. The game decides which shapes to record. Whether to separately provide a shape recording pattern as an upper layer convenience feature is not decided. This function is `INetworkSyncRewindable.CaptureRewind()`.
- Implementation: [`NetworkSyncRewindHistory`](../../../../../../plugins/network-sync/server/Server/NetworkSyncRewindHistory.cs); the game implements `INetworkSyncRewindable` to give the values to record ([Public interface §3](11-public-interface.en.md#3-server-match-options)). The test is in [`RewindHistoryTests`](../../../../../../plugins/network-sync/server/Server.Tests/RewindHistoryTests.cs).
- Behavior document: [Lag compensation §3](07-lag-compensation.en.md#3-past-state-record)

### 3.5 Reconnect

- Definition: If the connection drops and reattaches during a match, it restarts from the server's full snapshot.
- Reason: It keeps the inputs of a finished match or a replaced connection from being mixed in. Messages sent during the reconnect are not kept by the connector (owned by [Stream Connector](../stream-connector/README.en.md)), and the client plugin does not gather inputs from before the disconnect and resend them.
- Implementation: The only reconnect-specific behavior of the server plugin is the hook that reports the disconnect (`OnDisconnectActorAsync`); it follows the Framework's session and Actor contract for the rest. The client's `NetworkSyncClient` rebuilds the timeline from the beginning when the connection state returns. The tests are in [`ReconnectLifecycleTests`](../../../../../../plugins/network-sync/connector/unity/com.zlink.network-sync/Tests/Managed~/ReconnectLifecycleTests.cs) and [`ReconnectTests`](../../../../../../plugins/network-sync/tests/stream/ReconnectTests.cs).
- Behavior document: [Reconnect](08-reconnect.en.md)

## 4. Excluded techniques

### 4.1 Deterministic lockstep

- Definition: A method in which all clients run the same simulation and exchange only inputs.
- Reason: It places constraints on the entire game code, like fixed-point physics. The method in which the server decides the result fits the Spot and Actor structure.
- Current status: No implementation. No test.

### 4.2 Built-in physics engine

- Definition: The server plugin includes a physics engine.
- Reason: The game chooses the physics used for server judgment. The integration method is covered separately in [§5.3](#53-server-physics-integration).
- Current status: No implementation.

## 5. Techniques not implemented and start conditions

The area of interest (§5.5) is an optional interface that the game implements to opt in ([Public interface §8](11-public-interface.en.md#8-optional-interfaces)). For a game that does not implement it, every object is visible to each receiver. The delta snapshot (§5.1) changed to Deferred in 0.37.0. The other required and deferred techniques are not implemented, and their start conditions are proposals. Each technique is a large independent task, so its priority and start time are decided separately outside the phase.

### 5.1 Delta snapshot

- Definition: A method that sends only changed values.
- Verdict: Deferred. 0.37.0 sends only absolute values per object ([Input and snapshot §4](05-input-and-snapshot.en.md#4-snapshot)). The 0.36.0 state delta interfaces (`INetworkSyncDeltaEncoder`, `INetworkSyncDeltaDecoder`) and the delta document were removed (no compatibility, CEO decision 12-09 23:32). Object deltas will be redefined in a later stage.
- Reason: Absolute values per object and the object selector removed the per-receiver comparison and serialization, while deltas again require a base snapshot, receipt confirmation, and base retention.
- Start condition (proposal): When bandwidth measured with absolute object values exceeds the target.

### 5.2 State definition code generation

- Definition: An upper layer feature in which, when the game defines object values, code for save and restore and serialization is generated per language.
- Reason: The upper layer is optional, so it does not have to be used. It only builds callbacks that already exist on its behalf.
- Current status: No implementation. The game's codec decides object value serialization.
- Start condition (proposal): When the burden of writing object value serialization by hand is confirmed for games.

### 5.3 Server physics integration

- Definition: A method that connects map collision information to the physics used for server judgment.
- Current status: No implementation.
- Start condition (proposal): When a game requirement that box-shaped wall judgment cannot meet is confirmed.

### 5.4 UDP unreliable transport

- Definition: A method that sends movement input and snapshots through a transport that tolerates loss.
- Reason: In STREAM (TCP, TLS, WebSocket), if one packet is late, the packets behind it wait too. On a network with loss, momentary stalls occur.
- Decision: Adopted in 0.36.0 (#6533 scope 5). Held input and periodic snapshot fragments use unreliable channels; actions, initial state, removal, and leaving the area of interest use reliable Send. Channel assignment and size rejection handling are defined in [Input and snapshot §6](05-input-and-snapshot.en.md#6-transport-channels).
- Verified scope: managed server and client tests and loopback UDP round trips. Real networks, Unity devices, and the frequency of oversize snapshots are not verified.

### 5.5 Area of interest

- Definition: A filter that sends only the objects near the player.
- Verdict: Adopted. This package provides the feature, and the game opts in by implementing the optional interface `INetworkSyncInterest<TObject>`.
- Implementation: the server [`NetworkSyncSpot.cs`](../../../../../../plugins/network-sync/server/Server/NetworkSyncSpot.cs) receives the visible objects and interest weights from `Select` for each receiver and passes them to the object selector. The tests are in [`NetworkSyncSpotTests`](../../../../../../plugins/network-sync/server/Server.Tests/NetworkSyncSpotTests.cs). The public interface is in [Public interface §8](11-public-interface.en.md#8-optional-interfaces) and in the Korean-only document 13, Area of interest.
- The interface that takes per-receiver selection and the optional cell candidate search helper belong to the lower layer (plugin). The game makes the exact visibility judgment.

### 5.6 Desync checksum

- Definition: A method that compares checksums computed by the server and the client from the state of the same tick to detect that the two states have diverged.
- Verdict: Required. Basis issue: #6612.
- Current status: No implementation. The wire has no checksum field. A prediction mismatch is found only by comparing the whole snapshot.

### 5.7 Network condition simulator

- Definition: A tool that deliberately injects delay, jitter, loss, and reordering so that bad network conditions can be reproduced in tests and development.
- Verdict: Required. Basis issue: #6613.
- Current status: No implementation. Tests build virtual delay on their own inside the test code.


## 6. Techniques with no verdict

- Common types and quantization (interpolation of common types such as position and rotation, and quantization, which reduces size by reducing precision): The verdict and start condition are not decided. The classification as required, optional, or excluded is not decided yet. It is an upper layer candidate. In the current wire, quantization is used only for the display time ratio (`fraction_q16`). Common types are not in this package.

## 7. Undecided

- Adoption, exclusion, requirement, or deferral of common types and quantization, and their start conditions
- Whether to separately provide the upper layer's hitbox record pattern, or whether `INetworkSyncRewindable` fills that role

## 8. Verification requirements

This section is checked using only the server plugin's public options, the wire packets, and the client's public surface.

**Adopted techniques**
- The frame `Advance` returns carries the interpolation ratio, and when the tick to draw is between two stored snapshots, it holds the ticks of the two snapshots and the ratio.
- When prediction is on and a snapshot that does not match the server state is received, `RunTick(in tick)` is called with `tick.IsReplay` true for each tick it runs again.
- For an action with `view`, the server attaches the validation result, and the record lookup returns the state of two ticks and the ratio.
- When the connection drops and reattaches, the client clears the snapshots and returns to the not-ready state.

**Deferred techniques**
- Verification of per-object snapshots is defined in [Input and snapshot §7](05-input-and-snapshot.en.md#7-verification-requirements).
- For a game that does not implement the area of interest, every object is visible to each receiver.
- All packets of this package are sent through STREAM.

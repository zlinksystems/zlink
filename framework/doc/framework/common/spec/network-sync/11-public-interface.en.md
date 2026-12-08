---
title: "Public interface"
---

[Network sync table of contents](README.en.md) · [Previous: 10. Techniques and coverage](10-techniques-and-coverage.en.md)

# Public interface

> This document defines the signature, call timing, return value, and errors of the public declarations that a game uses directly from the server plugin and the Unity connector. The rules of each behavior are owned by the corresponding document; this document defines only the names and shapes through which the game reaches those rules. The techniques that [Techniques and coverage](10-techniques-and-coverage.en.md) marks "Required" are not implemented yet. For the delta snapshot and the area of interest, only optional interfaces that the game implements to opt in are proposed (§8).

> Items marked "(proposal)" are the parts that the interface redesign changes, and they are not implemented yet. Content without the mark is the same as the current implementation. The list of changes is in [§12](#12-differences-from-the-current-implementation-proposal). The redesign does not change the Framework. Each "(decided)" in this document carries the owner's approval time as its basis (the list of times is in [§12](#12-differences-from-the-current-implementation-proposal)). What has no approval is marked "(proposer's decision, awaiting approval)", and anything else not yet implemented is marked "(proposal)". What could not be decided is in [§10](#10-undecided). Points without an implementation are marked "(proposal)".

## 1. Scope and namespaces

- The public declarations of the server plugin are in the namespaces `Zlink.NetworkSync.Server` and `Zlink.NetworkSync.Simulation`. The namespaces stay as they are today (decided: approved 07:05, v2 §2.1). The validation result types (`NetworkSyncActionValidation`, `NetworkSyncActionValidationStatus`) and the policy enum `NetworkSyncLateActionPolicy` stay in `Zlink.NetworkSync.Simulation`, and the validation result types are public types (§4.2). The new types (the game contract `INetworkSyncGame`, the input view `NetworkSyncStep`, the options `NetworkSyncOptions`, the input source `NetworkSyncInputSource`, the rewind contract `INetworkSyncRewindable`, and the optional interfaces `INetworkSyncInterest` and `INetworkSyncDeltaEncoder`) go in `Zlink.NetworkSync.Server` (proposal). `INetworkSyncDeltaDecoder`, which the client uses, goes in the client namespace `Zlink.NetworkSync` (proposal). `NetworkSyncOverloadPolicy` is not public (proposal, §3).
- The public declarations of the Unity connector (client) are in the namespace `Zlink.NetworkSync`.
- Types and members that are not in this document (the wire v1 packet classes, the tick core, the clock, and the sample storage structures) are not public interface. The game does not use them directly. [wire v1](../../../../../../plugins/network-sync/protocol/README.md) owns wire v1.
- Code examples are C#.

## 2. Server: match Spot

The core contract that the game implements on the server is `INetworkSyncGame<TInput, TAction, TState>` (proposal). The game only decides how to advance one tick (`Step`) and how to produce the state (`Capture`). The plugin owns the tick loop, the timeline, input selection, and snapshot sending. A convenience base class, `NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState>`, implements this contract and does the work of connecting it to the Framework Spot; the game creates the match Spot by inheriting this class. A path where the game implements only the interface needs subscription points that the Framework does not have, so it is outside this scope (§9).

**Core contract (proposal)**

```csharp
public interface INetworkSyncGame<TInput, TAction, TState>
{
    // Called by the server once per tick. A synchronous call; do not wait inside.
    // step is valid only during this call.
    void Step(in NetworkSyncStep<TInput, TAction> step);

    // Called once when it is time to send a snapshot and there is a receiver. The returned value goes to all receivers.
    TState Capture();

    // The value to use for the tick when a player has no input and there is no previous input to hold.
    // The default is default(TInput).
    TInput MissingInput(string actorId) => default!;
}
```

**Base class**

```csharp
public abstract class NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState>
    : IZLinkSpot<TActor>, INetworkSyncGame<TInput, TAction, TState>
    where TSpot : NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState>
    where TActor : class, IZLinkActor
{
    protected NetworkSyncSpot(IZLinkSpotContext context, ILogger logger);

    public IZLinkSpotContext Context { get; }

    // The options. The game overrides it (proposal). §3
    protected virtual NetworkSyncOptions Options => new();

    // Overridden by the game under the Framework Spot names (proposal). The base class calls them after its own handling.
    protected virtual void Configure();
    protected virtual ValueTask OnInitializeAsync(CancellationToken ct);
    protected abstract ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId, ZLinkMessage request, CancellationToken ct);
    protected virtual ValueTask OnJoinedActorAsync(TActor actor, CancellationToken ct);
    protected virtual ValueTask OnLeaveActorAsync(TActor actor, CancellationToken ct);
    protected virtual ValueTask OnDisconnectActorAsync(TActor actor, CancellationToken ct);
    protected virtual ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct);

    // INetworkSyncGame
    public abstract void Step(in NetworkSyncStep<TInput, TAction> step);
    // Not called when the game implements INetworkSyncInterest, so it need not be implemented. With neither the interface nor an override, the configuration step rejects it. §2.1, §8
    public virtual TState Capture();
    public virtual TInput MissingInput(string actorId);
}
```

- Type arguments: `TSpot` is the Spot the game creates by inheriting, `TActor` is the game's Actor type, `TInput` is the input sent every tick, `TAction` is a one-shot action, and `TState` is the full state carried in a snapshot. The three types are serialized with a Framework codec (the option `Codec`, §3). Today only JSON is implemented. `TSpot` stays because the Framework checks that the type of a Spot connection such as a timer handler is exactly the actual type of the Spot (`framework/languages/dotnet/src/Zlink.Framework/Runtime/Spots/ZLinkSpotDescriptorFactory.cs:223,261`, on origin/main).
- What the base class does on the game's behalf: registering the `network-sync-tick` timer, registering the input and ping handlers, observing membership, creating and cleaning up the snapshot receivers, and the connection that passes input packets to the Spot. There is no second lifecycle vocabulary for this. The game overrides the Framework Spot names (`Configure`, `OnInitializeAsync`, `OnActorJoinAsync`, `OnJoinedActorAsync`, `OnLeaveActorAsync`, `OnDisconnectActorAsync`, `OnClosingAsync`), and the base class does its own handling and then calls that virtual (decided: approved 07:05, v2 §2.2; if this call order does not fit the Framework in the implementation, only the call order changes and the names stay. Today they are `ConfigureMatch`, `OnMatchInitializeAsync`, `AdmitPlayerAsync`, `OnPlayerJoinedAsync`, `OnPlayerLeftAsync`, `OnPlayerDisconnectedAsync`, and `OnMatchClosingAsync`).
- Registration: register the match Spot with SpotWide execution and disable relocation. The plugin does not check this ([Tick loop §5](04-tick-loop.en.md#5-spot-registration)). The game's session handler calling `NetworkSyncSession.TryRelayAsync` is also the same as today (§5).
- The constructor takes the `IZLinkSpotContext` and the logger that the Framework passes. Through `Context`, the game uses the Spot identifier (`SpotId`), timers, handler registration, and closing. `SpotId` is the `match_id` of wire v1.

### 2.1 Callback timing and contract

Every callback runs one at a time on the Spot handler queue. A callback may change game state.

- `Configure()`: called once in the Spot configuration step, right after the base class registers the input and ping handlers and reads and checks `Options` (proposal). The default implementation does nothing. The game uses it to register its own handlers. An exception is passed through as is. Today it is `ConfigureMatch(match)`, where the options and the `RewindHistory` registration were made.
- `OnInitializeAsync(ct)`: called once at Spot initialization, before the match timeline is created and the `network-sync-tick` timer is registered. The default implementation completes immediately. Today it is `OnMatchInitializeAsync`.
- `OnActorJoinAsync(actorId, request, ct)`: called for each join request of a player. It returns `ZLinkSpotActorJoinResult.Accept()` or `Reject()`. The game must implement this callback. Today it is `AdmitPlayerAsync`.
- `OnJoinedActorAsync(actor, ct)`: called after the join is accepted and the player has entered the match. Today it is `OnPlayerJoinedAsync`.
- `OnLeaveActorAsync(actor, ct)`: called after the player has left the match. The server clears that player's input record and snapshot receive state ([Reconnect §3](08-reconnect.en.md#3-when-leaving-a-match-and-rejoining)). Today it is `OnPlayerLeftAsync`.
- `OnDisconnectActorAsync(actor, ct)`: called when the Framework reports that the player's connection closed. If a new connection binds to the same Actor first, the disconnect of the old connection is not reported. The game decides in this callback the time policy for pausing or removing the player. The plugin keeps no timer ([Reconnect §1](08-reconnect.en.md#1-while-disconnected)). Today it is `OnPlayerDisconnectedAsync`.
- `OnClosingAsync(context, ct)`: called when the Spot closes. The server cleans up all receivers before this callback. Today it is `OnMatchClosingAsync`.
- `MissingInput(actorId)`: returns the value to use as the input of a tick when a player has no input and there is no previous input to hold. The game does not have to implement it, and if it does not, it returns `default(TInput)` (proposal; today it is `GetMissingInput`, which is `abstract` and must be implemented). Override it only when a per-player value (such as an AI proxy input) is needed. [Input and snapshot §3](05-input-and-snapshot.en.md#3-deciding-the-input-used-for-a-tick) owns the rule.
- `Step(in step)`: runs one simulation tick. It is a synchronous call and does not wait inside ([Tick loop §4](04-tick-loop.en.md#4-simulation-calls)). `step` is valid only during this call and is not stored elsewhere (§4). Today it is `Step(epoch, tick, inputs)`.
- `Capture()`: called once when it is time to send a snapshot and there is at least one receiver, and the same value goes to all receivers. The value must be immutable after capture. It returns the full state. It is `virtual` in the base class, and when the game implements `INetworkSyncInterest<TState>` the server does not call this `Capture()`, so it need not be implemented (decided: approved 07:08 and 07:52 recommended decision, §8). The game uses delta by implementing an optional interface (proposal, §8; [Techniques and coverage §5](10-techniques-and-coverage.en.md#5-techniques-not-implemented-and-start-conditions)). A Spot that neither implements `INetworkSyncInterest` nor overrides `Capture()` is rejected in the configuration step with an `InvalidOperationException` ("Capture() or INetworkSyncInterest is required") (PM decision, needs the owner's confirmation). Making it `virtual` removed the compile-time protection, so the error is stopped early in the configuration step instead of late at the first snapshot. Today it is `CaptureSnapshot()`.
- Errors: when an unhandled exception occurs during tick processing such as `Step` or `Capture`, the server requests the Spot to close and rethrows the exception. It does not wait for the close to finish ([Tick loop §1](04-tick-loop.en.md#1-ownership-of-the-tick-number)).

## 3. Server: match options

The game sets the match options by overriding `Options` of `NetworkSyncSpot` (proposal). The way of calling one method per option is removed, and the values are gathered into one options object, `NetworkSyncOptions`. This is the only way to set options. If it is not overridden, every option has its default value.

```csharp
protected virtual NetworkSyncOptions Options => new();

public sealed record NetworkSyncOptions
{
    public int TickRate { get; init; } = 30;
    public int SnapshotRate { get; init; } = 20;
    public TimeSpan InputHold { get; init; } = TimeSpan.FromMilliseconds(150);
    public NetworkSyncLateActionPolicy LateAction { get; init; } = NetworkSyncLateActionPolicy.Drop;
    public NetworkSyncRewindFailurePolicy RewindFailure { get; init; } = NetworkSyncRewindFailurePolicy.Current;
    public string Codec { get; init; } = "application/json";
}

public enum NetworkSyncRewindFailurePolicy { Reject, Current, Clamp }
```

**Options**
- `TickRate`: ticks per second. Default 30. It must be greater than 0, at most 1,000,000, and at most the clock frequency.
- `SnapshotRate`: snapshots per second. Default 20. It must be greater than 0 and at most `TickRate` (proposal; today only greater than 0 is checked).
- `InputHold`: how long to hold the previous input when input stops arriving. Default 150 milliseconds. It must be 0 or more (proposal). The server holds for up to `⌈InputHold / tick length⌉` ticks. This replaces the fixed 5 ticks of today with a time. [Input and snapshot §3](05-input-and-snapshot.en.md#3-deciding-the-input-used-for-a-tick) owns the rule.
- `LateAction`: the policy for a one-shot action that arrives after its target tick. The values are `Drop` and `NextTick`, and the default is `Drop`. [Overload and late actions §2](09-overload-and-late-actions.en.md#2-late-one-shot-actions) owns it.
- `RewindFailure`: the policy when the view-time validation of an action fails. The values are `Reject`, `Current`, and `Clamp`, and the default is `Current`. [Lag compensation](07-lag-compensation.en.md) owns the meaning of the values. It matters only to a game that implements the rewind contract (`INetworkSyncRewindable`).
- `Codec` (proposal): the content type string of the Framework codec that serializes `TInput`, `TAction`, `TState` (and the delta `TDelta`). The default is JSON (`application/json`). The codecs the Framework provides are JSON, Protobuf (`application/x-protobuf`, `ZLinkProtobufCodec`), and MessagePack (`application/x-msgpack`, `ZLinkMessagePackCodec`), and the codec registry finds a codec by the content type string (`framework/languages/dotnet/src/Zlink.Framework/Runtime/Codecs/ZLinkCodecRegistryBuilder.cs`, `framework/languages/dotnet/src/Zlink.Framework.Codecs.Protobuf/ZLinkProtobufCodec.cs`, `framework/languages/dotnet/src/Zlink.Framework.Codecs.MessagePack/ZLinkMessagePackCodec.cs`, on origin/main). Supporting all three codecs is the goal (decided: 07:53 codec support). In the configuration step the server rejects a string that is not a registered codec with an `ArgumentException` (proposal). The client must use the same codec as the server (decided: 07:53 codec support). Today is different. Wire v1 encodes every packet with the default `framework-json-v1` profile and the game-owned `input`, `payload`, and `state` are JSON as well ([wire v1](../../../../../../plugins/network-sync/protocol/README.md), lines 4 and 6), and the Unity client rejects a connector with a non-default `PayloadCodec` with an `ArgumentException` (`plugins/network-sync/connector/unity/com.zlink.network-sync/Runtime/NetworkSyncClient.cs:103`). So using a codec other than JSON needs a change to the wire and the client (proposal), and its shape is not decided (§10). The codec enum of the Unity connector has `Json`, `MessagePack`, and `Protobuf` (`framework/languages/dotnet/src/Systems.Zlink.Stream.Connector/Contracts/ZlinkStreamEnums.cs:11`). Whether the Unity client can use those codecs has not been checked (unverified).
- When it is read: the server reads `Options` only once in the configuration step and checks all of its values (proposal). A change in what `Options` returns after it is read is not reflected. An undefined enum value or an out-of-range value is an `ArgumentOutOfRangeException`, and the same exception is passed out of Spot configuration. If `Options` returns `null`, it is an `ArgumentNullException`.
- There is no rule of setting each option only once, and there is no builder.
- The options object is used by reading `Options` once in the configuration step. The Spot sets `Options` by overriding it (decided: 07:52 recommended decision).

**Values that are not public (proposal)**
- `WakeupBudget` (half of one tick length), `MaxInterpolationDelay` (three times the snapshot interval, `3 / snapshots per second` seconds), and `OverloadPolicy` (only `Resync`) stay as internal values at today's defaults, and the game cannot change them. They have a single value or are tied to the internal implementation, so there is nothing for the game to choose. Calls that used these values go away (§12).

**Rewind record (proposal)**
- A game that wants lag compensation also implements `INetworkSyncRewindable<TRewind>` on the match Spot. Right after running one simulation tick, the server calls `CaptureRewind()` and keeps the record of that tick. The returned value must be immutable afterward. The record is a fixed-size ring indexed by tick number, and it is cleared when the timeline is re-aligned ([Lag compensation](07-lag-compensation.en.md)).
- The server decides `TRewind` in the configuration step by reading the `T` of `INetworkSyncRewindable<T>` that the Spot implements (decided: 07:52 recommended decision). If the `T` of `TryGetRewound<T>` of an action differs from this value, the server throws an exception in the configuration step (decided: 07:52 recommended decision; the exception type is not decided, §10). If one Spot implements `INetworkSyncRewindable` with two different `T`, which `T` is used is not decided (§10).
- A game that does not implement it keeps no record, and `TryGetRewound` is always `false`. The steps of today, receiving a record object from the builder, keeping it in a Spot field, and checking `null` before registration, go away. The exception rules (a `null` capture and registering twice) go away with them.

```csharp
public interface INetworkSyncRewindable<TRewind>
{
    TRewind CaptureRewind();
}
```

## 4. Server: tick input and rewind query

### 4.1 Tick input

The `NetworkSyncStep<TInput, TAction>` that `Step` receives is a read-only view of the time of one tick and the per-player input (proposal). It is a `ref struct`, so it cannot be kept outside the `Step` call.

```csharp
public readonly ref struct NetworkSyncStep<TInput, TAction>
{
    public long Epoch { get; }
    public long Tick { get; }
    public TimeSpan DeltaTime { get; }
    public ReadOnlySpan<NetworkSyncPlayerInput<TInput, TAction>> Players { get; }
}

public readonly struct NetworkSyncPlayerInput<TInput, TAction>
{
    public string ActorId { get; }
    public TInput Input { get; }
    public long? LastAppliedInputTick { get; }
    public NetworkSyncInputSource Source { get; }
    public ReadOnlySpan<NetworkSyncAction<TAction>> Actions { get; }
}

public enum NetworkSyncInputSource { Received, Held, Missing }

public readonly struct NetworkSyncAction<TAction>
{
    public ulong Id { get; }
    public TAction Payload { get; }
    public NetworkSyncActionValidation? Validation { get; }
    public bool TryGetRewound<TRewind>(out NetworkSyncRewindFrame<TRewind> frame);
}
```

- `Epoch` is the timeline number and `Tick` is the tick number the server counts. `LastAppliedInputTick` is the tick at which that player's input was last applied, and it is `null` if there is none yet. Both put the values of the current implementation back into the input view (decided: 07:52 recommended decision). Today they are the argument of `Step(epoch, tick, inputs)` and `NetworkSyncPlayerInput.LastAppliedInputTick`.
- `Players` are the players whose input was decided for this tick. An element of a `ReadOnlySpan` cannot be a `ref struct`, so `NetworkSyncPlayerInput` is a `readonly struct` and `Players` is a `ReadOnlySpan` (decided: 07:52 recommended decision; the v2 document made `NetworkSyncPlayerInput` a `ref struct`).
- `DeltaTime` is the length of one tick and is `1 / TickRate` seconds (proposal). The game uses it to compute movement and does not have to know `TickRate` separately. [Tick loop §6](04-tick-loop.en.md#6-undecided) records the rounding rule.
- `Input` is one of the input received on this tick, the held previous input, or the value `MissingInput` produced. `Source` (`Received`, `Held`, `Missing`) tells which (proposal; `Source` replaces today's `UsedFallbackInput`). The wire's `used_fallback_input` is true for `Held` and `Missing`. [Input and snapshot §3](05-input-and-snapshot.en.md#3-deciding-the-input-used-for-a-tick) owns the rule.
- The `Id` in `Actions` is the `action_id` the client attached. `Validation` is `null` for an action without a view time, and otherwise it is the server's validation result. The rewind query for an action that carries a view time is done with `TryGetRewound` of §4.2.

### 4.2 Rewind query

```csharp
public readonly record struct NetworkSyncRewindFrame<TRewind>(
    long FromTick, TRewind From, long ToTick, TRewind To, double Fraction);
```

- `action.TryGetRewound(out frame)` (proposal) returns `true`, and fills `frame` with the two records and the fraction, only when the action carried a view time, the server's validation result is accepted (`Accepted`) or adjusted (`Clamped`), and the records of both its `FromTick` and `ToTick` remain. Otherwise (no view time, `Rejected`, `Current`, the rewind contract not implemented, or the record was pushed out) it is `false` and `frame` is the default value. It does not throw. The option `RewindFailure` decides what to do when validation fails. [Lag compensation](07-lag-compensation.en.md) owns the decision rules.
- `NetworkSyncActionValidation` (`Status`, `FromTick`, `ToTick`, `Fraction`) is a public type and is exposed as `NetworkSyncAction.Validation` (decided: 07:52 recommended decision). When `TryGetRewound` is `false`, the game tells `Rejected` from `Current` by `Status` of `Validation`. The relation is this. `Validation` is the judgment the server made, and `TryGetRewound` is a convenience call that adds the record lookup to that judgment. Even when `Validation.Status` is `Accepted` or `Clamped`, `TryGetRewound` is `false` if the record was pushed out, and `Validation` stays as it was. If `Validation` is `null`, the action has no view time.
- Today `NetworkSyncAction` carries the validation result (`ViewValidation`) and the game calls `TryGet(validation, out frame)` of the record object. In the proposal `ViewValidation` is renamed `Validation` and the record lookup becomes one `TryGetRewound`.

## 5. Server: session connection

```csharp
public static class NetworkSyncSession
{
    public static ValueTask<bool> TryRelayAsync(
        ZLinkSessionDispatchContext dispatch, ZLinkMessage payload, IZLinkSessionActor? actor);
}
```

- The game's session handler calls `TryRelayAsync` first for each packet it receives. `actor` is the authenticated Actor of the current binding that the game selects. The Framework is not changed, so this call is still the game's in the redesign.
- A return of `true` means the packet belongs to network sync, so the game does not process it further. `false` means it is not a network sync packet, so the game processes it.
- It returns `true` when the packet name is `NetworkSyncInputV1` or `NetworkSyncPingV1`. Among them, the following are dropped without being passed to the Actor: when `actor` is `null`, when `dispatch.CanReply` is true (a packet that arrived as a call awaiting a response), and when the byte length of an input packet is 0 or exceeds 4,096. The rest are passed to the match Spot with `actor.RelayAsync(payload)`.
- An exception that `RelayAsync` throws is passed through as is.

## 6. Client

`NetworkSyncClient<TInput, TAction, TState>` of the Unity connector owns the clock and snapshots of one Actor attached to one match. The type arguments are the same `TInput`, `TAction`, and `TState` as on the server. Call it from the same thread that runs the connector.

```csharp
public sealed class NetworkSyncClient<TInput, TAction, TState> : IDisposable
{
    public NetworkSyncClient();

    public void Attach(IZlinkStreamConnector connector, string matchId);
    public ValueTask<NetworkSyncFrame<TState>> Advance(
        TimeSpan deltaTime, TInput input, CancellationToken cancellationToken = default);
    public void Fire(TAction action);
    public void EnablePrediction(
        INetworkSyncPredictor<TInput, TState> predictor, int maxRecordBytes = 1_048_576);
    public void Dispose();
}

public readonly struct NetworkSyncFrame<TState>
{
    public bool HasState { get; }
    public ulong FromTick { get; }
    public ulong ToTick { get; }
    public TState From { get; }
    public TState To { get; }
    public double Ratio { get; }
    public bool IsHolding { get; }
    public bool RequiresResynchronization { get; }
}
```

- The constructor does not take the snapshot interval (decided: approved 07:05, v2 §2.3). The server announces the snapshot interval through the optional field `snapshot_us` of the anchor (decided: 07:52 recommended decision; adding the field is a wire change, so the wire document part is a proposal, together with the wire document revision), and an old server that does not send it makes the client use 50 milliseconds ([Timeline anchor §1](03-timeline-anchor.en.md#1-anchor)). Changing the server's `SnapshotRate` does not require matching the client. Today it is the constructor argument `snapshotInterval` (default 50 milliseconds).
- `Attach(connector, matchId)`: registers the match's pong and snapshot handlers and observes connection state changes. The connector must use manual dispatch (`ZlinkStreamDispatchMode.Manual`) and the default JSON codec. The errors are `InvalidOperationException` when already attached, `ArgumentNullException` when `connector` is `null`, `ArgumentException` when `matchId` is empty or the connector options do not fit, and `ObjectDisposedException` when already disposed. `matchId` must equal the `SpotId` of the server Spot. Do not call it again on reconnect. The client handles connection state changes by itself ([Reconnect §2](08-reconnect.en.md#2-when-reattaching)).
- `Advance(deltaTime, input, ct)` (proposal): call it once per frame after the connector's dispatch is processed. It merges today's `Update`, `SendInputAsync`, `TryGetClientTickInterval`, `TryGetInterpolation`, and `TryGetPredictionTickInterval`. Inside, it sends a ping that is due, adjusts the tick rate, sends `input` as an input packet when it is time, and returns the snapshot to draw now. [Prediction and rollback §2.1](06-prediction-and-rollback.en.md#21-frame-call-advance-proposal) owns the rule. `Advance` stays a `ValueTask` (decided: 07:52 recommended decision; the v2 document is synchronous), and the game calls the connector's dispatch before `Advance` as it does today (decided: 07:52 recommended decision; example in §7).
  - When it is not attached or not ready ([Time synchronization §7](02-time-synchronization.en.md#7-ready-state)), it does not send an input and `HasState` is `false`.
  - When the target tick is at or below the target tick already sent, it does not send an input.
  - If `ct` is already canceled, it throws `OperationCanceledException`. [Input and snapshot](05-input-and-snapshot.en.md) owns the target tick, the `action_id` assignment, and the rule for attaching a view time.
- `Fire(action)` (proposal): submits a one-shot action (such as firing). It goes in the next input sent. The client keeps an action that has not reached the server and sends it again. Today the game passes it in the `actions` argument of `SendInputAsync` and keeps it itself when `false` returns.
- `NetworkSyncFrame` (proposal): the one frame that `Advance` returns. When `HasState` is `false`, there is no state to draw yet (before ready, or the hold time ended with no new snapshot), and the other values are not used. When it is `true`, it holds the two snapshots to draw now (`From`, `To`) and the ratio `Ratio` between them. When `FromTick` equals `ToTick` (`IsHolding`), the last snapshot is shown as is and `Ratio` is 0. It has the same content as today's `SnapshotPair`. [Timeline anchor](03-timeline-anchor.en.md) owns the rule.
- `RequiresResynchronization`: `true` when the client's tick lead is too far from the target and the match must restart ([Prediction and rollback](06-prediction-and-rollback.en.md)). Today it is a property of the client and is updated when `TryGetClientTickInterval` is called. In the proposal it is carried in the frame that `Advance` returns.
- `Dispose()`: releases the handler registrations and the connector reference. It may be called more than once.

### 6.1 Prediction

```csharp
public interface INetworkSyncPredictor<TInput, TState>
{
    byte[] Save();
    void Restore(TState? server);
    void RunTick(ulong tick, TInput input, bool replay);
    bool Matches(TState? server, byte[] predicted);
}
```

- `client.EnablePrediction(predictor, maxRecordBytes)` turns prediction on with one call (decided: 07:52 recommended decision). It replaces the builder that today's `Prediction(predictor)` returns and its `Enable()`. If `predictor` is `null`, it is an `ArgumentNullException`, and if prediction is already on, it is an `InvalidOperationException`.
- `maxRecordBytes`: the maximum bytes the prediction record uses. The default is 1 MiB (1,048,576). A value of 0 or less is an `ArgumentOutOfRangeException`. It replaces today's `MaxRecordBytes(bytes)`.
- `Save()`: returns the state after running a tick as a byte array. The plugin keeps that array, so the same array must not be reused.
- `Restore(server)`: restores the game state to the state the server confirmed.
- `RunTick(tick, input, replay)`: runs one simulation tick. When `replay` is true, it is running again to correct a mismatch with the server.
- `Matches(server, predicted)`: returns `true` when the server state and the saved prediction are equal within the tolerance the game decides.
- When prediction is on, `Advance` first runs the target tick with `RunTick` before it sends the input. `Advance` decides the next tick the prediction will run and the time until then, so `TryGetPredictionTickInterval` does not exist (proposal). [Prediction and rollback](06-prediction-and-rollback.en.md) owns the call order and the replay rule.

## 7. Minimal usage example

The order is server registration → client connection → input → snapshot reception. The types are chosen for the example.

**Server: Spot and session connection**

```csharp
public readonly record struct Move(double X, double Y);
public readonly record struct Fire(double X, double Y);
public sealed record WorldState(IReadOnlyDictionary<string, Move> Positions);

public sealed class DuelSpot : NetworkSyncSpot<DuelSpot, PlayerActor, Move, Fire, WorldState>
{
    private readonly Dictionary<string, Move> positions = new();

    public DuelSpot(IZLinkSpotContext context, ILogger<DuelSpot> logger) : base(context, logger) { }

    protected override NetworkSyncOptions Options => new() { TickRate = 30, SnapshotRate = 20 };

    protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId, ZLinkMessage request, CancellationToken ct) =>
        ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public override void Step(in NetworkSyncStep<Move, Fire> step)
    {
        var dt = step.DeltaTime.TotalSeconds;
        foreach (var player in step.Players)
        {
            positions.TryGetValue(player.ActorId, out var current);
            positions[player.ActorId] = new Move(current.X + player.Input.X * dt, current.Y + player.Input.Y * dt);
        }
    }

    public override WorldState Capture() => new(new Dictionary<string, Move>(positions));
}

// The game's session handler. The game defines PlayerActor
public async ValueTask OnDispatchAsync(
    ZLinkSessionDispatchContext dispatch, ZLinkMessage payload, CancellationToken ct)
{
    if (await NetworkSyncSession.TryRelayAsync(dispatch, payload, Context.Actors.Bound.SingleOrDefault()))
        return;
    // The game's handling of other packets
}
```

**Client: connection, input, and snapshot reception** (the game defines PlayerActor, deltaTime, firePressed, ReadMove, ReadFire, and Draw)

```csharp
var connector = ZlinkStreamConnectorFactory.Create(new ZlinkStreamConnectorOptions
{
    Endpoint = endpoint,
    DispatchMode = ZlinkStreamDispatchMode.Manual,
});
await connector.Connect.Async(ct);

var client = new NetworkSyncClient<Move, Fire, WorldState>();
client.Attach(connector, matchId);        // matchId is the SpotId of the server Spot

while (running)
{
    await connector.Dispatch.Async(ct);   // processes the received pongs and snapshots

    if (firePressed)
        client.Fire(ReadFire());          // one-shot action; the client keeps it and resends it

    var frame = await client.Advance(deltaTime, ReadMove(), ct);   // ping, input send, and interpolation
    if (frame.HasState)
        Draw(frame.From, frame.To, frame.Ratio);
}
```

- On the server, `Step` receives the input every tick and changes the state, and at each snapshot time `Capture` sends the same full state to all receivers.
- Before the client is ready, `Advance` does not send an input and `HasState` is `false`. It is ready once a time synchronization sample and two snapshots have been collected.

## 8. Optional interfaces (proposal)

The game opts in to the delta snapshot and the area of interest by implementing an interface. A game that does not implement them receives the same full-state `Capture()` for every receiver as today, and an existing game does not change. The following is a proposal with no implementation. The delta snapshot and area of interest behavior is defined in the Korean-only drafts 12, Delta snapshot, and 13, Area of interest.

```csharp
public interface INetworkSyncInterest<TState>
{
    TState CaptureFor(string recipientActorId);
}

// for the server
public interface INetworkSyncDeltaEncoder<TState, TDelta>
{
    TDelta Diff(TState previous, TState current);
}

// for the client
public interface INetworkSyncDeltaDecoder<TState, TDelta>
{
    TState Apply(TState baseline, TDelta delta);
}
```

- `INetworkSyncInterest<TState>.CaptureFor(recipientActorId)`: returns a different state for each receiver. When the game implements this interface on the match Spot, the server calls it once per receiver at each snapshot time. The returned value must be immutable after capture. The name differs from `Capture` to avoid an overload (decided: 07:52 recommended decision). When this interface is implemented, the server does not call the argument-less `Capture()`, and because `Capture()` is `virtual` in the base class, the game is exempt from implementing `Capture()` (decided: approved 07:08).
- `INetworkSyncDeltaEncoder<TState, TDelta>.Diff(previous, current)`: used by the server. It returns the difference between two states as `TDelta`. `INetworkSyncDeltaDecoder<TState, TDelta>.Apply(baseline, delta)`: used by the client. It returns the full state made by applying the delta to the base state. The applied result must equal the full state of the same tick. They are split in two so that the server and the client do not share one interface (decided: 07:52 recommended decision). One class may implement both.
- The server decides whether to use them by whether the game's match Spot implements `INetworkSyncDeltaEncoder` (proposal). The client registers an object that implements `INetworkSyncDeltaDecoder` (the name and order of the registration call are not decided, §10). `TDelta` is also serialized with the option `Codec`.
- When both interfaces are implemented, the base of the delta differs for each receiver (Korean-only draft 13, Area of interest, §5).

## 9. Not in the public interface

Of the techniques that [Techniques and coverage](10-techniques-and-coverage.en.md) lists as "Required" or "Deferred", the delta snapshot and the area of interest have only the optional interfaces of §8 proposed. The following are later features, and their public interfaces are not defined.

- desync checksum
- network condition simulator
- state definition code generation
- server physics integration
- UDP transport

Reason: these features do not change the contract of `Step` and `Capture` (the input view and the work of producing state), so leaving their public interfaces undefined now does not affect the contract of this document. Common types and quantization have no verdict, and quantization is used only for the view-time fraction of the wire (`fraction_q16`).

### 9.1 Later work: the path where the game implements only the interface

A path where the game does not inherit the base class, implements only `INetworkSyncGame`, and registers it with one line (for example `UseNetworkSync`) is outside this scope. It needs the following in the Framework, which does not exist today or has not been checked (unverified). This paragraph is not an implementation plan. The four items below are kept only as a list, and using any of them is a Framework change, so it needs separate approval.

- A Spot membership subscription point: a way to observe join, leave, and disconnect from outside the Spot's implementation
- One-line session handler registration: a way to remove the wiring where the game's session handler calls `TryRelayAsync`
- Reading or checking the SpotWide execution mode and the relocation setting from the plugin
- Relaxing the timer handler type match: a way to let the plugin use the check that the Spot type of a timer handler must be exactly the actual type of the Spot (`ZLinkSpotDescriptorFactory.cs:223,261`)

## 10. Undecided

This section holds only what could not be decided. Other design decisions are written in the body above with their approval basis, and those without one are marked "(proposer's decision, awaiting approval)".

- The wire shape when a codec other than JSON (Protobuf, MessagePack) is used through the option `Codec`: wire v1 encodes packets as `framework-json-v1` and `input`, `payload`, and `state` are JSON. Whether to turn only these three fields into bytes encoded by the codec, whether to change the whole packet to the codec, and whether to raise the wire version are not decided.
- How the client and the server agree on the codec: whether the server announces the codec through the anchor or a handshake or the client specifies it (including whether through a connector option or an argument of `NetworkSyncClient`), how a mismatch is reported and rejected, and compatibility with old clients and servers are not decided. Today the Unity client rejects a non-default `PayloadCodec`.
- Whether the Unity client can use the Protobuf and MessagePack codecs (unverified).
- The exception type thrown when the `T` of `TryGetRewound<T>` differs from the `TRewind` read in the configuration step, and the handling when one Spot implements `INetworkSyncRewindable` with two or more different `T`.
- The name and order (before or after `Attach`) of the call that registers the delta interface on the client. The interface names and methods are a 07:52 recommended decision.
- Whether the configuration step warns (or requires an implementation) when `TInput` is a reference type and the game does not implement `MissingInput` is not decided (decide before implementation).
- Whether `Advance` can become a synchronous call (unverified), and the final form of whether `Advance` calls the connector's dispatch itself ([Prediction and rollback §5](06-prediction-and-rollback.en.md#5-undecided)). The proposal is a `ValueTask` and the game calls dispatch (decided: 07:52 recommended decision).
- Whether to ignore an anchor with a different `snapshot_us` in the same `epoch` ([Timeline anchor §5](03-timeline-anchor.en.md#5-undecided)). The rule for writing an omittable field in the wire is written as a proposal in the wire-owning document [wire v1](../../../../../../plugins/network-sync/protocol/README.md).
- The rewind record rule per receiver when one Spot uses `INetworkSyncRewindable` together with area of interest or delta (Korean-only draft 13, Area of interest, §4).

## 11. Verification requirements

This section is checked only through the public options and callbacks of the server plugin and the public surface of the client.

**Server options**
- If `TickRate` of `Options` is 0, the check in the configuration step throws an `ArgumentOutOfRangeException`.
- If `SnapshotRate` is greater than `TickRate`, the same check rejects it (proposal).
- If `Options` is not overridden, the values are the defaults (30, 20, 150 milliseconds, `Drop`, `Current`) (proposal).
- `Options` is read only once, in the configuration step (proposal).
- In a game that does not implement `INetworkSyncRewindable`, `TryGetRewound` is always `false` (proposal).
- A Spot that neither implements `INetworkSyncInterest` nor overrides `Capture()` gets an `InvalidOperationException` in the configuration step ("Capture() or INetworkSyncInterest is required") (proposal).
- If `Options.Codec` is not a registered content type, the configuration step throws an `ArgumentException` (proposal).
- If the `T` of `TryGetRewound<T>` differs from the `T` of `INetworkSyncRewindable<T>` the Spot implements, the configuration step throws an exception (proposal).

**Server callbacks**
- The value from a player who sent input appears in that player's `Step` input, and `Source` is `Received`. On a tick with no input, `Source` is `Held` within the hold time and `Missing` after it (proposal).
- The `Missing` input of a game that does not implement `MissingInput` is `default(TInput)` (proposal).
- `DeltaTime` of the `Step` input view is `1 / TickRate` seconds (proposal).
- The base class passes `OnActorJoinAsync`, `OnJoinedActorAsync`, `OnLeaveActorAsync`, `OnDisconnectActorAsync`, and `OnClosingAsync` to the game after its own handling (proposal).
- `TryGetRewound` returns `false` for a `Rejected` or `Current` validation result, and `Validation.Status` of the same action tells `Rejected` from `Current` (proposal).
- `Epoch` and the per-player `LastAppliedInputTick` of the input view equal the server's values (proposal).

**Optional interfaces (proposal, when implemented)**
- A game that implements neither `INetworkSyncInterest` nor `INetworkSyncDeltaEncoder` receives the same full state for every receiver.
- The remaining checks are defined by the Korean-only drafts 12, Delta snapshot (§8), and 13, Area of interest (§6).

**Session connection**
- An input packet of length 0 is not passed to the Actor, and `TryRelayAsync` returns `true`.
- It returns `false` for a packet that does not belong to network sync.

**Client**
- Before ready, `Advance` does not send an input and `HasState` is `false` (proposal).
- An action of `Fire` that did not reach the server goes in the next input (proposal).
- When the anchor has no `snapshot_us`, the client uses 50 milliseconds (decided: 07:52 recommended decision).
- Attaching a connector that is not manual dispatch throws `ArgumentException`.
- Calling `Attach` twice throws `InvalidOperationException`.
- Calling `EnablePrediction` twice throws `InvalidOperationException` (proposal).

## 12. Differences from the current implementation (proposal)

This section collects only the points where the proposal above differs from the current implementation. What the proposal does not change: the Framework (no Framework API such as a subscription point, session registration, or reading the execution mode is added), the `NetworkSyncSpot` base class and the `TSpot` type argument, `NetworkSyncSession`, the prediction callbacks, `Attach` of the client, and the namespaces.

**Handling of old names (decided: 07:52 recommended decision): keep them as `[Obsolete]` for one release.** This plugin has already been released (evidence below), so they are not removed at once. The targets are the seven renamed lifecycle callbacks (`ConfigureMatch`, `OnMatchInitializeAsync`, `AdmitPlayerAsync`, `OnPlayerJoinedAsync`, `OnPlayerLeftAsync`, `OnPlayerDisconnectedAsync`, `OnMatchClosingAsync`), `GetMissingInput`, the builder methods (`TickRate(...)` and so on), and `UsedFallbackInput`. They are removed in the release after that. Had it not been released, they would have been removed at once.

**Call rule between old and new names (proposal, public API change, needs the owner's confirmation):** the base class calls only the new name, and the default implementation of the new name calls the old name. So a game that overrides only the old name works as it does today, a game that overrides only the new name runs only the new name, and a game that overrides both runs only the new-name override (the old name runs only when the new-name override calls `base`).

**Approval basis (the owner, KST):** 07:05 go-ahead on the recommended redesign v2 (v2 document §2.1 to 2.3: `INetworkSyncGame`, `NetworkSyncStep`, `Options`, `Advance`, `Fire`, removing `snapshotInterval`, `EnablePrediction`), 07:08 include and implement the delta and area-of-interest interfaces, 07:25 to 07:26 the convenience base class `NetworkSyncSpot`, 07:52 "as recommended" (the recommended decisions of "§10 undecided to recommended decisions" that the supervisor posted at 07:50 in #mcp: overriding `Options`, `Players` (`ReadOnlySpan` with `readonly struct`), `Advance` (`ValueTask`, the game calls dispatch), the optional anchor field `snapshot_us`, reading `TRewind`, public `Validation`, restoring `Epoch` and `LastAppliedInputTick`, splitting the delta Encoder/Decoder, `CaptureFor`, `EnablePrediction`, document edits, handling of old names, and so on), 07:53 codec support. The "Basis" column below says which of these times applies. Anything in none of them is "proposer's decision, awaiting approval".

Release investigation (git records, on origin/main):
- The server NuGet package `Zlink.NetworkSync.Server` (`IsPackable`, `PackageId`) is in `plugins/network-sync/server/Server/Zlink.NetworkSync.Server.csproj`, and both that file and `.github/workflows/release-dotnet.yml`, which packs it (`dotnet pack ... Zlink.NetworkSync.Server.csproj` and a check of `lib/net8.0/Zlink.NetworkSync.Server.dll`), are in the tag `framework-dotnet/v0.35.0` (commit `991d77bbff`, #3774).
- The release note `doc/building/release-notes/framework-dotnet-0.35.0.md`, line 92, announces "NetworkSync is optional" (#3774, #5783).
- The `package.json` version of the Unity UPM package `com.zlink.network-sync` is 0.35.0 at the tag `framework-dotnet/v0.35.0` and 0.35.1 at the tag `framework-dotnet/v0.35.1` (commit `d50acba58d`, 2026-12-06).
- Whether it was actually uploaded to nuget.org and whether an external game uses it have not been checked (unverified). The evidence stops at the tags and the release workflow.

| Area | Today | Proposal | Compatibility impact | Basis |
|---|---|---|---|---|
| Core contract | `abstract` `Step(epoch, tick, inputs)` and `CaptureSnapshot()` of `NetworkSyncSpot` | The base class implements `Step(in step)` and `Capture()` (`virtual`) of `INetworkSyncGame`, and the game overrides them | The override signature changes and becomes a compile error | Approved 07:05 (v2 §2.1) |
| Lifecycle names | `ConfigureMatch`, `OnMatchInitializeAsync`, `AdmitPlayerAsync`, `OnPlayerJoinedAsync`, `OnPlayerLeftAsync`, `OnPlayerDisconnectedAsync`, `OnMatchClosingAsync` | Framework names `Configure`, `OnInitializeAsync`, `OnActorJoinAsync`, `OnJoinedActorAsync`, `OnLeaveActorAsync`, `OnDisconnectActorAsync`, `OnClosingAsync` | The old names stay as `[Obsolete]` for one release and are removed in the next | Names: approved 07:05 (v2 §2.2). Keeping `[Obsolete]` for one release: 07:52 recommended decision (already released, confirmed). Call rule between old and new names: proposal, needs the owner's confirmation |
| Options | 8 builder methods (`TickRate` and so on), once each | Override `protected virtual NetworkSyncOptions Options`, read once in the configuration step | The builder methods are `[Obsolete]` for one release and removed in the next | Approved 07:05 (v2 §2.2); overriding `Options` is a 07:52 recommended decision. Builder `[Obsolete]`: 07:52 recommended decision |
| Codec | JSON fixed for both server and client | The option `Codec` (default JSON, supporting Protobuf and MessagePack is the goal) | The default is JSON, so existing games are not affected. The wire and client changes are undecided (§10) | 07:53 codec support. Wire and client changes are a proposal |
| Values made non-public | The game can change `WakeupBudget`, `MaxInterpolationDelay`, and `OverloadPolicy` | Internal values | A game that changed them loses the value. Whether any game changes these has not been checked (unverified) | Approved 07:05 (v2 §2.2) |
| Input hold | Fixed at 5 ticks | `InputHold` 150 milliseconds (`⌈InputHold / tick length⌉` ticks) | Same at 30 ticks per second, 9 ticks at 60 | Approved 07:05 (v2 §2.2) |
| Missing input | `GetMissingInput` is `abstract` | `MissingInput`, `virtual`, default `default(TInput)` | The old name is `[Obsolete]`. A newly written game that forgets to implement it gets no compile error and `default(TInput)` is used. If `TInput` is a reference type it becomes `null` and `Step` may throw `NullReferenceException` | Approved 07:05 (v2 §2.1). Old name `[Obsolete]`: 07:52 recommended decision |
| Input view | `NetworkSyncInputs` (`Count`, indexer), the `epoch` argument of `Step`, `LastAppliedInputTick` | `NetworkSyncStep` (`Epoch`, `Tick`, `DeltaTime`, `Players`), per-player `LastAppliedInputTick` kept | Code that read it becomes a compile error. The `epoch` and `LastAppliedInputTick` values remain | Approved 07:05 (v2 §2.1); restoring `Epoch` and `LastAppliedInputTick` is a 07:52 recommended decision. `readonly struct` elements of `Players`: 07:52 recommended decision (v2 has `ref struct`) |
| Input source | `UsedFallbackInput` (bool) | `Source` (`Received`, `Held`, `Missing`) | The old property is `[Obsolete]` for one release. The wire `used_fallback_input` stays | Approved 07:05 (v2 §2.1). Old property `[Obsolete]`: 07:52 recommended decision |
| Tick length | The game must know `TickRate` separately | `DeltaTime` of the input view | An addition, so no impact | Approved 07:05 (v2 §2.1) |
| Lag compensation | The record object returned by `RewindHistory(capture)` of the builder is kept in a Spot field and queried with `NetworkSyncAction.ViewValidation` and `TryGet` | Implement `INetworkSyncRewindable<TRewind>.CaptureRewind()`, then `NetworkSyncAction.Validation` (public `NetworkSyncActionValidation`) and `TryGetRewound` | The record object and the registration step go away. `ViewValidation` is renamed `Validation`. `RewindFailurePolicy` becomes `NetworkSyncRewindFailurePolicy` | 07:52 recommended decision (reading `TRewind`, public `Validation`) |
| Client constructor | `snapshotInterval` argument | No argument, the server announces it with `snapshot_us` of the anchor | Code that passed the argument becomes a compile error. An old server that does not send `snapshot_us` makes the client use 50 milliseconds | Removing `snapshotInterval`: approved 07:05 (v2 §2.3). Anchor `snapshot_us`: 07:52 recommended decision. Adding the wire field: proposal, together with the wire document revision |
| Client frame calls | `Update`, `SendInputAsync`, `TryGetInterpolation`, `TryGetClientTickInterval`, `TryGetPredictionTickInterval`, `RequiresResynchronization` | `Advance` (`ValueTask`), `Fire`, `NetworkSyncFrame`. The game calls connector dispatch | Five calls go away. The game's tick-interval wait and sent-action keeping code is removed | `Advance` and `Fire`: approved 07:05 (v2 §2.3). `Advance` as a `ValueTask` and the game calling dispatch: 07:52 recommended decision (v2 is synchronous) |
| Turning on prediction | `MaxRecordBytes` and `Enable()` on the builder `Prediction(predictor)` returns | One call `EnablePrediction(predictor, maxRecordBytes)` | The old calls are `[Obsolete]` for one release | `EnablePrediction`: 07:52 recommended decision. The `maxRecordBytes` argument: proposer's decision, awaiting approval (not in the v2 signature) |
| Delta and area of interest | None | Optional interfaces `INetworkSyncDeltaEncoder`, `INetworkSyncDeltaDecoder`, `INetworkSyncInterest` | No impact if not implemented | Approved 07:08 (include and implement), 07:52 recommended decision (`CaptureFor`, Encoder/Decoder split) |
| Wire | No `snapshot_us` in the anchor | Optional field `snapshot_us` in the anchor (the snapshot delta is Korean-only draft 12) | Wire v1 has no rule for writing an omittable field, so the optional-field rule and `snapshot_us` are written as a proposal in [wire v1](../../../../../../plugins/network-sync/protocol/README.md) | Proposal, together with the wire document revision (protocol README in the same PR) |
| `Capture()` default | Compiles without the interface or an override (`abstract` becomes `virtual`) | Without the interface and without an override, the configuration step throws `InvalidOperationException` | A game that implements neither is stopped in the configuration step | PM decision, needs the owner's confirmation |
| Old-name calls | No rule | Only the new name is called; the default of the new name calls the old name | A game overriding only the old name works as before | Proposal, public API change, needs the owner's confirmation |

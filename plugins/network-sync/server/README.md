<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync server plugin

`Zlink.NetworkSync.Server` is the server plugin that runs one match in one ZLink Framework User Spot. `Simulation/` is the match tick and input buffer core, which does not reference the Framework. `Server/` connects that core to the public Framework API (Spot timer, SpotWide execution, typed Actor packet handlers, `BoundSession.Send`). The wire format is owned by [`../protocol/`](../protocol/README.md).

## Usage

- A match Spot derives from `NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState>` and overrides `OnActorJoinAsync`, `Step(in NetworkSyncStep)` and `Capture()` (or implements `INetworkSyncInterest<TState>` instead of `Capture()`). Override `Options` to set `NetworkSyncOptions` (tick rate, snapshot rate, `InputHold`, late-action and rewind-failure policies, codec). The Framework lifecycle names (`Configure`, `OnInitializeAsync`, `OnJoinedActorAsync`, `OnLeaveActorAsync`, `OnDisconnectActorAsync`, `OnClosingAsync`) are protected virtual and run after the base class's own work. Register the Spot with SpotWide execution and relocation disabled.
- The old names (`ConfigureMatch`, `OnMatchInitializeAsync`, `AdmitPlayerAsync`, `OnPlayerJoinedAsync`, `OnPlayerLeftAsync`, `OnPlayerDisconnectedAsync`, `OnMatchClosingAsync`, `GetMissingInput`, the `NetworkSyncMatchBuilder` methods, `UsedFallbackInput`) are `[Obsolete]` for one release; each new name's default calls the old one.
- Only `application/json` is supported as `Options.Codec`; the other Framework codecs fail at configuration with `NotSupportedException`.
- **Session dispatch must go through `NetworkSyncSession.TryRelayAsync`.** The input byte limit is checked only at the Session ingress against the original payload length, because the typed Spot handler does not receive the original bytes. Input forwarded to the Actor without this call skips the size check.
- Each recipient holds at most one send admission in progress and the newest snapshot not yet sent. Ticks never wait for an admission, so a slow client does not block the Spot.
- If the simulation (`Step` or `Capture`) throws, the timer stops and the Spot closes.
- Implement `INetworkSyncDeltaEncoder<TState, TDelta>` on the Spot to send deltas against the snapshot a client acknowledged with `last_snapshot_tick`; the first snapshot, a missing or unknown baseline, a new epoch and a delta not smaller than the full state are sent as full state.

### Rewinding action views

Implement `INetworkSyncRewindable<TRewind>` on the Spot. The plugin calls `CaptureRewind()` after every simulation tick. In `Step`, ask each action for its rewound view and judge against the interpolated view when it is available; otherwise use the current state (`action.Validation` tells `Rejected` from `Current`):

```csharp
public int CaptureRewind() => CapturePositions();

public override void Step(in NetworkSyncStep<Input, Action> step)
{
    foreach (var player in step.Players)
        foreach (var action in player.Actions)
        {
            if (action.TryGetRewound<Positions>(out var f))
                Hit(Lerp(f.From, f.To, f.Fraction));
            else
                Hit(current);
        }
}
```

The game chooses which state to capture and how to interpolate it. The plugin owns the bounded tick history and returns the validated adjacent records.

## Metrics

The server plugin owns the `zlink.network_sync` meter (versioned with the plugin assembly). Its `zlink.network_sync.actions.late_dropped` counter, unit `{action}`, counts one-time actions dropped under `LateActionPolicy.Drop` when their input arrives after the target tick. It has no tags. Subscribe with `MeterListener` or OpenTelemetry `AddMeter("zlink.network_sync")`.

## Verification

`dotnet test Simulation.Tests` and `dotnet test Server.Tests` (Server.Tests needs Redis at `ZLINK_REDIS_TEST_ENDPOINT`, default `127.0.0.1:6379`). CI is `.github/workflows/network-sync-server.yml`.

From `plugins/network-sync/server`, build and test against packages made from this checkout. Set `NUGET_PACKAGES` to a fresh directory if the same package versions are already cached:

```bash
source_dir=$(bash ../../../scripts/local-package/dotnet/build-framework-wsl.sh)
export RestoreAdditionalProjectSources="$source_dir"
dotnet build Server && dotnet test Server.Tests
```

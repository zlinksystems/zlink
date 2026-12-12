<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync server plugin

`Zlink.NetworkSync.Server` is the server plugin that runs one match in one ZLink Framework User Spot. `Simulation/` is the match tick and input buffer core, which does not reference the Framework. `Server/` connects that core to the public Framework API (Spot timer, SpotWide execution, typed Actor packet handlers, `BoundSession.Send`). The wire format is owned by [`../protocol/`](../protocol/README.md).

## Usage

- Register the Spot with SpotWide execution and relocation disabled. Call `options.Codecs.Use(new NetworkSyncWireCodec())` once in the host configuration.
- Derive from `NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject>`. Implement `OnActorJoinAsync`, `Step(in NetworkSyncStep)` and `CaptureObjects(writer)`. At each snapshot opportunity, call `writer.Put(id, value)` for every live object. An ID omitted from the next capture is removed. Treat captured values as immutable.
- Implement `INetworkSyncInterest<TObject>.Select` to provide recipient-specific visibility and weights. Override `Options` to configure the tick rate, snapshot rate, fragment budget, input hold, action policies and game-value codec. The accepted codecs are JSON, Protobuf and MessagePack.
- Route session packets through `NetworkSyncSession.TryRelayAsync`. It checks the original input payload length before typed Actor dispatch.
- The snapshot selector spends each recipient's fragment budget on newly visible objects and accumulated priority. Initial state and removals use reliable Send. Core size rejection controls unreliable fragment splitting.
- A simulation, capture or interest-selection exception stops the tick handler and closes the Spot.

### Rewinding action views

Implement `INetworkSyncRewindable<TRewind>` on the Spot. The plugin calls `CaptureRewind()` after every simulation tick. In `Step`, ask each action for its rewound view and judge against the interpolated view when it is available; otherwise use the current state (`action.Validation` tells `Rejected` from `Current`):

```csharp
public Positions CaptureRewind() => CapturePositions();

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

The server plugin owns the `zlink.network_sync` meter (versioned with the plugin assembly). Its `zlink.network_sync.actions.late_dropped` counter, unit `{action}`, counts one-time actions dropped under `LateActionPolicy.Drop` when their input arrives after the target tick. `zlink.network_sync.objects.too_large` counts records redirected to reliable Send after Core rejects the single-object unreliable fragment. Subscribe with `MeterListener` or OpenTelemetry `AddMeter("zlink.network_sync")`.

## Verification

`dotnet test Simulation.Tests` and `dotnet test Server.Tests` (Server.Tests needs Redis at `ZLINK_REDIS_TEST_ENDPOINT`, default `127.0.0.1:6379`). CI is `.github/workflows/network-sync-server.yml`.

From `plugins/network-sync/server`, build and test against packages made from this checkout. Set `NUGET_PACKAGES` to a fresh directory if the same package versions are already cached:

```bash
source_dir=$(bash ../../../scripts/local-package/dotnet/build-framework-wsl.sh)
export RestoreAdditionalProjectSources="$source_dir"
dotnet build Server && dotnet test Server.Tests
```

# ZLink Network Sync for Unity

Install this UPM package in a native Unity project and include the `netstandard2.1`
`Zlink.Stream.Connector` assembly and its managed dependencies. Use the connector's
default JSON profile and Manual dispatch mode.

For a player build with managed stripping, preserve the reflected types in your
project's `Assets/link.xml`. Add the game DTOs alongside the two assemblies below.
[Unity managed code stripping](https://docs.unity3d.com/2022.3/Documentation/Manual/ManagedCodeStripping.html#LinkXMLAnnotation)

```xml
<linker>
  <assembly fullname="Zlink.NetworkSync" preserve="all" />
  <assembly fullname="Systems.Zlink.Stream.Connector" preserve="all" />
</linker>
```

Attach one client after the match has been joined and one Actor is bound to the
connector. Keep that client for the Actor's participation in the match. The
application owns joining, connecting, and disposing the connector. Dispose the sync
client when leaving or when the connection ends.

On each frame, finish the connector's `Dispatch.Async()`, then await the client's
`Advance(deltaTime, input, ct)` on the same thread. `Advance` sends the clock probe,
paces the client tick, sends `input` when a tick is due, and returns a
`NetworkSyncFrame<TState>` to draw. The constructor takes no snapshot interval; the
server announces it in the timeline anchor (50 ms is used when it is absent).

```csharp
var client = new NetworkSyncClient<Move, Fire, WorldState>();
client.Attach(connector, matchId);        // matchId is the server Spot's SpotId

while (running)
{
    await connector.Dispatch.Async(ct);   // receive pongs and snapshots

    if (firePressed)
        client.Fire(ReadFire());          // kept and resent by the client until it is sent

    var frame = await client.Advance(deltaTime, ReadMove(), ct);   // ping, input, interpolation
    if (frame.HasState)
        Draw(frame.From, frame.To, frame.Ratio);
}
```

`Fire(action)` queues a one-shot action (for example a shot) that rides on the next
input. Actions that could not be sent are kept and resent by the client.

`NetworkSyncFrame<TState>` has `HasState`, `FromTick`, `ToTick`, `From`, `To`, `Ratio`,
`IsHolding`, and `RequiresResynchronization`. When `HasState` is `false` there is
nothing to draw yet (the client is preparing, or the hold period expired without a
new snapshot) and the other values must not be used. `IsHolding` means the last
snapshot is shown as is and `Ratio` is 0. Treat the received states as read-only.

Enable client prediction once with `client.EnablePrediction(predictor)`, where
`predictor` implements `INetworkSyncPredictor<TInput, TState>`. An optional
`maxRecordBytes` (default 1 MiB) limits the prediction record. Once enabled,
`Advance` runs the target tick through `RunTick` before it sends the input.

If the server sends delta snapshots, register the game's decoder with
`client.UseDeltaDecoder(decoder)` (`INetworkSyncDeltaDecoder<TState, TDelta>`). It can
be registered once.

The earlier names `SendInputAsync`, `Update`, `TryGetInterpolation`,
`TryGetClientTickInterval`, `TryGetPredictionTickInterval`, the
`NetworkSyncClient(TimeSpan snapshotInterval)` constructor, and
`Prediction(...).Enable()` are `[Obsolete]` and will be removed in the next release.
See `network-sync-fps-demo` for a complete client.

For Unity EditMode tests, make `com.zlink.network-sync` testable in the consumer's
`Packages/manifest.json`. Run the `Zlink.NetworkSync.EditorTests` assembly in the
Unity Test Runner. From the ZLink checkout, run `ArtifactsPath="$PWD/.artifacts" dotnet test Tests/Managed~` from this
package to exercise the clock and the shared wire fixtures without Unity.

# ZLink Network Sync for Unity

Install this UPM package in a native Unity project and include the `netstandard2.1`
`Zlink.Stream.Connector` assembly and its managed dependencies. Use Manual dispatch
mode. For a JSON match, leave `PayloadCodec` unset.

For a binary match, configure `ZlinkStreamConnectorOptions.PayloadCodec` with a
Unity-compatible implementation of both `IZlinkStreamPayloadCodec` and
`IZlinkStreamCodecRegistration`. The registration uses `application/x-protobuf`
with `ZlinkStreamCodec.Protobuf`, or `application/x-msgpack` with
`ZlinkStreamCodec.MessagePack`. Match the server codec and game DTO schema. The
consumer project supplies the serializer assemblies and any generated formatters or
Protobuf messages required by its Unity player. The Framework codec packages target
.NET 8.0. Input uses the default JSON profile. Snapshots carry object values as codec bytes in a Raw envelope. Application packets
sent through the connector's typed API still use the connector's configured codec.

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
`NetworkSyncFrame` with the render tick. The constructor takes no snapshot interval; the
server announces it in the timeline anchor (50 ms is used when it is absent).

```csharp
var client = new NetworkSyncClient<Move, Fire, PlayerState>();
client.Attach(connector, matchId);        // matchId is the server Spot's SpotId

while (running)
{
    await connector.Dispatch.Async(ct);   // receive pongs and snapshots

    if (firePressed)
        client.Fire(ReadFire());          // kept and resent by the client until it is sent

    var frame = await client.Advance(deltaTime, ReadMove(), ct);   // ping, input, interpolation
    if (frame.HasState)
        foreach (var id in client.Objects)
            if (client.Objects.TryGet(id, out var sample))
                Draw(id, sample.From, sample.To, sample.Ratio);
}
```

`Fire(action)` queues a one-shot action (for example a shot) that rides on the next
input. Actions that could not be sent are kept and resent by the client.

`NetworkSyncFrame.HasState` indicates whether a render tick is available.
`client.Objects` stores each object's newest samples. It publishes appearance
and removal events during `Advance`. Treat the received object values as read-only.

Enable client prediction with `client.WithPrediction(predictor)`, where
`predictor` implements `INetworkSyncPredictor<TInput, TAction, TObject>`. The
optional `maxRecordBytes` argument defaults to 1 MiB. Once prediction is enabled,
`Advance` runs the target tick through `RunTick` before sending input.

See `network-sync-fps-demo` for a complete client.

For Unity EditMode tests, make `com.zlink.network-sync` testable in the consumer's
`Packages/manifest.json`. Run the `Zlink.NetworkSync.EditorTests` assembly in the
Unity Test Runner. From the ZLink checkout, run `ArtifactsPath="$PWD/.artifacts" dotnet test Tests/Managed~` from this
package to exercise the clock and the shared wire fixtures without Unity.

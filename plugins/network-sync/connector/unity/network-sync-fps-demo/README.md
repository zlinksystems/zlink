# Network Sync FPS demo

The native Unity client joins a two-player duel over WebSocket STREAM. The Game
view predicts the local player's position and interpolates other players, health
and the server snapshot ticks.

## Prediction

The local player runs one normalized movement step immediately for each input
tick. Walls, map bounds and movement budgets remain server authoritative; when
the local result differs from a server snapshot, Network Sync restores the server
position and replays later inputs. Shooting remains server authoritative.

1. From this directory, run `dotnet build Managed~/Demo.Managed.csproj -c Release`.
   This builds the demo's managed client and stages its STREAM connector and
   dependencies in `Assets/Plugins`. Unity imports Network Sync from the sibling
   `com.zlink.network-sync` package.
2. From
   [the FPS template](../../../../../framework/languages/dotnet/templates/fps-entry-lobby/my-game),
   run `./run-server.sh --network-sync` (or `run-server.cmd --network-sync`).
   Copy the STREAM endpoint printed by the foreground runner.
3. Open this directory in Unity 6000.0.83f1 and open `Assets/Duel.unity`. Enter Play
   Mode. Run a second native instance from the same scene, for example by building
   a standalone player. Enter the same endpoint and distinct player IDs in both
   instances and select **Join duel**.
4. Use WASD to move. Click the play area to aim and fire. The server applies both on
   its simulation ticks. Other players use the two received states and ratio returned
   by the Network Sync client; your player uses its predicted position.

The Unity Test Runner's EditMode tab includes
`Zlink.NetworkSync.Tests.ConsumerTests.AttachesToManagedConnector`.

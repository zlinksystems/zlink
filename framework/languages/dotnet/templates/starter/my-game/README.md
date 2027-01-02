# MyGame (.NET Starter)

Minimal ZLink Framework starter template. By default it runs as a single process with an in-memory location store and requires no Docker or external services. When you are ready to scale out, pass a layout name (`session`, `room`, or `api`) to the same executable with an etcd location store.

## Prerequisites

Install the .NET 8 SDK. Run scripts in Bash or PowerShell 7 on Windows. Docker is only needed if you run multi-server layouts against the sample etcd container in `docker-compose.yml`.

`Directory.Packages.props` pins Framework and the STREAM connector to `0.35.0`. NuGet restores from nuget.org only. Do not add repository source references or a private feed.

## Code layout

- [server/MyGame.Server/Program.cs](server/MyGame.Server/Program.cs): chooses the server layout (`single`, `session`, `room`, `api`) in one `switch` block. Unknown layout names fail before starting the server.
- [server/MyGame.Server/Parts.cs](server/MyGame.Server/Parts.cs): role registration helpers (`Rooms`, `RoomCalls`, `Players`, `Api`, `ApiCalls`) shared between single-server and multi-server layouts.
- [server/MyGame.Server/PlayerSession.cs](server/MyGame.Server/PlayerSession.cs): starter WebSocket STREAM session.
- [server/MyGame.Server/PingHandler.cs](server/MyGame.Server/PingHandler.cs): starter `api` ClientServer request handler.

## Run a single server (no Docker)

Run the server directly with no arguments, or use the helper script:

```bash
./run-server.sh
```

On Windows:

```powershell
.\run-server.cmd
```

Or run the executable directly:

```bash
dotnet run --project server/MyGame.Server
```

On startup the server logs one line with the selected layout, location store kind, registered roles, and bound listener endpoints:

```text
Started layout=single store=in-memory roles=rooms,api,api-calls,players listeners=game=tcp://127.0.0.1:...,api=tcp://127.0.0.1:...,players=ws://0.0.0.0:7000
```

Passing an unknown layout name exits with an error before opening any listeners:

```bash
dotnet run --project server/MyGame.Server -- unknown
```

## Run multi-server layouts

Start an etcd location store (for example `docker compose up -d location`), set `HOST_IP`, and launch each layout from the same executable:

```bash
HOST_IP=127.0.0.1 dotnet run --project server/MyGame.Server -- api
HOST_IP=127.0.0.1 dotnet run --project server/MyGame.Server -- room
HOST_IP=127.0.0.1 dotnet run --project server/MyGame.Server -- session
```

`STREAM_BIND` (default `ws://0.0.0.0:7000`) and `ETCD_ENDPOINT` (default `http://127.0.0.1:2379`) may be overridden via environment variables.

## Local e2e (no Docker)

```bash
./run-e2e.sh
./run-e2e.sh --scenario connect
./run-e2e.sh --check-structure
```

PowerShell:

```powershell
.\run-e2e.cmd
.\run-e2e.cmd -Scenario connect
.\run-e2e.cmd -CheckStructure
```

The `connect` scenario starts the single server without Docker, connects a public STREAM connector, invokes the `api` channel `PingHandler`, and verifies drain and clean shutdown. A successful run prints `✓ connect` and `Scenarios: 1/1 passed`. Logs are written under `.logs/run-<id>/`.

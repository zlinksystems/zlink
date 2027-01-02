# MyGame (Java Starter)

Minimal ZLink Framework starter template. By default it runs as a single process with an in-memory location store and requires no Docker or external services. When you are ready to scale out, pass a layout name (`session`, `room`, or `api`) to the same executable with an etcd location store.

## Prerequisites

Install JDK 25. Run scripts in Bash or PowerShell 7 on Windows. Docker is only needed if you run multi-server layouts against the sample etcd container in `docker-compose.yml`.

`build.gradle.kts` pins Framework `0.34.2` and binding `1.26.0`. Gradle resolves them from Maven Central only. Do not add repository source references or a private repository.

## Code layout

- [server/app/src/main/java/MyGame/server/Program.java](server/app/src/main/java/MyGame/server/Program.java): chooses the server layout (`single`, `session`, `room`, `api`) in one `switch` block. Unknown layout names fail before starting the server.
- [server/app/src/main/java/MyGame/server/Parts.java](server/app/src/main/java/MyGame/server/Parts.java): role registration helpers (`rooms`, `roomCalls`, `players`, `api`, `apiCalls`) shared between single-server and multi-server layouts.
- [server/app/src/main/java/MyGame/server/PlayerSession.java](server/app/src/main/java/MyGame/server/PlayerSession.java): starter WebSocket STREAM session.
- [server/app/src/main/java/MyGame/server/PingHandler.java](server/app/src/main/java/MyGame/server/PingHandler.java): starter `api` ClientServer request handler.

## Run a single server (no Docker)

```bash
./run-server.sh
```

Or run the server directly with no arguments:

```bash
./gradlew :server:app:run
```

On startup the server logs one line with the selected layout, location store kind, registered roles, and bound listener endpoints:

```text
Started layout=single store=in-memory roles=rooms,api,api-calls,players listeners=game=tcp://127.0.0.1:...,api=tcp://127.0.0.1:...,players=ws://0.0.0.0:7000
```

Passing an unknown layout name exits with an error before opening any listeners:

```bash
./gradlew :server:app:run --args="unknown"
```

## Run multi-server layouts

Start an etcd location store (for example `docker compose up -d location`), set `HOST_IP`, and launch each layout from the same executable:

```bash
HOST_IP=127.0.0.1 ./gradlew :server:app:run --args="api"
HOST_IP=127.0.0.1 ./gradlew :server:app:run --args="room"
HOST_IP=127.0.0.1 ./gradlew :server:app:run --args="session"
```

`STREAM_BIND` (default `ws://0.0.0.0:7000`) and `ETCD_ENDPOINT` (default `http://127.0.0.1:2379`) may be overridden via environment variables.

## Local e2e (no Docker)

```bash
./run-e2e.sh
./run-e2e.sh --scenario connect
./run-e2e.sh --check-structure
```

The `connect` scenario starts the single server without Docker, connects a public STREAM connector, invokes the `api` channel `PingHandler`, and verifies drain and clean shutdown.

Validated against the published Framework 0.34.2 packages.

# TicTacToe Kotlin

Kotlin version of the TicTacToe framework sample.

The Kotlin TicTacToe client and server roles use JSON payloads for STREAM,
channel, actor, and room Spot messages.
The client verification flow lives in `TicTacToeClientScenario`.

The sample is split into standalone Spring role projects:

- `Client`: sends an HTTP `CreateGameHttpReq` to the API role, opens two STREAM
  connections to the Play role, authenticates both players, joins one game, and
  plays a fixed winning sequence. It also registers typed STREAM handlers for
  `GameStateNotify` and `PlayerJoinedNotify`.
- `Server`: starts one Spring Boot role per process. Use `play` or `api` to run
  a role. The API role exposes the `/games` HTTP endpoint plus
  `AuthenticatePlayer` channel handler. The Play role owns the STREAM endpoint,
  actor runtime, entry Spot, game Spot, and the framework Location
  Store used for remote Spot routing.
- `Shared`: holds the message contracts used by the client, API role, Play
  role, and STREAM messages.

Run the standalone role sample check:

```bash
./run_sample.sh
```

On Windows:

```powershell
pwsh -NoProfile -ExecutionPolicy Bypass -File .\run_sample.ps1
```

The runner starts a dedicated Location server container on a loopback port and
removes it on success or failure. It does not reuse an existing server. Each run
also gets its own Location Store namespace.

The executable documented path is the sample runner. It creates the per-run
endpoint and Location Store configuration, starts the API and Play processes, runs the
client, checks the stream and flow markers, and removes the resources it
created:

```bash
./run_sample.sh
```

The sample does not provide a checked-in `application.properties`; a manual
role launch without the runner would not have the required endpoint and
Location Store settings.

# Bingo

Two-client Session/API/Play sample check with the Location Store.

The client opens only the Session stream endpoint. Each player authenticates,
requests matching, receives game-start push after the second join, submits a
3 x 3 card, and waits for server timer draw and game-ended notifications. The
client never sends draw requests.

The Java Bingo client and server roles use Protobuf payloads for STREAM
messages. Shared contains only the message contracts used by those roles.
The client verification flow lives in `BingoClientScenario`.

Run the complete sample scenario on Linux or WSL:

```bash
./run_sample.sh
```

On Windows:

```powershell
pwsh -NoProfile -ExecutionPolicy Bypass -File .\run_sample.ps1
```

The runner starts a dedicated Location server container and, for the sample's
own match queue, a dedicated Redis container. Both listen on a loopback port and are
removed on success or failure. The runner does not reuse an existing server.
Each run also gets its own Location Store namespace and Redis key prefix.

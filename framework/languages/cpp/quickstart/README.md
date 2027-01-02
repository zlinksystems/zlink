[English](./README.md) | [한국어](./README.ko.md)

# C++ Quickstart

The smallest project: two processes that call each other once over a channel, with no location
store — the client names the server's endpoint directly. The site page
`framework/doc/framework/cpp/quickstart.ko.md` reads its code blocks from these files.

This directory is `quickstart/` in the `zlink-cpp-examples` repository. It installs the same way
as `tutorial/` and `samples/`: one `bootstrap.cmake` and the published, platform-specific
framework prebuilt from GitHub Releases.

| | Purpose |
|---|---|
| **quickstart** (here) | Install through the first reply. Adds no features |
| tutorial (`tutorial/`) | Adds features one at a time. The feature guides read this code |
| samples (`samples/`) | Applications with a complete business flow |

## Prerequisites

Bash blocks run on Linux, macOS, and WSL; PowerShell blocks run on Windows PowerShell 7. `cmd` is not supported.

Install the following tools:

| Tool | Windows | Linux / WSL |
|---|---|---|
| C++20 compiler | Visual Studio 2022 17.4 or later or Visual Studio 2026 with the **Desktop development with C++** workload | GCC 13 or later |
| CMake | 3.24 or later | 3.24 or later |
| Ninja | not needed | recommended; Makefiles are used when it is absent |

Nothing else is needed: no zlink repository, package manager, Node.js, or distribution Boost.
`bootstrap.cmake` downloads and extracts the published prefix. If `tutorial/` or `samples/` was
bootstrapped already, reuse its tree to avoid downloading and extracting the same archive again:
`cmake -DZLINK_ROOT=../tutorial/.zlink -P bootstrap.cmake`.

## Download and install

Clone the [`zlink-cpp-examples`](https://github.com/zlinksystems/zlink-cpp-examples) repository.
Every command below runs inside its `quickstart/` directory.

`bootstrap.cmake` does the install — it is the first line of the [Build](#build) block. It
downloads this platform's framework prebuilt from GitHub Releases, extracts its single consumer
prefix into `.zlink/install/`, and configures this project into `build/`. The archive carries Core,
the C++ binding, framework libraries, and `nlohmann_json`; no package manager runs on the
consumer machine. From the second run on it reuses the downloaded archive and extracted prefix.
To start over, delete `.zlink/` and `build/`.

## Build

**Linux · macOS · WSL — bash**

```bash title="linux"
cmake -P bootstrap.cmake
cmake --build build --parallel
```

**Windows — PowerShell 7**

```powershell title="windows"
cmake -P bootstrap.cmake
cmake --build build --config Release --parallel
```

Two executables come out — under `build\Release\` on Windows, `build/` on Linux.

## Run

The server listens on `tcp://127.0.0.1:7301`; the client listens on `127.0.0.1:7302`, connects to the
server, and serves `GET /hello/{name}` on `http://127.0.0.1:5083`.

**Linux · macOS · WSL — bash**

```bash title="linux"
./build/quickstart_server > server.log 2>&1 &
echo $! > server.pid
./build/quickstart_client > client.log 2>&1 &
echo $! > client.pid
for i in $(seq 1 60); do curl -sf http://127.0.0.1:5083/hello/world > /dev/null && break; sleep 1; done
```

**Windows — PowerShell 7**

```powershell title="windows"
$server = Start-Process -NoNewWindow .\build\Release\quickstart_server.exe -RedirectStandardOutput server.out -RedirectStandardError server.log -PassThru
$server.Id | Set-Content server.pid
$client = Start-Process -NoNewWindow .\build\Release\quickstart_client.exe -RedirectStandardOutput client.out -RedirectStandardError client.log -PassThru
$client.Id | Set-Content client.pid
foreach ($i in 1..60) { $answer = curl.exe -s http://127.0.0.1:5083/hello/world; if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 1 }
if ($LASTEXITCODE -ne 0) { throw 'quickstart did not come up' }
```

## Verify

Examples smoke runs this block exactly as written.

**Linux · macOS · WSL — bash**

```bash title="linux"
set -e
curl -sf http://127.0.0.1:5083/hello/world | grep -q '"hello, world"'
echo "quickstart=ok"
```

**Windows — PowerShell 7**

```powershell title="windows"
if ((curl.exe -s http://127.0.0.1:5083/hello/world) -notmatch '"hello, world"') { throw 'quickstart failed' }
Write-Output 'quickstart=ok'
```

The answer is `"hello, world"` with status 200.

## Stop

Stop the processes started by the Run section.

**Linux · macOS · WSL — bash**

```bash title="linux"
for pid in "$(cat client.pid)" "$(cat server.pid)"; do
  pkill -TERM -P "$pid" 2>/dev/null || true
  kill "$pid" 2>/dev/null || true
done
```

**Windows — PowerShell 7**

```powershell title="windows"
foreach ($file in 'client.pid', 'server.pid') {
  if (-not (Test-Path $file)) { continue }
  $processId = Get-Content $file
  if ($processId -match '^[0-9]+$' -and (Get-Process -Id $processId -ErrorAction SilentlyContinue)) {
    taskkill /PID $processId /T /F | Out-Null
    if ($LASTEXITCODE -ne 0) { continue }
  }
  Remove-Item $file
}
```

## Running from an IDE

`bootstrap.cmake` records the exact arguments it configured this folder with as the preset `zlink`
in `CMakeUserPresets.json`. Visual Studio, Rider and CLion read that preset when they open the
folder, so after one bootstrap the IDE continues in the same `build/`. The bootstrap rewrites the
file every time; it is not edited by hand.

1. Run `cmake -P bootstrap.cmake` from the [Build](#build) section once in a terminal (an IDE cannot
   run a `-P` script).
2. **Visual Studio 2022 or 2026**: File › Open › Folder on this directory. Pick the preset `zlink`
   in the CMake settings; configuration completes and the startup item list shows `quickstart_server` and `quickstart_client`. Start the
   server first, then the client.
3. **Rider or CLion**: open this directory's `CMakeLists.txt` as the project. Enable the preset
   `zlink` under Settings › Build, Execution, Deployment › CMake; configuration completes and run
   configurations for `quickstart_server` and `quickstart_client` appear.
4. Stop with the IDE's Stop button; the IDE ends the process tree, so the [Stop](#stop) section's
   commands are not needed.

## Troubleshooting

The install-time symptoms (download failures, missing compiler, `RuntimeLibrary` mismatch,
`STATUS_DLL_NOT_FOUND`) are the tutorial's; see its
README. Specific to this project:

| Symptom | Cause and fix |
|---|---|
| `bind: Address already in use` / `Only one usage of each socket address` | Another process holds 7301, 7302 or 5083 — a `quickstart_server` or `quickstart_client` left from an earlier run |
| `curl: (7) Failed to connect to 127.0.0.1 port 5083` | The client is not up yet, or died. Read `client.log` |
| The call ends with no target | The server is not up, or the client's `peer_connections().connect(...)` names a different endpoint than the server's `listen(...)` |

## Project layout

| Directory | Contents |
|---|---|
| `Shared/` | The message contract (`hello_t`, `greeting_t`) both processes compile |
| `Server/` | Registers the `greeting` channel handler and listens on `7301` |
| `Client/` | Connects to the server, exposes `GET /hello/{name}`, calls `greeting` |
| `bootstrap.cmake` | The install script; identical to the tutorial's and the samples' |
| `CMakeUserPresets.json` | the IDE preset `zlink` the bootstrap writes (git-ignored). [Running from an IDE](#running-from-an-ide) |

## What to carry into your own project

- `bootstrap.cmake` and the `find_package(zlink_framework CONFIG REQUIRED)` +
  `target_link_libraries(... zlink::framework)` pair in `CMakeLists.txt`.
- `Shared/messages.hpp`'s `zlink::json::dto_traits` pattern for message contracts.
- `Server/main.cpp`'s `add_route_mesh(...).listen(...).set_object_role(none).set_routing_id(...)`
  block — every call is required for a channel-only node.
- `Client/main.cpp`'s `peer_connections().connect(...)` and the HTTP handler shape. A real
  service moves from manual connection to a location store (etcd); the tutorial's Location step
  shows that.

## Adding rooms and players

The quickstart connects directly to an endpoint and needs no Location Store.

When connections, rooms and APIs run in one process, register the in-memory Location Store (`zlink::framework::in_memory_location_store_t`) from the base package. Its records disappear on shutdown. Two processes with separate memory stores run independent games.

To share one game, split the roles across processes and configure each to use the same etcd cluster and namespace. Each process can then locate rooms and players by ID.

When combining a game that calls APIs over a RouteMesh channel into one process, register the API handlers in that process and replace the client registration for the remote API with a server registration on the same channel.

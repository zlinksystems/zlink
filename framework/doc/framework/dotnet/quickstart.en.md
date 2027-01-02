# .NET Quickstart — from Install to a First Request

!!! info "What you get from this chapter"

    You can install the packages and run a minimal project where two processes call each other.

The project lives at
[`framework/languages/dotnet/quickstart/`](../../../languages/dotnet/quickstart/). The code
blocks below are read from those files when the site is built. Without a location store, two
processes name each other's endpoint directly and exchange one request/reply.

When adding rooms and players, see the [server guide](guide/server/README.en.md) to choose a store for your deployment.

## 0. Clone the examples repository

This chapter's project is `quickstart/` in the `zlink-dotnet-examples` repository; `tutorial/`,
the program read by the feature guides, and `samples/` live beside it.

```bash
git clone https://github.com/zlinksystems/zlink-dotnet-examples.git
cd zlink-dotnet-examples/quickstart
```

`main` is the latest release plus the fixes merged since, with package versions pinned to that
release. An older release is the tag `vA.B.C` (`git checkout vA.B.C`). Send issues and PRs to
`zlinksystems/zlink`.

## 1. Installation

- .NET SDK 8.0 or later (`net8.0`)
- Access to nuget.org

Get it from NuGet. The minimal combination needed to build one server is the following.

```bash
# The contract and runtime. It includes the core messaging engine (Zlink) transitively
dotnet add package Zlink.Framework
# DI/hosted service registration (AddZLinkFramework)
dotnet add package Zlink.Framework.AspNetCore
```

**Do not list `Zlink` (the binding) yourself.** `Zlink.Framework` declares the version it depends on.

```xml title="Directory.Packages.props"
--8<-- "framework/languages/dotnet/quickstart/Directory.Packages.props"
```

```xml title="nuget.config"
--8<-- "framework/languages/dotnet/quickstart/nuget.config"
```

Packages to add when you need them:

| Package | When to add it |
| --- | --- |
| `Zlink.Framework.Locations.Etcd` | When using the etcd location store for auto-connect ([Location](guide/server/25-location.en.md)) |
| `.MessagePack` | To use instead of the default JSON codec ([Handlers and Message Processing](guide/server/31-handler-dispatch.en.md#3-codecs--turning-a-payload-into-bytes)) |
| `Zlink.Stream.Connector` | When building an external client (a game client, mobile) ([STREAM](guide/server/23-stream.en.md)) |
| `Zlink.HttpClient` | When the server calls out over HTTP ([HTTP Client guide](guide/http-client/README.en.md)) |

The server Framework runtime uses [Elastic License 2.0](../../../LICENSE). Earlier releases remain under the license published with each release.

Client connector packages and code copied from `samples/`, `tutorial/`,
`quickstart/`, and `framework/languages/shared_sample/` use Apache-2.0.
Connector tests, performance-gate source, and connector e2e fixtures use
the Elastic License 2.0.
`core` and `bindings` use MPL-2.0, and `Zlink.HttpClient` uses Apache-2.0.

## 2. Shared contract

```csharp title="Shared/Contracts.cs"
--8<-- "framework/languages/dotnet/quickstart/Shared/Contracts.cs"
```

## 3. The handling side

A handler implementing `IZLinkRequestHandler<,>` is registered directly on
`Channel(...).Server().AddRequestHandler<...>()`. That registration is what decides which channel
exposes it.

```csharp title="Server/Program.cs"
--8<-- "framework/languages/dotnet/quickstart/Server/Program.cs"
```

```xml title="Server/Server.csproj"
--8<-- "framework/languages/dotnet/quickstart/Server/Server.csproj"
```

## 4. The calling side

Both processes run on the same host, so each names its own HTTP port. Without that they
collide on Kestrel's default port.

```csharp title="Client/Program.cs"
--8<-- "framework/languages/dotnet/quickstart/Client/Program.cs"
```

## 5. Run

```bash
cd zlink-dotnet-examples/quickstart
dotnet build

# Two terminals. Start the server first.
dotnet run --project Server/Server.csproj
dotnet run --project Client/Client.csproj

curl http://127.0.0.1:5080/hello/world
```

The response is `"hello, world"` with status 200.

## 6. What to check when the first run fails

| Symptom | What to check |
| --- | --- |
| A package is not found | Check that the package names in section 1 were copied exactly. The binding version is not pinned separately |
| Startup fails | Check that both processes name the same mesh, and that the listen endpoint does not collide with another process |
| A call ends with no target | Check that the receiving side registered that channel name in the server role, and that the two processes are connected as peers |
| No answer arrives | Check that the caller used `request`. A `send` receives no answer |

## 7. What to carry over

| File | Content |
|---|---|
| `Directory.Packages.props` | The two `PackageVersion` entries. The binding stays transitive |
| `Shared/Contracts.cs` | `record`-based message definitions |
| `Server/Program.cs` | `AddRouteMesh` → `Listen` → `Channel(...).Server().AddRequestHandler<...>()` |
| `Client/Program.cs` | `Channel(...).Client()`, `PeerConnections.Connect(...)`, `RequestToChannel(...).Async<T>()` |

## 8. What to read next

These two processes connect by writing each other's endpoint directly. Keeping the calling code
unchanged while servers are added or restarted at another address needs automatic connection, and
that is covered by [Location](guide/server/25-location.en.md).

- To go over the concepts first — [Core Concepts](guide/server/03-concepts.en.md)
- The path that calls by name — [Channel Messaging](guide/server/20-channel-messaging.en.md)
- State objects called by id — [Spot](guide/server/21-spot.en.md) · [Actor](guide/server/22-actor.en.md)
- To see a complete business flow — [Picking a Sample](guide/server/14-samples.en.md)

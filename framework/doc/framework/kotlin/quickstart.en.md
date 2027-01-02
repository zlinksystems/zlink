# Kotlin Quickstart — from Install to a First Request

!!! info "What you get from this chapter"

    You can install the packages and run a minimal project where two processes call each other.

The project lives at
[`framework/languages/java/quickstart/kotlin/`](../../../languages/java/quickstart/kotlin/). The
code blocks below are read from those files when the site is built. The Java and Kotlin
quickstarts share one Gradle build. Without a location store, two processes name each other's
endpoint directly and exchange one request/reply.

When adding rooms and players, see the [server guide](guide/server/README.en.md) to choose a store for your deployment.

## 0. Clone the examples repository

This chapter's project is `quickstart/` in the `zlink-kotlin-examples` repository; `tutorial/`,
the program read by the feature guides, and `samples/` live beside it.

```bash
git clone https://github.com/zlinksystems/zlink-kotlin-examples.git
cd zlink-kotlin-examples/quickstart
```

`main` is the latest release plus the fixes merged since, with package versions pinned to that
release. An older release is the tag `vA.B.C` (`git checkout vA.B.C`). Send issues and PRs to
`zlinksystems/zlink`.

## 1. Installation

- JDK 25 or later. The published `zlink-framework-core` 0.16.0 has class file major 69 (Java 25)
- Access to Maven Central

Get it from Maven Central. The minimal combination needed to build one server is the following.

```kotlin
// The contract and runtime
implementation("systems.zlink:zlink-framework-core")
// DI/lifecycle registration
implementation("systems.zlink:zlink-framework-spring-boot-starter")
// Coroutine idiom
implementation("systems.zlink:zlink-framework-kotlin")
```

**Do not list `systems.zlink:zlink` (the binding) yourself.** `zlink-framework-core` declares the
version it depends on.

```toml title="gradle/libs.versions.toml"
--8<-- "framework/languages/java/quickstart/gradle/libs.versions.toml"
```

Artifacts to add when you need them:

| Artifact | When to add it |
| --- | --- |
| `zlink-framework-locations-etcd` | When using the etcd (Location server) location store for auto-connect ([Location](guide/server/25-location.en.md)) |
| `-codec-msgpack` | To use MessagePack payloads on the server ([Handlers and Message Processing](guide/server/31-handler-dispatch.en.md#3-codecs--turning-a-payload-into-bytes)) |
| `zlink-stream-connector` | When building an external client (a game client, mobile) ([STREAM](guide/server/23-stream.en.md)) |
| `zlink-http-client` | When the server calls out over HTTP ([HTTP Client guide](guide/http-client/README.en.md)) |

The server Framework runtime uses [Elastic License 2.0](../../../LICENSE). Earlier releases remain under the license published with each release.

Client connector packages and code copied from `samples/`, `tutorial/`,
`quickstart/`, and `framework/languages/shared_sample/` use Apache-2.0.
Connector tests, performance-gate source, and connector e2e fixtures use
the Elastic License 2.0.
`core` and `bindings` use MPL-2.0, and `zlink-http-client` uses Apache-2.0.

## 2. Shared contract

```kotlin title="Shared"
--8<-- "framework/languages/java/quickstart/kotlin/Shared/src/main/kotlin/systems/zlink/quickstart/shared/Contracts.kt"
```

## 3. The handling side

`addHandlersFromPackageOf` only discovers handler types. Which channel exposes one is a
separate registration on `channelName(...).server()`.

This process serves no HTTP, so `SpringApplication`'s `isKeepAlive` must be set to `true`;
without it the JVM exits right after the context refreshes.

```kotlin title="Server"
--8<-- "framework/languages/java/quickstart/kotlin/Server/src/main/kotlin/systems/zlink/quickstart/server/ServerApplication.kt"
```

## 4. The calling side

```kotlin title="Client"
--8<-- "framework/languages/java/quickstart/kotlin/Client/src/main/kotlin/systems/zlink/quickstart/client/ClientApplication.kt"
```

## 5. Run

```bash
cd zlink-kotlin-examples/quickstart
./gradlew :kotlin:Server:installDist :kotlin:Client:installDist

# Two terminals. Start the server first.
./kotlin/Server/build/install/Server/bin/Server
./kotlin/Client/build/install/Client/bin/Client

curl http://127.0.0.1:5080/hello/world
```

The response is `hello, world` with status 200.

## 6. What to check when the first run fails

| Symptom | What to check |
| --- | --- |
| An artifact is not found | Check that the artifact names in section 1 were copied exactly. The binding version is not pinned separately |
| Startup fails | Check that both processes name the same mesh, and that the listen endpoint does not collide with another process |
| The server exits immediately | Check that `isKeepAlive` is set to `true` |
| A call ends with no target | Check that the receiving side registered that channel name in the server role, and that the two processes are connected as peers |
| No answer arrives | Check that the caller used `request`. A `send` receives no answer |

## 7. What to carry over

| File | Content |
|---|---|
| `gradle/libs.versions.toml` | One `zlinkFramework` entry pins all three artifacts. The binding stays transitive |
| Shared | The message types both processes share |
| Server | `addRouteMesh` → `listen` → `channelName(...).server().addRequestHandler(...)`, plus `isKeepAlive = true` |
| Client | `channelName(...).client()`, `peerConnections().connect(...)`, `requestToChannel(...)` |

Further build-setup requirements are listed in the project's `README.md`.

## 8. What to read next

These two processes connect by writing each other's endpoint directly. Keeping the calling code
unchanged while servers are added or restarted at another address needs automatic connection, and
that is covered by [Location](guide/server/25-location.en.md).

- To go over the concepts first — [Core Concepts](guide/server/03-concepts.en.md)
- The path that calls by name — [Channel Messaging](guide/server/20-channel-messaging.en.md)
- State objects called by id — [Spot](guide/server/21-spot.en.md) · [Actor](guide/server/22-actor.en.md)
- To see a complete business flow — [Picking a Sample](guide/server/14-samples.en.md)

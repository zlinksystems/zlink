[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 Release Notes

## Upgrade

- The inter-server wire format has changed to protobuf, so 0.37.0 servers do not connect to 0.36.x or older servers. Do not mix 0.36.x and 0.37.0 servers; upgrade all servers together. (#66)
- The Location Store creation terminal record (`creation-operation-terminal-v2`) also moved to protobuf. With no migration, deploy after the deadline plus five minutes of any in-flight creation. (#66)
- 0.37.0 servers refuse to start against a Location Store previously used by 0.36.x or earlier. Provision a fresh Location Store before deploying. (#624)
- etcd is now the only official Location Store provider; the Redis and PostgreSQL Location Store providers have been removed. (#624)
- The separate Relocation Store has been removed; host relocation now runs using the Location Store alone. Remove Relocation Store registration from server configuration. (#624)

## Public API and new features

- Added blocking `submit_sync` terminals to Java and Kotlin server calls. (#134)
- Added per-channel unreliable sends (`unreliable(int)`) to the Java and Kotlin STREAM client connectors. (#423)

## Public API Changes

- Adds the official in-memory Location Store `systems.zlink.framework.locations.ZLinkInMemoryLocationStore` for Java and Kotlin. A server running all roles in a single process can register it with `options.addLocationStore(new ZLinkInMemoryLocationStore());` without an external store. Stored data is lost when the process ends, and it should not be used when multiple processes need to discover one another. (#2083)

## Behavior changes

- An Actor returning to its Entry Spot now waits for Entry Spot `onJoinedActor` to finish before processing its next message. (#1807)
- When a relocating Session–Actor binding does not finish before its seal timeout, the Session closes and stops accepting new Actor bindings and new requests or sends. (#1827)
- RouteMesh status peer lists now remove unadmitted peers whose Location descriptors have expired on the first successful Store read, while keeping admitted peers until disconnect and preserving the last successful read judgment during Store read failures. (#1834)
- Calling `leaveActor` inside a remote Join's `onJoinedActor` is now supported. (#1847)
- Reduces the default worker thread count of the completion pool that delivers request replies and completion callbacks to align with the spec upper bound. Applications that perform blocking work (such as `Thread.sleep`, database calls, or file reads) inside completion callbacks (`thenApply`, `thenAccept`, `whenComplete`, etc.) should offload that work to an application executor via `*Async(..., appExecutor)` or `Dispatchers.IO`. (#2069)
- `ZLinkProtobufCodec` no longer implements `ZLinkCodecExtension`. Remove `codecs().use(ZLinkProtobufCodec.defaultCodec())` from server configuration. The Framework selects the built-in Protobuf codec for generated `MessageLite` types. The codec package still supplies `ZLinkProtobufCodec.defaultCodec()` for stream connectors. (#114)
- When draining a host fails to roll back and the host terminates, `Relocate` always completes with `Blocked`/`RelocationFailed`. (#2072)
- Existing Actors and Spots continue running within their execution-right window while the Location Store is unreachable instead of stopping immediately. (#624)
- Waiting messages now have a memory limit (5% of the host memory limit, up to 512 MiB); when reached, receiving pauses and senders wait. (#56)
- When creating an Actor or Spot, if the first host refuses before reserving a slot, creation now retries on another host, reducing creation failures seen by applications. (#1898)
- During host shutdown, the host now waits up to the shutdown deadline for replies to already-sent ClientServer channel requests, RouteMesh channel and node requests, User Spot, Instance Spot, and Actor requests, and remote-host Actor/Spot creation and Spot close requests. (#1027)
- Removed the default 16 MiB message size limit on ClientServer channels. Set an explicit limit via options if needed. (#1355)
- Hosts with multiple MeshNodes no longer route to the wrong MeshNode; the runtime now matches both `MeshName` and `RID`. (#1708)
- Fixed a bug where relaying a compressed packet from a Session to a remote .NET Actor failed because the compression flag remained set. (#1041)
- When an Actor joins a Spot, the Session route switch is now published before Actor lifecycle callbacks run. (#1300)
- Replies and pushes on a remotely bound Session are now delivered in send order. (#1582)
- Accepted `Send` messages and disconnect notifications on a bound Session are now delivered to the Actor in arrival order. (#1907, #2050)
- Error kinds and messages from remote handlers are now propagated consistently according to the Framework error model. (#1655)
- Remote Actor Joins that fail before the target server connection is ready are now consistently reported as `Unavailable`. (#2016)
- Calling `relocationReady().defer()` when deferring is not allowed now fails with `InvalidOperation`. (#1312)
- HTTP client request timeouts now apply a single absolute deadline across all request phases. (#1681)
- Embedding a Protobuf message inside JSON or MessagePack payloads is now rejected with an encoding or decoding error instead of silently losing fields. (#952, #1037)
- Empty Protobuf messages (0-byte serialized payloads) are now preserved across messaging and Join replies. (#1022)
- Reserved internal metadata keys are no longer exposed in received message metadata snapshots. (#296)
- Server call modifier methods now update and return the same call instance. (#357)
- Aligned MessagePack and Protobuf codec serialization and validation with the wire schema contract. (#1648)

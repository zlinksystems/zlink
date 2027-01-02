[English](./framework-dotnet-0.37.0.md) | [한국어](./framework-dotnet-0.37.0.ko.md)

# ZLink .NET Framework 0.37.0 Release Notes

## Upgrade

- The inter-server wire format has changed to protobuf, so 0.37.0 servers do not connect to 0.36.x or older servers. Do not mix 0.36.x and 0.37.0 servers; upgrade all servers together. (#66)
- The Location Store creation terminal record (`creation-operation-terminal-v2`) also moved to protobuf. With no migration, deploy after the deadline plus five minutes of any in-flight creation. (#66)
- 0.37.0 servers refuse to start against a Location Store previously used by 0.36.x or earlier. Provision a fresh Location Store before deploying. (#624)
- etcd is now the only official Location Store provider; the Redis and PostgreSQL Location Store providers have been removed. (#624)
- The separate Relocation Store has been removed; host relocation now runs using the Location Store alone. Remove Relocation Store registration from server configuration. (#624)

## Public API and new features

- Added blocking `Submit` terminals to server calls and removed unused queue byte arguments. (#137)
- Generated Protobuf `IMessage` types now use the server Framework's built-in Protobuf codec without registration. Existing `ZLinkProtobufCodec.Default` registration remains compatible. (#114)
- INPROC STREAM routes now accept unreliable sends. (#340)

## Public API Changes

- Adds the official in-memory Location Store `Zlink.Framework.Contracts.Locations.ZLinkInMemoryLocationStore`. A server running all roles in a single process can register it with `options.AddLocationStore(new ZLinkInMemoryLocationStore());` without an external store. Stored data is lost when the process ends, and it should not be used when multiple processes need to discover one another. (#2083)

## Behavior changes

- A new server can take up to the Location runtime’s `PollingInterval` to appear in Mesh status queries. (#1803)
- When draining a host fails to roll back and the host terminates, `Relocate` always completes with `Blocked`/`RelocationFailed`. (#2072)
- Existing Actors and Spots continue running within their execution-right window while the Location Store is unreachable instead of stopping immediately. (#624)
- Waiting messages now have a memory limit (5% of the host memory limit, up to 512 MiB); when reached, receiving pauses and senders wait. (#56)
- When creating an Actor or Spot, if the first host refuses before reserving a slot, creation now retries on another host, reducing creation failures seen by applications. (#1898)
- During host shutdown, the host now waits up to the shutdown deadline for replies to already-sent ClientServer requests and RouteMesh channel and node requests. (#1120)
- Removed the default 16 MiB message size limit on ClientServer channels. Set an explicit limit via options if needed. (#1355)
- Hosts with multiple MeshNodes no longer route to the wrong MeshNode; the runtime now matches both `MeshName` and `RID`. (#1764, #1853)
- When an Actor joins a Spot, the Session route switch is now published before Actor lifecycle callbacks run. (#1300)
- An Actor returning to its Entry Spot now waits for Entry Spot `onJoinedActor` to finish before processing its next message. (#1794, #1855)
- Calling `leaveActor` inside a remote Join's `onJoinedActor` is now supported. (#1794, #1855)
- When a relocating Session–Actor binding does not finish before its seal timeout, the Session closes and stops accepting new Actor bindings and new requests or sends. (#1800, #1924)
- Accepted `Send` messages and disconnect notifications on a bound Session are now delivered to the Actor in arrival order. (#1907, #2050)
- Error kinds and messages from remote handlers are now propagated consistently according to the Framework error model. (#1655)
- Remote Actor Joins that fail before the target server connection is ready are now consistently reported as `Unavailable`. (#2016)
- The cancellation signal passed to Spot `OnClosing` callbacks now aligns with the Spot close deadline. (#1861)
- Embedding a Protobuf message inside JSON payloads is now rejected with an encoding or decoding error instead of silently losing fields. (#832, #952)
- Reserved internal metadata keys are no longer exposed in received message metadata snapshots. (#296)
- Submitting the same server call object a second time now fails. (#378)
- Disposing the host now stops the Framework runtime. (#1623)

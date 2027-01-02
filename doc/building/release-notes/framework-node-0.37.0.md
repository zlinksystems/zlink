[English](./framework-node-0.37.0.md) | [한국어](./framework-node-0.37.0.ko.md)

# ZLink Node Framework 0.37.0 Release Notes

## Upgrade

- The inter-server wire format has changed to protobuf, so 0.37.0 servers do not connect to 0.36.x or older servers. Do not mix 0.36.x and 0.37.0 servers; upgrade all servers together. (#66)
- The Location Store creation terminal record (`creation-operation-terminal-v2`) also moved to protobuf. With no migration, deploy after the deadline plus five minutes of any in-flight creation. (#66)
- 0.37.0 servers refuse to start against a Location Store previously used by 0.36.x or earlier. Provision a fresh Location Store before deploying. (#624)
- etcd is now the only official Location Store provider; the Redis and PostgreSQL Location Store providers have been removed. (#624)
- The separate Relocation Store has been removed; host relocation now runs using the Location Store alone. Remove Relocation Store registration from server configuration. (#624)

## Public API and new features

- `@zlink-systems/stream-connector` and the JSON, MessagePack, and Protobuf codecs now run on React Native 0.80 or later (Hermes) without polyfills. (#1108)
- INPROC STREAM routes now accept unreliable sends. (#340)

## Public API Changes

- Added the official in-memory Location Store `ZLinkInMemoryLocationStore` and removed the `locations.useInMemoryStores` option. A server that runs every role in one process can register it without an external store using `addLocationStore(new ZLinkInMemoryLocationStore())` (or `locations: { storeInstance: new ZLinkInMemoryLocationStore() }`). Stored records disappear when the process exits; do not use it when multiple processes need to discover each other.

## Behavior changes

- When a relocating Session–Actor binding does not finish before its seal timeout, the Session closes and stops accepting new Actor bindings and new requests or sends. (#1827)
- RouteMesh status peer lists now remove unadmitted peers whose Location descriptors have expired on the first successful Store read, while keeping admitted peers until disconnect and preserving the last successful read judgment during Store read failures. (#1834)
- During host shutdown, STREAM sessions not scoped to a RouteMesh now drain alongside waiting for already-sent requests before RouteMesh and host resources close. (#1823)
- Calling `leaveActor` inside a remote Join's `onJoinedActor` is now supported. (#1847)
- The `@zlink-systems/framework-codec-protobuf/framework` entry point and its `createZlinkProtobufEnvelopeCodec` factory were removed. Use protobufjs-generated message classes to select the built-in Framework codec. For Protobuf replies, pass the generated reply class to `submit` or `yield`. Stream connector exports remain available from the package root. (#114)
- When draining a host fails to roll back and the host terminates, `Relocate` always completes with `Blocked`/`RelocationFailed`. (#2072)
- Existing Actors and Spots continue running within their execution-right window while the Location Store is unreachable instead of stopping immediately. (#624)
- Waiting messages now have a memory limit (5% of the host memory limit, up to 512 MiB); when reached, receiving pauses and senders wait. (#56)
- When creating an Actor or Spot, if the first host refuses before reserving a slot, creation now retries on another host, reducing creation failures seen by applications. (#1898)
- During host shutdown, the host now waits up to the shutdown deadline for replies to already-sent ClientServer channel requests and RouteMesh channel and node requests (excluding Spot and Actor requests). (#1120)
- Hosts with multiple MeshNodes no longer route to the wrong MeshNode; the runtime now matches both `MeshName` and `RID`. (#1764, #1853)
- Fixed Runtime monitoring active Spot counts so Spots that have relocated out are no longer counted as active. (#2002)
- Fixed a bug where relaying a compressed packet from a Session to a remote .NET Actor failed because the compression flag remained set. (#1029)
- When an Actor joins a Spot, the Session route switch is now published before Actor lifecycle callbacks run. (#1300)
- An Actor returning to its Entry Spot now waits for Entry Spot `onJoinedActor` to finish before processing its next message. (#1794, #1855)
- Replies and pushes on a remotely bound Session are now delivered in send order. (#1582)
- Accepted `Send` messages and disconnect notifications on a bound Session are now delivered to the Actor in arrival order. (#1907, #2050)
- Error kinds and messages from remote handlers are now propagated consistently according to the Framework error model. (#1655)
- Remote Actor Joins that fail before the target server connection is ready are now consistently reported as `Unavailable`. (#2016)
- The cancellation signal passed to Spot `OnClosing` callbacks now aligns with the Spot close deadline. (#1861)
- Calling `relocationReady().defer()` when deferring is not allowed now fails with `InvalidOperation`. (#1329)
- HTTP client request timeouts now apply a single absolute deadline across all request phases. (#1681)
- Embedding a Protobuf message inside JSON or MessagePack payloads is now rejected with an encoding or decoding error instead of silently losing fields. (#952, #1037)
- Empty Protobuf messages (0-byte serialized payloads) are now preserved across messaging and Join replies. (#825)
- Reserved internal metadata keys are no longer exposed in received message metadata snapshots. (#296)
- Adjusted the default CPU worker thread limit to `max(2, availableParallelism - 4)` to leave room for Core I/O threads. (#573)
- Awaited STREAM messages are now decoded as the awaited type. (#517)
- Requests without an explicit timeout now receive the default timeout at registration. (#628)
- Spot publish (Logical Multicast) metadata is now delivered to subscribers. (#985)
- Native STREAM token files are now shipped for all four supported platforms. (#997)

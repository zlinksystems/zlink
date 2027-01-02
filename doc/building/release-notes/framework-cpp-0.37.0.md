[English](./framework-cpp-0.37.0.md) | [한국어](./framework-cpp-0.37.0.ko.md)

# ZLink C++ Framework 0.37.0 Release Notes

## Upgrade

- The inter-server wire format has changed to protobuf, so 0.37.0 servers do not connect to 0.36.x or older servers. Do not mix 0.36.x and 0.37.0 servers; upgrade all servers together. (#66)
- The Location Store creation terminal record (`creation-operation-terminal-v2`) also moved to protobuf. With no migration, deploy after the deadline plus five minutes of any in-flight creation. (#66)
- 0.37.0 servers refuse to start against a Location Store previously used by 0.36.x or earlier. Provision a fresh Location Store before deploying. (#624)
- etcd is now the only official Location Store provider; the Redis and PostgreSQL Location Store providers have been removed. (#624)
- The separate Relocation Store has been removed; host relocation now runs using the Location Store alone. Remove Relocation Store registration from server configuration. (#624)

## Public API and new features

- Added the blocking `submit()` terminator to every Framework call. (#125)
- Added per-channel unreliable sends (`unreliable(channel)`) to the C++ STREAM client connector. (#439)

## Behavior changes

- A new server can take up to the Location runtime’s `PollingInterval` to appear in Mesh status queries. (#1803)
- Spot timers now run on a shared scheduler instead of using a separate timer thread per timer. (#1687)
- C++ Framework previously enabled Protobuf with `.use(zlink::framework_codecs::protobuf())`. Remove that call. Generated Protobuf messages now use the built-in codec without registration. (#114)
- The Protobuf extension no longer exposes `register_payload_serializer`. Use generated Protobuf DTOs or register a custom serializer with the Framework serializer registry. (#114)
- When draining a host fails to roll back and the host terminates, `Relocate` always completes with `Blocked`/`RelocationFailed`. (#2072)
- Existing Actors and Spots continue running within their execution-right window while the Location Store is unreachable instead of stopping immediately. (#624)
- Removed the default 16 MiB message size limit on ClientServer channels. Set an explicit limit via options if needed. (#1355)
- When an Actor joins a Spot, the Session route switch is now published before Actor lifecycle callbacks run. (#1300)
- An Actor returning to its Entry Spot now waits for Entry Spot `onJoinedActor` to finish before processing its next message. (#1794)
- Calling `leaveActor` inside a remote Join's `onJoinedActor` is now supported. (#1794)
- Replies and pushes on a remotely bound Session are now delivered in send order. (#1582)
- Accepted `Send` messages and disconnect notifications on a bound Session are now delivered to the Actor in arrival order. (#1907, #2050)
- Error kinds and messages from remote handlers are now propagated consistently according to the Framework error model. (#1655)
- Remote Actor Joins that fail before the target server connection is ready are now consistently reported as `Unavailable`. (#2016)
- The cancellation signal passed to Spot `OnClosing` callbacks now aligns with the Spot close deadline. (#1861)
- Calling `relocation_ready().defer()` when deferring is not allowed now fails with `invalid_operation`. (#1328)
- HTTP client request timeouts now apply a single absolute deadline across all request phases. (#1681)
- Empty Protobuf messages (0-byte serialized payloads) are now preserved across messaging and Join replies. (#825)
- The C++ STREAM client connector now rejects synchronous requests that would block its own receive path. (#135)
- Typed STREAM sends now default to the registered packet name when none is specified. (#362)
- An expired shutdown deadline no longer causes `app_t::run()` to fail. (#1088)

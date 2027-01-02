[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 Release Notes

## Upgrade

- The inter-server wire format has changed to protobuf, so 0.37.0 servers do not connect to 0.36.x or older servers. Do not mix 0.36.x and 0.37.0 servers; upgrade all servers together. (#66)
- The Location Store creation terminal record (`creation-operation-terminal-v2`) also moved to protobuf. With no migration, deploy after the deadline plus five minutes of any in-flight creation. (#66)

## Public API Changes

- Adds the official in-memory Location Store `systems.zlink.framework.locations.ZLinkInMemoryLocationStore` for Java and Kotlin. A server running all roles in a single process can register it with `options.addLocationStore(new ZLinkInMemoryLocationStore());` without an external store. Stored data is lost when the process ends, and it should not be used when multiple processes need to discover one another. (#2083)

## Behavior changes

- An Actor returning to its Entry Spot now waits for Entry Spot `onJoinedActor` to finish before processing its next message, matching Spot membership §4.1. (#1807)
- Aligns admission for a Session–Actor binding whose relocation seal has timed out with Session and Actor binding §8.1. (#1827)
- RouteMesh status peer lists now remove unadmitted peers whose Location descriptors have expired on the first successful Store read, while keeping admitted peers until disconnect and preserving the last successful read judgment during Store read failures, matching Runtime monitoring §5 and §11. (#1834)
- Calling `leaveActor` inside a remote Join's `onJoinedActor` is now supported, matching Spot membership §4.1. (#1847)
- Reduces the default worker thread count of the completion pool that delivers request replies and completion callbacks to align with the spec upper bound. Applications that perform blocking work (such as `Thread.sleep`, database calls, or file reads) inside completion callbacks (`thenApply`, `thenAccept`, `whenComplete`, etc.) should offload that work to an application executor via `*Async(..., appExecutor)` or `Dispatchers.IO`. (#2069)
- `ZLinkProtobufCodec` no longer implements `ZLinkCodecExtension`. Remove `codecs().use(ZLinkProtobufCodec.defaultCodec())` from server configuration. The Framework selects the built-in Protobuf codec for generated `MessageLite` types. The codec package still supplies `ZLinkProtobufCodec.defaultCodec()` for stream connectors. (#114)

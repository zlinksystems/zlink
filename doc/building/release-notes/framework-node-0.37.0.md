[English](./framework-node-0.37.0.md) | [한국어](./framework-node-0.37.0.ko.md)

# ZLink Node Framework 0.37.0 Release Notes

## Upgrade

- The inter-server wire format has changed to protobuf, so 0.37.0 servers do not connect to 0.36.x or older servers. Do not mix 0.36.x and 0.37.0 servers; upgrade all servers together. (#66)
- The Location Store creation terminal record (`creation-operation-terminal-v2`) also moved to protobuf. With no migration, deploy after the deadline plus five minutes of any in-flight creation. (#66)

## Public API Changes

- Added the official in-memory Location Store `ZLinkInMemoryLocationStore` and removed the `locations.useInMemoryStores` option. A server that runs every role in one process can register it without an external store using `addLocationStore(new ZLinkInMemoryLocationStore())` (or `locations: { storeInstance: new ZLinkInMemoryLocationStore() }`). Stored records disappear when the process exits; do not use it when multiple processes need to discover each other.

## Behavior changes

- Aligns admission for a Session–Actor binding whose relocation seal has timed out with Session and Actor binding §8.1. (#1827)
- RouteMesh status peer lists now remove unadmitted peers whose Location descriptors have expired on the first successful Store read, while keeping admitted peers until disconnect and preserving the last successful read judgment during Store read failures, matching Runtime monitoring §5 and §11. (#1834)
- Aligns drain ordering for STREAM sessions not scoped to a RouteMesh with Host relocation §14. (#1823)
- Tracks active Actor slots per STREAM session so `submitReply` checks slot ownership in O(1) time instead of scanning all server bindings. (#1841)
- Calling `leaveActor` inside a remote Join's `onJoinedActor` is now supported, matching Spot membership §4.1. (#1847)
- The `@zlink-systems/framework-codec-protobuf/framework` entry point and its `createZlinkProtobufEnvelopeCodec` factory were removed. Use protobufjs-generated message classes to select the built-in Framework codec. For Protobuf replies, pass the generated reply class to `submit` or `yield`. Stream connector exports remain available from the package root. (#114)

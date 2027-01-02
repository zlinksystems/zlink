[English](./framework-cpp-0.37.0.md) | [한국어](./framework-cpp-0.37.0.ko.md)

# ZLink C++ Framework 0.37.0 Release Notes

## Upgrade

- The inter-server wire format has changed to protobuf, so 0.37.0 servers do not connect to 0.36.x or older servers. Do not mix 0.36.x and 0.37.0 servers; upgrade all servers together. (#66)
- The Location Store creation terminal record (`creation-operation-terminal-v2`) also moved to protobuf. With no migration, deploy after the deadline plus five minutes of any in-flight creation. (#66)

## Public API Changes

- Added the official in-memory Location Store `zlink::framework::in_memory_location_store_t` (included from `<zlink/framework.hpp>`). A server that runs every role in one process can register it without an external store using `options.add_location_store(std::make_shared<zlink::framework::in_memory_location_store_t>());`. Stored records disappear when the process exits; do not use it when multiple processes need to discover each other. (ZL-384)

## Behavior changes

- A new server can take up to the Location runtime’s `PollingInterval` to appear in Mesh status queries. (#1803)
- Spot timers now use the shared scheduler specified in §4. (#1687)
- C++ Framework previously enabled Protobuf with `.use(zlink::framework_codecs::protobuf())`. Remove that call. Generated Protobuf messages now use the built-in codec without registration. (#114)
- The Protobuf extension no longer exposes `register_payload_serializer`. Use generated Protobuf DTOs or register a custom serializer with the Framework serializer registry. (#114)

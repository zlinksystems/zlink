[English](./framework-cpp-0.37.0.md) | [한국어](./framework-cpp-0.37.0.ko.md)

# ZLink C++ Framework 0.37.0 Release Notes

## Upgrading from 0.36.x

- **0.36.x servers and 0.37.0 servers do not connect to each other.** The format that servers exchange is now protobuf. You cannot replace servers one at a time with both versions running, so shut down every 0.36.x server normally and then start the 0.37.0 servers. The state that Actors and Spots hold in memory does not survive stopping every server. Your application must save the state it needs before the shutdown. (#66)
- Before the shutdown, stop new requests and wait until every Actor or Spot creation and relocation in progress has ended. Start the 0.37.0 servers five minutes after the latest deadline among all creation requests. Creation results, relocation data, and the first-message records of Instance Spots left in the store in the previous format are not converted, and reading them ends in an error. Creation results disappear from the store after those five minutes, and the rest within 24 hours. (#66)

## Behavior Changes

- C++ Framework previously enabled Protobuf with `.use(zlink::framework_codecs::protobuf())`. Remove that call. Generated Protobuf messages now use the built-in codec without registration. (#114)

- The Protobuf extension no longer exposes `register_payload_serializer`. Use generated Protobuf DTOs or register a custom serializer with the Framework serializer registry. (#114)

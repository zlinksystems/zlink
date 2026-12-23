[English](./framework-cpp-0.37.0.md) | [한국어](./framework-cpp-0.37.0.ko.md)

# ZLink C++ Framework 0.37.0 Release Notes

## Upgrading from 0.36.x

- **0.36.x servers and 0.37.0 servers do not connect to each other.** The format that servers exchange is now protobuf. Do not replace servers one at a time with both versions running. Stop every 0.36.x server, then start the 0.37.0 servers. (#66)
- If any Actor or Spot creation was in progress, start the 0.37.0 servers after that creation's deadline plus five minutes. Creation results and relocation data left in the store in the previous format are not converted, and reading them ends in an error. (#66)

## Behavior Changes

- C++ Framework previously enabled Protobuf with `.use(zlink::framework_codecs::protobuf())`. Remove that call. Generated Protobuf messages now use the built-in codec without registration. (#114)

- The Protobuf extension no longer exposes `register_payload_serializer`. Use generated Protobuf DTOs or register a custom serializer with the Framework serializer registry. (#114)

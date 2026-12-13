[English](./framework-cpp-0.38.0.md) | [한국어](./framework-cpp-0.38.0.ko.md)

# ZLink C++ Framework 0.38.0 Release Notes

## Behavior Changes

- C++ Framework previously enabled Protobuf with `.use(zlink::framework_codecs::protobuf())`. Remove that call. Generated Protobuf messages now use the built-in codec without registration. (#114)

- The Protobuf extension no longer exposes `register_payload_serializer`. Use generated Protobuf DTOs or register a custom serializer with the Framework serializer registry. (#114)

[English](./framework-java-0.38.0.md) | [한국어](./framework-java-0.38.0.ko.md)

# ZLink Java Framework 0.38.0 Release Notes

## Behavior Changes

- `ZLinkProtobufCodec` no longer implements `ZLinkCodecExtension`. Remove `codecs().use(ZLinkProtobufCodec.defaultCodec())` from server configuration. The Framework selects the built-in Protobuf codec for generated `MessageLite` types. The codec package still supplies `ZLinkProtobufCodec.defaultCodec()` for stream connectors. (#114)

[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 Release Notes

## Upgrading from 0.36.x

- **0.36.x servers and 0.37.0 servers do not connect to each other.** The format that servers exchange is now protobuf. You cannot replace servers one at a time with both versions running, so shut down every 0.36.x server normally and then start the 0.37.0 servers. The state that Actors and Spots hold in memory does not survive stopping every server. Your application must save the state it needs before the shutdown. (#66)
- Before the shutdown, stop new requests and wait until every Actor or Spot creation and relocation in progress has ended. Start the 0.37.0 servers five minutes after the latest deadline among all creation requests. Creation results, relocation data, and the first-message records of Instance Spots left in the store in the previous format are not converted, and reading them ends in an error. Creation results disappear from the store after those five minutes, and the rest within 24 hours. (#66)

## Behavior Changes

- `ZLinkProtobufCodec` no longer implements `ZLinkCodecExtension`. Remove `codecs().use(ZLinkProtobufCodec.defaultCodec())` from server configuration. The Framework selects the built-in Protobuf codec for generated `MessageLite` types. The codec package still supplies `ZLinkProtobufCodec.defaultCodec()` for stream connectors. (#114)

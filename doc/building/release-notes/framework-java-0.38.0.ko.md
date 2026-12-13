[English](./framework-java-0.38.0.md) | [한국어](./framework-java-0.38.0.ko.md)

# ZLink Java Framework 0.38.0 릴리스 노트

## 동작 변경

- `ZLinkProtobufCodec`에서 `ZLinkCodecExtension` 구현을 제거했습니다. 서버 구성에서 `codecs().use(ZLinkProtobufCodec.defaultCodec())`를 제거하세요. Framework는 생성된 `MessageLite` 타입에 내장 Protobuf codec을 사용합니다. Stream connector에는 codec package의 `ZLinkProtobufCodec.defaultCodec()`을 계속 사용할 수 있습니다. (#114)

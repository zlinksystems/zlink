[English](./framework-node-0.38.0.md) | [한국어](./framework-node-0.38.0.ko.md)

# ZLink Node.js Framework 0.38.0 릴리스 노트

## 동작 변경

- `@zlink-systems/framework-codec-protobuf/framework` 진입점과 `createZlinkProtobufEnvelopeCodec` factory를 제거했습니다. protobufjs 생성 message class를 사용하면 Framework가 내장 Protobuf codec을 선택합니다. Protobuf reply를 받을 때는 `submit` 또는 `yield`에 생성 reply class를 넘기세요. Stream connector용 export는 package의 기본 진입점에 있습니다. (#114)

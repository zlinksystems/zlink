[English](./framework-cpp-0.38.0.md) | [한국어](./framework-cpp-0.38.0.ko.md)

# ZLink C++ Framework 0.38.0 릴리스 노트

## 동작 변경

- 이전에는 C++ Framework에서 `.use(zlink::framework_codecs::protobuf())`를 호출해 Protobuf를 활성화했습니다. 이 호출을 지우세요. Protobuf 생성 메시지는 이제 등록 없이 내장 codec을 사용합니다. (#114)

- Protobuf 확장에서 `register_payload_serializer`를 제거했습니다. Protobuf 생성 DTO를 사용하거나 Framework serializer registry에 사용자 serializer를 등록하세요. (#114)

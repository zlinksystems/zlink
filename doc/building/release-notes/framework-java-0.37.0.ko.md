[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 릴리스 노트

## 0.36.x에서 올릴 때

- **0.36.x 서버와 0.37.0 서버는 서로 연결되지 않습니다.** 서버끼리 주고받는 형식이 protobuf로 바뀌었습니다. 두 버전을 섞어 한 대씩 바꾸지 말고, 0.36.x 서버를 모두 멈춘 뒤 0.37.0 서버를 시작하세요. (#66)
- Actor나 Spot을 만드는 작업이 진행 중이었다면, 그 작업의 제한 시간에서 5분이 더 지난 뒤 0.37.0 서버를 시작하세요. 저장소에 남은 이전 형식의 생성 결과와 이동 데이터는 변환하지 않으며, 읽으면 오류로 끝납니다. (#66)

## 동작 변경

- `ZLinkProtobufCodec`에서 `ZLinkCodecExtension` 구현을 제거했습니다. 서버 구성에서 `codecs().use(ZLinkProtobufCodec.defaultCodec())`를 제거하세요. Framework는 생성된 `MessageLite` 타입에 내장 Protobuf codec을 사용합니다. Stream connector에는 codec package의 `ZLinkProtobufCodec.defaultCodec()`을 계속 사용할 수 있습니다. (#114)

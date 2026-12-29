[English](./framework-cpp-0.37.0.md) | [한국어](./framework-cpp-0.37.0.ko.md)

# ZLink C++ Framework 0.37.0 릴리스 노트

## 0.36.x에서 올릴 때

- **0.36.x 서버와 0.37.0 서버는 서로 연결되지 않습니다.** 서버끼리 주고받는 형식이 protobuf로 바뀌었습니다. 두 버전을 섞어 한 대씩 바꿀 수 없으니, 0.36.x 서버를 모두 정상 종료한 뒤 0.37.0 서버를 시작하세요. 서버를 모두 끄면 메모리에 있던 Actor와 Spot의 상태는 남지 않습니다. 필요한 상태는 종료하기 전에 앱이 저장해야 합니다. (#66)
- 종료하기 전에 새 요청을 막고, 진행 중인 Actor·Spot 생성과 이동이 끝나기를 기다리세요. 0.37.0 서버는 생성 요청들의 제한 시각 가운데 가장 늦은 시각에서 5분이 더 지난 뒤 시작하세요. 저장소에 남은 이전 형식의 생성 결과, 이동 데이터, Instance Spot의 최초 메시지 기록은 변환하지 않으며 읽으면 오류로 끝납니다. 생성 결과는 그 5분 뒤에, 나머지는 최대 24시간 뒤에 저장소에서 사라집니다. (#66)

## 동작 변경

- 이전에는 C++ Framework에서 `.use(zlink::framework_codecs::protobuf())`를 호출해 Protobuf를 활성화했습니다. 이 호출을 지우세요. Protobuf 생성 메시지는 이제 등록 없이 내장 codec을 사용합니다. (#114)

- Protobuf 확장에서 `register_payload_serializer`를 제거했습니다. Protobuf 생성 DTO를 사용하거나 Framework serializer registry에 사용자 serializer를 등록하세요. (#114)

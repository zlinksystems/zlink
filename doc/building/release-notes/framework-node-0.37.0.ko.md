[English](./framework-node-0.37.0.md) | [한국어](./framework-node-0.37.0.ko.md)

# ZLink Node Framework 0.37.0 릴리스 노트

## 업그레이드

- 서버 사이의 메시지 형식이 protobuf로 바뀌어 0.36.x 이하 서버와는 연결되지 않습니다. 0.36.x와 0.37.0을 섞어 운영하지 말고 모든 서버를 함께 올리세요. (#66)
- Location Store의 생성 완료 기록(`creation-operation-terminal-v2`)도 protobuf 형식으로 바뀌었습니다. 별도 이관 없이, 진행 중이던 생성 작업의 기한(deadline)에서 5분이 지난 뒤 배포하세요. (#66)

## 동작 변경

- seal이 시간을 넘긴 binding의 admission을 Session과 Actor binding §8.1에 맞춥니다. (#1827)
- RouteMesh 상태 peer 목록이 만료된 미수락 peer를 첫 성공 Store 읽기에서 바로 제외하고, 수락된 peer는 끊길 때까지 유지하며 Store 읽기 실패 동안은 마지막 성공 판정을 보존하도록 Runtime monitoring §5·§11에 맞춥니다. (#1834)
- MeshNode에 속하지 않은 STREAM Session의 정리를 Host relocation §14의 순서에 맞춥니다. (#1823)
- STREAM Session별로 활성 Actor slot을 유지해 `submitReply`가 전체 binding을 훑지 않고 O(1)으로 slot 소유 여부를 확인하도록 개선합니다. (#1841)
- 원격 Join의 `onJoinedActor`에서도 `leaveActor`를 쓸 수 있습니다. (#1847)
- `@zlink-systems/framework-codec-protobuf/framework` 진입점과 `createZlinkProtobufEnvelopeCodec` factory를 제거했습니다. protobufjs 생성 message class를 사용하면 Framework가 내장 Protobuf codec을 선택합니다. Protobuf reply를 받을 때는 `submit` 또는 `yield`에 생성 reply class를 넘기세요. Stream connector용 export는 package의 기본 진입점에 있습니다. (#114)

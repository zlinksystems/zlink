[English](./framework-node-0.37.0.md) | [한국어](./framework-node-0.37.0.ko.md)

# ZLink Node Framework 0.37.0 릴리스 노트

## 업그레이드

- 서버 사이의 메시지 형식이 protobuf로 바뀌어 0.36.x 이하 서버와는 연결되지 않습니다. 0.36.x와 0.37.0을 섞어 운영하지 말고 모든 서버를 함께 올리세요. (#66)
- Location Store의 생성 완료 기록(`creation-operation-terminal-v2`)도 protobuf 형식으로 바뀌었습니다. 별도 이관 없이, 진행 중이던 생성 작업의 기한(deadline)에서 5분이 지난 뒤 배포하세요. (#66)
- 0.36.x 이하 버전이 사용하던 Location Store로는 서버가 시작되지 않습니다. 새 Location Store를 준비해 배포하세요. (#624)
- 공식 Location Store provider를 etcd 하나로 통일하고 Redis·PostgreSQL Location Store provider를 제거했습니다. (#624)
- 별도 Relocation Store를 제거해 Host 이전이 Location Store만으로 동작합니다. 서버 설정에서 Relocation Store 등록을 제거하세요. (#624)

## 공개 API 및 새 기능

- `@zlink-systems/stream-connector`와 JSON·MessagePack·Protobuf codec이 별도 polyfill 없이 React Native 0.80 이상(Hermes)에서 동작합니다. (#1108)
- INPROC STREAM 경로에서도 비신뢰 송신을 지원합니다. (#340)

## 동작 변경

- 이전 중인 Session–Actor binding이 제한 시간 안에 마무리되지 않으면, 그 Session은 닫히며 새 Actor binding과 새 요청·송신을 더 이상 수락하지 않습니다. (#1827)
- RouteMesh 상태 peer 목록이 만료된 미수락 peer를 첫 성공 Store 읽기에서 바로 제외하고, 수락된 peer는 끊길 때까지 유지하며 Store 읽기 실패 동안은 마지막 성공 판정을 보존합니다. (#1834)
- host 종료 시 RouteMesh에 속하지 않은 STREAM Session도 이미 보낸 요청의 응답 대기와 함께 먼저 정리한 뒤 RouteMesh와 host 자원을 닫습니다. (#1823)
- STREAM Session별로 활성 Actor slot을 유지해 `submitReply`가 전체 binding을 훑지 않고 O(1)으로 slot 소유 여부를 확인하도록 개선합니다. (#1841)
- 원격 Join의 `onJoinedActor` 안에서도 `leaveActor`를 호출할 수 있습니다. (#1847)
- `@zlink-systems/framework-codec-protobuf/framework` 진입점과 `createZlinkProtobufEnvelopeCodec` factory를 제거했습니다. protobufjs 생성 message class를 사용하면 Framework가 내장 Protobuf codec을 선택합니다. Protobuf reply를 받을 때는 `submit` 또는 `yield`에 생성 reply class를 넘기세요. Stream connector용 export는 package의 기본 진입점에 있습니다. (#114)
- 서버를 비우다 되돌리지 못해 host가 끝나면 `Relocate`의 결과가 언제나 `Blocked`/`RelocationFailed`입니다. (#2072)
- Location Store에 연결할 수 없는 동안에도 기존 Actor와 Spot이 즉시 중단되지 않고 실행권 유효 범위 안에서 계속 동작합니다. (#624)
- Actor가 Spot에 참여할 때 Actor 생명주기 콜백보다 먼저 Session 경로 전환이 게시됩니다. (#1300)
- Entry Spot으로 돌아온 Actor의 다음 메시지가 Entry Spot `onJoinedActor` 이후에 실행됩니다. (#1794, #1855)
- 원격으로 바인딩된 Session의 요청 응답과 push가 보낸 순서대로 전달됩니다. (#1582)
- 바인딩된 Session에서 받은 `Send`의 수락과 연결 종료 통지가 도착 순서대로 Actor에 전달됩니다. (#1907, #2050)
- 원격 핸들러에서 발생한 오류의 종류와 메시지가 Framework 오류 모델에 맞춰 일관되게 전달됩니다. (#1655)
- 대상 서버 연결이 아직 준비되기 전에 원격 Actor Join이 실패하면 이제 일관되게 `Unavailable`로 보고됩니다. (#2016)
- Spot `OnClosing` 콜백에 전달되는 취소 신호가 Spot 종료 기한에 맞춰 동작합니다. (#1861)
- 허용되지 않은 시점에 `relocationReady().defer()`를 호출하면 이제 `InvalidOperation` 오류를 반환합니다. (#1329)
- HTTP client의 요청 timeout이 연결·전송·응답 등 모든 단계에 걸쳐 하나의 절대 기한으로 적용됩니다. (#1681)
- JSON·MessagePack 등 다른 형식의 값 안에 Protobuf 메시지를 넣으면 이제 조용히 손실되지 않고 인코딩·디코딩 오류로 거부됩니다. (#952, #1037)
- 빈 Protobuf 메시지(0바이트 직렬화)가 Actor·Spot 메시지 전송과 Join 응답에서 그대로 보존됩니다. (#825)
- 수신한 메시지 메타데이터 스냅샷에서 내부 예약 키를 제외합니다. (#296)
- 기본 CPU worker 스레드 수 상한을 Core I/O 스레드(4개)를 제외한 `max(2, availableParallelism - 4)`로 조정했습니다. (#573)
- 대기한 STREAM 메시지를 지정한 타입으로 디코딩합니다. (#517)
- timeout을 생략한 요청에 등록 시점부터 기본 timeout이 적용됩니다. (#628)
- Spot publish(Logical Multicast)의 메타데이터가 구독자에게 전달됩니다. (#985)
- 지원하는 네 개 플랫폼 모두의 native STREAM token 파일을 패키지에 포함합니다. (#997)

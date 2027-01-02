[English](./framework-cpp-0.37.0.md) | [한국어](./framework-cpp-0.37.0.ko.md)

# ZLink C++ Framework 0.37.0 릴리스 노트

## 업그레이드

- 서버 사이의 메시지 형식이 protobuf로 바뀌어 0.36.x 이하 서버와는 연결되지 않습니다. 0.36.x와 0.37.0을 섞어 운영하지 말고 모든 서버를 함께 올리세요. (#66)
- Location Store의 생성 완료 기록(`creation-operation-terminal-v2`)도 protobuf 형식으로 바뀌었습니다. 별도 이관 없이, 진행 중이던 생성 작업의 기한(deadline)에서 5분이 지난 뒤 배포하세요. (#66)
- 0.36.x 이하 버전이 사용하던 Location Store로는 서버가 시작되지 않습니다. 새 Location Store를 준비해 배포하세요. (#624)
- 공식 Location Store provider를 etcd 하나로 통일하고 Redis·PostgreSQL Location Store provider를 제거했습니다. 4개 플랫폼 prebuilt·Conan 패키지에 etcd 라이브러리가 함께 포함되므로 앱이 별도로 준비하지 않아도 됩니다. (#624, #1597)
- 별도 Relocation Store를 제거해 Host 이전이 Location Store만으로 동작합니다. 서버 설정에서 Relocation Store 등록을 제거하세요. (#624)

## 공개 API 및 새 기능

- 모든 Framework 호출에 동기 종료자 `submit()`을 추가했습니다. (#125)
- C++ STREAM client connector에 채널별 비신뢰 송신 `unreliable(channel)`을 추가했습니다. (#439)

## 공개 API 변경

- 공식 메모리 위치 저장소 `zlink::framework::in_memory_location_store_t`를 추가했습니다(`<zlink/framework.hpp>` 포함). 모든 역할을 한 process에서 돌리는 서버는 바깥 저장소 없이 `options.add_location_store(std::make_shared<zlink::framework::in_memory_location_store_t>());`로 등록해 쓸 수 있습니다. 저장한 내용은 process가 끝나면 함께 사라지며, 여러 process가 서로를 찾아야 하는 구성에서는 쓰지 않습니다.

## 동작 변경

- 새 서버가 Mesh 상태 조회에 보이기까지 Location runtime의 `PollingInterval`만큼 걸릴 수 있습니다. (#1803)
- Spot timer가 timer마다 별도 스레드를 쓰지 않고 공유 scheduler로 실행됩니다. (#1687)
- 이전에는 C++ Framework에서 `.use(zlink::framework_codecs::protobuf())`를 호출해 Protobuf를 활성화했습니다. 이 호출을 지우세요. Protobuf 생성 메시지는 이제 등록 없이 내장 codec을 사용합니다. (#114)
- Protobuf 확장에서 `register_payload_serializer`를 제거했습니다. Protobuf 생성 DTO를 사용하거나 Framework serializer registry에 사용자 serializer를 등록하세요. (#114)
- 서버를 비우다 되돌리지 못해 host가 끝나면 `Relocate`의 결과가 언제나 `Blocked`/`RelocationFailed`입니다. (#2072)
- Location Store에 연결할 수 없는 동안에도 기존 Actor와 Spot이 즉시 중단되지 않고 실행권 유효 범위 안에서 계속 동작합니다. (#624)
- 처리를 기다리는 메시지의 메모리에 상한(host 메모리 한도의 5%, 최대 512 MiB)이 생겨, 상한에 닿으면 받기를 멈추고 보내는 쪽이 기다립니다. (#56)
- Actor나 Spot을 만들 때 첫 host가 자리를 잡기 전에 거절하면 다른 host에서 다시 시도해, 앱이 받던 생성 실패가 줄어듭니다. (#1898)
- 기본 worker 수는 가용 CPU 수에서 Core I/O 스레드(기본 4개)를 뺀 값(최소 2)을 완료 worker와 채널 핸들러 worker가 나누어 쓰며, 각각 최소 2개입니다. 직접 지정한 값은 그대로 유지됩니다. (#550)
- ClientServer 채널의 기본 16 MiB 메시지 크기 제한을 제거했습니다. 필요하면 옵션으로 직접 상한을 지정하세요. (#1355)
- `actor_ref_t::mesh_name()`이 MeshNode가 하나인 host에서도 실제 Mesh 이름을 돌려줍니다. (#1853)
- 한 host에 MeshNode가 여럿일 때 `MeshName`과 `RID`를 함께 비교해, 다른 MeshNode로 잘못 라우팅되던 문제를 고쳤습니다. (#1838, #1853)
- 이전이 끝난 Spot이 Runtime monitoring의 활성 Spot 개수에 남지 않도록 고쳤습니다. (#2002)
- Actor가 Spot에 참여할 때 Actor 생명주기 콜백보다 먼저 Session 경로 전환이 게시됩니다. (#1300)
- Entry Spot으로 돌아온 Actor의 다음 메시지가 Entry Spot `onJoinedActor` 이후에 실행됩니다. (#1794)
- 원격 Join의 `onJoinedActor` 안에서도 `leaveActor`를 호출할 수 있습니다. (#1794)
- 원격으로 바인딩된 Session의 요청 응답과 push가 보낸 순서대로 전달됩니다. (#1582)
- 이전 중인 Session–Actor binding이 제한 시간 안에 마무리되지 않으면, 그 Session은 닫히며 새 Actor binding과 새 요청·송신을 더 이상 수락하지 않습니다. (#1800, #1924)
- 바인딩된 Session에서 받은 `Send`의 수락과 연결 종료 통지가 도착 순서대로 Actor에 전달됩니다. (#1907, #2050)
- 원격 핸들러에서 발생한 오류의 종류와 메시지가 Framework 오류 모델에 맞춰 일관되게 전달됩니다. (#1655)
- 대상 서버 연결이 아직 준비되기 전에 원격 Actor Join이 실패하면 이제 일관되게 `Unavailable`로 보고됩니다. (#2016)
- Spot `OnClosing` 콜백에 전달되는 취소 신호가 Spot 종료 기한에 맞춰 동작합니다. (#1861)
- 허용되지 않은 시점에 `relocation_ready().defer()`를 호출하면 이제 `invalid_operation` 오류를 반환합니다. (#1328)
- HTTP client의 요청 timeout이 연결·전송·응답 등 모든 단계에 걸쳐 하나의 절대 기한으로 적용됩니다. (#1681)
- 빈 Protobuf 메시지(0바이트 직렬화)가 Actor·Spot 메시지 전송과 Join 응답에서 그대로 보존됩니다. (#825)
- C++ STREAM client connector에서 수신 경로를 스스로 막을 수 있는 동기 요청 호출을 거부합니다. (#135)
- 타입 지정 STREAM 송신이 패킷 이름을 생략하면 등록된 패킷 이름을 기본값으로 사용합니다. (#362)
- 종료 기한이 지났을 때 `app_t::run()`이 실패로 끝나지 않습니다. (#1088)

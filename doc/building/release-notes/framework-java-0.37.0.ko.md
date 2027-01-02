[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 릴리스 노트

## 업그레이드

- 서버 사이의 메시지 형식이 protobuf로 바뀌어 0.36.x 이하 서버와는 연결되지 않습니다. 0.36.x와 0.37.0을 섞어 운영하지 말고 모든 서버를 함께 올리세요. (#66)
- Location Store의 생성 완료 기록(`creation-operation-terminal-v2`)도 protobuf 형식으로 바뀌었습니다. 별도 이관 없이, 진행 중이던 생성 작업의 기한(deadline)에서 5분이 지난 뒤 배포하세요. (#66)
- 0.36.x 이하 버전이 사용하던 Location Store로는 서버가 시작되지 않습니다. 새 Location Store를 준비해 배포하세요. (#624)
- 공식 Location Store provider를 etcd 하나로 통일하고 Redis·PostgreSQL Location Store provider를 제거했습니다. (#624)
- 별도 Relocation Store를 제거해 Host 이전이 Location Store만으로 동작합니다. 서버 설정에서 Relocation Store 등록을 제거하세요. (#624)

## 공개 API 및 새 기능

- Java·Kotlin 서버 호출에 동기 종료자 `submit_sync`를 추가했습니다. (#134)
- Java·Kotlin STREAM client connector에 채널별 비신뢰 송신 `unreliable(int)`을 추가했습니다. (#423)

## 공개 API 변경

- Java와 Kotlin용 공식 메모리 위치 저장소 `systems.zlink.framework.locations.ZLinkInMemoryLocationStore`를 추가했습니다. 모든 역할을 한 process에서 돌리는 서버는 바깥 저장소 없이 `options.addLocationStore(new ZLinkInMemoryLocationStore());`로 등록해 쓸 수 있습니다. 저장한 내용은 process가 끝나면 함께 사라지며, 여러 process가 서로를 찾아야 하는 구성에서는 쓰지 않습니다. (#2083)

## 동작 변경

- Entry Spot으로 돌아온 Actor의 다음 메시지가 Entry Spot `onJoinedActor` 이후에 실행됩니다. (#1807)
- 이전 중인 Session–Actor binding이 제한 시간 안에 마무리되지 않으면, 그 Session은 닫히며 새 Actor binding과 새 요청·송신을 더 이상 수락하지 않습니다. (#1827)
- RouteMesh 상태 peer 목록이 만료된 미수락 peer를 첫 성공 Store 읽기에서 바로 제외하고, 수락된 peer는 끊길 때까지 유지하며 Store 읽기 실패 동안은 마지막 성공 판정을 보존합니다. (#1834)
- 원격 Join의 `onJoinedActor` 안에서도 `leaveActor`를 호출할 수 있습니다. (#1847)
- 요청 응답과 완료 콜백을 전달하는 완료 풀의 기본 worker 스레드 수를 줄여 스펙 상한에 맞춥니다. 완료 콜백(`thenApply`, `thenAccept`, `whenComplete` 등) 안에서 `Thread.sleep`, DB 호출, 파일 읽기처럼 스레드를 붙잡는 작업을 하던 앱은 `*Async(..., appExecutor)`나 별도 실행기(`Dispatchers.IO` 등)로 옮겨야 합니다. (#2069)
- `ZLinkProtobufCodec`에서 `ZLinkCodecExtension` 구현을 제거했습니다. 서버 구성에서 `codecs().use(ZLinkProtobufCodec.defaultCodec())`를 제거하세요. Framework는 생성된 `MessageLite` 타입에 내장 Protobuf codec을 사용합니다. Stream connector에는 codec package의 `ZLinkProtobufCodec.defaultCodec()`을 계속 사용할 수 있습니다. (#114)
- 서버를 비우다 되돌리지 못해 host가 끝나면 `Relocate`의 결과가 언제나 `Blocked`/`RelocationFailed`입니다. (#2072)
- Location Store에 연결할 수 없는 동안에도 기존 Actor와 Spot이 즉시 중단되지 않고 실행권 유효 범위 안에서 계속 동작합니다. (#624)
- 처리를 기다리는 메시지의 메모리에 상한(host 메모리 한도의 5%, 최대 512 MiB)이 생겨, 상한에 닿으면 받기를 멈추고 보내는 쪽이 기다립니다. (#56)
- Actor나 Spot을 만들 때 첫 host가 자리를 잡기 전에 거절하면 다른 host에서 다시 시도해, 앱이 받던 생성 실패가 줄어듭니다. (#1898)
- host를 종료할 때 이미 보낸 ClientServer 채널 요청, RouteMesh 채널·노드 요청, User Spot·Instance Spot·Actor 요청, 다른 host에 하는 Actor·Spot 생성 및 Spot 닫기 요청의 응답을 종료 기한까지 기다립니다. (#1027)
- ClientServer 채널의 기본 16 MiB 메시지 크기 제한을 제거했습니다. 필요하면 옵션으로 직접 상한을 지정하세요. (#1355)
- 한 host에 MeshNode가 여럿일 때 `MeshName`과 `RID`를 함께 비교해, 다른 MeshNode로 잘못 라우팅되던 문제를 고쳤습니다. (#1708)
- Session이 압축된 패킷을 다른 서버의 .NET Actor로 넘길 때 압축 플래그가 남아 실패하던 문제를 고쳤습니다. (#1041)
- Actor가 Spot에 참여할 때 Actor 생명주기 콜백보다 먼저 Session 경로 전환이 게시됩니다. (#1300)
- 원격으로 바인딩된 Session의 요청 응답과 push가 보낸 순서대로 전달됩니다. (#1582)
- 바인딩된 Session에서 받은 `Send`의 수락과 연결 종료 통지가 도착 순서대로 Actor에 전달됩니다. (#1907, #2050)
- 원격 핸들러에서 발생한 오류의 종류와 메시지가 Framework 오류 모델에 맞춰 일관되게 전달됩니다. (#1655)
- 대상 서버 연결이 아직 준비되기 전에 원격 Actor Join이 실패하면 이제 일관되게 `Unavailable`로 보고됩니다. (#2016)
- 허용되지 않은 시점에 `relocationReady().defer()`를 호출하면 이제 `InvalidOperation` 오류를 반환합니다. (#1312)
- HTTP client의 요청 timeout이 연결·전송·응답 등 모든 단계에 걸쳐 하나의 절대 기한으로 적용됩니다. (#1681)
- JSON·MessagePack 등 다른 형식의 값 안에 Protobuf 메시지를 넣으면 이제 조용히 손실되지 않고 인코딩·디코딩 오류로 거부됩니다. (#952, #1037)
- 빈 Protobuf 메시지(0바이트 직렬화)가 Actor·Spot 메시지 전송과 Join 응답에서 그대로 보존됩니다. (#1022)
- 수신한 메시지 메타데이터 스냅샷에서 내부 예약 키를 제외합니다. (#296)
- 서버 호출의 modifier 메서드가 호출 객체를 갱신하고 같은 호출 객체를 반환합니다. (#357)
- MessagePack·Protobuf codec의 직렬화·검증 동작을 wire 스키마 계약에 맞췄습니다. (#1648)

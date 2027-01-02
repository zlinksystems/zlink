[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 릴리스 노트

## 업그레이드

- 서버 사이의 메시지 형식이 protobuf로 바뀌어 0.36.x 이하 서버와는 연결되지 않습니다. 0.36.x와 0.37.0을 섞어 운영하지 말고 모든 서버를 함께 올리세요. (#66)
- Location Store의 생성 완료 기록(`creation-operation-terminal-v2`)도 protobuf 형식으로 바뀌었습니다. 별도 이관 없이, 진행 중이던 생성 작업의 기한(deadline)에서 5분이 지난 뒤 배포하세요. (#66)

## 공개 API 변경

- Java와 Kotlin용 공식 메모리 위치 저장소 `systems.zlink.framework.locations.ZLinkInMemoryLocationStore`를 추가했습니다. 모든 역할을 한 process에서 돌리는 서버는 바깥 저장소 없이 `options.addLocationStore(new ZLinkInMemoryLocationStore());`로 등록해 쓸 수 있습니다. 저장한 내용은 process가 끝나면 함께 사라지며, 여러 process가 서로를 찾아야 하는 구성에서는 쓰지 않습니다. (#2083)

## 동작 변경

- Entry Spot으로 돌아온 Actor의 다음 message가 Entry Spot `onJoinedActor` 이후에 실행되도록 Spot membership §4.1에 맞춥니다. (#1807)
- seal이 시간을 넘긴 binding의 admission을 Session과 Actor binding §8.1에 맞춥니다. (#1827)
- RouteMesh 상태 peer 목록이 만료된 미수락 peer를 첫 성공 Store 읽기에서 바로 제외하고, 수락된 peer는 끊길 때까지 유지하며 Store 읽기 실패 동안은 마지막 성공 판정을 보존하도록 Runtime monitoring §5·§11에 맞춥니다. (#1834)
- 원격 Join의 `onJoinedActor`에서도 `leaveActor`를 쓸 수 있습니다. (#1847)
- 요청 응답과 완료 콜백을 전달하는 완료 풀의 기본 worker 스레드 수를 줄여 스펙 상한에 맞춥니다. 완료 콜백(`thenApply`, `thenAccept`, `whenComplete` 등) 안에서 `Thread.sleep`, DB 호출, 파일 읽기처럼 스레드를 붙잡는 작업을 하던 앱은 `*Async(..., appExecutor)`나 별도 실행기(`Dispatchers.IO` 등)로 옮겨야 합니다. (#2069)
- `ZLinkProtobufCodec`에서 `ZLinkCodecExtension` 구현을 제거했습니다. 서버 구성에서 `codecs().use(ZLinkProtobufCodec.defaultCodec())`를 제거하세요. Framework는 생성된 `MessageLite` 타입에 내장 Protobuf codec을 사용합니다. Stream connector에는 codec package의 `ZLinkProtobufCodec.defaultCodec()`을 계속 사용할 수 있습니다. (#114)

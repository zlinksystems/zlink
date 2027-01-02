[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 릴리스 노트

## 동작 변경

- Entry Spot으로 돌아온 Actor의 다음 message가 Entry Spot `onJoinedActor` 이후에 실행되도록 Spot membership §4.1에 맞춥니다. (#1807)
- seal이 시간을 넘긴 binding의 admission을 Session과 Actor binding §8.1에 맞춥니다. (#1827)
- RouteMesh 상태 peer 목록이 만료된 미수락 peer를 첫 성공 Store 읽기에서 바로 제외하고, 수락된 peer는 끊길 때까지 유지하며 Store 읽기 실패 동안은 마지막 성공 판정을 보존하도록 Runtime monitoring §5·§11에 맞춥니다. (#1834)
- 원격 Join의 `onJoinedActor`에서도 `leaveActor`를 쓸 수 있습니다. (#1847)
- 요청 응답과 완료 콜백을 전달하는 완료 풀의 기본 worker 스레드 수를 줄여 스펙 상한에 맞춥니다. 완료 콜백(`thenApply`, `thenAccept`, `whenComplete` 등) 안에서 `Thread.sleep`, DB 호출, 파일 읽기처럼 스레드를 붙잡는 작업을 하던 앱은 `*Async(..., appExecutor)`나 별도 실행기(`Dispatchers.IO` 등)로 옮겨야 합니다. (#2069)

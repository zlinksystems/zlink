[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 릴리스 노트

## 동작 변경

- Entry Spot으로 돌아온 Actor의 다음 message가 Entry Spot `onJoinedActor` 이후에 실행되도록 Spot membership §4.1에 맞춥니다. (#1807)
- seal이 시간을 넘긴 Session–Actor binding의 접수·송신 차단과 해당 Session의 새 bind 거절을 Session과 Actor binding §8.1에 맞춥니다. (#1827)
- RouteMesh 상태 peer 목록이 만료된 미수락 peer를 첫 성공 Store 읽기에서 바로 제외하고, 수락된 peer는 끊길 때까지 유지하며 Store 읽기 실패 동안은 마지막 성공 판정을 보존하도록 Runtime monitoring §5·§11에 맞춥니다. (#1834)

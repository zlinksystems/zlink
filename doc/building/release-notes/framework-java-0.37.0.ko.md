[English](./framework-java-0.37.0.md) | [한국어](./framework-java-0.37.0.ko.md)

# ZLink Java Framework 0.37.0 릴리스 노트

## 공개 API 변경

- Java와 Kotlin용 공식 단일 프로세스 메모리 위치 저장소 `systems.zlink.framework.locations.ZLinkInMemoryLocationStore`(`ZLinkLocationStore` 구현)를 추가했습니다. 단조 시계 기반 저장소 시각, 생성 시각 기반 초기 카운터, 인스턴스별 고유 version 접두사, 만료 항목과 scan snapshot의 분할 상환 정리를 제공합니다(Location Store §7.1).

## 동작 변경

- Entry Spot으로 돌아온 Actor의 다음 message가 Entry Spot `onJoinedActor` 이후에 실행되도록 Spot membership §4.1에 맞춥니다. (#1807)
- seal이 시간을 넘긴 binding의 admission을 Session과 Actor binding §8.1에 맞춥니다. (#1827)
- RouteMesh 상태 peer 목록이 만료된 미수락 peer를 첫 성공 Store 읽기에서 바로 제외하고, 수락된 peer는 끊길 때까지 유지하며 Store 읽기 실패 동안은 마지막 성공 판정을 보존하도록 Runtime monitoring §5·§11에 맞춥니다. (#1834)
- 원격 Join의 `onJoinedActor`에서도 `leaveActor`를 쓸 수 있습니다. (#1847)

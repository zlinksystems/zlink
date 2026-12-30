[English](./framework-node-0.37.0.md) | [한국어](./framework-node-0.37.0.ko.md)

# ZLink Node Framework 0.37.0 릴리스 노트

## 동작 변경

- seal이 시간을 넘긴 binding의 admission을 Session과 Actor binding §8.1에 맞춥니다. (#1827)
- RouteMesh 상태 peer 목록이 만료된 미수락 peer를 첫 성공 Store 읽기에서 바로 제외하고, 수락된 peer는 끊길 때까지 유지하며 Store 읽기 실패 동안은 마지막 성공 판정을 보존하도록 Runtime monitoring §5·§11에 맞춥니다. (#1834)
- MeshNode에 속하지 않은 STREAM Session의 정리를 Host relocation §14의 순서에 맞춥니다. (#1823)
- STREAM Session별로 활성 Actor slot을 유지해 `submitReply`가 전체 binding을 훑지 않고 O(1)으로 slot 소유 여부를 확인하도록 개선합니다. (#1841)
- 원격 Join의 `onJoinedActor`에서도 `leaveActor`를 쓸 수 있습니다. (#1847)

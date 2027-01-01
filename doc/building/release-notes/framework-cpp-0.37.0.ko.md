[English](./framework-cpp-0.37.0.md) | [한국어](./framework-cpp-0.37.0.ko.md)

# ZLink C++ Framework 0.37.0 릴리스 노트

## 동작 변경

- 새 서버가 Mesh 상태 조회에 보이기까지 Location runtime의 `PollingInterval`만큼 걸릴 수 있습니다. (#1803)
- Spot timer를 §4의 공유 scheduler에 맞췄습니다. (#1687)

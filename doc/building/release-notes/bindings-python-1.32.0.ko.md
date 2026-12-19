[English](./bindings-python-1.32.0.md) | [한국어](./bindings-python-1.32.0.ko.md)

# ZLink Python binding 1.32.0 릴리스 노트

Core 1.32.0을 사용합니다. 마지막 릴리스는 1.30.0입니다.

## 새 기능

- `recv_batch(max_records)`와 `send_batch(records)`, 결과 타입 `RecvBatchResult`·`SendBatchResult`를 추가했습니다(#13). PAIR·DEALER·ROUTER·STREAM에서 씁니다.

## 동작이 바뀐 것

공개 선언의 제거나 시그니처 변경은 없습니다.

## 결함 수정

- 응답 소유권 판정을 고쳤습니다(#438).
- 겹친 재제출을 고쳤습니다(#422).
- STREAM 패킷의 오류 보존을 고쳤습니다(#391).

## 성능

- 보내기, 받기, 요청·응답 경로에서 할당과 잠금, native 호출을 줄였습니다.
- 측정 값은 [2026-12-19 측정 결과](https://zlink-docs.zlink.systems/perf/bindings/2026-12-19/)에서 볼 수 있습니다. 이 값은 C와 비교한 것이며, 이전 binding 버전과 비교한 값이 아닙니다.

## 포함된 Core 1.31.0·1.32.0 변경

- 시간 제한으로 끝난 응답 뒤에도 쓰기 가능 알림이 옵니다(#425).
- 여러 part로 된 응답이 큐 한도에 걸리면 오류로 끝나지 않고 자리가 날 때까지 기다립니다(#450).
- 바쁜 소켓 아래에서도 timer가 밀리지 않습니다(#29).
- macOS Intel에서 STREAM WebSocket을 닫을 때 멈출 수 있던 문제를 고쳤습니다(#29, Core 1.31.0 릴리스 노트의 알려진 문제).

## 알려진 문제

- ROUTER끼리 연결할 때 큐 한도가 처음 3초쯤 계획보다 큽니다(#495).
- 받은 메시지를 다시 내보내는 서버는 최대 메모리가 같은 일을 하는 libzmq 서버보다 클 수 있습니다. 값은 [2026-12-19 측정 결과](https://zlink-docs.zlink.systems/perf/bindings/2026-12-19/)에 있습니다(#497).

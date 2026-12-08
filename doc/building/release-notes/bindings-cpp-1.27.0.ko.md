[English](./bindings-cpp-1.27.0.md) | [한국어](./bindings-cpp-1.27.0.ko.md)

# ZLink C++ binding 1.27.0 릴리스 노트

Core 1.27.0을 사용합니다.

## 변경

- `subscription_at` 조회가 Core를 한 번 호출하고, 없는 인덱스는 `std::optional`(출력 인자 overload는 `false`)로 나타냅니다(#5752; `229970137d`).
- 빈 `first_part()`는 `INVALID_STATE`/`EINVAL`을 반환하고 multipart 메시지에서는 첫 part를 반환합니다(#5984; `805f63c4a1`).
- 이미 소비된 `message_t`의 재제출을 `INVALID_HANDLE`로 거부합니다(#6009; `47c5b0c75d`).
- 비동기 SEND의 tokenless backpressure는 제출 오류로 반환하고 lvalue parts를 보존합니다(#6021, #6032, #6038; `59ba71e647`, `c17c91a7c0`).
- 잘못된 wait-token errno는 SEND와 REQUEST를 `INTERNAL_ERROR`/`EPROTO`로 끝내며, 종료된 토큰의 늦은 WRITABLE·completion 기록을 폐기합니다(#6047, #6061; `49b0fa47de`, `358ec0c76f`).

## 포함된 Core 1.27.0 변경

- 불필요한 깨우기를 줄였습니다. request completion 소유자는 completion queue가 비어 있다가 비지 않게 될 때만 깨어납니다(#3560).
- 받은 버퍼가 작으면 `getsockopt`가 필요한 option 크기를 알려 줍니다.
- 등록된 poller의 readiness 조회가 동시에 진행되는 socket close를 `BUSY`로 실패시키지 않습니다(#5402, #5514).
- public API 제출 뒤 빈 request pipe reader가 깨어나지 못하던 문제를 고쳤습니다(#4724, #5027).
- 연결 종료가 이미 수락된 마지막 frame을 내보낸 뒤 engine을 닫습니다(#4889, #4984).
- signaler가 임시 디렉터리 생성 실패를 버리지 않고 알립니다(#4891, #4981).

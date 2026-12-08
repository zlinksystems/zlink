[English](./bindings-java-1.27.0.md) | [한국어](./bindings-java-1.27.0.ko.md)

# ZLink Java binding 1.27.0 릴리스 노트

Core 1.27.0을 사용합니다.

## 변경

- `subscription_at` 조회가 Core를 한 번 호출하고 없는 인덱스를 항목 없음으로 반환합니다(#5752; `127fb1c567`).
- 빈 `first_part()`는 `INVALID_STATE`/`EINVAL`을 반환하고, 소비·dispose된 메시지의 읽기는 빈 값, copy는 빈 메시지를 반환합니다(#5985, #6009; `be0f615b04`, `e64418eece`).
- 소비된 Message 재제출은 `INVALID_HANDLE`로 거부합니다(#6009; `04787f08cd`).
- 잘못된 wait-token errno는 SEND와 REQUEST를 `INTERNAL_ERROR`/`EPROTO`로 끝냅니다(#6047; `49b0fa47de`).

## 포함된 Core 1.27.0 변경

- 불필요한 깨우기를 줄였습니다. request completion 소유자는 completion queue가 비어 있다가 비지 않게 될 때만 깨어납니다(#3560).
- 받은 버퍼가 작으면 `getsockopt`가 필요한 option 크기를 알려 줍니다.
- 등록된 poller의 readiness 조회가 동시에 진행되는 socket close를 `BUSY`로 실패시키지 않습니다(#5402, #5514).
- public API 제출 뒤 빈 request pipe reader가 깨어나지 못하던 문제를 고쳤습니다(#4724, #5027).
- 연결 종료가 이미 수락된 마지막 frame을 내보낸 뒤 engine을 닫습니다(#4889, #4984).
- signaler가 임시 디렉터리 생성 실패를 버리지 않고 알립니다(#4891, #4981).

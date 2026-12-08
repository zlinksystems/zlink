[English](./core-1.27.0.md) | [한국어](./core-1.27.0.ko.md)

# libzlink 1.27.0 릴리스 노트

## 변경

- 불필요한 깨우기를 줄였습니다. request completion 소유자는 completion queue가 비어 있다가 비지 않게 될 때만 깨어납니다(#3560).
- 받은 버퍼가 작으면 `getsockopt`가 필요한 option 크기를 알려 줍니다.
- 등록된 poller의 readiness 조회가 동시에 진행되는 socket close를 `BUSY`로 실패시키지 않습니다(#5402, #5514).
- public API 제출 뒤 빈 request pipe reader가 깨어나지 못하던 문제를 고쳤습니다(#4724, #5027).
- 연결 종료가 이미 수락된 마지막 frame을 내보낸 뒤 engine을 닫습니다(#4889, #4984).
- signaler가 임시 디렉터리 생성 실패를 버리지 않고 알립니다(#4891, #4981).

## 호환

공개 API·ABI 변경은 없으며 linker SOVERSION 0을 유지합니다.

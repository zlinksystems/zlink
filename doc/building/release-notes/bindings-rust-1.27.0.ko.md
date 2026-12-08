[English](./bindings-rust-1.27.0.md) | [한국어](./bindings-rust-1.27.0.ko.md)

# ZLink Rust binding 1.27.0 릴리스 노트

Core 1.27.0을 사용합니다.

## 변경

- `subscription_at`은 Core를 한 번 호출하고 없는 인덱스를 항목 없음으로 반환합니다(#5752; `cc178a80b9`).
- `internal_errno`를 추가하고 `native_errno`는 deprecated 위임으로 유지하며, 연결 시도 snapshot과 `POLLCONNECT`를 제공합니다(#5746; `53f4748c77`, `55657e6015`).
- endpoint 길이와 Duration 변환을 거부하고 socket·Message option, ownership 및 제출 오류 계약을 정렬했습니다(#5746; `55657e6015`, `c9daf7c6f9`, `eeac931b32`).
- 단일 part 수신을 스펙 이름으로 통일했습니다(#5746; `5fe47caa33`). deprecated socket constructor 별칭(`pair_socket`~`stream_socket`)은 `create_<kind>_socket()`으로 위임하는 `#[deprecated]` 함수로 그대로 제공합니다(#6524).
- 일찍 도착한 SEND WRITABLE를 진행 전에 제출과 결합합니다(`54c5a9a21d`).

## 포함된 Core 1.27.0 변경

- 불필요한 깨우기를 줄였습니다. request completion 소유자는 completion queue가 비어 있다가 비지 않게 될 때만 깨어납니다(#3560).
- 받은 버퍼가 작으면 `getsockopt`가 필요한 option 크기를 알려 줍니다.
- 등록된 poller의 readiness 조회가 동시에 진행되는 socket close를 `BUSY`로 실패시키지 않습니다(#5402, #5514).
- public API 제출 뒤 빈 request pipe reader가 깨어나지 못하던 문제를 고쳤습니다(#4724, #5027).
- 연결 종료가 이미 수락된 마지막 frame을 내보낸 뒤 engine을 닫습니다(#4889, #4984).
- signaler가 임시 디렉터리 생성 실패를 버리지 않고 알립니다(#4891, #4981).

[English](./bindings-python-1.28.0.md) | [한국어](./bindings-python-1.28.0.ko.md)

# ZLink Python binding 1.28.0 릴리스 노트

Core 1.28.0을 사용합니다.

## 변경

- 비동기 REQUEST 처리, 수신 part, `recv_into`/send, ROUTER reply, request 제출, completion drain을 native로 옮기고 completion drain의 호출 형식·dict 접근 비용을 줄여 성능을 개선했습니다. 공개 API, 예외, 완료 배달 순서와 part 수명은 변경되지 않았습니다(#6618, #6625, #6635, #6654, #6655, #6662, #6668, #6685).

## 포함된 Core 1.28.0 변경

- backpressure가 발생한 익명 `DONTWAIT` SEND는 completion slot을 예약하거나 WRITABLE wait token을 등록하지 않고 `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN`을 반환합니다(#6637). 공개 API와 ABI는 변경되지 않았습니다.

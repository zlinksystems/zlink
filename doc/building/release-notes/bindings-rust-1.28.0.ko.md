[English](./bindings-rust-1.28.0.md) | [한국어](./bindings-rust-1.28.0.ko.md)

# ZLink Rust binding 1.28.0 릴리스 노트

Core 1.28.0을 사용합니다.

## 변경

- STREAM 수신에서 `StreamPacket`의 header와 body 메시지를 재사용해 성능을 개선했습니다. 공개 API, wire, 설정 키와 소유 계약은 변경되지 않았습니다(#6559).

## 포함된 Core 1.28.0 변경

- backpressure가 발생한 익명 `DONTWAIT` SEND는 completion slot을 예약하거나 WRITABLE wait token을 등록하지 않고 `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN`을 반환합니다(#6637). 공개 API와 ABI는 변경되지 않았습니다.

[English](./bindings-node-1.28.0.md) | [한국어](./bindings-node-1.28.0.ko.md)

# ZLink Node.js binding 1.28.0 릴리스 노트

Core 1.28.0을 사용합니다.

## 변경

- 1.27.0 이후 Node.js binding 소스 변경은 없습니다.

## 포함된 Core 1.28.0 변경

- backpressure가 발생한 익명 `DONTWAIT` SEND는 completion slot을 예약하거나 WRITABLE wait token을 등록하지 않고 `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN`을 반환합니다(#6637). 공개 API와 ABI는 변경되지 않았습니다.

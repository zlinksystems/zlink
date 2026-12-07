[English](./core-1.29.0.md) | [한국어](./core-1.29.0.ko.md)

# libzlink 1.29.0 릴리스 노트

## 변경

- `zlink_close`가 같은 소켓의 `zlink_request`나 ROUTER `zlink_reply`와 경합하면, 결과가 소켓 스펙이 정한 둘 중 하나가 됩니다. 호출이 먼저 받아들여지면 `zlink_close`가 `ZLINK_CLOSE_BUSY`(`EBUSY`)를, close가 먼저 받아들여지면 호출이 `ZLINK_SUBMIT_TERMINATED`(`ESHUTDOWN`)를 반환합니다. 이전에는 경합한 reply가 `ZLINK_SUBMIT_NOT_FOUND`/`ENOENT`를, request가 completion id 0과 함께 `ZLINK_SUBMIT_OK`를 반환할 수 있었습니다. ROUTER request-reply 제어 호출도 먼저 같은 admission을 잡습니다(#6716).

## 호환

공개 API·ABI 변경은 없으며 linker SOVERSION 0을 유지합니다.

[English](./bindings-cpp-1.29.0.md) | [한국어](./bindings-cpp-1.29.0.ko.md)

# ZLink C++ binding 1.29.0 릴리스 노트

Core 1.29.0을 사용합니다.

## 변경

- send·request·publish·reply는 native handle을 한 번만 읽고 호출마다 send 예약을 잡지 않습니다. close 경합은 Core가 한 곳에서 판정합니다(#6627).

## 포함된 Core 1.29.0 변경

- `zlink_close`가 같은 소켓의 `zlink_request`나 ROUTER `zlink_reply`와 경합하면, 결과가 소켓 스펙이 정한 둘 중 하나가 됩니다. 호출이 먼저 받아들여지면 `zlink_close`가 `ZLINK_CLOSE_BUSY`(`EBUSY`)를, close가 먼저 받아들여지면 호출이 `ZLINK_SUBMIT_TERMINATED`(`ESHUTDOWN`)를 반환합니다. 이전에는 경합한 reply가 `ZLINK_SUBMIT_NOT_FOUND`/`ENOENT`를, request가 completion id 0과 함께 `ZLINK_SUBMIT_OK`를 반환할 수 있었습니다. ROUTER request-reply 제어 호출도 먼저 같은 admission을 잡습니다(#6716).
- `zlink_proxy`는 frontend나 backend 소켓이 close되면 오류 결과를 반환하고 `errno`를 `ESHUTDOWN`으로 설정합니다. 이전에는 반환하지 않았고, 두 소켓을 모두 close하면 busy loop가 됐습니다(#6720).
- `zlink_close`가 수락된 뒤에는 `zlink_recv`를 비롯한 수신 호출이 `ZLINK_RECV_INVALID_STATE`(`ESHUTDOWN`)를 반환하고, 그 소켓에서 대기 중이던 수신도 깨어나 같은 결과를 받습니다. 이전에는 버퍼된 record를 `OK`로 넘기거나, 버퍼가 있는데도 `NO_DATA`/`EAGAIN`을 내거나, 대기 중인 수신이 깨어나지 않을 수 있었습니다. close된 source 소켓에 대한 `zlink_monitor_status`는 `OK`나 `ESHUTDOWN` 대신 `ZLINK_CONFIG_NOT_SUPPORTED`(`ENOTSUP`)를 반환합니다(#6729).

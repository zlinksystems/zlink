[English](./bindings-python-1.27.0.md) | [한국어](./bindings-python-1.27.0.ko.md)

# ZLink Python binding 1.27.0 릴리스 노트

Core 1.27.0을 사용합니다.

## 변경

- `ReceivedMessage.read_into(buffer, offset=0)`를 추가해 ctypes 소유 received parts에서도 동작하게 하고, 받은 multipart subscription을 native 경로로 처리합니다(#5748, #6189; `fab9993171`, `1c594db4bb`, `4d2c9e62b1`).
- Message 송신은 Core가 수락하면 소비되고 동기 거절이면 보존됩니다. tokenless backpressure는 submit 결과로 반환됩니다(#5929, #6021; `0627b26ef3`, `beed4294ea`).
- 빈 `first_part()`는 `INVALID_STATE`/`EINVAL`을 반환합니다(#5931; `c66f8491de`).
- 연결 시도 snapshot과 `POLLCONNECT`, typed monitor 필드, RoutingId 동등성 및 timeout 범위 동작을 제공합니다(#5752; `c61e31866c`).
- `ZlinkError.internal_errno`를 정식 속성으로 제공하고 `native_errno`는 deprecated 위임으로 유지하며, `SubscriptionEvent.routing_id`는 `RoutingId`를 사용합니다(#5752; `f058d2ccb9`).
- `subscription_at`은 Core를 한 번 호출하고 없는 인덱스를 항목 없음으로 반환하며, 남은 ctypes·reply-after-close·거부된 제출 경로를 바로잡았습니다(#5752; `cc178a80b9`, `a840fa19e1`).
- 잘못된 wait-token errno로 SEND와 REQUEST를 끝내고, 종료된 토큰의 늦은 기록이 다음 등록에 합류하지 않도록 합니다(#6047, #6061; `826c2d1c9f`, `54f6443860`).

## 포함된 Core 1.27.0 변경

- 불필요한 깨우기를 줄였습니다. request completion 소유자는 completion queue가 비어 있다가 비지 않게 될 때만 깨어납니다(#3560).
- 받은 버퍼가 작으면 `getsockopt`가 필요한 option 크기를 알려 줍니다.
- 등록된 poller의 readiness 조회가 동시에 진행되는 socket close를 `BUSY`로 실패시키지 않습니다(#5402, #5514).
- public API 제출 뒤 빈 request pipe reader가 깨어나지 못하던 문제를 고쳤습니다(#4724, #5027).
- 연결 종료가 이미 수락된 마지막 frame을 내보낸 뒤 engine을 닫습니다(#4889, #4984).
- signaler가 임시 디렉터리 생성 실패를 버리지 않고 알립니다(#4891, #4981).

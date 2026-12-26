[English](./core-1.34.4.md) | [한국어](./core-1.34.4.ko.md)

# libzlink 1.34.4 릴리스 노트

연결 시 peer weight 알림 처리와 `ROUTER`–`ROUTER` count `2` 연결 종료 시 수신 순서 및 스펙을 정리한 릴리스입니다. 공개 API와 ABI는 바뀌지 않았고, 이전 1.34 버전과 서로 연결해 쓸 수 있습니다.

## 고친 것

- 연결 시 peer weight 알림 처리를 바로잡았습니다(#1311).
- `ROUTER`–`ROUTER` count `2` 연결 종료 시 수신 측이 Completion connection의 정상 EOF를 먼저 받아도 Completion connection을 닫고 Application connection에서 자기 EOF 또는 최대 1초의 네트워크 드레인 한도까지 계속 수신하도록 수신 순서를 정리하고, ZMP §4.1 및 `zlink_close` 스펙에 반영했습니다(#1346, #1301).

## 알려진 문제

- 마지막 part를 뺀 앞 part들의 합이 이미 받는 HWM(큐의 byte 한도)을 넘으면, 보내는 쪽은 성공을 받아도 받는 쪽은 그 메시지와 그 연결의 뒤 메시지를 받지 못합니다. 이전 버전도 같습니다. 한 part로 보내거나 받는 쪽의 `ZLINK_OPT_RCVHWM`을 키웁니다.

## 호환성

공개 API와 ABI 변경은 없습니다. linker SOVERSION은 0 그대로입니다.

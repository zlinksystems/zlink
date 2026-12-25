[English](./bindings-go-1.34.3.md) | [한국어](./bindings-go-1.34.3.ko.md)

# ZLink Go binding 1.34.3 릴리스 노트

Core 1.34.3을 사용합니다. 마지막 릴리스는 1.34.2입니다. binding의 코드는 바뀌지 않았고 문서 설명을 보완했으며 Core가 갱신되었습니다. **업데이트 시 아래 Core 1.34.3 결과 값 변경 두 가지를 확인하세요.**

## 문서 (Go binding)

- 대기 context의 취소가 해당 대기만 끝내며, 재시도가 계속되어 최종 오류로 끝날 수 있으므로 전송 완료를 보장하지 않음을 명확히 적었습니다.

## 확인해야 할 동작 및 결과 값 변경 (Core 1.34.3)

- 다른 스레드가 `zlink_disconnect_rid()`나 `zlink_disconnect()`로 대상을 제거하면, 대기 중인 `zlink_request()`가 즉시 `ZLINK_SUBMIT_NOT_FOUND`로 끝납니다. 전에는 `ZLINK_OPT_SNDTIMEO`까지 기다리거나 `ZLINK_SUBMIT_NOT_CONNECTED`로 끝날 수 있었습니다(#56).
- 연결이 사라진 RID에 대해 `ZLINK_SEND_FLAGS_NONE`으로 호출한 STREAM send는 `SNDTIMEO`까지 기다린 뒤 `ZLINK_SUBMIT_BACKPRESSURED`를 반환하던 대신, 즉시 `ZLINK_SUBMIT_NOT_CONNECTED`를 반환합니다(#1023).

연결 종료 순서, 대기·연결 해제 처리, inproc 수명 주기, Windows signaler 알림 비우기, PUB/SUB 수신 성능 갱신을 포함한 전체 목록은 [Core 1.34.3 릴리스 노트](./core-1.34.3.ko.md)에 있습니다.

## 알려진 문제

- 마지막 part를 뺀 앞 part들의 합이 받는 HWM을 넘는 메시지는, 보내기가 성공해도 받는 쪽이 받지 못하고 그 연결의 뒤 메시지도 막힙니다. 한 part로 보내거나 받는 HWM을 키웁니다.
- 이 패키지에는 linux-x64의 Core만 들어 있습니다.

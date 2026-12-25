[English](./core-1.34.3.md) | [한국어](./core-1.34.3.ko.md)

# libzlink 1.34.3 릴리스 노트

연결 종료 순서, 대기·연결 해제 처리, inproc 수명 주기 처리, Windows signaler 알림 비우기, PUB/SUB 수신 성능을 갱신한 릴리스입니다. **업데이트 시 아래 결과 값 변경 두 가지를 확인하세요.** 공개 API와 ABI는 바뀌지 않았고, 이전 1.34 버전과 서로 연결해 쓸 수 있습니다.

## 앱이 확인해야 할 결과 값 변경

- 다른 스레드가 `zlink_disconnect_rid()`나 `zlink_disconnect()`로 대상을 제거하면, 대기 중인 `zlink_request()`가 대기 중인 send처럼 즉시 `ZLINK_SUBMIT_NOT_FOUND`로 끝납니다. 전에는 `ZLINK_OPT_SNDTIMEO`까지 기다리거나 `ZLINK_SUBMIT_NOT_CONNECTED`로 끝날 수 있었습니다(#56).
- 연결이 사라진 RID에 대해 `ZLINK_SEND_FLAGS_NONE`으로 호출한 STREAM send는 즉시 `ZLINK_SUBMIT_NOT_CONNECTED`를 반환합니다. 전에는 `SNDTIMEO` 전체를 기다린 뒤 `ZLINK_SUBMIT_BACKPRESSURED`를 반환했습니다. STREAM 재연결은 새 RID를 쓰므로 그 대기는 성공할 수 없었습니다(#1023).

## 바뀐 것

**SUB / ZMP 디코더**

- SUB 소켓의 큰 메시지 복사가 줄었습니다. 벤치마크에서 TCP PUB/SUB의 65,536바이트 메시지 수신 속도가 이전보다 2.4배 빨라졌습니다(#56).
- SUB 소켓이 이제 여러 part로 된 발행을 한 수신 turn에 받으며, ZMP 디코더가 수신된 메시지가 아직 들고 있는 읽기 버퍼의 남는 뒤쪽 공간에 계속 읽습니다. 따라서 소수의 수신 메시지를 오래 들고 있으면 메시지당 보유하는 메모리가 늘어날 수 있습니다.

**연결 종료 순서**

- Core가 tcp, tls, ws, wss, ipc 연결을 닫는 순서가 바뀌었습니다. Core가 보내는 쪽을 먼저 끝내고 상대도 닫을 때까지 소켓을 유지하며, 그사이 도착하는 데이터는 버립니다. 두 ROUTER 소켓 사이의 연결 둘 중에서는 응답을 나르는 쪽이 먼저 끝납니다. Core는 남은 `ZLINK_OPT_LINGER` 시간 동안 최대 1초까지 상대를 기다립니다. `ZLINK_OPT_LINGER`가 -1이면 최대 1초 기다리고, 0이면 이전처럼 바로 닫습니다. `zlink_ctx_term()`에 이 대기가 포함되므로 최대 1초 더 걸릴 수 있습니다. 그 시간 안에 상대가 마지막 메시지를 받지 못하면 유실될 수 있습니다. 핸드셰이크가 끝나지 않은 연결은 이전처럼 바로 닫힙니다. `zlink_close()`와 `zlink_disconnect_rid()`는 기다리지 않습니다(#740).

## 고친 것

**대기, 송신, 요청, 연결 해제**

- `ZLINK_PUB_OPT_NODROP`을 쓴 블로킹 `zlink_publish()`와 블로킹 `zlink_send()`, `zlink_send_rid()`, `zlink_request()`, `zlink_reply()`가 이제 각자의 credit 대기를 깔끔하게 깨우고 해제합니다(#1062).
- endpoint가 연결 해제될 때 DEALER와 PAIR의 블로킹 send·request 처리를 개선했습니다(#1032).
- endpoint가 바뀔 때 DEALER의 대기 중인 send·request 처리를 개선했습니다(#1033).
- 상대가 공간을 비우기를 기다리는 `zlink_request()`가 sleep합니다. 전에는 poller가 소켓의 완료를 받지 않을 때 공간이 생기거나 `ZLINK_OPT_SNDTIMEO`가 지날 때까지 CPU 코어 하나를 다 쓸 수 있었습니다. 시간이 다 되면 `zlink_reply()`처럼 한 번 더 시도합니다(#56).
- `ZLINK_IO_THREADS`가 0인 컨텍스트에서 다른 스레드가 `zlink_disconnect_rid()`로 상대 연결을 끊으면 대기 중인 `zlink_send_rid()`가 즉시 끝납니다. 전에는 `ZLINK_OPT_SNDTIMEO` 뒤에 끝났습니다(#56).

**모니터와 재연결**

- `CONNECTION_READY`가 이제 준비된 연결 수 변화를 순서대로 알립니다(#1034).
- 연결이 끝난 뒤 DEALER와 ROUTER가 다시 연결되는 문제를 고쳤습니다(#56).

**inproc 및 프로세스 수명 주기**

- inproc 소켓 수명 주기 처리를 고쳤습니다(#1142).
- 소켓과 컨텍스트가 닫히는 동안에도 inproc 연결의 양 끝은 끝날 때까지 각 한 스레드가 소유합니다(#1028).
- 다른 스레드가 쓸 수 있는 라이브러리 상태가 프로세스가 끝날 때까지 유효합니다(#1060).

**Windows**

- Windows signaler 알림 비우기 문제를 고쳤습니다(#1186).

## 알려진 문제

- 마지막 part를 뺀 앞 part들의 합이 이미 받는 HWM(큐의 byte 한도)을 넘으면, 보내는 쪽은 성공을 받아도 받는 쪽은 그 메시지와 그 연결의 뒤 메시지를 받지 못합니다. 이전 버전도 같습니다. 한 part로 보내거나 받는 쪽의 `ZLINK_OPT_RCVHWM`을 키웁니다.

## 호환성

공개 API와 ABI 변경은 없습니다. linker SOVERSION은 0 그대로입니다.

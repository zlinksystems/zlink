[English](./core-1.34.0.md) | [한국어](./core-1.34.0.ko.md)

# libzlink 1.34.0 릴리스 노트

연결, 종료, 답의 결함을 고친 릴리스입니다. 공개 API는 바뀌지 않았고, 1.33.0과 서로 연결해 쓸 수 있습니다.

## 고친 것

**연결**

- ROUTER가 다른 ROUTER와의 연결을 끊고 바로 다시 걸 때, 드물게 연결되지 않은 채로 남던 문제를 고쳤습니다(#772).
- 상대가 연결은 받지만 핸드셰이크가 실패할 때도 `ZLINK_OPT_RECONNECT_IVL_MAX`까지 재연결 간격이 늘어납니다. 전에는 늘지 않았습니다(#772).
- 연결을 거는 중에 소켓을 닫거나 inproc 연결을 끝낼 때, 이미 해제한 메모리를 쓸 수 있던 문제를 고쳤습니다(#56).
- inproc에서 bind보다 먼저 connect해도 연결하는 소켓에 정한 HWM이 유지됩니다(#56).

**종료**

- 다른 스레드의 `zlink_reply()`나 `zlink_request()`가 상대에게 자리가 나기를 기다리는 동안에도 `zlink_close()`가 성공합니다. 전에는 `ZLINK_CLOSE_BUSY`로 실패했습니다. 기다리던 호출은 `ZLINK_SUBMIT_TERMINATED`로 끝납니다(#56).
- Windows에서 Core가 여는 소켓을 자식 프로세스가 물려받지 않습니다. 전에는 닫은 포트가 계속 듣고 있거나, `zlink_ctx_term()`이 자식이 끝날 때까지 기다릴 수 있었습니다(#790).

**보내기와 받기**

- 막힌 보내기, 요청, 답이 잠들기 직전에 온 닫기나 자리 알림을 놓치지 않습니다. 전에는 `ZLINK_OPT_SNDTIMEO`까지, -1이면 끝없이 기다릴 수 있었습니다(#56).
- `zlink_reply()`가 `ZLINK_OPT_SNDTIMEO`보다 일찍 `ZLINK_SUBMIT_BACKPRESSURED`로 끝나지 않습니다(#803).
- 완성된 record의 첫 part를 이미 받은 ROUTER와 DEALER는 받는 도중에 연결이 끝나도 record 전체를 돌려줍니다(#56).

**Monitor**

- 연결을 건 쪽의 `remote_addr`가 재연결 뒤에도 `zlink_connect()`에 준 endpoint입니다. 전에는 이름이 IP 주소로 바뀔 수 있었습니다(#56).
- 빈 큐가 한도보다 큰 메시지를 받아들인 수에 네트워크 연결의 것도 들어갑니다(#56).

**패키지**

- macOS arm64 패키지에서 TCP keepalive 옵션과 `ZLINK_OPT_BINDTODEVICE`가 동작합니다. 1.31.0부터 keepalive는 성공을 돌려주고 아무 일도 하지 않았고, `ZLINK_OPT_BINDTODEVICE`는 `ENOTSUP`으로 거절됐습니다(#799).
- Windows의 CMake 패키지가 `zlink.dll`이 읽는 OpenSSL DLL 둘을 함께 알려 줍니다. `$<TARGET_RUNTIME_DLLS>`를 복사하는 application은 OpenSSL이 없는 컴퓨터에서도 시작합니다(#849).
- macOS의 `libzlink_udp_client.dylib`이 `libzlink`와 같은 `@rpath` 이름을 씁니다(#849).

## 달라지는 동작

- **DEALER와 ROUTER는 연결할 때 처음 weight를 함께 알립니다.** 새 연결은 처음부터 그 비율로 선택됩니다. 값이 100이 아니면 연결될 때 `PEER_WEIGHT_CHANGED`가 한 번 옵니다. 1.33.0까지의 상대는 이 값을 무시하고 전처럼 나중에 온 weight를 씁니다(#521).
- DEALER의 `DONTWAIT` 요청은 멈췄거나 자리가 없는 상대를 건너뛰고 받아들이는 상대에게 갑니다. 받아들이는 상대가 하나도 없을 때만 막힙니다(#56).
- **protocol error 뒤에도 다시 겁니다.** 전에는 ROUTER와 DEALER가 첫 protocol error에서 그 endpoint를 포기했습니다. 이제 endpoint를 끊을 때까지 재연결 간격마다 다시 겁니다. 끝내 맞지 않는 상대에게 걸면 양쪽에 연결과 사건이 계속 생깁니다. 필요 없는 endpoint는 `zlink_disconnect()`로 끊고, 간격은 `ZLINK_OPT_RECONNECT_IVL_MAX`로 늘립니다.
- 시한이 끝난 `zlink_reply()`는 한 번 더 내 본 뒤 실패합니다.
- 여러 part로 된 record는 part마다가 아니라 record마다 한 번 받아들이고 세고 읽습니다(#56).

## 호환성

공개 API와 ABI 변경은 없습니다. linker SOVERSION은 0 그대로입니다. READY에 처음 weight가 더 실리고, 옛 버전은 이것을 무시합니다. 1.33.0에서 고친 답의 경로(#56)가 들어 있습니다.

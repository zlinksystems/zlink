[English](./core-1.33.0.md) | [한국어](./core-1.33.0.ko.md)

# libzlink 1.33.0 릴리스 노트

ROUTER로 request에 답하는 프로세스는 이 버전으로 올리기를 권합니다. 1.32.0 위에 이 고침만 더한 릴리스입니다.

## 고친 것

- **늦은 답이 다른 request의 결과가 될 수 있던 문제를 고쳤습니다.** 전에는 늦게 낸 답이 같은 routing ID를 쓰는 다른 연결로 갈 수 있었고, 그 연결에서 기다리던 다른 request가 그 답을 자기 결과로 받을 수 있었습니다. 이제 `zlink_reply()`는 REQUEST가 들어온 연결 쌍으로만 답을 보냅니다(#56).
- 답이 `ZLINK_SUBMIT_BACKPRESSURED`로 끝난 뒤의 `ZLINK_POLLOUT`은 그 답이 기다리는 연결 쌍을 따릅니다. 전에는 그 routing ID로 지금 선택된 연결을 보았습니다. 그 연결 쌍이 끝날 때도 섭니다(#56).

## 어느 쪽을 올려야 하나

**답하는 쪽입니다.** `zlink_reply()`를 부르는 ROUTER가 있는 프로세스를 올려야 고쳐집니다. 요청하는 쪽만 올리면 고쳐지지 않습니다. 연결의 wire 형식은 바뀌지 않았습니다.

## 달라지는 동작

- Reply token은 REQUEST가 들어온 연결 쌍과 함께 끝납니다. 상대가 다시 연결해도 이전 token으로는 답할 수 없습니다.
- 연결 쌍이 끝난 뒤의 답은 `ZLINK_SUBMIT_NOT_FOUND`이고, 끝나는 중에 냈거나 내는 도중에 끝나면 `ZLINK_SUBMIT_NOT_CONNECTED`입니다. 둘 다 다시 내도 성공하지 않습니다.
- 전에는 상대가 다시 연결되기를 `SNDTIMEO`까지 기다렸습니다. 이제 기다리지 않고 바로 돌아옵니다. 그래서 기한이 지나 `ZLINK_SUBMIT_BACKPRESSURED`로 끝나던 답은 위의 두 결과로 끝납니다.
- **답의 실패가 전보다 많이 보일 수 있습니다.** 전에는 상대가 다시 연결된 뒤의 답이 `ZLINK_SUBMIT_OK`로 끝났지만, 원래 request에는 닿지 않았습니다. 이제 그런 답은 실패로 돌아옵니다.

## 호환성

공개 API와 ABI 변경은 없습니다. linker SOVERSION은 0 그대로입니다.

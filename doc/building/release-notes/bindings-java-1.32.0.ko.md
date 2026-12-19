[English](./bindings-java-1.32.0.md) | [한국어](./bindings-java-1.32.0.ko.md)

# ZLink Java binding 1.32.0 릴리스 노트

Core 1.32.0을 사용합니다. 마지막 릴리스는 1.30.0입니다.

## 동작이 바뀐 것

공개 선언의 제거나 시그니처 변경은 없습니다. 아래는 시그니처는 같지만 동작이 바뀐 항목입니다.

- `CompletableFuture`에 건 후속 코드(`thenApply` 등)가 poller의 `wait()` 스레드가 아니라 소켓별 실행 줄에서 돕니다(#247, #426). `wait()`가 반환할 때 결과가 확정돼 있는 것은 그대로입니다. `wait()` 스레드에서 후속 코드가 돈다고 가정한 코드는 고쳐야 합니다.

  ```java
  CompletableFuture<List<Message>> reply = socket.request().message(Message.from("ping")).submit().reply().toCompletableFuture();
  CompletableFuture<Void> done = reply.thenAccept(parts -> { handle(parts); Message.closeAll(parts); });
  // poller의 wait()가 이 응답의 완료를 꺼내고 반환하면 reply.isDone()은 true입니다.
  // 그때 handle(parts)는 아직 실행 중일 수 있습니다. 끝나야 하면 기다립니다.
  done.join();
  ```

- STREAM 비신뢰 송신: UDP가 아닌 연결(TCP·TLS·WS·WSS·IPC·INPROC)도 Core의 비신뢰 큐를 씁니다. 본문은 890 B까지이고, 쓰기 전에 새 메시지가 오면 앞의 것은 버려질 수 있습니다.

## 결함 수정

- 완료 대기표 예약을 할당 안전하게 고쳤습니다(#441).
- 대기 중인 poller를 닫을 때의 처리를 고쳤습니다(#247).

## 성능

- 보내기, 받기, 요청·응답 경로에서 할당과 잠금, native 호출을 줄였습니다.
- 측정 값은 [2026-12-19 측정 결과](https://zlink-docs.zlink.systems/perf/bindings/2026-12-19/)에서 볼 수 있습니다. 이 값은 C와 비교한 것이며, 이전 binding 버전과 비교한 값이 아닙니다.

## 포함된 Core 1.31.0·1.32.0 변경

- 시간 제한으로 끝난 응답 뒤에도 쓰기 가능 알림이 옵니다(#425).
- 여러 part로 된 응답이 큐 한도에 걸리면 오류로 끝나지 않고 자리가 날 때까지 기다립니다(#450).
- 바쁜 소켓 아래에서도 timer가 밀리지 않습니다(#29).
- macOS Intel에서 STREAM WebSocket을 닫을 때 멈출 수 있던 문제를 고쳤습니다(#29, Core 1.31.0 릴리스 노트의 알려진 문제).

## 알려진 문제

- ROUTER끼리 연결할 때 큐 한도가 처음 3초쯤 계획보다 큽니다(#495).
- 받은 메시지를 다시 내보내는 서버는 최대 메모리가 같은 일을 하는 libzmq 서버보다 클 수 있습니다. 값은 [2026-12-19 측정 결과](https://zlink-docs.zlink.systems/perf/bindings/2026-12-19/)에 있습니다(#497).

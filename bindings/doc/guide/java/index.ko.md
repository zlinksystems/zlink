---
title: "Java 바인딩 가이드"
---

<!-- bindings-nav:start -->
[가이드 목록](../README.ko.md) | [이전: C++](../cpp/index.ko.md) | [다음: Node.js](../node/index.ko.md)
<!-- bindings-nav:end -->

# Java 바인딩 가이드 (`systems.zlink`)

> **이 장의 계약 소유 문서** — [Java bindings 스펙](../../spec/java/README.ko.md)이
> 다룬다. 이 장은 그 계약을 실제 샘플 코드로 보여준다.

Java에서 zlink를 사용하는 방법을 실제 샘플 코드 중심으로 설명합니다.
메시징 개념의 깊은 설명은 [코어 가이드](../../../../core/doc/guide/01-overview.ko.md)가 소유하며, 이 가이드는 Java API 사용에 집중합니다.

---

## 설치

Gradle 또는 Maven으로 추가합니다. 네이티브 코어가 플랫폼별로 번들됩니다.

**Gradle (build.gradle):**

```groovy
dependencies {
    implementation 'systems.zlink:zlink:1.34.5'
}
```

**Maven (pom.xml):**

```xml
<dependency>
    <groupId>systems.zlink</groupId>
    <artifactId>zlink</artifactId>
    <version>1.34.5</version>
</dependency>
```

- **Java 25** 이상. 라이브러리가 FFM(Foreign Function & Memory API)으로 Core를 호출하므로 실행 시 `--enable-native-access=ALL-UNNAMED`(classpath) 또는 `--enable-native-access=systems.zlink`(module path)를 준다.
- 네이티브 별도 설치 불필요 — RID별 공유 라이브러리를 자동 로드합니다.
- 지원 플랫폼: Linux x64·arm64, macOS arm64, Windows x64.
- Linux에서는 glibc 2.34 이상, GCC 12 이상의 libstdc++, OpenSSL 3(`libssl.so.3`)이 필요합니다.

```java
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
```

---

## 5분 예제

`Pair` 소켓으로 한쪽이 `PING`을 보내고 다른 쪽이 `ACK`로 답하는 최소 예제입니다.
모든 리소스는 `try-with-resources`로 관리합니다.

```java
// 서버
try (Context ctx = Zlink.createContext();
     var server = ctx.createPairSocket()) {

    server.bind("tcp://127.0.0.1:5555");

    try (Received received = new Received()) {
        server.recv(received, RecvFlags.NONE);
        String text = received.firstPart().toUtf8String();
        System.out.println(text); // PING

        try (Message reply = Message.from("ACK")) {
            server.send().message(reply).submit_sync();
        }
    }
}
```

```java
// 클라이언트
try (Context ctx = Zlink.createContext();
     var client = ctx.createPairSocket()) {

    client.connect("tcp://127.0.0.1:5555");

    try (Message ping = Message.from("PING")) {
        client.send().message(ping).submit_sync();
    }

    try (Received received = new Received()) {
        client.recv(received, RecvFlags.NONE);
        System.out.println(received.firstPart().toUtf8String()); // ACK
    }
}
```

---

## 핵심 타입

모든 기능이 공유하는 4가지 기본 타입입니다.

### 1. 컨텍스트 (Context)

프로세스의 런타임 진입점입니다. `AutoCloseable`을 구현하므로 try-with-resources로
관리합니다. 컨텍스트를 닫으면 하위 소켓·서비스의 블로킹 작업이 중단됩니다.

```java
try (Context ctx = Zlink.createContext()) {
    // 소켓과 서비스를 여기서 생성합니다
    var socket = ctx.createPairSocket();
    // ...
} // ctx.close() 자동 호출 → 하위 소켓 종료
```

I/O 스레드 수 조정:

```java
ctx.options().ioThreads(4);
```

### 2. 메시지 (Message)

페이로드 프레임 하나를 소유합니다. `AutoCloseable`을 구현합니다.
전송하면 소유권이 이전되어 별도로 닫을 필요가 없습니다.
전송에 실패하면 소유권이 유지되므로 재시도하거나 명시적으로 닫아야 합니다.

```java
// 문자열에서 복사본 생성
try (Message msg = Message.from("payload")) {
    socket.send().message(msg).submit_sync();
}
// submit 성공 시 msg는 이미 소비됨 — try 블록이 닫혀도 무방

// 바이트 배열에서 복사본 생성
try (Message msg = Message.from(bytes)) { ... }

// 크기 지정으로 빈 프레임 할당
try (Message msg = new Message(256)) {
    msg.mutableDataBuffer().put(data);
    socket.send().message(msg).submit_sync();
}
```

HWM 대기 가능 send는 비동기 `submit()`과 동기 `submit_sync()` terminal을 제공합니다.
`submit_sync()`은 Core가 record를 local admission할 때까지 현재 thread를 멈춥니다.
`submit()`은 DONTWAIT을 사용하고 socket completion queue에서 settle되는
`CompletionStage<Void>`를 반환합니다.

```java
socket.send().message(message).submit_sync(); // 동기 Core admission
CompletionStage<Void> completion = socket.send().message(message).submit(); // 비동기
```

Request는 reply까지 blocking하는 `submit_sync()`과 socket completion queue에서 settle되는
`CompletionStage<List<Message>>`를 반환하는 `submit()`을 제공합니다. Reply는 terminal
결과이며 별도 DATA receive가 아닙니다.

Core는 admission 전에 payload를 보관하지 않습니다. Submit이 대기 토큰과 함께 `BACKPRESSURED`로
돌아오면 binding이 payload를 보관했다가 WRITABLE 뒤 같은 operation을 다시 제출하므로, caller
retry queue를 만들거나 같은 payload를 다시 submit하지 않습니다. `ZLINK_OPT_PENDING_MAX_MSGS/BYTES`는
ABI 호환을 위해 set한 값을 저장할 뿐 어떤 pending도 제한하지 않습니다. Completion은 local
admission을 뜻할 뿐 peer delivery나 application acknowledgement가 아닙니다.

Binding은 비동기 제출이 보관하는 상태의 총량에 따로 상한을 두지 않습니다. 동시에 진행 중인 제출 수는 Core가 socket당 정한 completion
reservation까지이며, 차면 새 제출은 기다리지 않고 바로 실패합니다. Core에서 끝났지만 아직 꺼내지 않은 결과(`CompletionStage`)와 느린 후속 처리를
기다리는 완료는 그 한도에 들지 않고 소비하거나 버릴 때까지 메모리에 남습니다. 메모리 상한이 필요하면 이전 제출의 admission(`admitted()`)을 기다려 제출 속도를
맞춥니다. 계약: [Submit 결과 투영](../../spec/README.ko.md#submit-결과-투영).

Java Future/coroutine 취소는 language waiter의 대기를 멈출 수 있습니다. Core submit 전에는
Core를 호출하지 않고 중단하지만, Core가 payload를 접수한 뒤에는 admission이나 request가
계속될 수 있고 socket owner가 늦은 completion을 drain합니다. Bind/connect 전에
`stream.options().recvMode(StreamRecvMode.RAW)` 또는 `.PACKET`을 정한 뒤 각각 `recv` 또는
`recvPacket`을 사용합니다.

public poller가 socket의 `PollEventFlags.POLLCOMPLETION` owner이면 blocking request나
CompletionStage가 남아 있는 동안 다른 thread가 `wait()` loop를 계속 실행해야 합니다.
`wait()`가 native completion을 drain해 Java state를 settle/cleanup하므로 같은 thread에서
wait 사이에 blocking terminal을 호출하면 진행이 멈출 수 있습니다.

열린 socket에서 public poller가 완료를 수거하면 미리 등록한 동기 후속 코드(예:
`whenComplete`, `thenApply`)는 바인딩 전용 데몬 플랫폼 스레드에서 socket별로
차례로 실행됩니다. 유휴 스레드가 없으면 새 스레드를 시작합니다. 짧은 후속이 한꺼번에 도착하거나
여러 socket에서 후속이 동시에 막히면 스레드 수가 늘어날 수 있습니다.
유휴 스레드는 10초 뒤 하나만 남습니다. JVM을 유지한 채 라이브러리만 교체하면
남은 스레드가 이전 클래스 로더를 계속 참조할 수 있습니다.

결과 자체는 poller의 `wait()`가 반환할 때 이미 정해져 있습니다(`isDone()`이 true) — 한 스레드가 poll하며 결과를 확인하는 코드도 다른 언어와 같게 동작합니다. 서로 다른 socket의 strand는 병렬로 실행될 수 있습니다. poller owner가
없으면 `submit_sync()` 같은 blocking terminal은 호출자 스레드에서 바로 완료합니다.
close가 반환할 때 실행 중인 후속 코드 뒤에 완료 항목이 대기 중이면, 해당 strand의
실행자가 남은 항목을 각각 정확히 한 번 완료합니다. close 뒤 늦은 drain은 실행 중인
strand에 목록을 붙인 뒤 바로 반환합니다. 닫힌 strand에 실행자가 없으면 drain을 부른
스레드가 그 자리에서 완료하며, 이 스레드는 poller의 `wait()` 스레드일 수 있습니다.

직접 `recv(..., RecvFlags.NONE)`를 호출하면 현재 Java thread가 native recv에서
대기합니다. 이 표면은 low-level socket API입니다. 많은 session이나 handler를 처리하는
framework 경로에서는 이 호출을 handler thread에 직접 올리지 말고, `Poller`로 readiness를
기다린 뒤 ready socket에서 `RecvFlags.DONT_WAIT` recv를 수행합니다. application handler는
framework가 설정한 handler executor 뒤에서 실행합니다.

```java
try (Poller poller = Zlink.createPoller()) {
    poller.add(socket, 1L, PollEventFlags.POLLIN);
    PollEvents events = new PollEvents(16);

    int count = poller.wait(events, Duration.ofMillis(10));
    for (int i = 0; i < count; i++) {
        while (true) {
            Received received = new Received();
            if (!socket.recv(received, RecvFlags.DONT_WAIT)) {
                received.close();
                break;
            }
            handlerExecutor.execute(() -> {
                try (received) {
                    handle(received);
                }
            });
        }
    }
}
```

수신된 메시지 읽기:

```java
int size = msg.size();
String text = msg.toUtf8String();    // UTF-8 변환
byte[] data = msg.data();            // 바이트 배열 복사
ByteBuffer buf = msg.dataBuffer();   // 읽기 전용 뷰
```

### 3. Received — 수신 봉투

수신한 메시지 봉투입니다. 라우팅 ID, 파트 목록, 선택적 회신 컨텍스트를 담습니다.
재사용이 가능합니다. `AutoCloseable`을 구현합니다.

```java
try (Received received = new Received()) {
    socket.recv(received, RecvFlags.NONE);

    // 단일 파트 접근
    Message part = received.firstPart();         // 첫 번째 파트
    Message part = received.singlePartOrThrow();  // 파트가 정확히 하나여야 함

    // 멀티파트 접근
    List<Message> parts = received.parts();

    // 라우팅 ID (ROUTER/SPOT 수신 시)
    Optional<RoutingId> rid = received.getRoutingId();
}
```

### 4. 라우팅 ID (RoutingId)

피어나 스팟을 식별하는 1~255 바이트의 불변 값입니다.

```java
RoutingId rid = RoutingId.from("server-01".getBytes(StandardCharsets.UTF_8));
RoutingId rid = RoutingId.from("server-01");
```

---

## 소유권과 수명

Java 바인딩의 소유권 규칙입니다. try-with-resources를 기본 패턴으로 사용합니다.

| 상황 | 규칙 |
|------|------|
| send 종결자 성공 | 추가한 `Message`의 소유권이 전송 스택으로 이전됩니다. 별도 `close()` 불필요 |
| send 종결자 실패(예외 또는 failed stage) | 소유권이 호출자에게 유지됩니다. try-with-resources가 자동 처리 |
| `recv()` 성공 | 호출자가 `Received`의 소유권을 가집니다. try-with-resources 필수 |
| Request `submit()` 완료 | 회신 `List<Message>`는 호출자 소유. `Message.closeAll(reply)` 필요 |
| `Context.close()` | 컨텍스트 하위의 모든 블로킹 작업을 중단합니다 |

```java
// 패턴: try-with-resources로 안전하게
try (Message msg = Message.from("data")) {
    socket.send().message(msg).submit_sync();
    // 반환되면 msg가 소비됨. backpressure는 ZlinkSubmitException으로 전달됨
} // submit이 예외를 던지면 try-with-resources가 msg를 닫음
```

### 공유·이전·복제 (copy / move / clone)

`Message` payload를 다루는 세 가지 명시적 동작입니다. 이름과 의미는 모든 바인딩에서
동일하며 Core C API(`zlink_msg_copy`/`zlink_msg_move`)와 1:1로 대응합니다.

| 동작 | 시그니처 | 의미 | 언제 |
|------|----------|------|------|
| `copy()` | `Message copy()` | **ref-count 공유** — 같은 버퍼를 가리키는 새 `Message`, 원본 유효 유지 | 같은 payload를 보관하며 원본도 계속 써야 할 때 |
| `move(dest)` | `void move(Message dest)` | **소유권 이전** — `dest`로 넘기고 호출자는 empty | 받은 메시지를 사본 없이 그대로 다시 보낼 때(relay/echo) |
| `clone()` | `Message clone()` | **깊은 복사** — 독립 버퍼 | 복제 후 payload를 독립적으로 수정할 때 |

```java
// Copy: 같은 버퍼를 공유하는 새 핸들. 둘 다 각자 close.
try (Message shared = msg.copy()) {
    socket.send().message(shared).submit_sync();   // shared는 소비됨
}
// msg는 여전히 유효

// Move: 받은 메시지를 사본 없이 그대로 echo (가장 효율적)
Message out = new Message();
receivedPart.move(out);                             // receivedPart는 empty가 됨
socket.send(routingId).message(out).submit_sync();

// Clone: 독립 복제 후 수정
try (Message dup = msg.clone()) { /* ... */ }
```

> `copy()`는 ref-share이므로 mutation 격리를 보장하지 않습니다 — 독립 수정은 `clone()`을
> 쓰세요. (기존 `sharedCopyOf`/`moveInto`/`moveTo`는 공개 API가 아니라 내부 경로였으므로
> 공개 표면 변화는 `copy`/`move`/`clone` 추가뿐입니다.)

---

## 에러 처리

Java 바인딩은 `ZlinkException` 계층 구조로 예외를 던집니다.

```java
try (Message msg = Message.from("data")) {
    socket.send().message(msg).submit_sync();
} catch (ZlinkSubmitException e) {
    switch (e.getResult()) {
        case BACKPRESSURED -> { /* 잠시 후 재시도 */ }
        case NOT_CONNECTED -> { /* 연결된 피어 없음 */ }
        default -> throw e;
    }
}
```

예외 타입:

| 예외 클래스 | 발생 시점 | 결과 필드 |
|------------|----------|-----------|
| `ZlinkSubmitException` | 전송/발행 실패 | `getResult(): SubmitResult` |
| `ZlinkRequestException` | 요청 실패 | `getResult(): RequestResult` |
| `ZlinkRecvException` | 수신 실패 | `getResult(): RecvResult` |
| `ZlinkBindException` | 바인드 실패 | `getResult(): BindResult` |
| `ZlinkConnectException` | 연결 실패 | `getResult(): ConnectResult` |
| `ZlinkConfigException` | 옵션 설정 실패 | `getResult(): ConfigResult` |
| `ZlinkCloseException` | 닫기 실패 | `getResult(): CloseResult` |
| `ZlinkHandlerException` | 핸들러 등록 실패 | `getResult(): HandlerResult` |

모든 예외는 `ZlinkException`을 상속하며 `getCode()`와 `getNativeErrno()`로
네이티브 코드를 확인할 수 있습니다.

---

## C API 대응표

| C API | Java API |
|-------|----------|
| `zlink_ctx_new()` | `Zlink.createContext()` |
| `zlink_ctx_term()` | `ctx.close()` |
| `zlink_socket(ctx, type)` | `ctx.createPairSocket()` 등 |
| `zlink_close(socket)` | `socket.close()` |
| `zlink_bind(socket, ep)` | `socket.bind(ep)` |
| `zlink_connect(socket, ep)` | `socket.connect(ep)` |
| `zlink_send(..., parts, count, ...)` / `zlink_send_rid(..., parts, count, ...)` + NONE | `socket.send().message(m).submit_sync()` |
| DONTWAIT send + completion pull | `socket.send().message(m).submit()` (`CompletionStage`) |
| `zlink_recv(..., parts_out, capacity, count_out, ...)` | `socket.recv(received, flags)` |
| `zlink_msg_data(msg)` | `msg.data()` |
| `zlink_msg_size(msg)` | `msg.size()` |
| `zlink_msg_close(msg)` | `msg.close()` |
| `zlink_routing_id_t` | `RoutingId` |
| `zlink_socket_monitor_open(...)` | `socket.monitorOpen(...)` |
| `zlink_poller_new()` | `Zlink.createPoller()` |
| `zlink_timer_new()` | `Zlink.createTimer()` |

---

## 네이티브 라이브러리 / 배포

Java 바인딩은 플랫폼별 공유 라이브러리를 내장합니다. 별도 설치 없이 Gradle/Maven으로
추가하면 됩니다.

사용 중인 네이티브 버전 확인:

```java
int[] version = Zlink.version();
System.out.printf("zlink %d.%d.%d%n", version[0], version[1], version[2]);
```

특정 기능 지원 여부:

```java
if (Zlink.has("draft")) {
    System.out.println("draft API 지원");
}
```

**스레딩:** `Context`는 스레드 간 공유 가능하나, 소켓은 **하나의 스레드에서만** 사용해야 합니다.
디스패치 핸들러는 zlink 내부 워커 스레드에서 호출되므로 핸들러 안에서 오래 블록하지 않아야 합니다.
`submit_sync()`은 HWM admission을 기다리는 동안 현재 platform thread 또는 virtual thread를
멈춥니다. 다른 thread와 virtual thread는 계속 실행되므로 이 실행 환경에서는 안전합니다.
호출 thread를 멈추지 않으려면 비동기 `submit()`을 사용합니다.
자세한 내용은 [스레드 안전성](../../../../core/doc/guide/11-thread-safety.ko.md)을 참고하세요.

---

## 샘플

`bindings/java/samples/Zlink.Samples/src/main/java/systems/zlink/samples/` 에 있는
검증된 샘플 코드입니다.

| 샘플 클래스 | 설명 |
|------------|------|
| `PairRecvSample` | PAIR 소켓 송수신 |
| `DealerRouterRecvSample` | DEALER/ROUTER 송수신 |
| `RequestReplyAsyncSample` | 비동기 요청/응답 |
| `PubSubRecvSample` | XPUB/SUB 발행·구독 |
| `StreamRecvSample` | STREAM 원시 TCP |
| `StreamPacketCallbackSample` | STREAM PACKET pull(legacy class 이름) |
| `MonitorRecvSample` | 모니터 이벤트 수신 |

> SPOT·Actor 예제는 core 바인딩이 아니라 framework 샘플이 다룬다 — 아래
> [더 보기](#더-보기)의 Spot·Actor 링크를 본다.

샘플 빌드 및 실행:

```bash
cd bindings/java
./gradlew :samples:build
./gradlew :samples:run -PmainClass=systems.zlink.samples.PairRecvSample
```

---

## Kotlin

Kotlin은 **별도 네이티브 바인딩 없이 Java 바인딩(`systems.zlink.*`)을 그대로**
사용합니다. 위의 설치·핵심 타입·소유권·에러·대응표가 모두 동일하게 적용되고,
Kotlin 관용만 다릅니다.

- **의존성**: `systems.zlink:zlink`(위와 동일). Kotlin 플러그인은 **2.1.0**
  이상을 씁니다.
- **소유권**: `AutoCloseable`이므로 `try`/`finally` 대신 `use { }`로 정리합니다.
- **send 완료**: coroutine에서는 Java의 비동기 `submit()`이 반환한
  `CompletionStage`를 `submit().await()`로 기다립니다. blocking
  `submit_sync()` terminal은 coroutine 안에서 사용하지 않습니다.

```kotlin
Zlink.createContext().use { ctx ->
    ctx.createPairSocket().use { socket ->
        socket.bind("tcp://127.0.0.1:5555")
        // ...
    }
}
```

- **pull 전달**: timer, monitor, STREAM packet, send completion, request reply는 각 receive 또는
  awaitable terminal로 소비하며 Kotlin은 callback-only terminal을 추가하지 않습니다.
- **샘플**: `bindings/kotlin/samples/`(`.kt`)에 Java 샘플과 같은 canonical 세트가
  있습니다. Java gradle의 `:kotlin-samples` 서브프로젝트로 빌드·실행합니다.

```bash
cd bindings/java
./gradlew :kotlin-samples:runPairRecvSample --no-daemon
```

코어 가이드의 언어 탭에는 **Kotlin** 칸이 따로 있어 메시징·서비스 사용법을
Kotlin 코드로 바로 볼 수 있습니다.

---

## 더 보기

**소켓 패턴**
- [소켓 패턴 개요](../../../../core/doc/guide/03-0-socket-patterns.ko.md)
  - [PAIR](../../../../core/doc/guide/03-1-pair.ko.md)
  - [PUB/SUB](../../../../core/doc/guide/03-2-pubsub.ko.md)
  - [DEALER](../../../../core/doc/guide/03-3-dealer.ko.md)
  - [ROUTER](../../../../core/doc/guide/03-4-router.ko.md)
  - [STREAM](../../../../core/doc/guide/03-5-stream.ko.md)
  - [프록시](../../../../core/doc/guide/03-6-proxy.ko.md)

**서비스**
- [Framework 서비스 개요](../../../../framework/doc/framework/common/guide/server/03-concepts.ko.md)
  - [Spot](../../../../framework/doc/framework/common/guide/server/21-spot.ko.md)
  - [Actor](../../../../framework/doc/framework/common/guide/server/22-actor.ko.md)

**운영**
- [소켓 옵션](../../../../core/doc/guide/12-socket-options.ko.md)
- [TLS 보안](../../../../core/doc/guide/05-tls-security.ko.md)
- [모니터링](../../../../core/doc/guide/06-monitoring.ko.md)
- [스레드 안전성](../../../../core/doc/guide/11-thread-safety.ko.md)
- [메시지 API](../../../../core/doc/guide/09-message-api.ko.md)
- [라우팅 ID](../../../../core/doc/guide/08-routing-id.ko.md)

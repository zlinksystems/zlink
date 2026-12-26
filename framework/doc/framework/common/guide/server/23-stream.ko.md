# STREAM

!!! info "이 장을 읽고 나면"

    mesh 밖의 프로그램이 연결 하나로 접속해 요청을 보내고 답을 받게 할 수 있다.
    이 장의 코드는 [예제 저장소의 tutorial README](https://github.com/zlinksystems/zlink-<언어>-examples/blob/main/tutorial/README.ko.md)에서 가져왔으며, README의 「내려받기와 설치」·「빌드」·「실행」 절을 따르면 아래 결과를 재현할 수 있다.

STREAM node에 연결하는 client는 언어별 stream connector를 사용한다. Unity·Unreal·browser·Node·.NET·Java·C++ client의 설치 범위는 [Client stream connector](../../../install.ko.md#client-stream-connector)에 있고, 사용하는 언어의 [stream connector 가이드](../stream-connector/README.ko.md)가 연결과 packet 처리 방법을 다룬다.

지금까지의 호출은 모두 mesh 안의 node끼리였다. 게임 client나 application은 mesh 밖에 있고, Framework를
참조하지도 않는다. **STREAM은 그런 프로그램이 접속하는 자리**이고, 연결 하나가 열려 있는 동안
양쪽이 서로에게 보낸다. 이 장은 연결을 받아 packet 하나에 답하기까지 다루며, 그 연결을 Actor에
묶는 것은 [Session과 Actor 연결](24-actor-session.ko.md)이 다룬다.

## 1. STREAM의 역할

STREAM은 mesh 밖의 client가 연결 하나로 mesh와 packet을 주고받는 경계를 맡는다. channel도 Spot도
Actor도 **mesh 안에서 호출하는 경로**다. 호출하는 쪽이 mesh의 구성원이어야 하고, Framework를 참조해야
한다. 플레이어의 기기에서 실행되는 client는 그 조건을 충족하지 못한다.

STREAM은 그 경계를 하나의 연결로 좁힌다. client는 주소 하나와 packet 이름만 알면 되고, mesh가
몇 개의 node로 되어 있는지는 모른다.

<iframe class="zlink-diagram" src="/common/diagrams/23-stream-boundary.html" title="STREAM은 mesh의 바깥 경계다" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/23-stream-boundary.html" target="_blank">↗ 크게 보기</a></p>

**연결 하나에 session 객체 하나가 대응한다.** 그 연결로 들어온 packet은 그 session에서 한 번에
하나씩 처리되므로, session의 필드는 그 연결의 상태를 담는 자리로 사용할 수 있다.

## 2. 주고받을 packet을 정한다

mesh 호출의 계약과 다르지 않다. 다만 이 packet은 mesh 밖의 client와 주고받으므로, client가
사용하는 이름과 같아야 한다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Shared/Contracts.cs:stream-contracts"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Shared/contracts.hpp:stream-contracts"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Shared/src/main/java/systems/zlink/tutorial/shared/Contracts.java:stream-contracts"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Shared/src/main/kotlin/systems/zlink/tutorial/shared/Contracts.kt:stream-contracts"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Shared/contracts.ts:stream-contracts"
    ```

## 3. 받는 쪽 — 연결을 받는 node

!!! note "받는 쪽 process"

    이 절의 코드는 연결을 **받는** process에 들어간다.

### 3.1 session 작성

session은 연결 하나를 대표한다. 연결·해제·오류와 packet 도착이 모두 callback으로 오고, 같은
연결의 callback은 순서대로 실행된다.

=== "C#/.NET"

    **`OnDispatchAsync`에서 `Context.Handlers.TryHandleAsync`를 호출해야 등록한 packet handler가 실행된다.**

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Sessions/GameSession.cs:session-class"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/sessions/game_session.hpp:session-class"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/sessions/GameSession.java:session-class"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/sessions/GameSession.kt:session-class"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Sessions/game-session.ts:session-class"
    ```

**packet이 도착하는 callback이 모든 처리의 시작점이다.** handler를 등록해 두더라도 이 callback이 그쪽으로
넘기지 않으면 아무것도 처리되지 않는다.

!!! warning "handler를 등록하는 자리가 언어마다 다르다"

    .NET과 Node는 session 쪽에서 등록하고, Java와 Kotlin은 stream node를 등록할 때 함께
    등록한다. **C++에는 등록 표면이 아예 없다** — 모든 packet이 하나의 callback으로 오고,
    이름으로 처리를 나누는 것은 application의 코드다.

### 3.2 packet handler 작성

값을 돌려주는 대신 **답을 직접 사용한다.** 요청으로 온 packet에는 reply로 답하고, 기다리는 요청이
없는 client에 먼저 보낼 때는 send를 사용한다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Sessions/PingHandler.cs:session-handler"
    ```

    handler가 던진 앱 예외(Framework 예외가 아닌 것)는 `InternalFailure`와 예외 message로 client에 전달된다.
    업무상 거부(예: 대화 참여자가 아님)는 예외로 던지지 않고 typed reply payload의 결과 필드로 보낸다.
    client는 그 결과 필드를 읽어 처리한다([오류 처리](../stream-connector/07-error-handling.ko.md) §3).

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/sessions/game_session.hpp:session-handler"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/sessions/PingHandler.java:session-handler"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/sessions/SessionHandlers.kt:session-handler"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/Sessions/ping-handler.ts:session-handler"
    ```

### 3.3 등록

stream node는 포트를 열고 session type 하나를 받는다. mesh node와는 별개의 등록이다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:stream-register"
    ```

    수동 등록 `Context.Handlers.AddHandler<T>(name)`은 `T`의 첫 `IZLinkSessionPacketHandler<,>` 인터페이스 하나만 등록한다.
    수동으로 packet 이름을 지정할 때는 handler 타입마다 이 인터페이스를 하나만 구현한다.
    `AddHandlersFromAssemblyOf`로 스캔하면 해당 session context에 맞는 handler 인터페이스마다 payload 타입에서 정한 이름으로 등록한다.

    `Context.Client.Send(...)`는 callback 밖에서도, 여러 thread에서 동시에 호출할 수 있다. 서로 다른 실행 문맥의 send 사이에는 도착 순서를 보장하지 않으므로 순서가 필요하면 한 실행 문맥에서 앞 call의 `Async()`가 끝난 뒤 보낸다.
    Framework는 session마다 DI scope를 하나 만들고 session이 끝날 때 dispose한다. handler에 주입한 scoped service(예: `DbContext`)는 연결이 유지되는 동안 같은 instance이므로, 요청마다 새 scope가 필요하면 `IServiceScopeFactory`로 handler 안에서 만든다([STREAM session 인터페이스 §1](../../../common/spec/server/languages/dotnet/interfaces/07-stream-session.ko.md#1-stream-server-session)).

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:stream-register"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:stream-register"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:stream-register"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/main.ts:stream-register"
    ```

### 3.4 큰 message를 받을 때 {#max-message-size}

client가 보내는 message 하나는 기본 **64 KiB**까지 받는다. 넘으면 server가 그 연결을 끊고, client는 오류 코드 없이 연결
종료만 본다. 파일이나 이미지처럼 큰 자료를 받으려면 stream node를 등록할 때 `MaxMessageSize`를 올린다.

=== "C#/.NET"

    ```csharp
    options
        .AddStreamNode("client-stream")
        .Bind("tcp://127.0.0.1:7301")
        .MaxMessageSize(4 * 1024 * 1024)
        .AddSession<GameSession>();
    ```

=== "C++"

    ```cpp
    auto stream = options.add_stream_node ("client-stream");
    stream.configure_socket ().max_message_size = 4 * 1024 * 1024;
    stream.bind ("tcp://127.0.0.1:7421").register_session<game_session_t> ();
    ```

=== "Java"

    ```java
    var stream = options.addStreamNode("client-stream");
    stream.configureSocket().setMaxMessageSize(4 * 1024 * 1024);
    stream.bind("tcp://127.0.0.1:7521").registerSession(GameSession.class);
    ```

=== "Kotlin"

    ```kotlin
    val stream = options.addStreamNode("client-stream")
    stream.configureSocket().maxMessageSize = 4L * 1024 * 1024
    stream.bind("tcp://127.0.0.1:7621").registerSession<GameSession>()
    ```

=== "Node/TypeScript"

    ```typescript
    const stream = builder.addStreamNode('client-stream');
    stream.configureSocket().maxMessageSize = 4 * 1024 * 1024;
    stream.bind('ws://127.0.0.1:7721').registerSession(GameSessionFactory);
    ```

이 값은 client가 보내는 message 하나의 header와 payload를 합친 크기를 제한한다. `0`은 이 상한을 두지 않는다는 뜻이다. 인터넷에
열린 포트에서는 `0`보다 **실제로 받을 가장 큰 크기**를 정한다. 그래야 client가 보낸 message 하나가 server의 메모리를 끝없이
차지하지 못한다. server가 client에 보내는 message에는 이 값을 적용하지 않는다. 비신뢰 message와 UDP 연결의 상한은 이 값과
따로 있다([크기 상한](04-capabilities.ko.md#size-limits)).

## 4. 접속하는 쪽 — mesh 밖의 client

!!! info "접속하는 쪽 process"

    이 절의 코드는 mesh 밖에서 **붙는** process에 들어간다. 앞 절과 짝을 이룬다.

이 process는 Framework를 참조하지 않는다. 별도로 배포되는 **connector** 하나만 참조한다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/StreamClient/Program.cs:stream-client"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/StreamClient/main.cpp:stream-client"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/StreamClient/src/main/java/systems/zlink/tutorial/streamclient/StreamClientProgram.java:stream-client"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/StreamClient/src/main/kotlin/systems/zlink/tutorial/streamclient/StreamClientProgram.kt:stream-client"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/StreamClient/main.ts:stream-client"
    ```

!!! warning "Node의 connector는 WebSocket으로 붙는다"

    네 언어의 connector는 TCP를 사용하고 `tcp://`를 적는다. Node의 connector는 브라우저용으로
    배포되어 WebSocket을 쓰므로, **stream node와 client가 둘 다 `ws://`를 적는다.**

## 5. 실행 결과

tutorial README의 「실행」 절을 따라 띄운 상태에서 Server를 실행한 상태에서 아래 명령으로 StreamClient를 시작하면, StreamClient가 Server의 stream endpoint에 보낸 request와 받은 응답은 StreamClient process의 stdout에 나오고 연결·handler 기록은 Server process의 stdout 또는 `server.log`에 나온다.

```bash
dotnet run --project StreamClient/StreamClient.csproj
# connected: True
# round trip: 56ms
```

`connected`가 참이면 연결이 맺어졌다는 뜻이다. 왕복 시간은 client가 보낸 시각을 server가
그대로 돌려주어 잰 값이다. 이 출력으로 mesh 밖과 안이 이어진 것을 확인한다.

## 6. mesh 호출과의 차이 — 연결 자체가 대상이다

mesh 호출은 호출하는 쪽이 mesh의 구성원이다. 대상은 이름이나 id다. STREAM은 **연결 자체가
대상**이다. 그래서 client를 고르는 일이 없다. 반대로 server가 먼저 보낼 수 있다.

연결이 끊기면 그 session은 끝난다. 연결 너머의 상태를 이어 가려면 그 연결을 Actor에 묶는다 —
[Session과 Actor 연결](24-actor-session.ko.md)이 다룬다.

## 7. 관련 문서

- 연결을 개체에 묶기 — [Session과 Actor 연결](24-actor-session.ko.md)
- id로 호출하는 상태 객체 — [Spot](21-spot.ko.md) · [Actor](22-actor.ko.md)
- session lifecycle과 옵션 전체 — [STREAM](23-stream.ko.md)
- 이 장 코드의 실행본 — [예제 저장소의 tutorial README](https://github.com/zlinksystems/zlink-<언어>-examples/blob/main/tutorial/README.ko.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>

# packet 송신

!!! info "이 장을 읽고 나면"

    응답을 기다리는 송신과 기다리지 않는 송신을 구분해 보내고, packet 이름과 metadata를
    원하는 값으로 정할 수 있다.

송신 호출은 값을 바로 보내지 않고 builder를 돌려준다. 이름·metadata·압축·timeout을 정한 뒤
**종결자를 호출해야 전송이 시작된다.** 종결자를 호출하지 않은 builder는 아무 일도 하지 않는다.

## 1. send — 응답을 기다리지 않는 송신

위치 갱신이나 입력처럼 서버의 답이 필요 없는 packet은 send로 보낸다. 종결자는 전송의 완료와
실패만 전달하며, 서버가 그 packet으로 무엇을 했는지는 담지 않는다.

=== "C++"

    ```cpp
    connector.send (position_update_t{102.5f, 0.0f, -44.3f})
      .packet_name ("player.position")
      .submit ();
    ```

=== "C#/.NET"

    ```csharp
    await connector.Send(new PositionUpdate(102.5f, 0.0f, -44.3f))
        .PacketName("player.position")
        .Async();
    ```

=== "Java"

    ```java
    connector.send(new PositionUpdate(102.5f, 0.0f, -44.3f))
        .packetName("player.position")
        .submit()
        .toCompletableFuture()
        .join();
    ```

=== "Kotlin"

    ```kotlin
    connector.send(PositionUpdate(102.5f, 0.0f, -44.3f))
        .packetName("player.position")
        .await()
    ```

=== "Node/TypeScript"

    ```typescript
    await connector
      .send(new PositionUpdate(102.5, 0.0, -44.3))
      .packetName('player.position')
      .submit();
    ```

## 2. request — 응답을 기다리는 송신

로그인이나 조회처럼 서버의 답이 필요한 packet은 request로 보낸다. 응답은 packet 이름이 아니라
request마다 부여되는 sequence로 맞춰지므로, 여러 request를 동시에 보내도 응답이 도착하는 순서와
무관하게 각각 완료된다.

호출마다 timeout을 지정할 수 있고, 지정하지 않으면 connector의 기본 request timeout을 사용한다.

=== "C++"

    ```cpp
    auto reply = connector.request (login_request_t{"player-1", "tok-abc123"})
                   .packet_name ("auth.login")
                   .timeout (std::chrono::seconds (5))
                   .submit<login_reply_t> ();

    if (reply) {
        auto session_id = reply.value ().session_id;
    }
    ```

=== "C#/.NET"

    ```csharp
    var reply = await connector.Request(new LoginRequest("player-1", "tok-abc123"))
        .PacketName("auth.login")
        .Timeout(TimeSpan.FromSeconds(5))
        .Async<LoginReply>();

    var sessionId = reply.SessionId;
    ```

=== "Java"

    ```java
    LoginReply reply = connector.request(new LoginRequest("player-1", "tok-abc123"))
        .packetName("auth.login")
        .timeout(Duration.ofSeconds(5))
        .submit(LoginReply.class)
        .toCompletableFuture()
        .join();

    long sessionId = reply.sessionId();
    ```

=== "Kotlin"

    ```kotlin
    val reply = connector.request<LoginReply>(LoginRequest("player-1", "tok-abc123"))
        .packetName("auth.login")
        .timeout(Duration.ofSeconds(5))
        .await()

    val sessionId = reply.sessionId
    ```

=== "Node/TypeScript"

    ```typescript
    const reply = await connector
      .request(new LoginRequest('player-1', 'tok-abc123'))
      .packetName('auth.login')
      .timeout(5_000)
      .submit<LoginReply>();

    const sessionId = reply.sessionId;
    ```

연결이 끊기면 대기 중이던 request는 모두 실패한다. 재연결한 뒤에도 자동으로 다시 보내지 않으므로,
다시 보내야 하는 request는 application이 판단해 보낸다.

### 요청 hook

모든 request에 공통 metadata를 추가할 때는 request sending hook을 등록한다. 이 hook은 request
호출 중 frame을 만들기 전에 동기로 실행된다. 모든 요청 결과를 기록할 때는 reply received
hook을 등록한다. 이 hook은 응답, 실패, timeout 또는 연결 종료로 request가 끝날 때 dispatch mode에
따라 실행된다. 두 hook은 Actor handle로 보낸 request에도 적용된다.

등록 표면은 다음과 같다.

=== "C++"

    ```cpp
    subscription_t on_request_sending(std::function<void(request_sending_context_t&)> callback);
    subscription_t on_reply_received(std::function<void(const reply_received_context_t&)> callback);
    ```

=== "C#/.NET"

    ```csharp
    IDisposable OnRequestSending(Action<ZlinkStreamRequestSendingContext> handler);
    IDisposable OnReplyReceived(Func<ZlinkStreamReplyReceivedContext, CancellationToken, ValueTask> handler);
    ```

=== "Java"

    ```java
    AutoCloseable onRequestSending(ZLinkStreamRequestSendingHandler handler);
    AutoCloseable onReplyReceived(ZLinkStreamReplyReceivedHandler handler);
    ```

=== "Kotlin"

    ```kotlin
    fun onRequestSending(handler: ZLinkStreamRequestSendingHandler): AutoCloseable
    fun repliesReceived(): Flow<ZLinkStreamReplyReceivedContext>
    ```

    Kotlin은 `connector.onRequestSending { context -> context.setMetadata("source", "kotlin") }`
    형태로 등록한다.

=== "Node/TypeScript"

    ```typescript
    onRequestSending(handler: (context: ZlinkStreamRequestSendingContext) => void): Disposable;
    onReplyReceived(
      handler: (context: ZlinkStreamReplyReceivedContext, signal?: AbortSignal) => Promise<void> | void
    ): Disposable;
    ```

등록된 request sending hook은 전송할 metadata를 추가한다. reply received hook은 요청 결과를
읽으며 바꾸지 않는다.

## 3. packet 이름 결정

서버는 packet 이름으로 handler를 고른다. 이름은 다음 순서로 정해진다.

`send`와 `request`는 packet 이름을 명시하거나 payload 타입에서 정할 수 있다.

=== "C++"

    이름을 명시할 때는 builder의 `packet_name(name)`을 사용한다.

=== "C#/.NET"

    이름을 명시할 때는 builder의 `PacketName(string)`을 사용한다.

=== "Java"

    이름을 명시할 때는 `send(String, Object)`·`request(String, Object)` 또는 builder의
    `packetName(name)`을 사용한다.

=== "Kotlin"

    이름을 명시할 때는 builder의 `packetName(name)`을 사용한다.

=== "Node/TypeScript"

    이름을 명시할 때는 builder의 `packetName(name)`을 사용한다.

1. 호출자가 builder에 명시한 이름
2. payload 타입에 붙인 이름
3. payload 타입의 단순 이름

namespace나 package 한정자는 붙지 않는다. 컴파일러가 만드는 이름처럼 빌드 환경에 따라 달라지는
값도 사용하지 않는다 — 같은 타입을 보내도 서버가 handler를 찾지 못하기 때문이다.

같은 이름을 여러 곳에서 보낸다면 타입에 이름을 붙여 두는 편이 낫다. 그러면 호출하는 자리마다
이름을 반복하지 않는다.

=== "C++"

    ```cpp
    struct order_changed_t {
        static constexpr const char *packet_name = "order.changed";
        std::string order_id;
    };
    ```

=== "C#/.NET"

    ```csharp
    [ZlinkStreamPacketName("order.changed")]
    public sealed record OrderChanged(string OrderId);
    ```

=== "Java"

    ```java
    @ZLinkStreamPacketName("order.changed")
    public record OrderChanged(String orderId) {
    }
    ```

=== "Kotlin"

    ```kotlin
    @ZLinkStreamPacketName("order.changed")
    data class OrderChanged(val orderId: String)
    ```

=== "Node/TypeScript"

    ```typescript
    class OrderChanged {
      static readonly packetName = 'order.changed';
      constructor(readonly orderId: string) {}
    }
    ```

외부 protocol과 연동하느라 이미 encode한 payload를 보낼 때만 호출 자리에서 이름을 명시한다.

## 4. metadata

metadata는 packet에 붙이는 key-value다. trace id, locale, client 버전처럼 payload에 넣기 애매한
작은 값을 위한 자리다. 전송 시점의 값이 그대로 복사되므로, 보낸 뒤 원본을 고쳐도 전송된 packet은
바뀌지 않는다.

=== "C++"

    ```cpp
    connector.send (chat_message_t{"room-42", "hello"})
      .metadata ("x-locale", "ko-KR")
      .metadata ("x-client-version", "2.4.1")
      .submit ();
    ```

=== "C#/.NET"

    ```csharp
    await connector.Send(new ChatMessage("room-42", "hello"))
        .Metadata("x-locale", "ko-KR")
        .Metadata("x-client-version", "2.4.1")
        .Async();
    ```

=== "Java"

    ```java
    connector.send(new ChatMessage("room-42", "hello"))
        .metadata("x-locale", "ko-KR")
        .metadata("x-client-version", "2.4.1")
        .submit()
        .toCompletableFuture()
        .join();
    ```

=== "Kotlin"

    ```kotlin
    connector.send(ChatMessage("room-42", "hello"))
        .metadata("x-locale", "ko-KR")
        .metadata("x-client-version", "2.4.1")
        .await()
    ```

=== "Node/TypeScript"

    ```typescript
    await connector
      .send(new ChatMessage('room-42', 'hello'))
      .metadata('x-locale', 'ko-KR')
      .metadata('x-client-version', '2.4.1')
      .submit();
    ```

metadata 전체는 1024 bytes를 넘을 수 없고 이 한도는 option으로 조절하지 않는다. 같은 key를 두 번
담거나 빈 key를 담은 packet도 거부된다. 큰 값은 payload로 보낸다.

## 5. 압축 요청

압축 알고리즘은 connector를 만들 때 정하지만, 그 설정만으로 모든 packet이 압축되지는 않는다.
**압축을 명시한 송신만 압축한다.** 지도 청크처럼 큰 payload에만 지정하면 작은 packet에 압축
비용을 치르지 않는다.

=== "C++"

    ```cpp
    connector.send (world_chunk_t{chunk_data})
      .packet_name ("world.chunk")
      .compress ()
      .submit ();
    ```

=== "C#/.NET"

    ```csharp
    await connector.Send(new WorldChunk(chunkData))
        .PacketName("world.chunk")
        .Compress()
        .Async();
    ```

=== "Java"

    ```java
    connector.send(new WorldChunk(chunkData))
        .packetName("world.chunk")
        .compress()
        .submit()
        .toCompletableFuture()
        .join();
    ```

=== "Kotlin"

    ```kotlin
    connector.send(WorldChunk(chunkData))
        .packetName("world.chunk")
        .compress()
        .await()
    ```

=== "Node/TypeScript"

    ```typescript
    await connector
      .send(new WorldChunk(chunkData))
      .packetName('world.chunk')
      .compress()
      .submit();
    ```

압축을 끈 구성에서 압축을 지정하면 그 송신은 실패한다. 압축은 payload에만 적용하고 header에는
적용하지 않는다.

## 6. codec

payload를 bytes로 바꾸는 codec은 connector를 만들 때 하나를 정한다. 호출마다 codec을 고르는
표면은 없으므로, 송신 코드는 payload 타입과 이름만 다룬다. 기본 codec은 JSON이고 MessagePack과
Protobuf는 선택 package가 구현을 제공한다. JSON을 쓸 때 record나 class의 필드에 Protobuf 메시지를 넣으면 보내기 전에
실패한다.

이미 encode된 bytes를 그대로 보내야 하는 연동에서는 payload가 지정한 codec 번호를 그대로 사용한다.

## 7. 메시지 크기와 송신 검증

client가 서버의 `MaxMessageSize`를 넘는 메시지를 보내면 서버는 그 메시지를 받지 않고 연결을 끊는다.
connector는 이를 연결 종료로 관찰한다.

metadata 한도를 넘거나 길이를 wire 형식의 필드로 표현할 수 없으면 transport에 쓰기 전에
`ValidationFailed`로 그 호출만 실패한다. 연결은 유지된다.

UDP 연결은 transport가 정한 물리 한도만 있다. 신뢰 메시지 한 건은 64 KiB, 비신뢰 메시지는 header와 payload를 합쳐
890 bytes까지이며, 넘으면 transport에 쓰기 전에 `ValidationFailed`로 실패하고 연결은 유지된다.

## 8. 다음 장

- 서버가 보내는 packet 받기 — [packet 수신](05-receiving.ko.md)
- 송신이 실패하는 자리와 코드 — [오류 처리](07-error-handling.ko.md)

# .NET STREAM server session 공개 인터페이스

[.NET 언어별 interface 목차](README.ko.md)

## 1. STREAM server session

STREAM session은 lifecycle과 typed packet handler를 소유한다. Framework 내부 recv loop는
Core의 raw STREAM part를 수신해 managed queue에 넣은 뒤 application callback을 실행한다.
Transport callback으로 queue admission을 우회하지 않는다.

```csharp
public interface IZLinkSession
{
 IZLinkSessionContext Context { get; }
 void Configure() { }
 ValueTask OnConnectedAsync(CancellationToken cancellationToken);
 ValueTask OnDisconnectedAsync(CancellationToken cancellationToken);
 ValueTask OnActorBindingReplacedAsync(
 string actorId,
 CancellationToken cancellationToken)
 {
 return ValueTask.CompletedTask;
 }
 ValueTask OnErrorAsync(
 ZLinkStreamError error,
 CancellationToken cancellationToken);
 ValueTask OnDispatchAsync(
 ZLinkSessionDispatchContext dispatch,
 ZLinkMessage payload,
 CancellationToken cancellationToken)
 {
 return ValueTask.CompletedTask;
 }
}

public interface IZLinkSessionContext
{
 string SessionId { get; }
 RoutingId? RoutingId { get; }
 string? LocalAddr { get; }
 string? RemoteAddr { get; }
 IZLinkSessionClient Client { get; }
 IZLinkSessionActors Actors { get; }
 IZLinkSessionHandlerRegistry Handlers { get; }
 IZLinkConnectTokens ConnectTokens { get; }
 ValueTask CloseAsync();
}

public interface IZLinkConnectTokens
{
 bool TryVerify(ReadOnlySpan<byte> token, ulong clientId, out ZLinkConnectTokenClaims claims);
}

public readonly record struct ZLinkConnectTokenClaims(
 ulong ClientId,
 string SpotAddress,
 DateTimeOffset IssuedAt,
 ReadOnlyMemory<byte> ApplicationData);
```

`TryVerify`는 인증 dispatch에서 토큰을 검증하고 성공하면 claims를 돌려줍니다. 등록에서 검증을 켜지
않았거나, 인증 dispatch 밖에서 부르거나, 연결이 이미 닫혔으면 항상 `false`입니다. `ConnectTokens`는
default interface 구현에서 비활성 검증기를 반환합니다. 검증을 설정하지 않은 기존 구현체의
`TryVerify`는 항상 `false`를 돌려주므로 호환성이 유지됩니다. 검증 결과 5종은 응답에 나타나지
않고 로그와 지표로만 남습니다. 확정과 해제는 Framework가 수행합니다.
같은 토큰의 중복 사용 판정 키는 토큰의 AEAD 인증 영역(nonce와 봉인된 private 블록)에서만 계산합니다. create_timestamp·timeout 등 인증되지 않은 공개 바이트가 달라도 같은 토큰으로 봅니다. 모든 언어 Framework가 같은 기준을 따릅니다.

```csharp
public interface IZLinkSessionHandlerRegistry
{
 void AddHandler<THandler>() where THandler : class;
 void AddHandler<THandler>(string packetName) where THandler : class;
 ValueTask<bool> TryHandleAsync(
 ZLinkSessionDispatchContext dispatch,
 ZLinkMessage payload,
 CancellationToken cancellationToken = default);
}

public interface IZLinkSessionPacketHandler<in TSessionContext, TMessage>
{
 ValueTask HandleAsync(
 TSessionContext context,
 ZLinkSessionDispatchContext dispatch,
 TMessage message,
 CancellationToken cancellationToken);
}

public interface IZLinkSessionClient
{
 IZLinkSessionSendCall Send<TMessage>(TMessage message);
 IZLinkSessionReplyCall Reply<TMessage>(TMessage message);
}

public interface IZLinkSessionSendCall
 : IZLinkMetadataCall<IZLinkSessionSendCall>
{
 IZLinkSessionSendCall Unreliable(byte channel);
 IZLinkSessionSendCall Compress();
 ValueTask Async();
 void Submit();
}

public interface IZLinkSessionReplyCall
{
 IZLinkSessionReplyCall Compress();
 ValueTask Async();
 void Submit();
}

public interface IZLinkSessionActors
{
 IReadOnlyCollection<IZLinkSessionActor> Bound { get; }
 ValueTask<IZLinkSessionActor> BindAsync(
 ActorRef actor,
 CancellationToken cancellationToken = default);
 ValueTask<IZLinkSessionActor> BindOrGetAsync(
 ActorRef actor,
 CancellationToken cancellationToken = default);
 IZLinkSessionActor? Find(string actorId);
}

public interface IZLinkSessionActor
{
 string ActorId => Ref.ActorId;
 ActorRef Ref { get; }
 ValueTask RelayAsync(
 ZLinkMessage payload);
 ValueTask NotifyDisconnectedAsync(
 CancellationToken cancellationToken = default);
}

public enum ZLinkStreamSessionError
{
 Internal = 0,
 TransportError = 1,
 HandshakeFailed = 2
}

public enum ZLinkDisconnectReason
{
 Unknown = 0,
 HandshakeFailed = 3,
 TransportError = 4,
 ContextTerminated = 5
}

public readonly record struct ZLinkStreamError(
 ZLinkStreamSessionError Error,
 string? Message,
 ZLinkDisconnectReason? DisconnectReason = null);

public sealed class ZLinkSessionDispatchContext
{
 public ZLinkSessionDispatchContext(
 string packetName,
 ZLinkMessageMetadata? metadata = null,
 bool canReply = false,
 IZLinkSessionActor? actor = null) { }
 public string PacketName { get; }
 public ZLinkMessageMetadata Metadata { get; }
 public bool CanReply { get; }
 public IZLinkSessionActor? Actor { get; } // packet의 Actor slot이 가리키는 현재 binding. 없으면 null
}
```

`IZLinkSessionReplyCall`은 현재 request sequence와 one-shot reply token을 전송 전에 검증한다. 유효한 첫
terminator는 transport를 시작하기 전에 token을 원자적으로 claim하고 소비한다. 같은 token에서 만든 두 call이
경쟁하면 claim에 실패한 call은 transport를 시도하지 않고 exceptional completion으로 끝난다. Send packet에서
만든 reply, 이미 사용한 token과 중복 submit도 같은 방식으로 거부한다. Token을 소비한 call이 실패로 끝나도
token을 다시 사용할 수 없다. Send·reply·relay의 대기에는 시간 상한과 `CancellationToken`이 없다
([Submit과 completion §7](../../../01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)). Caller request timeout은 wire로 전달되지 않으며 reply의 대기를 끝내지 않는다.

`OnActorBindingReplacedAsync(...)`, `RelayAsync(...)`와 `NotifyDisconnectedAsync(...)`는 .NET callback·call 표면이다.
Binding 교체, relay 완료, disconnect와 relocation route 갱신은
[Session–Actor binding](../../../04-session/02-session-actor-binding.ko.md)이 정한다.
`IZLinkSessionActor.Ref`의 타입은 `ActorRef`다.

**`IZLinkSessionContext.Client.Send(...)`는 callback 밖에서도, 여러 thread에서 동시에 호출할 수 있다.** Application은
callback에서 받은 context를 보관해 두고 background service 같은 다른 실행 문맥에서 보낼 수 있다. 각 call은 독립적으로
제출·완료되며([Submit과 completion §2](../../../01-execution/01-submit-and-completion.ko.md)의 동시 제출 규칙),
서로 다른 thread에서 동시에 제출한 call 사이와 callback 안팎의 call 사이에는 도착 순서를 보장하지 않는다. 순서가
필요하면 한 실행 문맥에서 앞 call의 `Async()`가 끝난 뒤 다음 call을 제출한다. Session이 닫힌 뒤의 send는
`ShuttingDown`으로 실패한다. Reply는 그 request를 dispatch한 callback 안에서만 만들 수 있다.

**Framework는 STREAM session마다 DI scope를 하나 만들고 그 session이 끝날 때 dispose한다.** Session handler와
session packet handler는 이 scope에서 처음 쓸 때 한 번 만들고 session이 끝날 때까지 다시 쓴다. 그래서 handler에 주입한
scoped service(예: Entity Framework `DbContext`)도 connection이 유지되는 동안 같은 instance다. 요청 하나마다 새
scoped service가 필요하면 `IServiceScopeFactory`를 주입받아 handler 안에서 scope를 만든다.

## 2. STREAM transport handle

```csharp
public interface IZLinkStream
{
 string SessionId { get; }
 RoutingId? RoutingId { get; }
 string? LocalAddr { get; }
 string? RemoteAddr { get; }
 bool Write(
 ZLinkMessage payload,
 SendFlags flags = SendFlags.None);
 ValueTask CloseAsync();
}

public interface IZLinkMessageMetadataPolicy
{
 bool CanForward(string key);
}
```

`IZLinkStream`은 session callback에서 transport-facing operation을 제공한다. Bound session과 typed call은
이 interface와 별도 책임을 가진다.

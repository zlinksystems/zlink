# Java STREAM session 공개 인터페이스

[인터페이스 목차](README.ko.md) · [STREAM session](../../../04-session/01-stream-session.ko.md)

STREAM session, Actor binding과 relay는 JVM Framework runtime이 소유한다. Application에는 session lifecycle,
typed packet·push와 Actor binding 결과만 공개하며 transport frame과 binding 구현은 노출하지 않는다.

Session bind는 `ActorRef`를 한 번 제출한다. Active Message Follow route가 없으면 `UNAVAILABLE`,
generation이 다르면 `INVALID_OPERATION`, pre-commit seal 중이면 `UNAVAILABLE`이다. Framework는 Store에서
새 ref를 찾아 hidden retry하지 않는다. `enableActorDispatch()`는 MeshName을 받지 않으며 startup에 Object
Client 또는 Server role과 Location Store가 필요하다.

Actor가 다른 MeshNode에 있으면 runtime은 같은 public session interface로 bind, ingress와 push를 전달한다.
Runtime은 Actor ObjectGeneration, source·target NodeGeneration, AuthorityOwnerGeneration,
binding generation과 session sequence를 application callback 전에 검사한다. Rebind와 close는 binding
identity transition이다. Identity는 session owner Node RID·lifecycle generation·owner-local [binding generation](../../../00-foundation/02-glossary.ko.md#binding-generation)을
함께 사용하므로 다른 [MeshNode](../../../00-foundation/02-glossary.ko.md#meshnode)나 재시작한 [owner](../../../00-foundation/02-glossary.ko.md#owner)의 작은 local counter도 새 binding으로 등록할 수 있다. 이전 owner
lifecycle의 push·ingress·tombstone은 current session에 적용하지 않는다.

Session close는 remote unbind completion을 bounded lifecycle deadline 안에서 관찰한다. Timeout이나
terminal failure를 무시하지 않고 close failure로 반환하며, 성공·실패와 관계없이 local binding과 session
transport를 정리한다. 이 동작을 위한 추가 public member는 제공하지 않는다.

`ZLinkSessionDispatchContext`의 `actor()` component와 accessor는 nullable이다 — packet에 Actor slot이
없거나 현재 binding이 아니면 `null`이다. Kotlin projection은 `ZLinkSessionActor?`다.

Bind 뒤 relay·request relay와 `notifyDisconnected()`는 Actor별 저장 route를 사용하며 message마다 Location
Store를 조회하지 않는다. Physical disconnect는 Framework가 current binding 전체에 automatic all-settled
통지를 수행하고 지정한 binding identity마다 Spot callback을 최대 한 번 실행한다.
`notifyDisconnected()`는 connection이 유지된 상태의 logical notification이며 callback terminal까지
기다린다. binding callback은 최대 한 번 실행하고 terminal 뒤 binding을 tombstone으로 확정하여
제거한다. Physical STREAM connection과 Actor·Spot membership은 유지하며 새 public Unbind API는 제공하지
않는다. Rebind는 새 identity를 current로 등록한 즉시 완료되며 이전 session의 처리를 기다리지 않는다.
이전 session의 `onActorBindingReplaced(...)`에서 client 안내를 보낼 수 있다. Callback이 성공 또는
실패로 terminal이 되면 Framework가 `100 ms` 뒤 connection을 닫는다. Callback이나 close 실패는 새 binding을 제거하거나 이전
binding을 복원하지 않는다. `ZLinkSessionActor.ref()`는 `ActorRef`를 반환한다.
Bound Session의 relocation route 갱신은 [Session–Actor binding §8.2](../../../04-session/02-session-actor-binding.ko.md#82-control-message-424344)가 소유한다.

## STREAM socket message 크기

STREAM node의 `configureSocket().setMaxMessageSize(...)`는 Core STREAM inbound에서
client→server complete message에 적용된다. 기본값은 `64 KiB`이며 6-byte prefix를 제외한
header와 payload의 합으로 계산한다. `0`은 상한을 사용하지 않는 값이고 음수는 startup error다.
상한 초과 message는 handler에 전달하지 않고 server가 `EMSGSIZE`를 기록한 뒤 연결을 종료한다.
server→client outbound에는 이 Framework 상한을 적용하지 않는다.

## public member inventory

아래 선언은 이 category의 Java public type과 member를 고정한다.

```java
public interface systems.zlink.framework.streams.ZLinkSession {
 public abstract systems.zlink.framework.streams.ZLinkSessionContext context();
 public abstract java.util.concurrent.CompletionStage<java.lang.Void> onConnected();
 public abstract java.util.concurrent.CompletionStage<java.lang.Void> onDisconnected();
 public default java.util.concurrent.CompletionStage<java.lang.Void> onActorBindingReplaced(java.lang.String);
 public abstract java.util.concurrent.CompletionStage<java.lang.Void> onError(systems.zlink.framework.streams.ZLinkStreamError);
 public default java.util.concurrent.CompletionStage<java.lang.Void> onDispatch(systems.zlink.framework.streams.ZLinkSessionDispatchContext, systems.zlink.framework.messaging.ZLinkMessage);
}
public interface systems.zlink.framework.streams.ZLinkSessionActor {
 public abstract java.lang.String actorId();
 public abstract systems.zlink.framework.actors.ActorRef ref();
 public abstract java.util.concurrent.CompletionStage<java.lang.Void> relay(systems.zlink.framework.messaging.ZLinkMessage);
 public default java.util.concurrent.CompletionStage<java.lang.Void> relay(systems.zlink.framework.streams.ZLinkSessionDispatchContext, systems.zlink.framework.messaging.ZLinkMessage);
 public abstract java.util.concurrent.CompletionStage<java.lang.Void> notifyDisconnected();
}
public interface systems.zlink.framework.streams.ZLinkSessionActors {
 public abstract java.util.List<systems.zlink.framework.streams.ZLinkSessionActor> bound();
 public abstract java.util.concurrent.CompletionStage<systems.zlink.framework.streams.ZLinkSessionActor> bind(systems.zlink.framework.actors.ActorRef);
 public abstract java.util.concurrent.CompletionStage<systems.zlink.framework.streams.ZLinkSessionActor> bindOrGet(systems.zlink.framework.actors.ActorRef);
 public abstract java.util.Optional<systems.zlink.framework.streams.ZLinkSessionActor> find(java.lang.String);
}
public interface systems.zlink.framework.streams.ZLinkSessionClient {
 public abstract systems.zlink.framework.streams.ZLinkSessionSendCall send(java.lang.Object);
 public abstract systems.zlink.framework.streams.ZLinkSessionReplyCall reply(java.lang.Object);
}
public record systems.zlink.framework.streams.ZLinkConnectTokenClaims(long clientId, java.lang.String spotAddress, java.time.Instant issuedAt, byte[] applicationData);
public interface systems.zlink.framework.streams.ZLinkConnectTokens {
 public abstract java.util.Optional<systems.zlink.framework.streams.ZLinkConnectTokenClaims> tryVerify(byte[], long);
}
public interface systems.zlink.framework.streams.ZLinkSessionContext {
 public abstract java.lang.String sessionId();
 public abstract java.util.Optional<systems.zlink.contracts.core.RoutingId> routingId();
 public abstract java.util.Optional<java.lang.String> localAddr();
 public abstract java.util.Optional<java.lang.String> remoteAddr();
 public abstract systems.zlink.framework.streams.ZLinkSessionClient client();
 public abstract systems.zlink.framework.streams.ZLinkSessionActors actors();
 public default systems.zlink.framework.streams.ZLinkConnectTokens connectTokens();
 public abstract java.util.concurrent.CompletionStage<java.lang.Void> close();
}
public interface systems.zlink.framework.streams.ZLinkSessionPacketDispatcher<TSessionContext extends systems.zlink.framework.streams.ZLinkSessionContext> {
 public abstract java.util.concurrent.CompletionStage<java.lang.Boolean> tryHandle(TSessionContext, systems.zlink.framework.streams.ZLinkSessionDispatchContext, systems.zlink.framework.messaging.ZLinkMessage);
}
public interface systems.zlink.framework.streams.ZLinkSessionReplyCall {
 public abstract systems.zlink.framework.streams.ZLinkSessionReplyCall compress();
 public abstract java.util.concurrent.CompletionStage<java.lang.Void> submit();
 public default void submit_sync();
}
public interface systems.zlink.framework.streams.ZLinkSessionSendCall {
 public abstract systems.zlink.framework.streams.ZLinkSessionSendCall metadata(java.lang.String, java.lang.String);
 public abstract systems.zlink.framework.streams.ZLinkSessionSendCall compress();
 public abstract java.util.concurrent.CompletionStage<java.lang.Void> submit();
 public default void submit_sync();
}
public interface systems.zlink.framework.streams.ZLinkStreamCompressionCodec {
 public abstract byte[] compress(byte[]);
 public abstract byte[] decompress(byte[], int);
}
public final class systems.zlink.framework.streams.ZLinkStreamError extends java.lang.Record {
 public systems.zlink.framework.streams.ZLinkStreamError(systems.zlink.framework.streams.ZLinkStreamSessionError, java.lang.String);
 public systems.zlink.framework.streams.ZLinkStreamError(systems.zlink.framework.streams.ZLinkStreamSessionError, java.lang.String, java.util.Optional<systems.zlink.framework.streams.ZLinkDisconnectReason>);
 public final java.lang.String toString();
 public final int hashCode();
 public final boolean equals(java.lang.Object);
 public systems.zlink.framework.streams.ZLinkStreamSessionError error();
 public java.lang.String message();
 public java.util.Optional<systems.zlink.framework.streams.ZLinkDisconnectReason> disconnectReason();
}
public final class systems.zlink.framework.streams.ZLinkDisconnectReason extends java.lang.Enum<systems.zlink.framework.streams.ZLinkDisconnectReason> {
 public static final systems.zlink.framework.streams.ZLinkDisconnectReason UNKNOWN;
 public static final systems.zlink.framework.streams.ZLinkDisconnectReason HANDSHAKE_FAILED;
 public static final systems.zlink.framework.streams.ZLinkDisconnectReason TRANSPORT_ERROR;
 public static final systems.zlink.framework.streams.ZLinkDisconnectReason CONTEXT_TERMINATED;
 public static systems.zlink.framework.streams.ZLinkDisconnectReason[] values();
 public static systems.zlink.framework.streams.ZLinkDisconnectReason valueOf(java.lang.String);
 public int value();
}
public final class systems.zlink.framework.streams.ZLinkStreamSessionError extends java.lang.Enum<systems.zlink.framework.streams.ZLinkStreamSessionError> {
 public static final systems.zlink.framework.streams.ZLinkStreamSessionError INTERNAL;
 public static final systems.zlink.framework.streams.ZLinkStreamSessionError TRANSPORT_ERROR;
 public static systems.zlink.framework.streams.ZLinkStreamSessionError[] values();
 public static systems.zlink.framework.streams.ZLinkStreamSessionError valueOf(java.lang.String);
 public int value();
}
public interface systems.zlink.framework.streams.ZLinkTypedSessionPacketHandler<TSessionContext extends systems.zlink.framework.streams.ZLinkSessionContext, TMessage> {
 public abstract java.lang.Class<TMessage> messageType();
 public abstract java.util.concurrent.CompletionStage<java.lang.Void> handle(TSessionContext, systems.zlink.framework.streams.ZLinkSessionDispatchContext, TMessage);
}
```

`onActorBindingReplaced(...)`는 같은 Actor가 새 session에 bind된 경우 이전 session에서 한 번 실행되는
default callback이다. Application은 이 callback에서 `context().client().send(...)`로 client 안내를 보낼 수
있지만 `context().close()`를 호출하지 않는다. Callback이 성공 또는 실패로 terminal이 되면 Framework가
`100 ms` 뒤 connection을 닫는다. Outbound queue가 먼저 비어도 이 시간을 줄이지 않는다. 새 bind는 이
callback이나 close를 기다리지 않는다.

| 구현 차이 | 현재 상태 |
|---|---|
| Session Actor binding 교체 | 없음. JVM runtime은 one-way command 51, Java callback과 non-blocking 100 ms close timer를 구현한다. |

Payload만 받는 `relay(...)`는 one-way admission이다. Dispatch context를 받는 overload는 explicit current
STREAM request reply capability를 호출 즉시 runtime에 이전한다. Submitted면 Actor typed reply가 original
STREAM correlation을 terminal-once로 완료하고 admission failure면 Framework가 같은 correlation을 typed
failure로 완료한다. Caller는 별도 reply·retry를 하지 않는다. One-way dispatch context는 reply
capability가 없으므로 admission만 반환한다. Handshake failure는 session 생성 전 runtime monitoring에만
기록되며 `onError(...)`에 전달하지 않는다.

`ZLinkStreamError`의 canonical constructor는 세 번째 component로 `disconnectReason`을 받으며 `null`을 받지 않는다. 두 인자 constructor는 `Optional.empty()`로 위임하는 호환 overload다. `ZLinkDisconnectReason.value()`는 ordinal이 아니라 Core 원값을 반환한다: `UNKNOWN`=0, `HANDSHAKE_FAILED`=3, `TRANSPORT_ERROR`=4, `CONTEXT_TERMINATED`=5 ([Core monitoring §3.2](../../../../../../../../../core/doc/spec/core/06-monitoring.ko.md#32-value와-flags)).

Send·reply call의 대기 종료는 [Submit과 completion §7](../../../01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)을, 반환한 stage의 `cancel(false)`는
[Cancellation과 shutdown §1](../../../01-execution/03-cancellation-and-shutdown.ko.md#1-협력적-cancellation)을 따른다.

`ZLinkSessionContext.connectTokens()`와 `ZLinkConnectTokens.tryVerify`는 [.NET `IZLinkConnectTokens.TryVerify`](../../dotnet/interfaces/07-stream-session.ko.md)와
같은 계약의 Java 표면이다. 검증 규칙, 결과 5종, 예약의 확정·해제는 [접속 토큰 검증](../../../04-session/04-connect-token.ko.md)이 소유하고 여기서 되풀이하지 않는다.
Java 관례에 맞춘 차이만 정한다. 성공하면 claims를 담은 `Optional`을, 실패하면 `Optional.empty()`를 돌려준다.
`connectTokens()`는 default 구현이 항상 `Optional.empty()`를 돌려주는 검증기를 반환하므로 기존 `ZLinkSessionContext` 구현체는
깨지지 않는다. `clientId`와 `protocolId`는 uint64 전체 비트를 `long`에 그대로 담는다(부호 없는 값으로 해석한다).
`byte[]` 키와 응용 데이터는 호출 경계에서 복사한다. 켤 때의 필수 값(키·protocol ID·Spot 주소·인증 packet 이름)과 시작 시 설정 오류는 [.NET 설정 interface](../../dotnet/interfaces/03-configuration-topology.ko.md)가 정한다.

## STREAM codec public signature

```java
public final class systems.zlink.framework.streams.ZLinkSessionDispatchContext extends java.lang.Record {
 public systems.zlink.framework.streams.ZLinkSessionDispatchContext(java.lang.String, java.util.Map<java.lang.String, java.lang.String>, boolean, systems.zlink.framework.streams.ZLinkSessionActor);
 public final java.lang.String toString();
 public final int hashCode();
 public final boolean equals(java.lang.Object);
 public java.lang.String packetName();
 public java.util.Map<java.lang.String, java.lang.String> metadata();
 public boolean canReply();
 public systems.zlink.framework.streams.ZLinkSessionActor actor();
}
public final class systems.zlink.framework.streams.ZLinkStreamCodec extends java.lang.Enum<systems.zlink.framework.streams.ZLinkStreamCodec> {
 public static final systems.zlink.framework.streams.ZLinkStreamCodec RAW;
 public static final systems.zlink.framework.streams.ZLinkStreamCodec JSON;
 public static final systems.zlink.framework.streams.ZLinkStreamCodec MESSAGE_PACK;
 public static final systems.zlink.framework.streams.ZLinkStreamCodec PROTOBUF;
 public static systems.zlink.framework.streams.ZLinkStreamCodec[] values();
 public static systems.zlink.framework.streams.ZLinkStreamCodec valueOf(java.lang.String);
 public int value();
 public static systems.zlink.framework.streams.ZLinkStreamCodec fromValue(int);
}
public final class systems.zlink.framework.streams.ZLinkStreamCompressionCodecs {
 public static systems.zlink.framework.streams.ZLinkStreamCompressionCodec lz4();
}
public final class systems.zlink.framework.streams.ZLinkStreamMessageKind extends java.lang.Enum<systems.zlink.framework.streams.ZLinkStreamMessageKind> {
 public static final systems.zlink.framework.streams.ZLinkStreamMessageKind SEND;
 public static final systems.zlink.framework.streams.ZLinkStreamMessageKind REQUEST;
 public static final systems.zlink.framework.streams.ZLinkStreamMessageKind RESPONSE;
 public static final systems.zlink.framework.streams.ZLinkStreamMessageKind ERROR;
 public static final systems.zlink.framework.streams.ZLinkStreamMessageKind CONTROL;
 public static systems.zlink.framework.streams.ZLinkStreamMessageKind[] values();
 public static systems.zlink.framework.streams.ZLinkStreamMessageKind valueOf(java.lang.String);
 public int value();
 public static systems.zlink.framework.streams.ZLinkStreamMessageKind fromValue(int);
}
```

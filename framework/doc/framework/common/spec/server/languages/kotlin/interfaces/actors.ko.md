# Kotlin Actor 공개 인터페이스

[인터페이스 목차](README.ko.md) · [Java Actor](../../java/interfaces/actors.ko.md) ·
[Actor 공통 계약](../../../03-spot-actor/04-actor-model.ko.md)

Bound Session의 relocation route 갱신은 [Session–Actor binding §8.2](../../../04-session/02-session-actor-binding.ko.md#82-control-message-424344)가 소유한다.

Kotlin은 Java의 global Actor identity와 fluent operation을 그대로 사용한다. `ActorId`는 Location Store
transaction domain 전체에서 유일하며 UTF-8 encoded 크기는 1..255 bytes다. 대소문자를 구분하고
normalization하지 않는다. 일반 send/request는 ActorId만 받으며 current authority를 resolve한다.
`ActorRef(actorId, objectGeneration, meshName, nodeRid)`는 지정한 incarnation을 destroy하거나 session에
bind할 때만 사용한다. `objectGeneration`은 `1..Long.MAX_VALUE`이고 JSON에서는 decimal string이다.

`ZLinkKotlinActorManager.create(actorId, actorType)`와 `getOrCreate(actorId, actorType)`는
`ZLinkKotlinActorCreateCall`을 반환한다. Single-use, 중복 option과 terminal 재호출 오류는
[Actor 모델 §6.2](../../../03-spot-actor/04-actor-model.ko.md#62-create와-getorcreate-입력)가 소유한다.

`inMesh`를 생략했을 때 object role Mesh가 하나면 자동 선택하고, 0개면
`NotConfigured`, 둘 이상이면 `InvalidOperation`이다. 지정한 Mesh가 없으면 `NotFound`다.
Target RID나 predicate callback을 받는 placement API는 제공하지 않는다.

Create와 GetOrCreate의 `await()`·`yield()`는 모두 `ZLinkActorCreateResult`를 반환한다. `yield()`는
`SPOT_WIDE` User Spot과 Instance Spot application callback에서만 현재 Spot gate를 반납한다. 다른 문맥에서는
reservation, factory 실행과 queue 변경 전에 `InvalidOperation`으로 끝낸다. Actor send는 one-way
`await(): Unit`만 제공하고 `yield()`를 제공하지 않는다.

Actor type은 UTF-8 1..255 bytes의 stable value다. `Create`에서 Ready object가 있으면
`AlreadyExists`이며 새 attempt에서는 Java `ZLinkActorCreateResult`의 `Created`
또는 `Rejected`를 반환한다. `GetOrCreate`는 같은 type의
[Ready](../../../00-foundation/02-glossary.ko.md#ready) object를 callback 없이 `Existing`으로
반환한다. Creating이면 authority 변경을 기다리며 CAS loser는
별도 factory나 callback을 시작하지 않는다. 서로 다른 operation은 Ready 뒤 `Existing`을
받고 cleanup 뒤 새 reservation을 경쟁하며 앞선 application reply를 공유하지 않는다.
생성 terminal의 재전송과 보존은 [Framework API §15](../../../00-foundation/06-framework-api.ko.md)가 정한다. Callback exception은 `Rejected`가 아니라
typed creation failure다. 다른 type이면 `TypeMismatch`다. Kotlin은 local Actor
create, directory, resolver 또는 hidden remote retry를 추가하지 않는다.

Kotlin은 Java `ZLinkActorRelocationAdapter<TActor>`와 factory builder를 그대로 사용한다.
Opaque Java `byte[]`는 Kotlin `ByteArray`로 보이며 `capture`와 `restore`의 asynchronous completion은
`CompletionStage`다. 별도 suspending adapter, `TState`, `stateContractId`, state class와 `ZLinkMessage` 기반
relocation API를 만들지 않는다. State 보존 policy는
`preserveStateWith<ActorAdapter>()`로 구성하며 factory와 adapter target의 일치는 socket
bind 전에 검증한다. Java interop에서 null adapter class를 전달한 policy도 bind 전에 startup configuration error로
거부한다.

`preserveStateWith(...)`로 등록한 Actor adapter는 maintenance cross-node materialization, remote User·Entry Spot join과 whole [User Spot](../../../00-foundation/02-glossary.ko.md#entry-spot-user-spot과-instance-spot)
relocation의 각 Actor participant에 사용한다. Same-node join과 `disableRelocation()` 또는 `recreateOnRelocation()`을 선택한 factory에서는 호출하지 않는다.
Capture가 반환한 `ByteArray`에는 relocation adapter 전용 size 상한이 없다. Framework는 payload를 `relocationPayloadChunkLimitBytes` 이하의 chunk로 나눠 source–target
ordered mesh 연결로 직접 전송한다. Source memory가 복원 원본이며 handoff payload를 Relocation
Store에 저장하지 않는다. 배열의 소유권과 수명은 [공통 membership §6](../../../03-spot-actor/05-spot-actor-membership.ko.md#6-모든-이동-경로가-공유하는-relocation-policy)이 정한다. Empty `ByteArray`도 유효한 보존 state다.
[Factory](../../../00-foundation/02-glossary.ko.md#factory)는 target attempt마다 fresh Actor instance를 만들며 source나 이전 attempt instance를 재사용하지 않는다.
같은 attempt의 restore는 반복될 수 있다. Capture exception은 source [authority](../../../00-foundation/02-glossary.ko.md#authority)와 admission을 유지하고, restore
exception은 target을 sealed 상태로 유지한 채 같은 target process에서 동일한 payload로 다시 시도할 수 있다.
다른 target을 자동 선택하지 않는다. Null stage와
null capture payload는 contract 위반이다. Host relocation의 precommit adapter exception·contract violation은 deadline이
먼저 확정되지 않았으면 `Blocked/StateIncompatible`, [deadline](../../../00-foundation/02-glossary.ko.md#deadline)이 먼저 확정되면 `Blocked/DeadlineExceeded`다.
Stale attempt cancellation은 terminal result를 commit하지 못한다. 두 callback은 at-least-once이고 stale attempt와
겹칠 수 있으므로 retry-safe해야 한다. Kotlin coroutine 안에서 exception을 정상 completion으로 바꾸거나 empty
`ByteArray`를 failure fallback으로 반환하지 않는다.

## Kotlin source signature

`ZLinkSuspendingActor`는 Java Actor callback을 같은 Actor turn에서 coroutine으로 실행한다.
`onDuplicateBindSuspending`는 결과가 `null` 또는 빈 문자열이면 받아들이고, 비어 있지 않은 문자열이면
그 내용을 거부 메시지로 반환한다.

```kotlin
interface ZLinkSuspendingEntrySpotActorSendHandler<
 TEntrySpot : ZLinkEntrySpot<*>, TActor : ZLinkActor, TMessage,
> {
 suspend fun handle(
 entrySpot: TEntrySpot,
 actor: TActor,
 context: ZLinkMessageContext,
 message: TMessage,
 )
}

interface ZLinkSuspendingEntrySpotActorRequestHandler<
 TEntrySpot : ZLinkEntrySpot<*>, TActor : ZLinkActor, TRequest, TReply,
> {
 suspend fun handle(
 entrySpot: TEntrySpot,
 actor: TActor,
 context: ZLinkMessageContext,
 request: TRequest,
 ): TReply
}

interface ZLinkSuspendingSpotActorSendHandler<
 TSpot : ZLinkSpot<*>, TActor : ZLinkActor, TMessage,
> {
 suspend fun handle(
 spot: TSpot,
 actor: TActor,
 context: ZLinkMessageContext,
 message: TMessage,
 )
}

interface ZLinkSuspendingSpotActorRequestHandler<
 TSpot : ZLinkSpot<*>, TActor : ZLinkActor, TRequest, TReply,
> {
 suspend fun handle(
 spot: TSpot,
 actor: TActor,
 context: ZLinkMessageContext,
 request: TRequest,
 ): TReply
}

abstract class ZLinkSuspendingActor : ZLinkActor {
 abstract val context: ZLinkActorContext

 // Java accessor를 같은 Context property에 연결한다.
 final override fun context(): ZLinkActorContext = context

 // Java callback을 coroutine으로 연결하는 final bridge다.
 final override fun onJoinCompleted(
 completion: ZLinkActorJoinCompletion,
 ): CompletionStage<Void>

 abstract suspend fun onJoinCompletedSuspending(
 completion: ZLinkActorJoinCompletion,
 )

 final override fun onDuplicateBind(
 current: ZLinkSessionBindingIdentity,
 incoming: ZLinkSessionBindingIdentity,
 cancellation: ZLinkActorCallbackCancellation,
 ): CompletionStage<Optional<String>>

 open suspend fun onDuplicateBindSuspending(
 current: ZLinkSessionBindingIdentity,
 incoming: ZLinkSessionBindingIdentity,
 cancellation: ZLinkActorCallbackCancellation,
 ): String? = null

 final override fun onSessionBound(
 incoming: ZLinkSessionBindingIdentity,
 cancellation: ZLinkActorCallbackCancellation,
 ): CompletionStage<Void>

 open suspend fun onSessionBoundSuspending(
 incoming: ZLinkSessionBindingIdentity,
 cancellation: ZLinkActorCallbackCancellation,
 ) {}
}

abstract class ZLinkSuspendingActorFactory : ZLinkActorFactory {
 protected abstract suspend fun createActor(
 context: ZLinkActorContext,
 ): ZLinkActor
}

interface ZLinkKotlinActorCreateCall {
 fun inMesh(meshName: String): ZLinkKotlinActorCreateCall
 fun request(request: Any): ZLinkKotlinActorCreateCall
 fun timeout(timeout: Duration): ZLinkKotlinActorCreateCall
 suspend fun await(): ZLinkActorCreateResult
 suspend fun yield(): ZLinkActorCreateResult
}

interface ZLinkKotlinActorManager {
 fun create(actorId: String, actorType: String): ZLinkKotlinActorCreateCall
 fun getOrCreate(
 actorId: String,
 actorType: String,
 ): ZLinkKotlinActorCreateCall
 suspend fun destroy(actor: ActorRef): Boolean
}

interface ZLinkKotlinActorClient {
 fun sendToActor(
 actorId: String,
 message: Any,
 ): ZLinkKotlinMessageSendCall

 fun <TReply : Any> requestToActor(
 actorId: String,
 request: Any,
 replyType: KClass<TReply>,
 ): ZLinkKotlinRequestCall<TReply>
}

inline fun <reified TReply : Any> ZLinkKotlinActorClient.requestToActor(
 actorId: String,
 request: Any,
): ZLinkKotlinRequestCall<TReply> =
 requestToActor(actorId, request, TReply::class)

interface ZLinkKotlinWorkerCall<T> {
 suspend fun await(): T
 suspend fun yield(): T
}

```

## generated JVM signature

```java
public abstract class systems.zlink.framework.kotlin.ZLinkSuspendingActorFactory implements systems.zlink.framework.actors.ZLinkActorFactory {
 public systems.zlink.framework.kotlin.ZLinkSuspendingActorFactory();
 public final java.util.concurrent.CompletionStage<systems.zlink.framework.actors.ZLinkActor> create(systems.zlink.framework.actors.ZLinkActorContext);
}
public abstract class systems.zlink.framework.kotlin.ZLinkSuspendingActor implements systems.zlink.framework.actors.ZLinkActor {
 public abstract systems.zlink.framework.actors.ZLinkActorContext getContext();
 public final systems.zlink.framework.actors.ZLinkActorContext context();
 public final java.util.concurrent.CompletionStage<java.lang.Void> onJoinCompleted(systems.zlink.framework.actors.ZLinkActorJoinCompletion);
 public abstract java.lang.Object onJoinCompletedSuspending(systems.zlink.framework.actors.ZLinkActorJoinCompletion, kotlin.coroutines.Continuation<? super kotlin.Unit>);
 public final java.util.concurrent.CompletionStage<java.util.Optional<java.lang.String>> onDuplicateBind(systems.zlink.framework.actors.ZLinkSessionBindingIdentity, systems.zlink.framework.actors.ZLinkSessionBindingIdentity, systems.zlink.framework.actors.ZLinkActorCallbackCancellation);
 public java.lang.Object onDuplicateBindSuspending(systems.zlink.framework.actors.ZLinkSessionBindingIdentity, systems.zlink.framework.actors.ZLinkSessionBindingIdentity, systems.zlink.framework.actors.ZLinkActorCallbackCancellation, kotlin.coroutines.Continuation<? super java.lang.String>);
}
public interface systems.zlink.framework.kotlin.ZLinkSuspendingEntrySpotActorSendHandler<TEntrySpot extends systems.zlink.framework.spots.ZLinkEntrySpot<?>, TActor extends systems.zlink.framework.actors.ZLinkActor, TMessage> {
 public abstract java.lang.Object handle(TEntrySpot, TActor, systems.zlink.framework.ZLinkMessageContext, TMessage, kotlin.coroutines.Continuation<? super kotlin.Unit>);
}
public interface systems.zlink.framework.kotlin.ZLinkSuspendingEntrySpotActorRequestHandler<TEntrySpot extends systems.zlink.framework.spots.ZLinkEntrySpot<?>, TActor extends systems.zlink.framework.actors.ZLinkActor, TRequest, TReply> {
 public abstract java.lang.Object handle(TEntrySpot, TActor, systems.zlink.framework.ZLinkMessageContext, TRequest, kotlin.coroutines.Continuation<? super TReply>);
}
public interface systems.zlink.framework.kotlin.ZLinkSuspendingSpotActorSendHandler<TSpot extends systems.zlink.framework.spots.ZLinkSpot<?>, TActor extends systems.zlink.framework.actors.ZLinkActor, TMessage> {
 public abstract java.lang.Object handle(TSpot, TActor, systems.zlink.framework.ZLinkMessageContext, TMessage, kotlin.coroutines.Continuation<? super kotlin.Unit>);
}
public interface systems.zlink.framework.kotlin.ZLinkSuspendingSpotActorRequestHandler<TSpot extends systems.zlink.framework.spots.ZLinkSpot<?>, TActor extends systems.zlink.framework.actors.ZLinkActor, TRequest, TReply> {
 public abstract java.lang.Object handle(TSpot, TActor, systems.zlink.framework.ZLinkMessageContext, TRequest, kotlin.coroutines.Continuation<? super TReply>);
}
public interface systems.zlink.framework.kotlin.ZLinkKotlinActorCreateCall {
 public abstract systems.zlink.framework.kotlin.ZLinkKotlinActorCreateCall inMesh(java.lang.String);
 public abstract systems.zlink.framework.kotlin.ZLinkKotlinActorCreateCall request(java.lang.Object);
 public abstract systems.zlink.framework.kotlin.ZLinkKotlinActorCreateCall timeout(java.time.Duration);
 public abstract java.lang.Object await(kotlin.coroutines.Continuation<? super systems.zlink.framework.actors.ZLinkActorCreateResult>);
 public abstract java.lang.Object yield(kotlin.coroutines.Continuation<? super systems.zlink.framework.actors.ZLinkActorCreateResult>);
 public abstract systems.zlink.framework.actors.ZLinkActorCreateResult submit_sync();
}
public interface systems.zlink.framework.kotlin.ZLinkKotlinWorkerCall<T> {
 public abstract java.lang.Object await(kotlin.coroutines.Continuation<? super T>);
 public abstract java.lang.Object yield(kotlin.coroutines.Continuation<? super T>);
 public abstract T submit_sync();
}
public interface systems.zlink.framework.kotlin.ZLinkKotlinActorManager {
 public abstract systems.zlink.framework.kotlin.ZLinkKotlinActorCreateCall create(java.lang.String, java.lang.String);
 public abstract systems.zlink.framework.kotlin.ZLinkKotlinActorCreateCall getOrCreate(java.lang.String, java.lang.String);
}
public interface systems.zlink.framework.kotlin.ZLinkKotlinActorClient {
 public abstract systems.zlink.framework.kotlin.ZLinkKotlinMessageSendCall sendToActor(java.lang.String, java.lang.Object);
 public abstract <TReply> systems.zlink.framework.kotlin.ZLinkKotlinRequestCall<TReply> requestToActor(java.lang.String, java.lang.Object, kotlin.reflect.KClass<TReply>);
}
```

Factory callback은 `disableRelocation()`, `recreateOnRelocation()`, `preserveStateWith(...)` 중 하나를 반드시 호출한다. Kotlin은 state 보존 설정과
adapter registration을 위한 reified helper, policy를 생략하는 overload와 default argument를 생성하지 않는다.
 `ActorRef`를 받는 public operation은
destroy와 session bind뿐이다. Missing 지정한 ref는 `false`, generation 불일치는 `InvalidOperation`, seal된
이관 구간은 `Unavailable`로 처리한다.

Actor Join에는 coroutine terminal을 추가하지 않는다. Java 언어별 interface의 동기 `defer()`를 handler
실행 중 한 번 호출하며 Spot gate나 Actor FIFO claim을 반납하지 않는다. Request·worker·create
wrapper의 `yield()`는 `SPOT_WIDE` User Spot member Actor에서 Actor FIFO claim을 유지하고 User Spot gate만
반환한다. Entry Actor와 `PER_ACTOR` Actor에서는 underlying Java operation submission 전에
`InvalidOperation`으로 완료한다. 같은 Actor 자신에게 보내는 awaited request도 coroutine을 suspend하거나
queue를 변경하기 전에 거부한다.
`SPOT_WIDE` member Actor가 현재 User Spot을 떠나는 Join도 `defer()`로 등록하고 handler의 마지막
continuation 뒤 실행한다. Callback을 inline 또는 재진입 방식으로 호출하지 않는다.

`defer()`는 target 조회나 Store I/O 없이 immutable Join intent와 비활성 barrier만
등록한다. Handler가 실패하면 barrier를 폐기하며, 정상 종료 뒤의 결과는
`onJoinCompletedSuspending(...)`에서 받는다. Request 없는 overload는 empty `ZLinkMessage`를
고정한다. Timeout 기본값은 5초이고 명시 값은 millisecond 올림 기준 유한한
`1..Int.MAX_VALUE` ms다. `defer()`를 호출한 시점에 monotonic absolute deadline을
고정한다.

[Actor Join completion](../../../03-spot-actor/05-spot-actor-membership.ko.md#actor-join-completion)이 Operation ID의 목적과 수명을 정한다.

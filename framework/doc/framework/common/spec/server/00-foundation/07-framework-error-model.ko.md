---
title: "Framework 오류 모델"
---

# Framework 오류 모델

[Foundation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 06. Framework API](06-framework-api.ko.md) · [다음: 08. 계층 경계와 식별자](08-layering.ko.md)

> `Send`, `Request`와 lifecycle operation이 실패했을 때 Application에 전달하는 공통 오류
> `ErrorKind`, Send·Request의 완료·실패 경계와 재시도 판단 규칙을 정의한다.

## 1. 범위

이 문서는 Framework의 `Send`, `Request`, lifecycle operation이 실패했을 때 Application에
전달하는 공통 오류를 정의한다. 오류는 내부 함수나 state machine 단계가 아니라 Application이
구분해야 하는 실패 종류를 나타낸다.

Framework는 오류와 함께 재시도 여부를 제공하지 않는다. Application은 operation의 완료
조건, idempotency와 업무 상태를 확인한 뒤 새 operation을 시작할지 결정한다.

## 2. 공통 ErrorKind

다섯 언어는 다음 이름과 숫자를 해당 언어의 enum naming convention으로 투영한다. 값 `0`도
유효한 오류 값이다.

| 값 | Kind | 의미 |
|---:|---|---|
| 0 | `NotFound` | Actor, 주소와 상태를 가진 논리 instance인 [Spot](02-glossary.ko.md#spot), handler, route 또는 target이 존재하지 않는다. |
| 1 | `AlreadyExists` | 같은 identity나 registration이 이미 존재한다. |
| 2 | `TypeMismatch` | Stable type과 요청한 Application type이 다르다. |
| 3 | `NotConfigured` | 필요한 role, handler 또는 Store가 등록되지 않았다. |
| 4 | `Rejected` | Typed operation 결과가 없는 Framework admission, filter 또는 runtime policy가 operation을 거부했다. |
| 5 | `Unavailable` | Target, route, Store 또는 worker를 현재 사용할 수 없다. |
| 6 | [`DeadlineExceeded`](02-glossary.ko.md#deadlineexceeded) | Operation이 정한 deadline 안에 완료되지 않았다. |
| 7 | `ShuttingDown` | Runtime이 신규 operation을 받지 않는다. |
| 8 | `ProtocolError` | Wire, payload 또는 reply 계약을 처리할 수 없다. |
| 9 | `InvalidOperation` | 현재 object, session 또는 runtime 상태에서 operation을 실행할 수 없다. |
| 10 | `DataLost` | Framework가 저장한 기록(공개된 Relocation payload, Location Store authority record)이 없거나 읽을 수 없거나 검증에 실패했다. |
| 11 | `InternalFailure` | 위 분류로 표현할 수 없는 Framework 실패다. |

Generation, owner fence, moving phase, worker queue 상태와 Relocation 처리 단계는 내부
원인이다. Application이 별도 대응을 선택할 필요가 없으면 새 public kind로 노출하지 않고
log와 trace에 기록한다.

다섯 server package와 HTTP client package는 이 12개 kind를 공유한다. 언어별 interface
문서는 enum 이름, exception과 result 표현만 정의하며 kind를 추가하거나 재시도 boolean을
추가하지 않는다.

### 2.1 Wire failure code와 ErrorKind

Remote node가 보낸 Framework 실패의 failure code([service wire `.proto`](../02-channel-transport/07-service-wire-schema.ko.md#1-규범-파일과-소비자)의 `FrameworkErrorCode` 값 — failure code가 없으면
필드가 없다) 하나는 `ErrorKind` 하나를 정한다. Terminal result와 함께 온 code(`typedFrameworkFailure`)든,
relocation 실패(command 53)처럼 code만 온 것이든 수신자는 command나 경로와 관계없이 아래 표로 분류한다.
`ErrorKind`를 wire로 보낼 때 원인을 나타내는 failure code가 그 kind의 행에 있으면 그 code를 쓰고, 없으면
대표 code를 쓴다. Instance intent가 있는 Spot request에서 application이 돌려준 실패는 failure code 없이 channel envelope의 오류 reply로 보낸다
([Location runtime §7.1](../05-location-relocation/01-location-runtime.ko.md#instance-first-request-refusal)). Terminal result를 담는 reply에서 `ShuttingDown`은 `terminated`, `InvalidOperation`의 대표는
`invalidState`로 failure code 없이 보내며, 그 조합은 생성된 validator의 `terminal-failure-integrity` 규칙을 따른다.
`NotConfigured`는 wire 표현이 없어 `requestFailed`로 보낸다. Relocation 실패(command 53)처럼 terminal result 없이
code만 담는 실패에서 `ShuttingDown`은 `routeNotConnected`로 보내고(받는 쪽에서 그 node를 이 operation에 쓸 수 없는
`Unavailable`이다), 원인 code가 없는 `InvalidOperation`은 `requestFailed`로 보낸다.

| ErrorKind | 대표 code | 같은 kind로 받는 다른 code |
|---|---|---|
| `NotFound` | `requestTargetNotFound` | `actorRouteNotFound`, `spotRouteNotFound`, `handlerNotFound`, `routeHandlerNotFound`, `actorDispatchHandlerNotFound` |
| `AlreadyExists` | `actorAlreadyExists` | — |
| `TypeMismatch` | `spotTypeMismatch` | `actorTypeMismatch` |
| `Rejected` | `requestRejected` | `actorCreateRejected` |
| `Unavailable` | `routeNotConnected` | `workerQueueFull`, `actorLocationStale`, `spotMoving` |
| `DeadlineExceeded` | `workerTimedOut` | — |
| `ProtocolError` | `requestProtocolError` | `payloadDecodeFailed` |
| `InvalidOperation` | 없음(`invalidState`) | `actorSessionNotBound`, `spotGenerationStale` |
| `DataLost` | `relocationDataLost` | — |
| `InternalFailure` | `requestFailed` | `workerFailed`, `actorCreateFailed`, `spotCreateFailed` |

## 3. 호출 전에 확인할 수 있는 오류

잘못된 인자와 이미 종료된 handle처럼 호출 위치에서 바로 확인할 수 있는 문제는 각 언어의
표준 argument 또는 invalid-operation 오류로 전달한다. Startup configuration 오류도 언어별
configuration exception으로 전달한다. 이런 오류를 remote error reply로 바꾸지 않는다.

Outbound queue 수락, route resolve 또는 remote reply를 기다리는 중에 확인한 Framework
실패는 언어별 Framework exception이나 `result`의 `ErrorKind`로 전달한다. Binding의 `NOT_FOUND`는 지정한 target이 없을 때 `NotFound`로 전달한다. 대기 중인 send의 route가 제거된 결과는 [Submit과 completion §7](../01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)대로 `Unavailable`이다. Channel 선택의 결과 분류는 [Framework API의 Channel 선택 결과](06-framework-api.ko.md#channel-selection-result)를 따른다. 그 밖의 결과는 해당 호출 경로의 Core 결과 의미에 따라 분류한다.

## 4. Send 완료와 실패

`Send`의 정상 완료 경계는
[Submit과 완료 §4](../01-execution/01-submit-and-completion.ko.md#4-one-way-submit--admission-경계)가 정의한다.

| 완료 전에 확인한 조건 | 결과 |
|---|---|
| Logical target이나 route가 존재하지 않음([TargetNotFound](02-glossary.ko.md#target-not-found) 등) | `NotFound` |
| Connection 또는 current owner를 현재 사용할 수 없음([RouteNotConnected](02-glossary.ko.md#route-not-connected) 등) | `Unavailable` |
| Classic fanout publisher의 send timeout까지 queue가 message를 수락하지 않음 | `DeadlineExceeded` |
| Runtime이 신규 admission을 중단함 | `ShuttingDown` |

`Send`가 완료된 뒤 target activation, admission 또는 handler 실행이 실패해도 이미 완료된
call의 결과를 바꾸지 않는다. Framework는 이 실패를 [runtime metrics](../06-observability/02-runtime-metrics.ko.md)가 정한
metric과 [message flow tracing §4](../06-observability/03-message-flow-tracing.ko.md#4-기록-범위-설정--level과-sampling)의 level을 따르는
`zlink.dispatch_error`로 기록한다. 재제출 경계는 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.

## 5. Request 완료와 실패

`Request`는 typed reply를 받으면 정상 완료된다. 정상 reply를 만들 수 없으면 `ErrorKind`(§2) 하나로 한 번만
완료한다. Remote node가 보낸 실패의 kind는 [§2.1](#21-wire-failure-code와-errorkind)이 정한다. 이 node가 직접
판정하는 경우는 다음과 같다.

- 대상이나 handler가 없으면 `NotFound`다.
- Route, connection 또는 current owner를 사용할 수 없으면 `Unavailable`이다. 최초 message의
  `Reserve`에서 진 receiver도 `Unavailable`로 답하며, request의 source는
  [Spot 주소 메시징 §4.2](../03-spot-actor/06-spot-address-messaging.ko.md#42-여러-node가-동시에-첫-message를-받는-경우)에 따라 현재 owner를 다시 찾는다.
  Request가 연결 준비를 기다리는 경우와 그 결과는 [Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정한다.
- Reply를 deadline 안에 받지 못하면 `DeadlineExceeded`다.
- Wire, payload 또는 reply type을 처리할 수 없으면 `ProtocolError`다.
- Runtime이 신규 admission을 중단했으면 `ShuttingDown`이다. `Draining`인 host에서 나가는 request는
  [Host relocation §15](../05-location-relocation/05-host-relocation-flow.ko.md#outgoing-calls-while-draining)가 정한다.
- 위 종류로 표현할 수 없는 Framework 실행 실패는 `InternalFailure`다.

동일 runtime의 application callback 실패를 호출자에게 전달할 때 원래 예외를 보존한다.
Framework exception으로 변환하는 경우 원래 예외를 cause로 연결하며 `ErrorKind`는 이 절을
따른다. 원격 wire 실패에서 원래 예외를 복원하는 동작은 이 보장의 범위에 포함하지 않는다.

<a id="handler-error-message"></a>
**Application 코드가 던진 일반 예외의 메시지는 원격 호출자에게 보내지 않는다.** Handler, filter, factory, lifecycle과
Session callback, custom codec이 던진 예외가 다른 node나 STREAM client에 보내는 오류 응답이 될 때, 그 응답에는 해당 경로가
정한 `ErrorKind`와 고정 문구 `The request failed.`만 담는다. 예외의 type 이름, 메시지와 stack은 담지 않는다. 주소나 파일
경로처럼 서버 밖으로 나가면 안 되는 내용이 들어 있을 수 있기 때문이다. 원래 예외는 그 코드를 실행한 node의 기록에만
남긴다. 호출자에게 알릴 내용은 application이 Framework exception이나 거부 결과로 돌려주며, 그 종류와 메시지는 그대로
전달한다. 같은 process에 있어도 다른 node에 wire로 보내는 응답이면 이 규칙을 따르고, 같은 runtime 안의 호출은 위 규칙대로
원래 예외를 보존한다.

<a id="bounded-queue-failure"></a>
**Framework가 소유한 줄이 가득 찼다는 것은 오류가 아니다.** 자리가 날 때까지 기다린다. 들어오는 속도를 늦추는
수단은 상대에게 알리는 [`PAUSED`](../01-execution/04-application-job-queue-and-backpressure.ko.md#6-pressure-상태와-socket-제어)와,
상한에 닿으면 [받기를 멈추는 것](../01-execution/04-application-job-queue-and-backpressure.ko.md#job-memory) 둘이다.

- **어느 줄이든 같다.** 같은 runtime의 Spot·Actor 대기열, worker 대기열, 답을 보관할 자리,
  진행 중인 호출 표와 완료 자리가 모두 그렇다. Handler의 시작을 기다리는 job은 host의 job 수와 memory로 센다. 진행 중인
  호출, 답을 보관할 자리와 완료 자리는 permit을 쓰지 않고 각자의 완료 계약을 따른다.
- **다른 node의 줄도 같다.** 상대가 밀리면 상대의 `PAUSED`와 Core의 byte 상한이 이쪽 send를
  늦춘다. 줄을 누가 가졌는지로 오류를 나누지 않는다.
- **관측은 이 규칙의 대상이 아니다.** status snapshot, trace, observer notification은 처리해야
  할 일이 아니라 무슨 일이 있었는지 알리는 값이다. 느린 관찰자 때문에 일이 밀리지 않도록
  최신 것만 남기거나 합칠 수 있다. 이것은 일을 버리는 것이 아니다.
- **놓을 자리가 없는 것은 다르다.** Spot을 둘 node가 하나도 없으면 늦춘다고 생기지 않는다.
  후보가 없거나 아직 준비되지 않았을 때의 대기와 결과는 [MeshNode §5.2](../03-spot-actor/03-mesh-node.ko.md#52-target-node를-선택하는-조건)가 정한다
  ([Spot Actor](../03-spot-actor/05-spot-actor-membership.ko.md), [Spot 주소 메시징](../03-spot-actor/06-spot-address-messaging.ko.md)).
- **Actor나 Spot이 relocation된 뒤에도 이전 owner node에 도착한 message를 새 owner에게
  대신 전달하는 동작인 [Message Follow](02-glossary.ko.md#message-follow) relay queue와
  relocation ingress hold에는 relocation 자체가 정하는
  record 수나 byte 상한이 없다.**
  - 여기에 보관한 양이 늘었다는 이유만으로 오류를 돌려주지 않는다. 보관하는 record는
    host permit을 반환하고, 다시 실행할 수 있게 되면 기다리지 않고 얻는다
    ([Application job queue §3](../01-execution/04-application-job-queue-and-backpressure.ko.md#3-ordinary-ingress-permit-순서)).
  - 단일 message에 협상된 크기 상한, transport, deadline과 cancellation이 정하는 제한은
    그대로 적용한다.
  - 이 제한 때문에 실패하면 위 규칙대로 오류를 정한다
    ([Spot Actor](../03-spot-actor/05-spot-actor-membership.ko.md), [위치 runtime](../05-location-relocation/01-location-runtime.ko.md)).

Cancellation은 각 언어의 cancelled awaitable로 전달한다. `DeadlineExceeded`와 cancellation은
호출자가 reply를 기다리지 않게 되었다는 뜻이다. Remote handler가 실행되지 않았다는 뜻이
아니며, 뒤늦게 도착한 reply로 두 번째 결과를 만들지 않는다.

## 6. Typed 결과와 Rejected

Actor create나 join처럼 계약에 `Accepted`와 `Rejected`가 있는 operation은 Application
callback의 판정을 typed 결과로 반환한다. 이때 `Rejected`는 Framework exception이 아니다.

공통 `ErrorKind.Rejected`는 typed 결과가 없는 filter, admission 또는 runtime policy가
operation을 거부했을 때만 사용한다. Application의 업무 규칙이 거부한 모든 결과를 Framework
exception으로 변환하지 않는다.

## 7. 재시도 판단

Public exception, error object와 typed failure에는 `RetryAdvice`, `isRetriable`,
`retriable` 같은 재시도 hint를 넣지 않는다. 같은 `ErrorKind`라도 operation이 이미
실행되었을 가능성과 중복 영향은 서로 다를 수 있기 때문이다.

예외는 하나뿐이다. 인증 입장 제한이 handler를 실행하지 않고 거절한 `Unavailable`은 Error packet header metadata
`$zlink.admission.retryAfterMs`를 담고, Stream Connector가 그 request를 같은 operation으로 다시 보낸다
([인증 입장 제한 §1.3](../04-session/03-authentication-admission.ko.md#13-거절-결과)). 이 metadata는 handler 미실행이 보장된 입장 거절에만
있고 public error 표면에 retry hint로 드러나지 않는다.

Application이 새 operation을 시작하려면 다음을 직접 확인한다.

1. 이전 operation의 완료 조건과 remote 실행 가능성을 확인한다.
2. Operation이 idempotent한지, 또는 idempotency key로 중복 영향을 막는지 확인한다.
3. 필요한 경우 업무 상태를 다시 조회한 뒤 새 operation을 시작한다.

Binding operation의 HWM 재시도와 Framework 재제출 경계는
[Submit과 완료 §5](../01-execution/01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.

## 8. Application job queue 포화

Framework host instance가 application callback 시작 전까지 보유하는 공유 supply permit
queue인 [Application job queue](02-glossary.ko.md#application-job-queue)의 Manual queue 값이
`1..2,147,483,647` 밖이거나 계산 overflow이면 socket bind 전 configuration error다.

Runtime shared-cap 부족은 public error, typed reject나 drop 사유가 아니라 cancellable
wait다.

실행 객체별 줄도 같다. 가득 차면 [§5](#bounded-queue-failure)대로 기다리며, 오류로 끝내지
않는다. 줄의 범위는
[실행 계약 §7](../01-execution/02-handler-turn-and-execution-gate.ko.md#execution-lanes)이 소유한다.

## 9. 검증 요구

공개 표면(각 언어 `ErrorKind` enum과 그 숫자 값, `Send`·`Request`의 반환값·exception, typed
`Rejected` 결과)만으로 다음을 확인한다. 각 항목은 contract test 하나로 이어진다.

**ErrorKind 값과 개수**

- 각 언어의 12개 `ErrorKind`와 숫자가 일치한다.

**원격 호출자에게 보내는 오류 메시지**

- Handler가 메시지 `X`인 일반 예외를 던지면, 다른 node나 STREAM client에서 ClientServer, RouteMesh channel, Spot, Actor,
  STREAM으로 부른 호출자가 모두 `InternalFailure`와 고정 문구를 받는다. 응답 어디에도 `X`가 없고, handler를 실행한 node의
  오류 기록에는 `X`가 있다. Session factory가 첫 `Request`에서 던진 예외도 같다.
- 같은 경로에서 handler가 던진 Framework exception은 그 종류와 메시지가 호출자에게 그대로 간다.

**Send 완료 경계**

- `Send` 완료 경계와 remote 실패 뒤 결과는 [Submit과 완료 §4](../01-execution/01-submit-and-completion.ko.md#4-one-way-submit--admission-경계)를 확인한다.

**Request 완료 경계**

- `Request`는 timeout과 cancellation 뒤 늦게 도착한 reply로 두 번째 결과를 만들지 않는다.

**줄이 가득 찼을 때**

- 같은 runtime이든 다른 node든, Framework가 소유한 줄에 자리가 없다는 이유로 끝나는 request가 없다.
- Spot을 둘 node가 없거나 아직 준비되지 않았을 때의 대기와 결과가 [MeshNode §5.2](../03-spot-actor/03-mesh-node.ko.md#52-target-node를-선택하는-조건)와 같다.

**Typed Rejected 구분**

- Typed `Rejected` 결과와 `ErrorKind.Rejected` exception이 구분된다.

**재시도 hint 부재**

- Public 오류 표면(exception, error object, typed failure)에 재시도 hint가 없다.

---

[Foundation 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 06. Framework API](06-framework-api.ko.md) · [다음: 08. 계층 경계와 식별자](08-layering.ko.md)

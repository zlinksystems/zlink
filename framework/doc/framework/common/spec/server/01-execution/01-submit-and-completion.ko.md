---
title: "Submit과 completion"
---

# Submit과 completion

[Execution 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [다음: 02. Handler turn과 execution gate](02-handler-turn-and-execution-gate.ko.md)

> 이 문서는 ZLink Framework의 Messaging·Worker call이 언제 완료되는지, one-way submit이
> 언제 수락되는지, request가 무엇으로 완료를 확정하는지, 그리고 그 완료를 runtime이 어떤
> 구조로 정확히 한 번만 확정하는지를 정의한다. Handler가 실행되는 순서와 `Yield`가
> 반납하는 범위는 [Handler turn과 execution gate](02-handler-turn-and-execution-gate.ko.md)가
> 소유하고, cancellation과 shutdown이 이미 수락한 작업에 하는 일은
> [Cancellation과 shutdown](03-cancellation-and-shutdown.ko.md)이 소유한다. Spot timer의
> 완료는 [Spot timer](../03-spot-actor/10-spot-timer.ko.md)가, Core byte HWM과 Application Job Queue의
> 관계는 [Application job queue와 backpressure](04-application-job-queue-and-backpressure.ko.md)가
> 소유한다.

## 1. Messaging·Worker call 개요와 적용 범위

Application이 Messaging call builder나 Worker call builder를 호출하면 그 call은 이
문서가 정의하는 terminator 하나로 완료된다. 이 문서는 그 terminator가 무엇을 완료로
보는지, one-way submit이 admission을 어디까지 기다리는지, request가 reply·오류·
timeout·cancellation·shutdown 중 어느 것으로 완료되는지, 그리고 그 완료를 확정하는
내부 구조를 정의한다.

이 절의 naming 규칙은 Messaging call builder와 `RunCpuWorker`·`RunIoWorker`가 반환하는
Worker call builder에 적용한다. Messaging call에는 Framework Send·Request·Publish·
Reply, [Spot](../00-foundation/02-glossary.ko.md#spot)·Actor Send·Request,
[Stream Connector](../00-foundation/02-glossary.ko.md#stream-connector) Send·Request·Wait와
HTTP request가 포함된다. 여기서 Spot은 주소와 상태를 가진 논리 instance로 실행 node가
바뀌어도 같은 ID로 접근할 수 있는 대상이며, Stream Connector는 서버 Framework의 STREAM
모델에 접속해 packet을 주고받는 client library다. Network topology·endpoint·node 연결,
Host·runtime·client 설정, handler·Channel membership·codec·security·retry 등록과 object
lifecycle builder에는 적용하지 않는다. `RelayAsync(...)`처럼 builder를 반환하지 않는 직접
method도 대상이 아니다.

## 2. Terminator별 완료 의미와 언어별 이름

Call object는 operation 종류에 맞는 terminator만 제공한다. Actor Create/GetOrCreate의
single-use, 중복 option과 terminal 재호출 오류는
[Actor 모델 §6.2](../03-spot-actor/04-actor-model.ko.md#62-create와-getorcreate-입력)가 소유한다.
언어별 interface는 이 계약의 이름과 타입을 투영한다. 다른 operation의 single-use 여부,
같은 option을 반복했을 때의 처리와 terminal 재호출 오류는 각 operation의 언어별 interface가 정의한다.

| terminator | 수락 뒤 완료 의미 | owner turn |
|---|---|---|
| one-way 비동기 terminal | 송신 측 수락 경계인 [source-local admission](../00-foundation/02-glossary.ko.md#source-local-admission)이 성공하면 반환 데이터 없이 완료하고 실패하면 예외로 완료한다 | await하지 않으면 현재 turn을 기다리게 하지 않는다 |
| 일반 비동기 terminal | Request, worker 또는 create의 application 결과가 terminal 상태가 될 때까지 기다린다 | 완료 continuation이 끝날 때까지 현재 실행 객체의 [handler turn](../00-foundation/02-glossary.ko.md#handler-turn)을 유지한다 |
| 동기 blocking 종결자 | application 결과(또는 one-way admission)까지 **호출 thread를 막는다**. runtime 실행 문맥에서는 `InvalidOperation`으로 즉시 실패한다(§4 F2-a) | application thread 전용 — runtime turn·gate를 쥐지 않는다 |
| `Yield` | Operation을 제출한 뒤 callback이 application queue에서 execution gate를 점유해 실행되는 단위인 shared [Spot turn](../00-foundation/02-glossary.ko.md#spot-turn)을 반납하고 application 결과를 기다린다 | 완료 continuation은 같은 Spot gate를 다시 얻어 새 turn에서 재개한다 |

언어별 일반 비동기 terminal 이름은 .NET `Async`, C++ `async`, Java·Node.js `submit`, Kotlin
전용 wrapper의 `await`다. 동기 blocking 종결자 이름은 binding 정책
[async-coroutine-policy §6](../../../../../../../bindings/doc/spec/async-coroutine-policy.ko.md#6-언어별-terminal-interface)을
따른다 — Java `submit_sync()`, .NET `Submit()`, C++ `submit()`(Kotlin은 추가 없이 Java 표면의
`submit_sync()`를 노출한다). **Node.js는 동기 blocking 종결자를 제공하지 않는다(§4.1).** 실제 shared
Spot gate를 반납하는 terminal만 `Yield`·`yield`라는 이름을 사용한다.

<a id="request-admitted-stage"></a>
**Core request admission을 지나는 request는 admission 단계를 함께 돌려준다.** Server runtime의 request
중 Core request admission을 지나는 것 — node·Channel·Spot·Actor request처럼 Core REQUEST로 제출되는
operation — 은 reply를 기다리는 비동기 결과를 돌려주는 terminal을 제공하고, 그 결과는 `admitted` 단계를
member로 가진다. Stream Connector·HTTP request는 Core request admission을 지나지 않으므로 이 단계가 없다.
`admitted`는 그 call의
[source-local admission](../00-foundation/02-glossary.ko.md#source-local-admission)에서 one-way 비동기
terminal과 같은 의미로 끝난다 — 성공하면 반환 데이터 없이 완료하고, admission 전에 실패하면 그 실패로
완료한다. `admitted`가 실패하면 reply도 같은 원인으로 끝난다. 두 단계는 각각 정확히 한 번 끝난다. 그래서
send와 request는 같은 admission 경계를 caller에게 준다: caller가 다음 제출을 늦추려면 이전 call의
admission을 기다린다. `admitted`는 `Backpressured` 상태를 드러내지 않는다(§5) — capacity를 기다리는 동안
완료되지 않을 뿐이다. 결과 type, 그 terminal과 member의 이름은 §16의 언어별 interface가 정한다.

**Framework가 돌려주는 비동기 완료 표현에도 [binding의 제출 간 stage 격리 규칙](../../../../../../../bindings/doc/spec/async-coroutine-policy.ko.md#submission-stage-isolation)을 적용한다.** 이 문서가 다루는 비동기 종결자가 admission 또는 application 결과를 직접 반환하거나 binding 결과를 변환해서 반환할 때, 반환 표현이나 그것이 참조하는 상태의 공유 때문에 한 호출에 가한 완료 상태 변경·취소·소비·대기 해제가 다른 호출의 완료 상태나 소비 가능성에 전파되어서는 안 된다. 이미 완료된 결과를 공유하는 경우도 같다. 정상적인 자원 회수에 따른 다른 호출의 진행은 기존 admission·lifecycle 계약을 따른다.

검증은 Framework가 실제로 노출하는 종결자의 완료 표현과 관측 결과를 사용하여, 이미 반환된 다른 호출의 결과와 이후 호출의 결과가 공유 상태 때문에 오염되지 않는지 확인한다. `Backpressured` 결과를 Framework에 노출하도록 요구하지 않는다.

**여러 application thread의 동시 제출.** 서로 다른 call은 어느 application thread에서든 동시에 제출할 수 있으며, Framework는 제출 경로에 호출 사이 공유 lock을 두지 않고 각 call을 독립적으로 완료한다(binding의 동시 send 규칙과 같다). 같은 call을 여러 thread가 동시에 terminal 제출하면 정확히 한 제출만 수락되고 나머지는 `InvalidOperation`으로 끝난다. 그 실패를 동기 예외로 내는지 실패한 완료 표현으로 내는지는 §16의 언어별 interface가 정한다.

**같은 수신 결과 객체로 동시에 recv하지 않는다.** 각 socket의 수신은 ingress owner 하나가 맡고([Messaging hot path 「4.4」](08-messaging-hot-path.ko.md#44-실행-자원-배치--수신-역할-인계)), 그 역할은 독점으로 인계되므로 Framework 안에서 같은 binding 결과 객체(`Received`·`StreamPacket` 등)로 두 recv가 겹치지 않는다. Python을 포함한 모든 언어 runtime에 같다.

격리의 책임은 그 완료 표현을 반환하는 계층에 있다. Framework queue 대기의 취소, binding operation의 caller wait 취소와 late completion 정리의 소유권은 [Cancellation과 shutdown §3](03-cancellation-and-shutdown.ko.md#3-cancellation의-경쟁-처리)을 따른다. 반환 표현의 격리를 위해 cancellation을 지원하는 pending stage의 cancellation 연결을 제거하거나, binding의 operation state·registry·재제출을 Framework에 추가하지 않는다.

**Application이 직접 완료시키는 비동기 결과와 제한 시간 관찰.** Application은 외부 사건으로 완료되는 비동기 결과를 만들고, application thread에서 그 결과를 제한 시간 동안 관찰할 수 있다.

- 완료 소스는 첫 완료 하나만 확정하며, 이후 완료 시도는 결과를 바꾸지 않는다. 결과는 성공 값 또는 실패이며, 실패의 표현(typed Framework 오류, 취소, 원래 예외)은 각 언어의 오류 계약이 정한다. 같은 완료 소스에서 얻은 결과 handle은 모두 같은 원 결과를 관찰한다. 완료 소스나 결과 handle을 파괴해도 원 결과를 완료하거나 취소하지 않는다.
- Framework가 제공하는 제한 시간 관찰은 동기 blocking 종결자와 같은 문맥 규칙을 따른다 — runtime 실행 문맥에서는 `InvalidOperation`이다. 시간이 지나면 미완료를 알릴 뿐 원 결과를 완료·취소하지 않으며, 늦은 완료는 원 결과에 남는다. 관찰 시간 초과는 operation terminal이 아니다.
- .NET·Java·Node.js는 언어 표준 타입(`TaskCompletionSource`, `CompletableFuture`, `Promise`)으로 이 능력을 제공하므로 Framework API를 따로 두지 않는다. C++은 Framework task 타입에 완료 소스와 제한 시간 관찰을 둔다. 이 완료 소스의 결과를 기다린 continuation은 완료한 thread가 아니라 await를 등록한 실행 문맥에서 재개하며, handler 안의 await는 일반 비동기 terminal처럼 그 handler turn을 유지한다. 이름과 형태는 [C++ common runtime](../languages/cpp/interfaces/01-common-runtime.ko.md)이 정하고, host 종료와의 경계는 [Cancellation과 shutdown §5.1](03-cancellation-and-shutdown.ko.md#51-application-완료-소스를-기다리는-대기의-종료)이 정한다.

`Yield`를 제공하는 실행 문맥과 call 목록은
[Handler turn과 execution gate §16](02-handler-turn-and-execution-gate.ko.md#yield-call-eligibility)이 소유한다.

`Yield`했을 때 어떤 claim을 유지하고 어떤 gate만 반납하는지는
[Handler turn과 execution gate 「3. `Yield` 시 gate와 claim」](02-handler-turn-and-execution-gate.ko.md#3-yield-시-gate와-claim)이
정의한다. Actor Join은 이 절의 terminator 대상이 아니다 — `Defer()`의 완료 경계는
[Handler turn과 execution gate 「5. Actor Join과 `Defer()` 완료 경계」](02-handler-turn-and-execution-gate.ko.md#5-actor-join과-defer-완료-경계)가
정의한다.

## 3. Worker offload

- CPU 작업과 비동기 I/O 작업은 Framework가 소유한 worker scheduler에 제출한다.
- CPU execution slot은 application CPU callback이 실제로 실행되는 동안만 점유한다.
  비동기 I/O가 operating system, transport 또는 Store completion을 기다리는 동안에는
  CPU execution slot을 점유하지 않는다.
- I/O admission과 completion bookkeeping도 bounded resource를 사용하지만, CPU worker
  queue가 가득 찼다는 이유만으로 이미 제출된 I/O completion을 오류로 바꾸지 않는다.
- CPU worker의 configured thread 수보다 많은 I/O operation이 completion을 기다릴 수 있다.
  이 개수를 Framework가 따로 제한하지 않는다 — I/O를 시작하려면 handler가 돌아야 하므로
  호출자의 동시성이 곧 상한이다.
- 이 격리 계약은 별도의 public I/O thread-count 또는 queue 설정을 요구하지 않는다.
  언어 runtime은 native async I/O, event loop 또는 completion executor로 구현할 수
  있다.
- Worker call이 계산한 application 결과 type은 유지하고, 허용된 `SpotWide`·Instance
  문맥에서는 같은 결과를 `Yield`로 기다릴 수 있다.
- Queue가 가득 차면 자리가 날 때까지 기다린다. 기다리다
  [deadline](../00-foundation/02-glossary.ko.md#deadline)을 넘기면
  [`DeadlineExceeded`](../00-foundation/02-glossary.ko.md#deadlineexceeded)로, 작업 자체가
  실패하면 `InternalFailure`로 끝난다.
- Timeout이나 cancellation 뒤 늦게 끝난 작업은 두 번째 terminal 결과를 만들지 않는다.
- Worker 호출의 timeout은 작업을 제출한 때부터 잰다. 실행 차례를 기다린 시간도 포함한다.

## 4. One-way submit — admission 경계

Send, publish, bound session send, session Actor relay와 명시적인 STREAM send·reply는
비동기 submit terminator와 §2 표의 동기 blocking 종결자를 제공하고, **nonblocking try 계열은
제공하지 않는다**. nonblocking 완료를 주는 유일한 대안은 callback인데 복잡하고 혼동을 주므로 동기
종결자는 blocking만 제공한다. 정상 완료 값은 없으며 operation family가 정의한 source-local admission
boundary가 message를 수락했다는 뜻이다. Remote handler 실행, subscriber 수신, remote Spot queue
수락 또는 application callback 완료는 기다리지 않는다.

이미 확정된 one-way 결과는 해당 언어의 완료 표현으로 직접 전달한다. Framework는 그 결과를 전달하기 위한 별도 operation이나 중간 완료 소유자를 만들지 않는다. 이 규칙은 §2의 제출 간 stage 격리와 §11의 완료 배달 규칙을 바꾸지 않는다.

<a id="41-nodejs는-동기-blocking-종결자를-제공하지-않는다"></a>
### 4.1 Node.js는 동기 blocking 종결자를 제공하지 않는다

Node.js runtime은 **단일 JS 스레드**다. 그 스레드를 막으면 framework가 완료를 배달할 방법이
없다. request의 대상 handler가 같은 process 안에 있으면 **호출자가 기다리는 응답을 호출자가
만들어야 하는 상태**가 되어 교착한다. Java·.NET·C++은 완료를 나르는 실행 문맥이 호출 thread와
분리돼 있어 이 문제가 없다(Java는 전용 platform-thread pump).

대상이 로컬인지 원격인지는 제출 시점에 항상 알 수 있는 것이 아니므로, "로컬일 때만 막는다"는
규칙도 세울 수 없다. **지킬 수 없는 약속을 표면에 두지 않는다** — Node.js framework 표면에는
동기 blocking 종결자가 없다. Node application은 비동기 종결자(`submit(...)` → `Promise`)를 사용한다.

이 결정은 framework 표면에만 적용된다. **binding Node의 `submit_sync()`는 그대로 있다**
([async-coroutine-policy §6](../../../../../../../bindings/doc/spec/async-coroutine-policy.ko.md#6-언어별-terminal-interface)) — binding은 framework runtime의 완료 배달에 의존하지 않는다.

**동기 blocking 종결자는 runtime 실행 문맥에서 부를 수 없다(F2-a).** gate 보유 여부와 무관하게 모든
runtime 실행 문맥(handler turn·Spot turn·state lane)에서 `InvalidOperation`으로 실패한다. gate를 쥔
문맥에서 blocking하면 완료를 기다려 교착하고, gate가 없는 문맥에서도 runtime 실행 자원을 완료까지 점유한다. [상태 소유와 state lane §5](06-state-ownership-and-lanes.ko.md#반환-전-완료-보장)(반환 전 완료 보장)·[handler turn §2](02-handler-turn-and-execution-gate.ko.md)과 같은 원칙으로, runtime 실행 문맥에서 동기
종결자를 부르면 `InvalidOperation`으로 즉시 실패한다. 동기 종결자의 용도는 application
thread(main·테스트·스크립트)다.

Session callback이 사용하는 transport-facing stream write(동기 `bool` 반환)는 이 절의 call이
아니며 [STREAM session](../04-session/01-stream-session.ko.md)의 transport 실행 문맥 계약을 따른다.

| Target 종류 | admission boundary |
|---|---|
| Remote target | local transport queue |
| Local target | 해당 mailbox 또는 relay queue |
| Relocation seal 중인 binding으로 가는 one-way session Actor relay | Session owner의 seal 보관소([Session과 Actor binding §8.1](../04-session/02-session-actor-binding.ko.md#81-seal-held-message와-route-전환)) |
| [Classic fanout](../00-foundation/02-glossary.ko.md#classic-fanout) — 연결·구독이 끝난 대상에게만 event를 보내는 별도 PUB/SUB 경로 — ·STREAM | 해당 socket queue |

Global Spot·Actor send는 current [Ready](../00-foundation/02-glossary.ko.md#ready) authority
resolve부터 이 source-local admission까지 기다린다.

**앞 호출이 완료되기 전에 제출한 다음 호출과의 순서는 정하지 않는다. Send와 request가 모두 같다.** 같은 Spot이나
Actor로 두 호출을 잇달아 제출해도 위치를 찾는 일은 호출마다 따로 끝나므로, 나중에 제출한 호출이 먼저 수락될 수
있다. 순서가 필요한 application은 앞 send가 정상 완료되거나 앞 request의 [`admitted`](#request-admitted-stage)가 성공한 뒤에 다음 호출을
제출한다.
[상호작용 모델 §4](../00-foundation/04-interaction-model.ko.md#4-send와-request)의
FIFO는 제출한 순서가 아니라 수락된 순서를 기준으로 한다.

```mermaid
sequenceDiagram
    participant App as Application
    participant Src as Source-local admission
    participant T as Target 종류별 queue

    App->>Src: one-way call submit
    alt Global Spot·Actor send
        Src->>Src: current Ready authority resolve
    end
    Src->>T: admission boundary(표 참고)
    alt 수락 성공
        T-->>App: 반환 데이터 없이 정상 완료
    else 수락 실패
        T-->>App: 예외로 완료(§5 오류 분류)
    end
    Note over App,T: remote handler 실행·subscriber 수신·<br/>remote queue 수락은 기다리지 않는다
```

## 5. Backpressure와 오류 분류

Local Framework capacity가 부족하면 Framework는 capacity가 회복되거나 runtime이 새
admission을 받지 않을 때까지 기다린다. Core HWM으로 binding operation이 대기하면 Core는 WRITABLE 통지를
소유하고, binding은 보관한 payload의 재제출과 operation별 completion awaitable(binding 결과 객체의
`admitted`) 완료를 소유한다. Framework는
별도 readiness callback, retry waiter 또는 binding adapter를 만들지 않으며 다음 규칙을 따른다. ClientServer의 reply만 예외다. Raw reply에는
Core의 대기 토큰이 없으므로 [ClientServer §5.4](../02-channel-transport/03-client-server-channel.ko.md#reply-wait)를 따른다.

- 송신 경로나 queue의 capacity가 일시적으로 부족한 내부 상태인
  [`Backpressured`](../00-foundation/02-glossary.ko.md#backpressured)는 public terminal result가
  아니다.
- Capacity가 먼저 확보되면 message를 정확히 한 번 제출하고 정상 완료한다.
- One-way send의 대기에는 시간 상한과 caller cancellation이 없다. 대기가 끝나는 경우는
  [§7](#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)이 정한다.
- Framework는 기다리는 줄을 따로 만들지 않는다.
- Core가 대기 토큰 없이 capacity 부족을 반환하면(예: request completion slot 포화) 기다릴 대상이 없으므로
  Framework는 그 호출을 즉시 `Unavailable`로 끝낸다.
- 어느 경우에도 `Backpressured` status를 공개하거나 나중에 message를 다시 제출하지 않는다.

| 실패 | 오류 분류 |
|---|---|
| Actor authority 없음 | `NotFound` |
| Spot authority 없음 | `NotFound` |
| Mesh 없음 | `NotFound` |
| ChannelName target 선택 실패 | [Framework API의 Channel 선택 결과](../00-foundation/06-framework-api.ko.md#channel-selection-result)를 따른다 |
| 사용할 route가 없음 | `Unavailable`. Remote request는 먼저 아래 「연결 준비 전 request」를 따른다 |
| 대기 중 route가 없어짐 | [§7](#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)을 따른다 |
| runtime이 새 admission을 받지 않음 | `ShuttingDown` |
| 같은 call의 terminal을 두 번 실행 | `InvalidOperation` |
| Binding이 one-way send를 수락하지 않음(`NOT_ADMITTED`) | `Rejected` |

Pending admission은 caller가 지정한 Node RID, global Spot·Actor ID와 session binding
token을 유지한다. 여러 MeshNode가 참여해 node와 Channel message를 주고받는 범위인
[RouteMesh](../00-foundation/02-glossary.ko.md#routemesh)의 select-one Channel은 첫 binding operation을
시작하기 직전에 같은 [ChannelName](../00-foundation/02-glossary.ko.md#channelname)의 현재 eligible
member 하나를 선택한다. Binding operation이 아직 시작되지 않은 route eligibility·
source-local admission 확인 단계에서만 다른 eligible member를 선택할 수 있다. ClientServer에는 이 단계가 없다.
채널의 `DEALER`에 바로 제출하며, 선택과 대기와 우회는 Core가 한다([ClientServer §4](../02-channel-transport/03-client-server-channel.ko.md#4-weight와-target-선택)).

RouteMesh와 RID 지정 호출에서는 binding operation이 시작되면 선택한 target이 확정되고, ClientServer에서는 Core가
message를 한 Server의 큐에 받아들일 때 확정된다. HWM 대기 뒤의 재제출과
완료는 binding이 소유하며 Framework는 용량을 이유로 target을 다시 선택하거나 binding operation을
다시 제출하지 않는다. 완료 뒤에는 자동 재제출하지 않는다. Send 대기의 종료는 [§7](#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)을 따른다. 새 select-one operation은 시작할 때 그 시점의 eligible member를 선택할 수 있다.

**연결 준비 전 request.** Remote request는 기존 규칙으로 유효한 target과 owner를 확정한 뒤, binding
operation을 시작하기 전에 아래 규칙으로 그 owner의 descriptor, 그 owner로 가는 연결과
[service admission](../02-channel-transport/05-transport-liveness.ko.md#5-ready와-장애-판정)을 확인한다. Framework가 시작하는
lifecycle request(Actor create·Join, session bind, relocation PREPARE)도 같다. 판정은 언어마다 logical request
admission 한 곳에서 한다.

- HELLO·ADMIT·REJECT는 handshake를 진행하는 제어 record이며 이 대기의 대상이 아니다. 이 규칙은 RouteMesh에
  적용한다. ClientServer request는 연결 준비를 따로 확인하지 않고 제출하며, 보낼 수 있는 Server가 생길 때까지
  Core의 대기 토큰으로 기다린다. 기다리는 동안의 deadline은 아래 [§10.1](#101-pending-entry와-deadline-인덱스)이 정한다.
  호출하는 host가 `Draining`이면 두 경로 모두 [Host relocation §15](../05-location-relocation/05-host-relocation-flow.ko.md#outgoing-calls-while-draining)를 따른다.
- 처음 대기에 들어갈 때 대상 intent의 `intent_id`와 `last_failure_id`를 기준값으로 보존한다. 기준값을 읽은 snapshot과
  변화 구독은 socket의 단일 관찰자가 같은 차례에 처리해 그 사이의 변경을 놓치지 않는다. 대기 중 대상 intent가
  없어지거나 `intent_id`가 바뀌거나 `last_failure_id`가 바뀌면 `Unavailable`로 끝낸다. 현재 snapshot에서 연결과
  service admission이 이미 회복됐어도 같다. 이 판정은 대기 중인 request를 제출할지 정하기 전에 한다. Core 행이
  아직 없어 대기를 시작한 request는 기준값을 만들지 않고, 최초 행의 출현을 intent 교체로 보지 않는다. 최초 행에
  이미 실패 이력(`last_failure_id`가 0이 아님)이 있으면 현재 상태가 회복됐어도 `Unavailable`로 끝내고, 없으면 그
  행의 식별자를 기준값으로 삼아 대기를 계속한다. 최초 행을 보기 전에는 target·descriptor·logical intent 제거와
  deadline·shutdown을 기존 소유자의 통지로 처리하며, Framework가 가짜 Core 식별자나 별도 physical intent 목록을
  만들지 않는다.
- 대상 RID의 Core 선택 route가 있고 그 route의 service admission이 끝났으면 남은 timeout으로 binding request를
  한 번 시작한다. 그 route와 무관한 다른 physical 연결의 실패는 이 route를 무효로 만들지 않으며, 이미 준비된
  route를 쓰는 새 request를 과거 실패만으로 거부하지 않는다. 이 준비 판정은 관찰자가 이미 반영한 상태를 읽는 것으로
  끝나며, 연결 상태 snapshot은 `ZLINK_POLLCONNECT`가 준비됐을 때만 읽는다. 아래 대기·기준값 처리는 준비되지 않은
  request에만 적용한다.
- Owner는 authority로 확정했으나 그 owner의 lifecycle generation과 맞는 descriptor가 아직 topology에 없으면,
  기존 discovery 갱신으로 그 descriptor가 나타나기를 아래와 같은 남은 request timeout 안에서 기다린다. 요청마다
  Store를 다시 읽는 대기를 두지 않는다. Descriptor가 나타나면 이 절의 연결 준비 판정을 이어서 하고, timeout이
  끝나면 `DeadlineExceeded`다. 기다리는 동안 authority가 바뀌면 기존 fence 규칙대로 `Unavailable`이다.
- 선택 route가 없고 대상 endpoint의 [연결 상태](../../../../../../../core/doc/spec/core/socket/README.ko.md#zlink_socket_connection_attempts_snapshot)가 `ATTEMPT_FAILED`이면
  즉시 `Unavailable`로 끝낸다. Core가 재연결하는 중이어도 기다리지 않는다.
- 연결 상태가 `CONNECTING`이거나, 유효 descriptor는 있으나 Core 연결 행이 아직 없거나, Core 연결은 있으나 선택
  route·service admission이 아직 준비 중이면 [§9](#9-request-completion--완료-경쟁과-timeout-budget)의 남은
  request timeout 안에서 기다린다. 기다리는 동안 target·descriptor·authority fence가 무효가 되거나 service가
  명시적으로 거부하면 `Unavailable`로 끝낸다. Runtime이 새 admission을 받지 않으면 `ShuttingDown`이다. Connect
  호출 자체의 동기 실패를 연결 상태 행의 실패로 바꿔 쓰지 않는다.
- Binding operation을 시작한 뒤에는 application request와 lifecycle request 모두 같은 operation을 다시
  제출하지 않는다. 연결 손실, handover, 선택 route 변경과 reply 유실은 binding의 typed 결과로 끝난다.
  Relocation relay·cutover batch와 Store authority settlement는 각 transaction 계약을 따르며 request 재시작으로
  구현하지 않는다. Instance intent request의 admission 전 stale route 거부에 따른 authority 추종은 같은 terminal entry를 유지하는 [Spot address messaging §9](../03-spot-actor/06-spot-address-messaging.ko.md#9-실패와-관측)의 절차를, 최초 request를 시작하지 못했다는 답에 따른 재선택은 [Location runtime §7.1](../05-location-relocation/01-location-runtime.ko.md#instance-first-request-refusal)을 따른다.
- One-way send의 대기는 [§7](#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)이 정하며 이 규칙을 적용하지 않는다.

## 6. Logical Multicast와 Classic fanout

[Logical Multicast](../00-foundation/02-glossary.ko.md#logical-multicast)의 동작 규칙은 다음과
같다.

- Operation을 시작할 때 target snapshot을 고정하고 각 target을 한 번씩 시도한다.
- Operation 자체를 local executor에 제출하지 못하면 worker slot을 확보하거나 runtime이 새
  admission을 받지 않을 때까지 기다린다. 이 대기에는 시간 상한이 없으며, commit 전에만 caller
  cancellation으로 끝낼 수 있다([Cancellation과 shutdown §4](03-cancellation-and-shutdown.ko.md#4-logical-multicast-cancellation)).
- Source-local 자리를 확보해 transaction이 시작되면 public
  terminal은 반환 데이터 없이 정상 완료하고 target별 제출은 내부에서 계속한다.
- 시작된 뒤 개별 target 실패는 전체 publish를 rollback하거나 exceptional completion으로
  바꾸지 않는다.
- Target별 수락·실패 결과는 public 반환값이나 publish 전용 monitoring 값으로 만들지
  않는다.
- Target이 0개여도 정상 완료한다.

[Classic fanout](../00-foundation/02-glossary.ko.md#classic-fanout)은 subscriber가 없어도 publisher
socket queue가 message를 수락하면 정상 완료한다. Subscriber 수와 수신 완료를 public
result로 만들지 않는다.

## 7. One-way send의 대기 종료와 Classic fanout send timeout

**One-way send에는 시간 상한과 caller cancellation이 없다.** 대상은 RouteMesh node·Channel, Spot,
Actor, ClientServer, bound session·session Actor relay의 send, commit된 Logical Multicast의 target별
제출, STREAM send·reply다. Route resolve처럼 binding operation을 시작하기 전
단계도 같다. Pending send는 다음 셋 가운데 하나로만 끝난다.

| 끝나는 사건 | 결과 |
|---|---|
| Capacity 회복 뒤 admission | 정상 완료 |
| 대기 중 route가 없어짐 — Core의 대상 제거([Core 대기 토큰의 종료](../../../../../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)), STREAM 연결 종료 | `Unavailable` — 제출 시점에 있던 target의 route를 잃은 것이므로 target 부재(`NotFound`)와 구분한다 |
| Socket close·runtime shutdown | `ShuttingDown` |

Framework는 send operation을 timeout이나 caller cancellation으로 종료하지 않는다. Binding operation의
cancellation은 이미 시작한 재제출을 거두지 않으므로
([Binding 비동기 실행 모델 §6](../../../../../../../bindings/doc/spec/async-execution-model.ko.md#6-caller-wait-cancellation)),
send를 시간이나 cancellation으로 끝내면 "보내지 않았다"는 결과 뒤에 message가 나갈 수 있기 때문이다.
JVM caller의 대기 취소는 [Cancellation과 shutdown §1](03-cancellation-and-shutdown.ko.md#1-협력적-cancellation)을
따른다. 전송 결과가 필요한 application은 request를 사용한다. Request의 timeout은 [§9](#9-request-completion--완료-경쟁과-timeout-budget)가 정한다.

[Classic fanout](../00-foundation/02-glossary.ko.md#classic-fanout) publish는 blocking 제출이므로
publisher socket send timeout까지 admission을 기다리고, 그때까지 수락되지 않으면
`DeadlineExceeded`로 끝난다. Publisher send timeout의 값 규칙은 다음과 같다.

- millisecond로 올림한 값이 `1..INT_MAX` 범위인 유한한 duration이어야 한다.
- 양수인 sub-millisecond 값은 1ms로 올린다.
- `0`, 음수, 무한대와 상한 초과는 늦어도 host startup에서 거부하며 유효한 기본값으로
  바꾸지 않는다.
- 값이 지정되지 않으면 1초 기본값을 선택한다.
- 설정 위치는 [Channel messaging §7](../02-channel-transport/02-channel-messaging.ko.md#7-classic-fanout과의-경계liveness-beacon-topic-예약)이 정하며,
  잘못된 값은 setter 호출에서 즉시 거부한다.

## 8. STREAM reply token

Bound session과 session Actor relay는 local relay가 수락한 뒤 발생한 remote 실패를
같은 submit의 실패로 되돌리거나 자동으로 다시 시도하지 않는다.

STREAM reply의 one-shot [reply token](../00-foundation/02-glossary.ko.md#reply-token) 규칙은
다음과 같다.

- Request sequence와 token을 call을 만들 때 보존한다.
- 유효한 첫 terminator invocation이 transport admission 시도 전에 token을
  원자적으로 claim하고 소비한다.
- 그 terminator가 실패로 완료되어도 token은 다시 사용할 수 없다.
- 같은 token에서 만든 두 call이 경쟁하면 claim에 성공한 하나만 transport admission을
  시작하고 나머지는 transport 시도 없이 exceptional completion으로 끝난다.
- Reply의 대기는 [§7](#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)을 따른다. Caller의
  request timeout은 reply wire에 전달되지 않으며 reply의 대기를 끝내지 않는다.
- 늦게 수락된 reply가 client correlation에서 일치하지 않더라도 transport admission
  결과를 request 결과로 바꾸지 않는다.

## 9. Request completion — 완료 경쟁과 timeout budget

Request는 제출 전에 최종 결과의 수신자를 준비한다. 기존 terminal 소유자가 확정한 결과는 각 codec 소유자의 값 변환을 거쳐 최종 typed 결과에 한 곳에서 전달한다. 내부 계층 사이의 변환만을 위한 별도 비동기 결과와 관찰 연결을 두지 않는다.

Public 결과가 먼저 끝나도 제출 전에 준비한 최종 수신자는 physical 결과 처리에 필요한 자원을 그 처리의 완료까지 유지한다. Admission 실패로 public 결과가 먼저 끝나는 경우에도 같다. 그 수신자는 public 결과의 완료 여부와 관계없이 전달받은 physical 실패와 그에 따른 route cache 처리를 소유한다([Routing §2.2](../03-spot-actor/08-routing.ko.md#22-최근-ready-route를-사용하는-조건)). 그 수신자에 전달된 정상 physical 응답은 public 결과의 완료 여부와 관계없이 각 codec 소유자의 변환을 한 번 거친다. 이 처리의 값이나 실패는 이미 확정된 public 결과를 바꾸거나 다시 완료하지 않으며, payload는 정확히 한 번 정리한다. 닫힌 correlation 때문에 최종 수신자에 전달되지 않는 late native reply의 처리는 [Cancellation과 shutdown §3](03-cancellation-and-shutdown.ko.md#3-cancellation의-경쟁-처리)의 소유 경계를 따른다.

Request caller는 reply, remote 오류, timeout, cancellation 또는 shutdown 가운데 먼저
확정된 결과 하나를 관찰한다. Timeout과 cancellation은 호출자의 대기를 끝내지만
원격 handler가 이미 시작한 업무를 되돌리지 않는다. Framework service operation의
late reply는 닫힌 correlation에 다시 전달하지 않는다. Binding operation의 수명과 native
completion 정리는 [Cancellation과 shutdown §3](03-cancellation-and-shutdown.ko.md#3-cancellation의-경쟁-처리)의
소유 경계를 따른다.

```mermaid
flowchart LR
    R["Request 시작"] --> W{"먼저 확정되는 결과는?"}
    W -->|reply| C1["정상 완료"]
    W -->|remote 오류| C2["예외로 완료"]
    W -->|timeout| C3["예외로 완료<br/>(원격 handler는 rollback 안 함)"]
    W -->|cancellation| C4["예외로 완료"]
    W -->|shutdown| C5["예외로 완료"]
    C1 -.->|늦게 도착한 나머지 결과| D["Public 결과 유지<br/>인도된 결과는 수신자가 처리"]
    C2 -.-> D
    C3 -.-> D
    C4 -.-> D
    C5 -.-> D
```

Request timeout은 outbound admission과 reply 대기 전체를 포함하며, global object request는
current Ready authority resolve와 handler 시간도 포함한다. Source는 앞 단계에서 사용한 시간을 뺀
잔여 시간만 다음 단계에 전달한다. 기준은 request 진입 때 monotonic clock으로 정한 절대 deadline 하나이며,
selector·operation 소유자의 turn을 기다린 시간도 이 deadline에서 차감된다. 단계마다 timeout을 새로 시작하지 않는다. Outbound admission의 시간 상한은 남은 request timeout이며
socket send timeout과 결합하지 않는다.

**Outbound admission을 기다리는 동안 timeout이나 cancellation이 먼저 확정되면 Framework는 기다리던 전송도 거둔다.** 거둔
request는 자리가 나도 전송하지 않는다. 거두지 않으면 자리가 날 때마다 caller가 이미 떠난 request가 먼저 나가고, target이 그것을
실행하느라 새 request가 밀린다. 거두는 방법은 [binding의 취소](../../../../../../../bindings/doc/spec/async-execution-model.ko.md#6-caller-wait-cancellation)이며 Framework가 재제출을 대신하지 않는다.
Caller에게 결과를 주는 것은 거두는 것이 확정된 뒤다. 거두는 것은 새 재제출이 더 시작되지 않게 된 때 확정된다. 그때 이미
시작한 재제출이 있으면 그 결과를 기다릴지는 언어의 binding이 정하며, 기다리지 않는 언어에서는 caller가 결과를 받은 뒤에 그
message가 전송될 수 있다. Core의 대기 토큰을 꺼내는 것은 기다리지 않는다.

그래도 timeout이나 cancellation이 request가 전송되지 않았다는 뜻은 아니다 — 거두는 순간 binding이 이미 시작한 재제출은
전송될 수 있고, binding이 닫힌 correlation에서 폐기한 reply는 Framework에 전달되지 않는다. Timeout·연결 실패 뒤 request의 재제출 경계는 [§5](#5-backpressure와-오류-분류)가 정의한다. §5의 연결 준비 대기는
outbound admission의 일부이며 같은 request timeout을 쓴다. Binding operation을 시작하지 않은 채 deadline이 먼저
확정되어도 `DeadlineExceeded`다.

Gate가 있는 실행 범위에서 같은 handler turn에서 보낸 request를 기다릴 때 gate를 어떻게 반납하고 재개하는지는
[Handler turn과 execution gate 「4. 같은 turn에서의 대기와 반납」](02-handler-turn-and-execution-gate.ko.md#4-같은-turn에서의-대기와-반납)이
정의한다.

Reply, timeout, cancellation과 Spot shutdown이 경쟁하면 먼저 확정된 terminal 결과
하나만 사용한다. Spot이 종료되거나 같은 Spot ID로 새 generation이 만들어지면 이전
activation의 늦은 reply를 새 Spot에 전달하지 않는다. Target 연결 종료·timeout 뒤 재제출 경계는 [§5](#5-backpressure와-오류-분류)가 정의한다.

Framework는 취소·deadline·실패 결과를 caller에게 공개하기 전에 그 request가 잡은 local admission(application
job permit·capacity 대기)과 stale route 무효화를 끝낸다. Caller가 결과를 관찰하는 시점에는 이 정리가 이미
반영되어 있다.
Target queue가 이미 수락했지만 handler가 아직 시작하지 않은 request는 caller의 취소·deadline과 관계없이
기존 FIFO 위치에서 실행한다. 보관하면서 permit을 반환했던 request는 실행 가능해질 때 기다리지 않고
다시 얻는다([Application job queue §3](04-application-job-queue-and-backpressure.ko.md#3-ordinary-ingress-permit-순서)). 원격 handler의 업무를
되돌리지 않는 규칙과 같다. Host가 실행권을 확인하느라 보류한 request만 예외다. 다시 열릴 때 deadline이 이미 지났으면
[Location runtime §5](../05-location-relocation/01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용)에 따라 실행하지 않는다.

## 10. Operation identity와 완료 자리 (구현)

최종 typed 결과의 전달 구조는 [§9](#9-request-completion--완료-경쟁과-timeout-budget)를 따른다.

호출마다 완료 자리를 하나 두고, 여러 경로가 그 자리를 두고 경쟁한다. 차지한 경로만
caller의 대기를 푼다. 진 경로는 아무것도 하지 않는다.

```mermaid
flowchart LR
    R["응답 도착"] --> S["완료 자리<br/>(하나)"]
    T["timeout"] --> S
    C["취소"] --> S
    D["종료"] --> S
    X["연결 끊김"] --> S
    S --> W["차지한 경로 하나만<br/>caller를 완료시킨다"]
```

**진행 중 호출 표에서 항목을 atomic하게 꺼내는 연산을 완료 경쟁 지점으로 사용한다.**
응답, timeout, 취소와 종료 경로가 같은 항목을 꺼내려고 시도한다. 꺼내기에 성공한
경로만 완료 권한을 얻고, 나머지 경로는 이미 완료됐음을 확인하고 끝난다. 이 연산은
완료 권한 확정과 진행 중 호출 정리를 함께 수행하므로 별도 완료 표시나 두 번째 자리
예약이 필요하지 않다. 모든 완료 경로가 같은 방식을 사용해야 새 경로를 추가해도 경쟁
규칙이 달라지지 않는다.

이 경쟁은 완료가 나중에 도착하는 operation에만 있다. Binding send의 admission 결과는
[§15](#15-binding-send-terminal-소비-구현)대로 확정한다. 즉시 admission된 send는 그 결과로
완료하며 진행 중 호출 표에 항목을 만들지 않는다. 그 send에는 경쟁할 다른 완료 경로가
없다 — one-way send에는 timeout·취소 입력이 없고(§7), 이미 확정된 결과는 종료로 바뀌지
않는다. `BACKPRESSURED`로 나중의 admission을 기다리는 send와, 바로 수락된 ClientServer request([§10.1](#101-pending-entry와-deadline-인덱스))를 뺀 모든 request는 항목을
등록하고 위의 꺼내기로 완료 권한을 확정한다. 어느 경우든 caller continuation은
[§11](#11-완료-callback의-execution-turn-구현)의 새 execution turn 조건을 따른다.

Service wire의 request는 서로 다른 두 값을 함께 보존한다. 둘 다 Framework 내부
값이며 application에는 노출하지 않는다.

| 값 | 형식 | 맡는 일 |
|---|---|---|
| `OperationId` | `{ high: u64, low: u64 }` | operation 하나의 terminal deduplication identity다. Relocation과 reply relay를 거쳐도 같은 값을 유지한다 |
| `ReplyRouteId` | non-zero `u64` | terminal reply를 source lifecycle 안의 대기 항목과 연결한다. Operation identity를 대신하지 않는다 |

Terminal 결과가 필요한 operation의 `OperationId`는 두 word가 모두 0일 수 없다.

Registry와 durable completion record는 두 word 전체를 보존한다. `low` word만
key로 사용하면 서로 다른 operation을 같은 항목으로 판단할 수 있다.

`ReplyRouteId`도
source owner lifecycle 안에서 대기 중인 request 사이에 중복할 수 없지만, 이 값만으로
relocation 이후의 terminal deduplication을 판단하지 않는다.

**보내는 runtime은 `OperationId`·`ReplyRouteId`를 먼저 만들고 pending completion
entry·완료 callback을 전달하는 [completion dispatcher](../00-foundation/02-glossary.ko.md#completion-dispatcher)의 자리·reply 경로를 등록한 다음에만 transport에 submit한다.** 같은
process 즉시 응답이어도 등록보다 reply가 먼저 처리되지 않아야, 먼저 도착한 응답을
위한 별도 보관 map과 그 map을 pending table과 교차 확인하는 경쟁 처리가 필요 없기
때문이다. Wire request는 두 값을 각각의 field로 보존하며 한 값을 다른 값의 별칭으로
사용하지 않는다.

```mermaid
sequenceDiagram
    participant S as Source runtime
    participant P as Completion · reply-route registry
    participant T as Transport
    S->>S: OperationId와 ReplyRouteId를 만든다
    S->>P: full OperationId와 reply route, dispatcher 자리를 등록한다
    S->>T: 등록이 끝난 request를 submit한다
    T-->>P: terminal reply가 도착한다
    P->>P: 등록한 entry를 atomic하게 꺼낸다
    P-->>S: 새 execution turn에 completion을 전달한다
```

<a id="101-pending-entry와-deadline-인덱스"></a>
### 10.1 Pending entry와 deadline 인덱스

**Framework logical request 하나에 pending entry는 하나다.** Reply, remote 오류, timeout, caller
cancellation과 shutdown은 모두 이 entry 하나의 원자적 꺼내기로 terminal 권한을 경쟁한다. Typed caller
수신자는 이 entry의 dispatcher 자리에 등록한다. Caller 대기를 끝내는 바깥 자리와 Framework 안의 두 번째
pending을 따로 두고 각각 취소하지 않는다. Caller 대기가 끝난 뒤의 native operation과 late reply 관찰은
binding 계약을 따르며, 그것을 위해 Framework pending을 deadline까지 남기지 않는다.

**Deadline은 entry의 값이다.** Request마다 timer 객체(timer callback, timeout task, 자기 deadline을 가진
cancellation source)를 만들지 않는다. Route resolve, readiness 대기, admission(HWM) 대기도 같다 — 같은
절대 deadline([§9](#9-request-completion--완료-경쟁과-timeout-budget))을 entry에서 읽고, 만료는 operation 소유자의
deadline 인덱스가 확정한다.

**ClientServer request는 보낸 뒤의 시간을 Core가 잰다.** Binding이 제출을 바로 수락하면(`OK`) 남은 시간을 넘겨받은
Core의 request timeout 하나가 만료를 정하고, reply·timeout·연결 끊김 가운데 무엇이 먼저인지도 Core와 binding이
한 번만 정한다. Framework는 이 request를 pending entry나 deadline 인덱스에 등록하지 않는다. `BACKPRESSURED`로
기다리는 동안에는 Core의 시간이 흐르지 않고, 그 뒤의 재제출에도 binding이 처음 받은 timeout을 그대로 쓴다. 그래서
이때는 entry를 등록해 request가 끝날 때까지 두고, 원래의 절대 deadline이 지나면 기다리던 전송을 거둔 뒤에 caller의 대기를
끝낸다([§9](#9-request-completion--완료-경쟁과-timeout-budget)).
Caller cancellation은 binding의 취소를 쓴다. Core request 하나로 끝나고 relocation을 거치지 않아서 이 절의
나머지 규칙이 지키려는 것(`OperationId`로 여러 경로의 결과를 하나로 모으기)이 필요 없기 때문이다.

**Entry를 소유할 mesh를 authority에서 알아내야 하는 호출은 mesh가 정해진 뒤 entry를 만들 수 있다.** 그 전의 authority
조회와 대기도 request 진입 때 정한 같은 절대 deadline의 잔여 시간 안에서 끝낸다. 이 구간에는 entry가 없으므로 그
deadline을 가진 취소 수단 하나를 요청 단위로 써도 되며, entry를 만든 뒤에는 쓰지 않는다.

상태는 둘로 나뉜다.

| 상태 | 분류 | 소유와 규칙 |
|---|---|---|
| terminal 권한 표 | C1 — 원자적 꺼내기만 한다 | 완료 알림을 받은 자리에서 꺼내고 그 자리에서 pending에서 사라진다. 소유 turn으로 왕복하지 않는다. Request가 pending인지는 이 표만으로 판정한다. |
| deadline 인덱스와 방문 cursor | C2 — operation 소유자의 state lane | 만료 후보를 찾는 방문용 참조다. Terminal 권한을 갖지 않으며, 인덱스에 남아 있다는 사실로 pending을 판정하지 않는다. 등록과 close 수락은 terminal 권한 표와 함께 operation 소유자가 직렬화한다. |

두 표는 서로 다른 컴포넌트이며 [상태 소유와 state lane 「4」](06-state-ownership-and-lanes.ko.md#4-상태-분류와-판별-기준)의 "C2가 이긴다"는
한 컴포넌트 안의 규칙이다. 같은 완료 사실을 completed flag로 한 번 더 저장하지 않는다.

**완료된 entry의 인덱스 참조는 다음 관리 방문에서 정리한다.** 완료된 entry는 원래 deadline이나 남은
회전을 기다리지 않고, 완료 시점부터 인덱스 한 회전 안에 그 자리의 방문 대상이 된다(기본 인덱스는 1 ms
slot 256개, 한 회전 256 ms). 시간 예산 안에 방문을 끝내지 못하면 cursor를 유지하고 다음 관리 turn에서
잇는다. 인덱스 정리만을 위해 완료마다 소유 turn이나 별도 queue를 만들지 않는다. Dispatcher 자리는 결과를 caller에게 넘기기 직전까지 유지한다. Callback이
반환한 뒤 인덱스에 남은 참조는 caller continuation·결과 payload·cancellation callback을
붙잡지 않는다. 즉시 인덱스에서 지우는 구현도 이 규칙을 만족한다.

**다음 관리 방문 시각은 인덱스 하나가 정한다.** 직전 관리 방문의 기준 시각을 L, 한 회전 길이를 R이라
한다. 다음 방문은 인덱스에 남은 미완료 entry 가운데 절대 deadline이 L+R 이하인 항목의 가장 이른 deadline과
L+R 가운데 이른 시각이며, 후보가 없으면 L+R이다. 이미 예약한 방문은 인덱스가 비어도 취소하지 않는다.
방문했을 때 인덱스에 entry가 하나도 없으면 다음 방문을 예약하지 않고, 다음 등록이 방문을 예약한다. 후보는 slot에 저장된 rounds가 아니라 이 절대 시간창으로
판정하고, 건너뛴 시간의 cursor·rounds 진행을 반영한다 — 남은 회전이 있는 entry만 있는 slot마다 방문하면
owner turn이 request 수와 시간에 비례해 생긴다. 단일 표를 순회하는 구현은 실제 가장 이른 deadline보다 늦지
않은 하한과 L+R 가운데 이른 시각을 반환한다. 가장 이른 deadline을 위한 두 번째 인덱스는 deadline 인덱스
객체의 안팎 어디에도 두지 않으며, 다음 방문은 같은 인덱스의 entry·slot과 방문 cursor에서 계산한다. 더 이른 방문이 생기면 기존 대기를 깨워 앞당기고, 이미 도래한 방문을 고정 하한으로
미루지 않는다. 관리 작업은 이 시각에만 소유자 turn을 쓰며, request 수에 비례한 관리 turn을 만들지 않는다.
I0 대기 상한의 합성은 [Messaging hot path 「4.2」](08-messaging-hot-path.ko.md#42-수신-회전별-관리-작업)가 정한다.

**인덱스의 양자화는 deadline보다 먼저 timeout을 확정하지 않는다.** 관리 방문이 늦어 reply와 timeout이
경쟁하면 terminal 권한 표에서 먼저 꺼낸 쪽이 결과다. Reply마다 시계를 다시 읽어 두 번째 만료 판정을
하지 않는다.

## 11. 완료 callback의 execution turn (구현)

**완료를 확정할 때 잡은 잠금 안에서 application callback을 실행하지 않는다.**
Callback이 다시 runtime을 호출할 때 같은 잠금을 요구하면 교착이 되기 때문이다.
Timer 취소와 payload 정리도 그 바깥에서 한다.

잠금을 놓은 직후 같은 호출 stack에서 callback을 바로 실행하는 것만으로는 충분하지
않다. 그렇게 하면 transport의 응답 처리나 timeout 처리가 끝나기 전에 application
code가 runtime에 다시 진입할 수 있다. 완료 callback은 process가 공유하는 completion
dispatcher에 넣고, 아래에서 정한 새 execution turn 조건에 따라 실행한다.

순서는 이렇다.

1. 완료 권한을 확정한다.
2. 잠금을 놓는다.
3. callback을 dispatcher에 넣는다.
4. 새 execution turn에서 callback을 실행한다.

**새 execution turn은 다른 thread를 뜻하지 않는다.** 같은 실행 자원에서 callback을 실행할 때는 완료
확정·게시 처리의 호출 stack과 lane-current scope가 반환된 뒤 다음 turn에서 시작한다. 다른 실행 자원에서
실행할 때는 완료 판정의 잠금과 lane-current scope를 callback에 넘기지 않고 독립된 turn에서 시작하며,
다른 자원의 상위 호출 stack 전체가 반환됐다는 전역 순서까지 요구하지 않는다. 그 turn을 어느 실행 자원이
실행하는지는 [Messaging hot path 「4.4」](08-messaging-hot-path.ko.md#44-실행-자원-배치--수신-역할-인계)가
정한다.

**대기를 어디서 시작했는지는 이 조건을 바꾸지 않는다.** Application thread처럼 runtime 실행 문맥 밖에서
시작해 돌아갈 lane이 없어도, Framework가 전달하는 완료 callback과 비동기 재개는 위 새 execution turn 조건과
Messaging hot path 「4.4」의 실행 자원 배치를 따른다.

**Python의 asyncio 완료 표현.** Python runtime은 비동기 종결자를 제출한 coroutine의 **그 시점 running event loop**에서 `asyncio.Future`를 만든다(runtime 시작 때 잡아 둔 loop를 쓰지 않는다). 완료는 그 loop에 thread-safe 진입점(`call_soon_threadsafe`)으로 게시해 새 execution turn에서 정하며, 완료를 정하는 thread가 그 loop의 thread여도 inline으로 완료하지 않는다. 그 event loop thread에서 동기 blocking 종결자를 부르면 Framework 완료를 같은 loop로 배달해야 해서 교착하므로 `InvalidOperation`으로 실패한다(§4.1의 Node.js와 같은 이유).

내부 결과의 값 변환과 자원 정리는 application callback 배달이 아니다. Framework가 배달하는 callback과 suspended continuation은 결과의 즉시 확정 여부와 관계없이 이 절의 새 execution turn을 따른다. 언어 완료 표현의 이미 완료된 값을 직접 소비하거나 의존 작업을 직접 등록하는 동작은 해당 언어 API 계약을 따른다. 동기 blocking 대기가 반환하는 thread도 해당 언어 API 계약을 따른다. 다만 공개 API가 돌려주는 언어 완료 표현(Request·Send의 결과와 Actor·Spot의 Create·GetOrCreate·Destroy 같은 lifecycle 결과를 모두 포함한다)을 Framework가 완료하는 일은 이 절의 새 execution turn에서 한다. Store·transport 응답을 처리하는 호출 stack이나 그 client의 I/O thread에서 직접 완료하지 않는다. 그래서 응용이 그 표현에 직접 등록한 의존 작업도 infrastructure 실행 자원을 붙잡지 않는다.

**완료 callback을 dispatcher에 넣는 일은 실패하지 않는다.** Dispatcher에 상한이 없기
때문이다. 자리가 없다는 이유로 request를 거부하거나, 이미 수락한 호출의 완료를 버리는
길은 없다.

Dispatcher에서 기다리거나 실행 중인 callback 수는 진행 중인 호출 수를 넘지 않는다. §10이
정한 대로 호출 하나가 완료 자리 하나를 쓰기 때문이다.

진행 중인 호출 수는 Framework가 따로 세지 않는다. 그 수를 제한하는 것은 Core다. Core는
socket마다 completion 자리를 정해 두고, 그 자리가 다 차면 새 호출을 접수하지 않고
대기 토큰 없이 `ZLINK_SUBMIT_BACKPRESSURED`로 알린다([Core socket 계약](../../../../../../../core/doc/spec/core/socket/README.ko.md)).
기다릴 대상이 없으므로 그 호출은 [§5](#5-backpressure와-오류-분류)의 분류대로 끝난다.
상대 host에 일이 쌓였을 때도 같다 — 상대의 `PAUSED`가 이쪽 send를 멈추고, Core와 binding이
보낼 자리를 기다린다([§6](04-application-job-queue-and-backpressure.ko.md#6-pressure-상태와-socket-제어),
[§7](04-application-job-queue-and-backpressure.ko.md#7-send-completion과의-합성)).

이 수는 이 host가 **보낸** 호출을 센다. Framework pressure는 이 host가 **받아서** handler를
기다리는 일을 센다. 둘은 세는 것이 다르므로 하나로 합치지 않는다([§1](04-application-job-queue-and-backpressure.ko.md#1-두-독립된-capacity-authority)).

Dispatcher는
callback마다 thread를 만들지 않으며, shutdown에서는 이미 수락한 callback을 모두 실행한 뒤
종료한다.

**Host 종료의 완료는 수락한 호출의 결과가 모두 정해졌다는 뜻이며, 그 결과를 받은 application 코드가 반환했다는 뜻이 아니다.** 그 코드가 host를 닫을 수 있어서, 반환을 기다리면 종료가 자기 자신을 기다린다. 완료 callback 안에서 동기로 host를 닫는 호출은 멈추지 않는다. 종료를 끝내거나, 그 문맥에서 닫기를 허용하지 않는 언어에서는 바로 실패한다. 언어별 문서가 callback의 반환까지 기다린다고 정한 곳은 그 계약을 따른다.

한 callback의 exception은 뒤
callback의 실행을 막지 않는다.

## 12. 수락 후에는 다시 보내지 않는다

전송 수락 뒤 재제출 경계는 [§5](#5-backpressure와-오류-분류)가 정의한다.
Application이 새 호출을 시작할 때는 중복 실행 가능성을 판단한다.

## 13. 응답을 기다리지 않는 호출의 완료 지점

응답을 기다리지 않는 호출의 완료 경계는 [§4](#4-one-way-submit--admission-경계)가 정의한다.
이 제품에서 local acceptance와 transport acceptance는 socket 송신 queue의 같은 수락 사건이다. 문서와 코드 주석에서는 이 사건을 `send acceptance`라고 부른다.

## 14. 실패를 문자열로 분류하지 않는다 (구현)

완료 경로는 취소·시간 초과·종료를 구분해야 한다. 이 구분이 caller가 받는 결과를
정한다.

오류 메시지 문자열에 정규식을 걸어 취소를 판정하면 메시지 표현이 바뀔 때 분류도
조용히 바뀐다. 반대로 "cancel"이 들어간 업무 오류는 취소로 잘못 분류되어 삼켜진다.

**실패는 타입이나 전용 값으로 분류한다.** 메시지 문자열은 사람이 읽는 용도이며
분기 조건이 아니다. 오류 kind 값 자체는
[Framework 오류 모델](../00-foundation/07-framework-error-model.ko.md)이 소유하며
이 문서는 그 값을 어떤 완료 경로가 골라야 하는지만 정의한다.

## 15. Binding send terminal 소비 (구현)

Framework runtime이 binding의 HWM-managed send 계열(PAIR send, routed send,
`Received.send()`)을 소비할 때는 **async terminal**(C++ `async()`, .NET `Async()`,
그 외 `submit()`)의 **결과 객체**를 사용한다(F1). 종결자가 돌려준 `result`로 즉시 판정하고,
`result == BACKPRESSURED`일 때만 `admitted`를 기다렸다가 재개하며, request는 `reply`를 소비한다.
이렇게 해서 "HWM에 걸렸을 때만 기다린다"를 정확히 구현한다 — 지금까지는 stage 하나로 admission과
reply를 구분할 수 없어 [3단계 backpressure](04-application-job-queue-and-backpressure.ko.md) 대기가 정확하지
않았다. framework 공개 terminal은 binding의 `result`를 노출하지 않는다(§5, `Backpressured`는 public
result가 아니다). One-way terminal의 완료와 messaging request의 공개 `admitted` 단계([§2](#request-admitted-stage))는
이 소비가 admission에서 끝날 때 일어난다. Core send-completion 통지가 완료를
구동하므로 framework는 별도 executor나 offload로 감싸지 않는다. Binding terminal의 이름·반환
타입·결과 객체 계약 자체는
[바인딩 routed 전송 계약과 비동기 완료 표면 정책](../../../../../../../bindings/doc/spec/async-coroutine-policy.ko.md)이
소유한다 — 이 절은 framework의 소비 규칙만 소유한다.

binding의 **동기 blocking 종결자**(§2·§4)는 application thread 전용 공개 표면이다. 공개 동기 계약의
구현([상태 소유와 state lane §5](06-state-ownership-and-lanes.ko.md#반환-전-완료-보장)가 유지를 요구하는
반환 전 완료 보장)에서 HWM 포화 시의 대기는 그 공개 계약의 관측 가능한 특성이며 위반이 아니다.
즉시 backpressure를 sync `DONTWAIT` terminal로 관찰하던 경로는 없앤다 — admission 결과는 async
terminal 결과 객체의 `result`로 받는다.

Publish는 HWM-free이고 동기 terminal을 사용한다. Raw reply는 peer topology에 따라 다르다.
RouteMesh ROUTER-ROUTER reply는 별도 [Completion connection](../00-foundation/02-glossary.ko.md#completion-connection)에서 HWM-free다. ClientServer
ROUTER가 Client DEALER로 보내는 raw reply는 single Application connection의 HWM·PAUSED와
`SNDTIMEO` admission을 적용하므로 `BACKPRESSURED`로 끝날 수 있다. Framework가 그 reply를 다시 내는 방법은
[ClientServer §5.4](../02-channel-transport/03-client-server-channel.ko.md#reply-wait)가 정한다. 두 경우의 동기 one-shot
terminal은 binding 스펙이 소유한다. Raw reply가 Framework completion queue에 들어간 뒤
Application Job Queue permit을 우회하는 규칙과 first-terminal 규칙은 그대로 적용한다.

### Framework typed Session reply

Framework의 typed Session reply는 raw binding reply를 async 종결자로 바꾼 표면이
아니다. Framework runtime이 typed serialization과 request별 one-shot reply token을
소유하며, 종결자는 token을 원자적으로 claim한 뒤 source-local admission까지
기다린다. 같은 token의 두 번째 reply는 transport를 시도하지 않고 exceptional
completion으로 끝난다. Token claim 규칙은 [§8](#8-stream-reply-token)이 소유한다.

| Framework 언어 | Typed Session reply terminal | 완료 표현 |
|---|---|---|
| C++ | `.reply_packet(...).async()` | `co_await` 가능한 Framework task |
| .NET | `.Reply(...).Async(ct)` | `ValueTask` |
| Java | `.reply(...).submit()` | `CompletionStage<Void>` |
| Kotlin | `.reply(...).await()` | suspending `Unit` |
| Node | `.reply(...).submit(signal?)` | `Promise<void>` |

`submit` 이름을 사용하는 언어에서도 반환 타입과 소유 계층으로 raw binding
reply(동기 one-shot)와 구분한다.

## 16. 언어별 표현

공통 계약은 특정 async type 이름을 강제하지 않는다. 완료 순서, cancellation과 오류
의미는 이 문서가 소유하며, 각 언어의 정확한 반환 type과 오류 표현은 다음 언어별
interface가 소유한다.

| 언어 | 일반 비동기 완료 | 동기 blocking | Spot turn 반납 | 언어별 interface owner |
|---|---|---|---|---|
| .NET | `Async(...)` | `Submit(...)` | `Yield(...)` | [언어별 interface 목차](../languages/dotnet/interfaces/README.ko.md) |
| Java | `submit(...)` | `submit_sync(...)` | `yield(...)` | [Channel messaging](../languages/java/interfaces/channel-messaging.ko.md) |
| Kotlin | 전용 call wrapper의 suspending `await()`를 사용한다 | Java 표면의 `submit_sync(...)` | 전용 wrapper의 `yield()` | [Channel messaging](../languages/kotlin/interfaces/channel-messaging.ko.md) |
| Node.js | `submit(...)` | **제공하지 않는다(§4.1)** | `yield(...)` | [인터페이스 목차](../languages/node/interfaces/README.ko.md) |
| C++ | `async(...)` | `submit(...)` | `yield(...)` | [framework 인터페이스](../languages/cpp/interfaces/README.ko.md) |

동기 blocking 종결자는 runtime 실행 문맥에서 `InvalidOperation`으로 실패한다(§4 F2-a).

각 언어별 interface는 terminator별 return type, cancellation 인자, callback 또는
coroutine 표현을 고정한다. 언어 표준 표현이 달라도 같은 operation의 완료 시점,
ordering과 오류 분류는 달라지지 않는다.

C++ `task_t`는 호출할 때 operation을 시작하므로 `async()`를 결과 사용 여부에 따라
다음과 같이 사용할 수 있다. 아래 두 줄은 서로 다른 single-use call을 보여 준다.

```cpp
sendCall.async();                      // 결과 없이 operation만 시작한다.
auto reply = co_await requestCall.async(); // 비동기 application reply를 기다린다.
```

반환형만 다른 overload는 만들지 않는다. C++ Messaging call wrapper는 비동기 `async()`와
동기 blocking `submit()`을 함께 제공한다(두 종결자는 이름이 다르므로 overload가 아니다). `submit()`은
application thread 전용이며 runtime 실행 문맥에서는 `InvalidOperation`으로 실패한다(§4 F2-a).
Callback overload는 parameter list가 다르므로 `submit(callback)`으로 제공할 수 있다.

## 17. 검증 요구

공개 표면(각 언어의 terminator return type, 반환된 오류 kind, one-way submit의
정상·예외 완료, request의 reply·오류·timeout·cancellation·shutdown 완료, STREAM
reply token의 claim 결과)만으로 다음을 확인한다. 각 항목은 test 하나로 이어진다.
내부 구조로만 확인할 수 있는 조건(완료 확정 방식이 runtime 안에서 하나라는 것,
dispatcher 자리 등록 시점)은 §10·§11이 규칙과 함께 소유하며 여기 적지 않는다.

**Submit과 admission**

- One-way 완료와 실패는 [§4](#4-one-way-submit--admission-경계)와 [§5](#5-backpressure와-오류-분류)를 확인한다.
- Local capacity가 부족하거나 대기 토큰을 받은 send는 시간이 지나도 시간을 이유로 끝나지 않으며,
  capacity가 회복되면 정확히 한 번 제출되어 정상 완료한다. 대기 중 대상 제거와 runtime 종료는
  [§7](#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)의 결과로 끝난다. 토큰 없는 거절은
  [§5](#5-backpressure와-오류-분류)대로 `Unavailable`로 끝난다.
- Logical Multicast는 target이 0개여도 반환 데이터 없이 정상 완료하고, 시작 뒤
  개별 target 실패는 public 반환값을 바꾸지 않는다.
- Subscriber가 없는 Classic fanout의 완료는 [§6](#6-logical-multicast와-classic-fanout)의 publish 규칙을 확인한다.

**Send timeout과 reply token**

- Classic fanout publisher send timeout에 `0`, 음수, 무한대 또는 상한 초과 값을 설정하면 host
  startup 또는 setter 호출에서 거부된다.
- 같은 STREAM reply token에서 만든 두 call이 동시에 제출되면 하나만 transport
  admission을 시작하고 나머지는 transport 시도 없이 exceptional completion으로
  끝난다.

**Request completion**

- Reply, remote 오류, timeout, cancellation, shutdown 가운데 먼저 확정된 결과
  하나로 request가 완료되고, 나머지 결과는 caller에 전달되지 않는다.
- Spot이 종료되거나 새 generation이 만들어진 뒤 도착한 이전 activation의 reply는
  새 Spot에 전달되지 않는다.
- Timeout·연결 실패 뒤 재제출은 [§5](#5-backpressure와-오류-분류)의 경계를 확인한다.
- ClientServer DEALER-ROUTER에서 앞선 one-way DATA나 PAUSED·HWM 때문에 reply가 늦어 configured
  request timeout이 먼저 확정되면 timeout 하나로 완료하고 late reply는 caller를 다시 완료시키지 않는다.
- RouteMesh ROUTER-ROUTER에서 Application Job Queue가 PAUSED여도 이미 시작한 request의 raw reply는
  별도 Completion connection으로 진행할 수 있다.

**Raw reply admission**

- DEALER peer로 보내는 raw reply는 single Application connection의 HWM·PAUSED와 `SNDTIMEO`를
  적용해 `BACKPRESSURED`가 될 수 있다.
- ROUTER peer로 보내는 raw reply는 별도 Completion connection의 HWM-free admission을 유지한다.

**Completion 확정과 재전송 금지**

- 같은 operation에 대해 응답·timeout·취소·종료가 동시에 발생해도 caller는 정확히
  한 번만 완료된다.
Binding cancellation 관찰은
[Binding 비동기 실행 모델 §7](../../../../../../../bindings/doc/spec/async-execution-model.ko.md#7-구현-및-contract-test-검증-요구)을 참조한다.

- 완료 callback은 확정 시점의 호출 stack이 아니라 새 execution turn에서 실행된다.
- 각 request는 답·오류·timeout·취소·종료 가운데 하나로 끝난다. Core completion 자리 포화는
  [§5](#5-backpressure와-오류-분류)대로 `Unavailable`로 끝난다.
- 전송 수락 뒤 연결 단절의 재제출은 [§5](#5-backpressure와-오류-분류)의 경계를 확인한다.
- 취소·시간 초과·종료로 완료된 결과는 오류 메시지 문자열이 아니라 별도 타입이나
  값으로 구분된다.
- 완료 callback 안에서 동기로 host를 닫으면 종료가 끝나거나 바로 실패하며, 멈추지 않는다.

---

[Execution 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [다음: 02. Handler turn과 execution gate](02-handler-turn-and-execution-gate.ko.md)

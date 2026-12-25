# 비동기 실행 모델과 완료 표면 용어

> 이 문서는 binding 스펙 전반에서 사용하는 동기·비동기, blocking·non-blocking,
> 실행 환경, awaitable과 완료 진행의 뜻을 정의한다. 언어별 public signature는 각 binding
> 스펙과 [비동기 완료 표면 정책](async-coroutine-policy.ko.md)이 소유한다.

## 1. 완료와 실행 환경의 축

API가 결과를 돌려주는 시점과 그 API를 실행하는 환경은 서로 다른 판단이다.

| 축 | 질문 | 값 |
|---|---|---|
| 완료 시점 | 호출이 최종 결과를 언제 돌려주는가 | 동기 또는 비동기 |
| 대기 방식 | 진행할 수 없을 때 호출 thread가 멈추는가 | blocking 또는 non-blocking |
| 실행 환경 | 대기와 continuation을 무엇이 처리하는가 | OS thread, 가상 thread·goroutine, coroutine, event loop |

동기 terminal은 호출이 반환될 때 최종 결과가 정해진다. 비동기 terminal은 awaitable을 먼저
반환하고 결과를 나중에 정한다. Blocking 호출은 진행할 수 있을 때까지 호출 thread를
기다리게 하고, non-blocking 호출은 기다리지 않는다.

고수준 send·request의 awaitable terminal은 native `DONTWAIT` 제출과 completion drain을
사용한다. Blocking send·request terminal은 native `NONE`을 사용한다. Go의
`Submit(context.Context)`는 public terminal 하나만 제공하지만, 내부에서는 native
`DONTWAIT` 제출 뒤 completion을 기다린다. Publish의 `DONTWAIT` 선택은 lossy/NODROP 계약의
일부이므로 send·request의 완료 모델과 구분한다.

## 2. 실행 환경

실행 환경은 public terminal의 완료 의미를 바꾸지 않는다. 같은 awaitable도 언어에 따라
다른 실행 환경에서 소비한다.

| 실행 환경 | 대기를 처리하는 방법 | 대표 binding |
|---|---|---|
| OS thread | kernel이 thread를 기다리게 한다 | C, C++ blocking terminal, Java platform thread |
| 가상 thread·goroutine | 언어 runtime이 가벼운 실행 단위를 기다리게 한다 | Java virtual thread, Go |
| coroutine | 함수가 suspend되고 continuation으로 재개된다 | C++, Kotlin, Python, Rust |
| event loop | Promise나 coroutine continuation을 queue에서 실행한다 | Node, Python asyncio |

가상 thread나 goroutine에서 blocking API를 호출해도 그 API 자체는 동기 호출이다. 반대로
awaitable을 OS thread에서 기다려도 public terminal은 비동기다. `coroutine`은 실제 coroutine
기능을 가리킬 때만 사용하고, 모든 비동기 실행 방식을 대표하는 말로 사용하지 않는다.

## 3. Awaitable과 동기 결과

Operation을 끝내고 결과 또는 완료 handle을 반환하는 method를 terminal이라고 부른다.
Awaitable은 비동기 완료를 담는 언어별 값을 함께 가리키는 문서 용어다.

| Binding | Awaitable 또는 완료 대기 형태 |
|---|---|
| C++ | `async_result_t<T>` |
| .NET | `Task` |
| Java/Kotlin | `CompletionStage<T>`; Kotlin은 Java 계약을 사용한다 |
| Node | `Promise<T>` |
| Python | `Awaitable[T]` |
| Rust | `Future<Output = T>` |
| Go | `Submit(context.Context)`는 즉시 결과 객체를 돌려주고, `Admitted(ctx)`·`Reply(ctx)`를 실행하는 goroutine이 internal completion을 기다린다 |

동기 terminal의 반환값은 awaitable이 아니다. `void`, collection, `Result`, `error` 또는
언어별 exception으로 호출 안에서 결정한 결과를 전달한다.

## 4. Poller와 completion drain

C의 raw readiness, `zlink_completion_recv()`와 record 수명은
[Core completion pull과 ownership](../../../core/doc/spec/core/socket/README.ko.md#completion-pull과-ownership)이
소유한다.

- **고수준 바인딩은 socket마다 completion을 읽어 언어 terminal로 전달하는 completion owner를
  하나만 두며, 그 owner는 public poller에 `PollCompletion`으로 등록해 `wait()`를 구동하는
  주체뿐이다.** 같은 queue의 record를 두 주체가 소비하지 않도록 하기 위해서다. 등록하면 그
  poller의 `wait()` 구동이 owner가 된다. 이 owner는 thread 하나에 묶이지 않는다 — 현재 `wait()`와
  drain이 반환된 뒤 다른 실행 자원이 같은 poller의 다음 `wait()`를 구동할 수 있으며, 이전 자원과
  동시에 구동하지 않는다. 등록과 socket 수명은 실행 자원이 바뀌어도 끝나지 않는다. 등록을 제거하거나 completion bit를 빼면 owner가 없는
  상태가 된다. **바인딩은 runtime(백그라운드) owner나 자동 completion drain thread를 두지 않는다**
  — completion은 오직 caller가 구동하는 poller의 `wait()`(비동기 terminal) 또는 blocking
  terminal 자신의 in-line drain(아래)으로만 진행한다.
- **비동기 completion-backed terminal(`admitted`·REQUEST `reply`)은 소켓이 `PollCompletion`
  owner를 가지고 그 `wait()`가 구동될 때만 진행한다.** owner가 없는 소켓에서 이 terminal을
  제출하면 바인딩은 **submit 시점에 진행 불가를 즉시 typed 오류(`InvalidState`)로 거부**하며,
  조용히 hang하거나 백그라운드 drain을 만들지 않는다. 오사용을 지연이 아니라 최전방에서 막기
  위해서다.
- **Blocking terminal(동기 request 등)은 호출 thread에서 자신의 completion을 in-line으로
  drain해 완료하며, 별도 drain thread나 지속 owner를 만들지 않는다.** 소켓이 이미 public poller
  owner를 가진 동안에는 같은 실행 thread에서 `wait()`와 blocking terminal을 직렬로 호출하지
  않는다(아래).
- **Binding context close는 `zlink_ctx_shutdown`을 호출한 뒤 `zlink_ctx_term`을 호출한다.** 두 호출의
  효과는 [Core Context §3](../../../core/doc/spec/core/01-context.ko.md#3-수명과-종료)이 정한다.
- **명시적 Poller close에서 native destroy가 `ZLINK_CLOSE_BUSY`/`EBUSY`를 반환하면 binding은 공개 typed
  `Busy` 오류를 보고하고 poller를 유효하게 유지한다.** 이 결과는 `wait()` 진행 중 destroy에 대한
  [Core Polling §7](../../../core/doc/spec/core/05-polling.ko.md#7-함수)의 판정이다. 호출자는 `wait()` 종료 뒤
  close를 다시 호출할 수 있다.

**Completion 경로에는 상호 배제 잠금을 두지 않는다.** Submit, completion drain, 첫 결과와
이른 record의 합류, WRITABLE 재제출, caller wait 취소, socket close가 이 경로다. 소켓의
completion 상태(조회 등록, 재제출 목록, 실행자로 넘길 결과)는 그 순간 drain을 실행하는 소비자
하나만 바꾼다. 다른 thread(제출자, 취소자, 종료자)는 잠금을 잡지 않고 요청별 원자 상태 전이로
결과를 게시하거나, 순서가 필요한 인계만 잠금 없는 다중 생산자·단일 소비자 큐로 넘긴다. 소비자
역할을 넘길 때도 원자 상태로 넘긴다. Mutex, monitor(`synchronized`·`lock`), `ReentrantLock`,
condition variable처럼 다른 thread가 잡은 동안 기다려야 하는 잠금을 쓰지 않으며, 표준 동시
자료구조가 내부에서 잠금을 잡으면 그 자료구조도 이 경로에 쓰지 않는다. 잠금 경합이 요청마다
문맥 전환을 만들어 binding이 Core 처리량을 따라가지 못하기 때문이다(2026-12-16 사용자 결정,
#25). 이 규칙은 위의 실행 계약을 바꾸지 않는다 — completion을 진행하는 주체, blocking terminal의
in-line drain, 사용자 continuation을 실행하는 곳은 그대로다. 결과를 기다리는 caller가 실제로
멈추는 것(blocking terminal의 대기, awaitable의 대기)은 잠금이 아니며, 깨울 대기자가 없으면
신호하지 않는다.

고수준 `PollCompletion`은 native queue에서 한 건 이상을 꺼내 live waiter를 끝내거나 detached
state를 정리한 뒤 반환하는 completion progress event다. 반환할 때 queue가 이미 비어 있을 수
있고 public awaitable의 새 상태 변화를 보장하지 않는다. `POLLIN`이 함께 준비돼도 application
DATA는 소비하지 않는다.

Completion owner인 public poller의 `wait()` drain 동안 비동기 completion-backed terminal이
진행한다. 한 소켓의 blocking request·Go `Submit(context.Context)`를 비동기 terminal과 함께
사용하려면 다른 thread·goroutine이 그 poller의 `wait()` loop를 계속 실행해야 한다. 같은 실행
thread에서 `wait()`와 blocking terminal을 직렬로 호출하지 않는다.

## 5. Submit 결과와 completion의 합류

- **바인딩은 Core에 전달한 context의 유효 수명을 보장하고 submit 결과와 completion이 경합해도 언어 terminal을 정확히 한 번 끝내며 남은 native payload를 정확히 한 번 정리한다.**
  Completion은 submit 반환 전에 읽힐 수 있으므로, 반환 순서가 결과 유실·중복 완료·중복
  해제로 이어져서는 안 된다. Context의 native 수명은
  [Core whole-message send](../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)와
  [request 계약](../../../core/doc/spec/core/socket/README.ko.md#request와-reply)이 소유한다.
  내부 확인 조건은 각 native payload에 해제 또는 언어 소유권 이전이 한 번만 대응하는 것이다.

Submit 반환값과 대기 토큰을 언어 결과로 연결하는 기준은
[공통 결과 투영](README.ko.md#submit-result-projection)을 따른다. Completion이 먼저 도착해도
해당 submit 결과와 합류하기 전에는 terminal을 끝내지 않는다. 조기 completion을 처리한
`wait()`도 합류 후 settle 또는 cleanup이 끝나기 전에는 `PollCompletion` progress를 반환하지
않는다. Blocking send와 reply에는 completion을 기다리는 합류가 없다.

**언어 결과 객체의 완료가 등록된 후속 코드를 완료 thread에서 바로 실행하는 binding(Java
`CompletableFuture`)도 위 settle 규칙을 그대로 따른다** — `wait()`가 `PollCompletion` progress를
반환할 때 그 completion의 terminal 결과는 정해져 있다(`toCompletableFuture().isDone()`이 true, 결과나
오류를 바로 관측할 수 있다). 대신 그 binding은 결과 확정과 등록된 후속 코드 실행을 나눈다. 사용자 후속
코드 하나가 같은 poller의 다른 socket 진행을 막지 않게 하기 위해서다(#25). 한 스레드가 poll로 진행하는
측정·사용 모델(PERF_POLICY.md single)이 다른 언어와 같은 의미로 동작해야 하기 때문이다(2026-12-17 사용자 결정).

- 등록된 의존 stage(`thenApply`·`allOf` 등)에는 socket별 completion strand에서 통지한다. poller의
  `wait()` thread에서 사용자 후속 코드를 실행하거나 그 끝을 기다리지 않는다.
- 한 socket의 terminal은 수거한 순서대로 각각 정확히 한 번 확정되고, strand는 넘겨받은 통지를 그
  순서대로 처리한다. 다른 socket의 strand는 동시에 실행될 수 있다. strand를 실행하는 자원은 binding이 정한다.
- 결과가 정해진 terminal은 live waiter가 아니다. 뒤의 socket close·context termination은 그 결과를
  lifecycle error로 바꾸지 않는다(§7). Close는 strand가 남은 통지를 처리하기 전에 반환할 수 있으며,
  close를 부른 thread가 그 strand의 실행자이면 반환 전에 처리한다.
- Blocking terminal의 in-line drain(§4)이 다른 terminal의 completion을 꺼내면 호출 thread에서 그 결과를
  확정하고, 후속 통지는 그 socket strand의 순서를 지킨다.

비동기 종결자가 돌려주는 결과 객체는 이 합류를 두 stage로 나눠 노출한다. `result`는 종결자 반환
시점 스냅샷(`OK`|`BACKPRESSURED`)이며 바뀌지 않고, 그 뒤의 재제출 결과는 `admitted`로만 관측된다.
`admitted`는 admission에서 완료되고(`OK`면 반환 시 이미 완료, `BACKPRESSURED`면 WRITABLE 재제출이
admission된 뒤 완료), REQUEST의 `reply`는 `admitted` 성공 뒤에만 성공할 수 있다. `admitted`가
실패하거나 [취소로 거둬지면](#6-caller-wait-cancellation) `reply`도 같은 원인으로 끝난다. 두 stage는 각각 정확히 한 번 끝나며, 같은 실패를 두 번
보고하거나 한쪽만 끝나지 않는다 — 위 정확히 한 번·수명 결과가 stage 분리 뒤에도 그대로 성립한다.

**언어별 재량** — 등록 시점과 자료구조는 구현이 정한다. Submit 반환 전 등록, drain과 등록의
직렬화, 조기 record 보관은 모두 위 완료·수명 결과를 보존할 때만 동등한 방법이다.
동등성은 [검증 요구](#7-구현-및-contract-test-검증-요구)의 terminal 결과·오류·완료 횟수와
cancellation 이후 관측으로 확인한다.

## 6. Caller wait cancellation

고수준 cancellation은 Core operation 취소가 아니라 caller가 language terminal을 기다리는
행위의 취소다.

- Native 호출 전에 cancellation이 확정되면 Core를 호출하거나 operation state를 남기지 않는다.
- Native 호출 중 cancellation과 submit failure가 경합하면 native 반환까지 cancellation claim만
  기록한다. Submit이 실패하면 정확한 submit error가 우선한다.
- Successful submit 뒤 cancellation이나 Future drop이 먼저 확정되면 live waiter만 한 번
  canceled 또는 detached 상태로 끝낸다. Operation state는 late completion이나 socket/context
  lifecycle cleanup까지 유지한다.
- **`BACKPRESSURED`로 재제출을 기다리는 SEND와 REQUEST를 취소하면 전송도 거둔다.** REQUEST는 `admitted`와 `reply` 가운데 어느 쪽의
  대기를 취소해도 같다. 어떤 동작이 취소인지는 언어별 binding 문서가 정한다. Go에는 그런 동작이 없다.
  - 취소가 확정된 뒤에는 새 재제출을 시작하지 않는다. 진행 중인 재제출이 없으면 바로 거둔다. 곧 staging을 정리하고, SEND는
    `admitted`를, REQUEST는 `admitted`와 `reply`를 취소로 끝낸다.
  - 진행 중인 재제출이 있으면 그 한 번의 결과로 정한다. 받아들여졌으면 message는 전송되고 `admitted`는 성공하며, REQUEST의 `reply`만
    취소로 끝난다. 다시 `BACKPRESSURED`이면 위와 같이 거둔다. 제출이 실패했으면 그 오류로 끝난다.
  - 언어의 취소가 공개 결과 객체를 그 자리에서 취소로 끝냈으면 그 객체는 그대로 두고, 아직 끝나지 않은 stage에만 위 결과를
    반영한다. 그 밖에는 staging을 정리하고 stage를 확정한 뒤에 caller에게 결과를 준다. Staging과 각 stage는 한 번만 끝난다.
  - 거둘 때 아직 꺼내지 않은 대기 토큰이 있으면 뒤에 온 WRITABLE을 꺼내 버린다. Core의
    [completion reservation](../../../core/doc/spec/core/socket/README.ko.md#whole-message-send와-pending-admission)은 그때 돌아온다. Socket이나
    context가 닫히면 Core가 토큰을 정리하므로 기다리지 않는다.
- Late completion은 native payload와 state를 정리하지만 public waiter를 다시 끝내지 않는다.
  Cancellation이 먼저 확정된 successful ID `0` send도 success로 다시 끝내지 않는다.
- Socket close나 context termination으로 completion을 받을 수 없으면 live waiter만
  shutdown 또는 terminated error로 끝내고 모든 operation state를 제거한다.

- **성공한 REQUEST reply만 언어 message collection으로 소유권을 옮기고, 변환 실패 시 이미 만든 wrapper와 남은 native part를 함께 정리한다.**
  부분 변환으로 payload의 소유자가 사라지거나 둘이 되지 않도록 하기 위해서다.
  Native array의 정리 방법은 [Core completion ownership](../../../core/doc/spec/core/socket/README.ko.md#completion-pull과-ownership)을 따른다.

Request completion이 non-OK이면 고수준 binding은 typed request error만 공개한다. Error-reply
payload는 language message collection이나 error property로 옮기지 않고 user-visible error를
끝내기 전에 native completion을 정확히 한 번 닫는다. Go에서는 typed request error가
`(nil, error)`이고, Context cancellation이 먼저 확정되면 `(nil, ctx.Err())`다.

## 7. 구현 및 contract test 검증 요구

Public terminal, public poller event와 언어별 cancellation 결과만으로 다음을 확인한다. 각
항목은 contract test 하나로 이어진다.

**완료와 drain**

C의 raw completion 관측은
[Core 검증 요구](../../../core/doc/spec/core/socket/README.ko.md#8-구현-및-contract-test-검증-요구)를 따른다.

- 고수준 `PollCompletion`을 관측해도 public awaitable의 새 상태 변화가 필요하지 않으며,
  함께 준비된 DATA는 뒤의 application receive에서 읽을 수 있다.
- Public poller에 completion을 등록한 socket에서 다른 thread·goroutine이 `wait()`를
  실행하면 blocking request와 Go `Submit(context.Context)`가 완료를 받을 수 있다.
- **`PollCompletion` owner가 없는 socket에서 비동기 completion-backed terminal을 제출하면
  submit 시점에 진행 불가 typed 오류(`InvalidState`)로 즉시 실패하고, 조용히 대기하거나
  백그라운드 drain을 시작하지 않는다.** owner를 등록한 뒤 같은 제출은 정상 완료한다.
- Blocking terminal은 poller owner 없이도 호출 thread의 in-line drain만으로 자신의 completion을
  한 번 받아 완료하며, 별도 thread를 만들지 않는다.


**잠금 없는 completion 경로**

- 제출자·취소자·종료자·drain 소비자를 겹쳐 실행해도 completion 경로에서 상호 배제 잠금을
  획득하지 않는다(언어별 정적 검사와 경합 시험). 겹친 순서와 무관하게 각 terminal은 한 번만
  완료하고, native record는 한 번만 닫힌다.

**Submit과 completion 경합**

- 대기 토큰 없이 실패하는 native 제출과 같은 입력을 고수준 terminal로 제출하면 해당
  submit error를 한 번 받는다.
- 즉시 admission된 send의 terminal은 한 번 성공하며 완료 record를 기다리느라 멈추지 않는다.
- 응답자가 즉시 reply하는 여러 request를 제출하면 각 terminal은 해당 reply의 part 순서와
  byte를 한 번만 반환한다.

**Cancellation과 lifecycle**

- 호출 전에 취소한 send·request는 caller terminal에 취소를 반환하고 peer에 해당 message를 보내지 않는다.
- `BACKPRESSURED`로 기다리는 SEND와 REQUEST를 재제출이 시작되기 전에 취소하면, 자리가 난 뒤에도 peer가 그 message를 받지 않고 뒤에
  제출한 message는 전송된다. SEND는 `admitted`가, REQUEST는 `admitted`와 `reply`가 각각 한 번 취소로 끝난다. REQUEST는 어느 쪽의 대기를
  취소해도 같다.
- 재제출이 진행 중일 때 취소하면, 받아들여진 message는 전송되어 `admitted`가 성공하고 REQUEST의 `reply`만 취소로 끝난다. 다시 막힌 것은
  다음 WRITABLE에도 전송되지 않으며, 제출에 실패한 것은 그 오류로 끝난다. 이미 취소로 끝난 공개 결과 객체는 바뀌지 않는다.
- 위의 두 항목은 전송을 거두는 동작이 없는 Go에는 해당하지 않는다. Go에서는 `ctx`로 기다림을 끝낸 뒤에도 자리가 나면 peer가 그
  message를 받고, 다시 부른 `Admitted(ctx)`와 `Reply(ctx)`가 그 결과를 돌려준다.
- Successful submit 뒤 caller wait 취소가 먼저 확정되면 뒤의 reply가 caller의 취소 결과를
  성공 결과로 바꾸거나 terminal을 다시 완료하지 않는다.
- Socket close는 live waiter를 해당 lifecycle error로 끝내고 Core token을 정리한다.
- Context termination도 live waiter를 해당 lifecycle error로 끝내고 Core token을 정리한다.
- Non-OK request 결과는 typed request error로 관측하며 error reply의 payload를 성공값이나
  error property로 받지 않는다. Go의 결과는 `(nil, error)`다.

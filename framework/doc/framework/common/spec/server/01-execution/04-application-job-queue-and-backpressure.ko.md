---
title: "Application job queue와 backpressure"
---

# Application job queue와 backpressure

[Execution 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 03. 취소와 종료](03-cancellation-and-shutdown.ko.md) · [다음: 05. Payload 소유권과 codec](05-payload-ownership-and-codec.ko.md)

> 이 문서는 [Core byte HWM budget](../00-foundation/02-glossary.ko.md#core-hwm-budget)과 Framework
> [Application job queue](../00-foundation/02-glossary.ko.md#application-job-queue)라는 서로 독립된 두
> capacity authority가 ordinary ingress를 어떤 순서로 통과시키는지, 그 결과로 나타나는
> pressure 상태를 Framework가 언제 어떻게 관측·전파하는지를 정의한다. Application·Core·
> Framework host·provider의 책임 경계를 caller가 의존하는 계약으로 서술하고, 그 계약을
> 여러 언어 runtime이 공통으로 만족해야 하는 구현 구조로 함께 담는다.

## 1. 두 독립된 capacity authority

Core와 Framework는 서로 다른 과부하를 관찰한다.

- Core는 transport queue가 현재 보유한 physical-frame byte를 알고 connection·payload 크기로
  인한 queue memory burst를 제한한다.
- Framework는 handler가 시작되기 전에 대기하는 application job의 수와 그 job이 쓰는 memory를
  안다. 수로는 application 처리 속도보다 빠르게 보내는 상대에게 그만 보내라고 알리고, memory로는
  받기를 멈춘다.

- **Core byte HWM과 Application job queue는 설정, profile, 단위, 계상 경계와 관측값을 공유하지
  않는다.** 한 authority의 값을 다른 authority의 counter로 복사하면 책임이 겹친다 — Core가
  handler 처리 능력을 추측하거나 Framework가 socket queue byte를 계산해서는 안 된다.
- **Core byte HWM은 전송 경로의 마지막 안전장치이고, Application job queue는 handler 유입
  속도의 안전장치다 — 둘 다 필요하지만 같은 보호는 아니다.** Framework pressure가 미리
  remote traffic을 줄이더라도 이미 remote Core queue, OS buffer, network와 local Core
  queue에 들어간 data가 있다. 반대로 Core queue가 비어 있어도 handler job이 오래 대기할 수
  있다.

| Authority | 제한하는 것 | 계상 또는 획득 시점 | 반환 시점 |
|---|---|---|---|
| Core byte HWM | Core application-direction queue가 현재 보유한 physical-frame charge | Core queue가 frame을 소유할 때 | Receive dequeue 등으로 Core queue가 frame 소유권을 내놓을 때 |
| Application job queue | Host가 callback 시작 전에 수용한 application job의 memory([§3](#job-memory)). 받기를 멈추게 할 상대가 없는 source는 job 수도 함께 | Permit은 ordinary ingress를 receive·claim하기 직전에 확보한다. Job의 수와 memory는 owner queue에 넣을 때 더한다 | Callback의 실제 첫 instruction 직전 또는 callback 전 terminal에서 permit을 반환하고 수와 memory를 함께 뺀다 |

- **Core byte HWM charge는 계약이 정한 payload와 metadata byte를 포함하고, Core queue가
  record를 binding에 넘기면 그 record의 charge는 끝난다.** Framework는 retained-credit
  lease를 요청하거나 Core byte charge를 handler·reply lifetime까지 연장하지 않는다.
- Receive 뒤 payload storage는 [Payload 소유권과 codec](05-payload-ownership-and-codec.ko.md)의
  일반 message ownership 규칙을 따른다. Storage를 복사·이동·해제하는 것은 payload lifetime
  관리이며 Core byte HWM credit이나 두 번째 Application job queue permit이 아니다. 받은 job의
  memory는 [§3](#job-memory)의 규칙으로만 센다.

Framework pressure count는 **handler의 시작을 기다리는 application job의 수(queued application
jobs)** 다. 다음은 세지 않는다.

- 받기 전에 미리 확보한 supply permit. 아직 record가 없으므로 밀린 일이 아니다. 이것까지 세면
  상한이 작은 host가 받을 record가 없는데도 `PAUSED`와 `RUNNING`을 되풀이한다.
- Permit을 기다리는 capacity waiter.

한 record가 1:N callback을 만들면 실제 callback turn마다 job 하나로 세고 permit 하나를 사용한다.

## 2. 설정과 profile 경계

Core와 Framework profile은 같은 label을 사용할 수 있지만 서로 다른 public type과 계산이다.

| 설정군 | 소유자 | 기본 profile | Manual override |
|---|---|---|---|
| `CoreHwmMemoryLimitBytes`, `CoreHwmBudgetBytes`, `CoreHwmProfile` | Core | `Balanced` | Core memory 또는 budget byte |
| `ApplicationJobQueueProfile`, `MaxQueuedApplicationJobs` | Framework host | `Balanced` | `PAUSED`·`RUNNING`의 경계를 계산하는 정확한 job 수([§6](#6-pressure-상태와-socket-제어)). `PAUSED`를 걸 수 없는 source에는 받는 수의 상한이기도 하다([§3](#job-memory)) |

- **Framework는 startup에서 Core 설정값을 binding context option으로 전달할 뿐, profile 비율을
  계산하거나 budget을 connection 수로 나누지 않는다.** Core snapshot을 Framework status에
  투영하는 것도 읽기 전용 관측이며 Framework pressure 계산의 입력이 아니다. Framework가 Core에서 읽어 쓰는 값은
  startup에 한 번 읽는 memory limit뿐이고, job memory의 상한([§3](#job-memory))을 정하는 데만 쓴다.
- **Framework job pressure가 Core에 주는 feedback은 지원 socket에 적용하는 `RUNNING`·
  `PAUSED` receive-flow 절대 상태 하나뿐이다.** Framework는 Core HWM 설정이나 queued-byte
  counter를 상태 전이에 맞춰 변경하지 않는다.
- **수의 상한과 memory의 상한은 각각 host 하나에 하나다.** Host 안에 MeshNode가 몇 개든, ClientServer
  channel이 몇 개든, socket과 연결이 몇 개든 `MaxQueuedApplicationJobs` 하나와
  [job memory](#job-memory)의 상한 하나를 함께 사용한다.
  - 구성 요소마다 나누어 갖지 않는다.
  - 구성 요소 수만큼 곱하지 않는다.
  - 한 host 안에서 job과 그 memory를 세는 자리는 하나뿐이다.

  Pressure 상태도 host가 한 번 계산해 지원 socket 전부에 같은 값을 건다(§6).

## 3. Ordinary ingress permit 순서

Ordinary ingress — Core나 binding에서 아직 permit을 받지 못한 record를 receive·claim하는 모든
경로 — 는 어떤 문맥에서 도착했든 같은 규칙을 따른다.

**같은 host 안에서 만든 job도 마찬가지다.** 같은 host의 Spot이나 Actor에게 보내는 send,
publish의 local target처럼 network를 거치지 않고 곧바로 실행 대기열에 들어가는 job도 넣기
전에 같은 host permit을 얻는다. 그러지 않으면 그 job이 대기열에서 기다려도 대기하는 job 수와
memory에 나타나지 않아 §6의 `PAUSED`가 나가지 않고, 한 host가 자기 자신을 밀어붙일 수 있다.

**세는 것과 거는 것은 층이 다르다.** Pressure count는 이 host가 받아서 handler를 기다리는 job을
**출처와 무관하게 모두** 센다. `PAUSED`는 그중 멈추라고 알릴 상대가 있는 socket에만 건다(§6).
둘을 같은 범위로 맞추려 하면, 셀 수 없는 job이 생기거나 걸 수 없는 socket에 걸게 된다.

**Messaging 유입이 이 경로의 본체다.** 두 곳에서 들어온다.

| 어디서 받나 | 무엇을 받나 |
|---|---|
| RouteMesh MeshNode의 ROUTER-ROUTER socket | 다른 node가 보낸 request와 send, 그리고 [Logical Multicast](../00-foundation/02-glossary.ko.md#logical-multicast) |
| [ClientServer Channel](../00-foundation/02-glossary.ko.md#clientserver-channel)의 Server ROUTER | Client DEALER가 보낸 request와 send |

Logical Multicast도 여기로 들어온다. 보내는 쪽이 remote node마다 한 번씩 보내고, 받은 node가
자기 local Spot을 정한다. 한 record가 이 node의 Spot N개로 가면 permit도 N개를 사용한다.

ClientServer에서 Server ROUTER는 Client DEALER에게 먼저 보내지 않는다. 그래서 Client DEALER가
받는 것은 자기가 보낸 호출의 답뿐이다. 답은 이 절 뒤에서 정하는 대로 permit을 거치지 않으므로,
이 방향에는 permit을 사용하는 유입이 없다.

그 밖에 STREAM application packet, cross-node Session application record([STREAM 서버 session](../04-session/01-stream-session.ko.md),
[Session과 Actor binding](../04-session/02-session-actor-binding.ko.md) 참고), handshake·bind·
unbind와 그 밖의 모든 일반 application job 유입도 예외 없이 이 순서를 따른다.

<a id="job-memory"></a>
**`PAUSED`를 걸 수 있는 source는 memory로만 받기를 멈춘다. Job의 수로는 멈추지 않는다.** 상대가 이미 보낸 것은 `PAUSED`를 알린
뒤에도 도착한다. 수로 멈추면 그것이 Core queue에 남아 host는 실제로 얼마나 밀렸는지 모른 채 `RUNNING`을
알리고, 새 요청이 그 뒤에 다시 쌓인다. 그래서 도착한 것은 모두 받아 세고, memory가 상한에 닿을 때만
permit을 주지 않는다.

- **Job memory**는 handler의 시작을 기다리는 job마다 `4 KiB + payload byte 수 × 2`를 더한 값이다. Job이 owner
  queue에 들어갈 때 더하고 permit을 반환할 때 뺀다. Payload byte는 받은 record의 모든 part(header 포함)를 더한 값이다. 받은
  record가 없는 같은 host의 job은 queue가 쥔 header와 payload를 더한다. Payload 하나를 나눠 쓰는 1:N의 job도 각각 더한다.
  [보낼 자리를 기다리는 ClientServer reply](../02-channel-transport/03-client-server-channel.ko.md#reply-wait)도 기다리는 동안 같은 식으로 더한다.
- **상한**은 아래 값 가운데 알려진 것의 가장 작은 값의 5%이며 512 MiB를 넘지 않는다. 소수는 버리고, 0이면 1 byte로 한다. 알려진
  값이 하나도 없으면 512 MiB다. Startup에 한 번 정하고 바꾸지 않는다. 공개 설정을 따로 두지 않는다.
  - Core가 사용하는 memory limit: `CoreHwmMemoryLimitBytes`이고, 지정하지 않으면 Core가 감지한 값이다.
  - Java와 Kotlin은 JVM heap의 최댓값도 본다. 받은 STREAM과 fanout의 payload를 heap에 두기 때문이다. 다른 언어는 native
    memory에 두므로 보지 않는다.
- **Job memory가 상한보다 작으면 새 permit을 주고, 상한 이상이면 주지 않는다.** 남은 byte로 permit의 수를 정하지 않는다. 상한 아래로
  내려가면 바로 다시 준다. `PAUSED`처럼 두 경계를 두지 않는다.
- Payload 크기는 받은 뒤에야 안다. 그래서 이미 permit을 얻은 수신 회전(§4)은 받은 만큼 상한을 넘을 수 있고, 회전이 여럿이면
  각각 그럴 수 있다. 이미 받은 record를 버리지 않는다.

**`PAUSED`를 걸 수 없는 source는 수로도 멈춘다.** STREAM, PUB/SUB와 Classic fanout에는 그만 보내라고 알릴
방법이 없다(§6의 표). 이 source에서 Framework가 할 수 있는 것은 읽지 않는 것뿐이다. 읽지 않아 Core queue가 찼을 때 보내는 쪽이
기다리는지 그 message를 버리는지는 전송 방식의 계약([Classic fanout](../02-channel-transport/02-channel-messaging.ko.md#7-classic-fanout과의-경계liveness-beacon-topic-예약))이 정한다.

| Source | 새 permit을 주지 않는 조건 |
|---|---|
| RouteMesh ROUTER-ROUTER, ClientServer Server ROUTER, 같은 host에서 만든 job | job memory가 상한 이상 |
| STREAM, PUB/SUB, Classic fanout | job memory가 상한 이상. 또는 이 세 종류의 **합한 수**가 effective maximum(`MaxQueuedApplicationJobs`, 생략하면 profile이 정한 수) 이상 |

- **합한 수**는 세 종류의 source에서 온 대기 job의 수와 세 종류의 source가 미리 확보한 permit의 수를 더한 값이다. 미리 확보하는
  permit은 이 수를 effective maximum 위로 올리지 않는다. Receive한 record의 permit은 owner queue에 넣을 때 대기 job으로 옮겨 세고, 수신
  회전이 끝나면 쓰지 않은 permit을 바로 반환한다. 미리 확보한 permit을 세지 않는 pressure count(§1)와는 다른 계산이다.
- 다른 source에서 온 job은 합한 수에 넣지 않는다. 넣으면 다른 node에서 온 job이 밀린 동안 STREAM이 하나도 받지 못한다.
- Session이 STREAM에서 받은 packet을 같은 host의 Actor로 [relay](../04-session/02-session-actor-binding.ko.md#5-bind와-relay)해 만든 job은 STREAM에서 온 것으로
  센다. 세지 않으면 Actor가 밀려도 STREAM이 멈추지 않는다. Handler가 부른 그 밖의 send와 publish는 같은 host에서 만든 job이고,
  다른 host로 간 relay는 그 host에서 RouteMesh로 온 job이다.

**이미 memory에 있는 것에 필요한 permit은 기다리지 않는다.** 위의 조건은 record를 받기 전이나 같은 host의 호출이 job을 만들기 전에
한 번만 본다. 그 뒤에 더 필요한 permit은 막아도 memory가 줄지 않으므로 바로 얻는다. 다음 넷이다.

- Record나 publish 하나가 만드는 1:N job 가운데 둘째부터
- Session이 받은 packet을 같은 host의 Actor로 relay해 만든 job
- 보관했다가 다시 실행할 수 있게 된 durable record(이 절의 뒤)
- Instance Spot을 만들게 한 첫 요청이 Spot이 열린 뒤 실행되는 job

이 job도 대기 job의 수와 job memory에 그대로 더하고, 처음 받은 source가 STREAM·PUB/SUB·Classic fanout이면 합한 수에도 더한다. 그래서
이 값들은 상한을 넘을 수 있다. 새 permit은 언제나 위 표의 조건만으로 정한다. 기다리지 않는 것은 permit뿐이며, Actor의 gate, FIFO와
seal이 정하는 순서는 그대로 지킨다.

Publish가 local target에게 만드는 첫 job의 permit은 [transaction이 시작된 뒤](01-submit-and-completion.ko.md#6-logical-multicast와-classic-fanout) 내부에서 기다린다.
그래서 이 대기는 caller의 완료와 취소를 바꾸지 않는다.

**기다리는 순서는 host에 하나다.** Permit을 줄 때는 지금 조건을 만족하는 source 가운데 가장 오래 기다린 것에 준다. 조건을 만족하지
못한 source는 차례를 잃지 않고 다른 source를 막지도 않는다. 조건을 만족하는 waiter가 있으면 새 요청이 앞지르지 않는다. 같은 host에서
job을 만드는 호출은 호출마다 source 하나로 본다.

Ordinary ingress는 다음 순서를 지킨다.

1. 위의 순서로 host-shared permit을 기다린다.
2. Permit을 얻은 뒤에만 Core·binding에서 record를 receive·claim한다.
3. Application record는 permit을 owner mailbox나 serial queue의 handler turn으로 이전한다.
4. Control 또는 malformed ordinary record는 유한한 내부 처리를 마친 뒤 permit을 반환한다.
5. 각 job은 자신을 실행하는 callback handler의 실제 첫 instruction 직전까지 Application
   job queue의 permit을 보유하고 queued job으로 센다. Worker가 owner queue에서 record를
   먼저 꺼내더라도 이 계산과 permit 소유권은 바뀌지 않는다. Callback 전에 terminal로
   끝나면 그 정리 과정에서 permit을 정확히 한 번 반환한다. 그 밖에는 callback handler의
   실제 첫 instruction 직전에 반환한다. Node·Spot·Actor handler와 유입 종류에 따라 다른
   반환 시점을 두지 않는다.

```mermaid
sequenceDiagram
    participant S as 소켓·연결
    participant P as Host-shared permit
    participant Q as Owner queue
    participant H as Handler callback

    S->>P: permit 요청(조건을 만족하는 source 중 가장 오래 기다린 순서)
    alt permit 확보
        P-->>S: permit 승인
        S->>S: record receive·claim
        alt pre-receive에 terminal reply·error completion으로 식별됨
            S->>H: permit 우회, 즉시 처리 후 내부 처리 직후 반환
        else application record
            S->>Q: permit을 owner queue의 handler turn으로 이전
            Q->>H: handler turn 배정
            H-->>P: 실제 첫 instruction 직전에 permit 반환
        else control·malformed record
            S-->>P: 유한한 내부 처리 뒤 permit 반환
        end
    else 대기 중 cancel·close·shutdown
        P-->>S: cancellable wait 종료(reject·drop 아님)
    end
```

Handler가 시작한 뒤의 `await`, coroutine suspension, continuation과 reply 대기는 같은 permit을
다시 얻지 않는다. Relocation처럼 아직 실행 가능하지 않은 durable backlog는 해당 relocation
spec이 정한 유한한 payload owner로 handoff한 뒤 initial reservation을 반환하고, record가 기존 실행
계약이 정한 owner queue의 head에서 실행 가능해질 때 permit을 기다리지 않고 다시 얻는다. STREAM, PUB/SUB와 Classic fanout에서
온 record였으면 합한 수에도 다시 더한다. **Actor FIFO가 아직 시작하지 않은 durable
record를 소유하는 동안에는 그 뒤에 수락한 application record도 같은 payload owner가 순서와 함께
인수하고 initial permit을 반환한다.** 이 판정과 record 수락은 같은 소유 turn에서 한다. 그래서
뒤에 온 record가 permit을 쥔 채 앞선 durable record 뒤에서 기다리는 순환이 생기지 않는다.
실행 전에 취소되거나 다른 handoff로 넘어간 record의 permit은 정확히 한 번 정리한다.

**Pre-receive에 terminal reply 또는 error completion으로 식별되는 supply만 이 permit을
우회한다.** Ordinary connection에서 receive한 뒤 completion으로 분류해 우회를 소급 적용하지
않는다. 이 분리는 ordinary queue가 포화돼도 이미 시작한 operation의 terminal completion이
진행되게 한다.

ClientServer의 Client DEALER reply는 Framework permit을 얻기 전에 Core의 single Application
connection FIFO와 byte HWM·PAUSED를 통과한다. 따라서 Core가 reply를 completion으로 식별한 뒤에는
permit을 우회하지만, 이 우회가 앞선 DATA를 건너뛰거나 Core transport progress를 보장하지는
않는다. RouteMesh ROUTER-ROUTER reply는 별도 [Completion connection](../00-foundation/02-glossary.ko.md#completion-connection)으로 이 permit 경계에 도달한다.

Source마다 outstanding permit waiter는 하나이며 위의 순서로 handoff한다. Batch를 처리한 source는
대기열 tail로 이동한다.

Batch나 1:N callback도
확보한 permit 수보다 많은 application job을 게시하지 않는다.

Framework heartbeat, topology, relocation과 service-wire `SendReady` kind `12`는 이 completion
supply가 아니다. 이 control record는 application data line에 남아 기존 FIFO와 liveness
계약을 따르며, Core completion 연결이나 별도 Framework control queue로 옮기지 않는다.

다음 방식은 허용하지 않는다.

- permit 없이 먼저 receive한 뒤 별도 counter만 증가시키기
- retained-credit lease나 Framework byte-HWM으로 Core HWM을 다시 구현하기
- 포화를 reject, drop, fixed-delay polling 또는 busy spin으로 바꾸기
- spec이 소유하지 않는 unbounded 또는 hidden side backlog에 record 보관하기

### 준비된 owner 집합 (구현)

Permit을 얻어 owner queue에 들어온 record의 실행 가능 여부는 준비된 owner 집합으로
나타낸다. 같은 owner는 집합에 한 번만 들어 있다.

Gate가 없는 Node·ChannelName owner는 아직 worker가 꺼내지 않은 실행 가능한 record가
남아 있는 동안 집합에 남는다. 이미 다른 worker가 그 owner의 handler를 실행 중이라는
이유로 제외하지 않는다. Record를 꺼낼 때는 queue head의 record 하나를 한 worker에만
넘기고, 남은 record에 맞게 집합의 membership을 갱신한다. Enqueue, 마지막 record를 꺼낼
때의 제거, 새 record가 들어올 때의 재등록은 같은 scheduling 상태 소유자가 하나의 순서로
확정한다. Queue head의 record 선택은 그 owner를 독점할 권한을 주지 않는다. Gate가 있는
owner의 실행 가능 여부는 기존 gate·claim 규칙을 따른다.

Worker는 대기 알림을 받을 수 있는 상태로 등록한 뒤 ready 집합을 다시 확인하고, 처리할
일이 없을 때만 실제로 기다린다. Ready 상태의 게시와 대기 전환은 게시자가 대기 worker를
확인하거나 대기하려는 worker가 게시된 작업을 확인하도록 조정한다. 깨어난 worker도 집합을
다시 확인한다. 일시적인 알림의 유실이나 게시와 대기의 경쟁 때문에 실행 가능한 작업을
남긴 채 사용 가능한 모든 worker가 계속 대기하는 상태가 되어서는 안 된다.

Ready 작업의 최초 실행을 예약할 때는 record 하나만 있어도 대기 worker를 깨울 수 있다.
Gate가 없는 owner를 추가 worker에 배정할 때는 아직 꺼내지 않은 record가 남아 있고,
application 실행에 사용할 수 있으며 아직 깨우기나 실행이 예약되지 않은 idle worker가
있어야 한다. 이 조건은 작업 게시와 worker가 idle이 되는 경계에서 확인한다. 이미
예약되었거나 실행 중인 worker에 같은 깨우기를 반복하지 않는다. 알림은 게시한 작업 묶음과
worker 가용 상태에 따라 합치며, 각 record의 enqueue나 take를 이유로 무조건 알리지 않는다.
수신 역할을 맡았거나 그 역할에 예약된 자원은 idle application worker로 세지 않는다.

이 판정은 기존 scheduler 상태 관리 안에서 끝내고, 알림은 그 상태 변경 구간을 벗어난 뒤
전달한다. Handler와 filter를 그 상태 변경 구간 안에서 호출하지 않는다. 별도 record별
notification queue나 dispatch task를 만들지 않는다.

내부 확인 조건 — record별 실행 소유권이 중복되지 않고, runnable record가 남은 gate 없는
owner의 ready 등록에 누락·중복이 없으며, enqueue와 마지막 take의 경쟁 및 ready 게시와
worker 대기 전환의 경쟁에서 작업이 누락되지 않는지 확인한다. 추가 worker 알림은 위의
가용 조건을 만족하고 이미 예약된 worker에 중복되지 않아야 한다. 이 조건들은 scheduling
상태 관리의 white-box 불변 조건이다.

### 넣을지 판단하는 것과 넣는 것을 쪼개지 않는다 (구현)

Message를 어느 owner의 queue에 넣을지 정하려면 여러 조건을 본다 — 그 owner가 아직 이
node에 있는지, 자리가 있는지, 이동으로 봉인되지 않았는지.

- **이 확인들과 실제로 넣는 동작은 같은 구간 안에서 끝난다.** 확인과 넣기 사이에 owner가
  바뀌면 message가 더 이상 owner가 아닌 node의 대기열에 들어가고, 그 대기열은 아무도
  처리하지 않는다 — 보낸 쪽은 timeout까지 기다리게 된다.

한 구간 안에서 다음을 하나의 commit으로 처리한다.

1. [Host relocation §14·§15](../05-location-relocation/05-host-relocation-flow.ko.md#14-shutdown과-relocate의-경쟁)의 host·unit admission 판정을 확인한다.
2. 대상 객체가 이 node에 있고 owner 정보가 유효한가
3. 이동 봉인·생성 대기·session 연결 대기 중이 아닌가
4. 수락 순서를 나타내는 sequence를 확정하고 owner queue 뒤에 넣는다
5. 비어 있던 queue가 채워졌으면 그 owner의 ready 상태를 게시하고, 이 절의 준비된 owner
   집합 규칙에 따라 즉시 실행 예약을 요청한다. 실제 알림은 commit 구간을 벗어난 뒤 전달한다.

- **확인에 실패한 message는 대기열에 나타나지 않는다.** 일단 넣었다가 빼는 방식으로 만들지
  않는다 — 넣었다 빼면 그 사이에 실행될 수 있고, 뺐다는 사실을 관측에서 구분할 수도 없다.
  응답을 기다리는 호출은 실패 이유를 결과로 받는다. 대상·owner 검증에 실패한 경우에도
  수락 sequence는 이전 값 그대로이며, 실패한 시도가 다음 정상 작업의 순서를 바꾸지 않는다.
- **확인 자체가 예상 밖 오류나 취소로 끝나면 그 message 하나의 실패다.** 그 message는 대기열에
  넣지 않고, 응답을 기다리는 호출은 그 오류를 [오류 모델 §5](../00-foundation/07-framework-error-model.ko.md#5-request-완료와-실패)의
  분류 그대로 결과로 받는다. 이미 완료된 one-way는 [오류 모델 §4](../00-foundation/07-framework-error-model.ko.md#4-send-완료와-실패)대로
  기록만 한다. 다른 실패(예: owner 없음)로 바꾸지 않는다. 같은 claim의 나머지 message는 각자
  확인을 계속한다. 다만 위 1번 host·unit admission이 닫혀 실패한 경우는 나머지 message도 같은 판정으로 끝난다.

**언어별 재량** — 이 구간을 잠금으로 만들지 다른 방법으로 만들지는 자유다. 판정 기준은 확인과
넣기만 이 구간 안에 있고, 역직렬화나 handler 조회처럼 구간을 길게 만드는 일은 구간 밖에서
하는가이다 — 그 조건을 만족하는 한, 구간이 짧게 유지되고 owner가 확인·넣기 사이에 바뀌지
않는다는 관찰 결과는 어떤 구현 방식을 쓰든 같다.

내부 확인 조건 — 확인 시점과 넣는 시점 사이에 owner가 바뀐 message가 옛 owner의 대기열에
들어가지 않는다는 것은 위 commit 절차가 하나의 원자적 구간이라는 사실로만 확인되는 white-box
불변 조건이다.

<a id="permit-return-and-holding"></a>
### Permit 반환과 대기 중 자원 점유 금지 (구현)

Application permit은 자신의 target callback 실제 첫 instruction에서 반환하고, control·
malformed record의 permit은 내부 처리 직후 반환한다. 이 반환 시점은, STREAM 연결 하나를
수락한 때부터 닫을 때까지 유지하는 서버 실행 단위인
[STREAM session](../00-foundation/02-glossary.ko.md#stream-session) callback이 시작하는
순간과 같은 지점이다 — 문맥마다 별도 규칙을 두지 않는다. Cancellation,
source close와 shutdown은 waiter와 handoff permit을 정확히 한 번 정리한다.

- **Framework 내부 작업은 permit 반환에 필요한 gate·execution authority·resource를 쥔 채
  같은 authority의 새 permit acquire를 기다려서는 안 된다.** Framework 내부 작업은
  same-host relay, fanout, serial owner, relocation 경로와 request의 deadline·terminal
  처리다. 이 범위에서 지속되는 wait/capacity cycle은 우회를 정당화하는 근거가 아니라
  protocol 또는 runtime bug다. Request의 deadline 처리는 application gate와 permit 획득을
  기다리지 않는다.
- **수신을 맡은 스레드, 루프와 lane은 송신 공간을 기다리지 않는다. 송신 공간을 기다리는 호출이 쥔 잠금도 기다리지 않는다.** 이들이
  멈추면 상대가 보낸 것을 꺼내지 못해, 서로의 송신 공간이 나지 않는 순환이 생긴다.
- **[Handler turn §6](02-handler-turn-and-execution-gate.ko.md#6-처리-권한-획득의-함정-구현)이
  허용하는 request를 application handler가 gate를 유지한 채 기다리는 것은 위 금지의 대상이
  아니다.** 포화로 target ingress가 지연되는 동안 그 request의 결과는
  [Submit과 완료 §9](01-submit-and-completion.ko.md#9-request-completion--완료-경쟁과-timeout-budget)의
  완료 경쟁을 따른다. Deadline이 먼저 확정되어 request가 끝나는 것은 정상적인 포화 결과다.
  Gate 수명은 [Handler turn §2](02-handler-turn-and-execution-gate.ko.md#execution-gate)가
  정하며, target admission·handler 종료·포화 해소를 보장하지 않는다.

## 4. 소켓에서 여러 건 읽기 (구현)

owner를 가져온 뒤 모아서 처리하는 것과 별개로, **소켓에서 꺼내는 단계**에도 같은 문제가
있다. 한 번 깨어났을 때 소켓에서 한 건만 읽고 돌아가면, 쌓여 있는 message 수만큼 깨우기와
읽기 호출이 반복돼 부하가 높을수록 비용이 커진다.

- **한 번 깨어났을 때 한도 안에서 여러 건을 이어서 읽는다.** 상대가 계속 보내는 동안
  무한정 읽으면 그 연결 하나가 수신 단계를 독점하고, 다른 연결과 binding operation
  completion 처리가 밀린다.
- **한도는 건수·byte·경과 시간 셋을 함께 두고 먼저 닿는 것을 적용한다.** 건수만 두면 큰
  message에서 시간이 길어지고, 시간만 두면 작은 message에서 시계를 너무 자주 읽는다.
- **다음 회전은 이번에 멈춘 연결의 다음부터 시작한다(cursor 유지).** 항상 처음부터 순회하면
  앞쪽 연결이 계속 먼저 처리되어, 상한을 두어도 뒤쪽 연결이 밀린다.

이 규칙은 fanout뿐 아니라 [RouteMesh](../00-foundation/02-glossary.ko.md#routemesh), ClientServer, service
connection, STREAM을 포함한 **모든 multi-connection 수신 경로**에 적용한다. 한도에 걸려
남은 것이 있으면 다음에 깨어날 때 이어서 읽는다.

**건수 한도는 회전 하나당 최대 64개로 고정한다.** Byte 한도와 경과 시간 한도는
**언어별 재량**이다 — 값이 달라도 회전 시작점이 항상 멈춘 연결의 다음부터 다시 시작하고
어떤 연결도 수신 단계를 무한정 독점하지 않으므로, 다른 연결이 진행할 기회를 얻는다는
관찰 가능한 결과는 같다. 확인 기준은 한 연결에 느린 consumer가 있어도 다른 연결의 진행이
멈추지 않는지다.

RouteMesh에 참여해 message를 보내거나 받는 runtime node인
[MeshNode](../00-foundation/02-glossary.ko.md#meshnode)의 `SendHighWaterMark`·
`ReceiveHighWaterMark`·`ReceiveTimeout` 같은 방향별 socket option 배선은 이
문서가 다루지 않는다 — channel-transport
주제가 [RouteMesh topology](../02-channel-transport/01-channel-topology.ko.md)와
[MeshNode startup](../03-spot-actor/03-mesh-node.ko.md)이 정한 공개 설정을 소유한다.

## 5. 수신 처리와 상태 변경 분리 (구현)

- **수신 콜백은 받은 데이터의 소유권을 runtime 쪽 값으로 옮기고 바로 반환한다.** 수신
  문맥은 대개 전송 계층이 소유하므로 여기서 오래 머물면 그 연결의 다른 수신이 밀린다.
- **형식 검사는 handler를 부르기 전에 끝낸다.** 형식이 맞지 않는 입력은 handler에
  도달하지 않는다 — 응답을 기다리는 호출은 `ProtocolError`로 끝나고, 기다리지 않는 호출은
  기록만 남기고 끝난다.

내부 확인 조건 — 수신 콜백 안에서 handler를 부르거나, 주소와 상태를 가진 논리 instance인
[Spot](../00-foundation/02-glossary.ko.md#spot)의 상태를 바꾸지 않는다는 것은 수신
경로가 [handler 실행 gate](02-handler-turn-and-execution-gate.ko.md#1-queue와-gate-분리-원칙)를
거치지 않고 상태를 바꾸는 경로를 만들지 않기 위한 white-box 불변 조건이다.

## 6. Pressure 상태와 socket 제어

Effective maximum(`MaxQueuedApplicationJobs`나 profile로 정한 job 수)을 `M`, configured pause·resume percent를 `P`와
`R`이라 하면, startup에서 다음 경계를 계산한다.

```text
pause job count  = ceil(M * P / 100)
resume job count = floor(M * R / 100)
```

`P`는 `1..100`이고 기본값은 `80`, `R`은 `0..99`이고 기본값은 `60`이다. `R < P`여야 한다.
`running`에서는 pressure count([§1](#1-두-독립된-capacity-authority))가 pause count 이상이면 `paused`로 전이하고, `paused`에서는
resume count 이하이면 `running`으로 전이한다. 두 경계 사이에서는 현재 상태를 유지한다. `M`은 이 경계를 계산하는
수이며 받을 수 있는 job의 최대 수가 아니다. Pressure count는 `M`을 넘을 수 있다.

- **상태를 거는 대상은 이 host에게 요청이 들어오는 socket뿐이다.** `PAUSED`는 "나에게 그만
  보내라"는 말이므로, 보낼 상대가 요청을 보내는 쪽일 때만 뜻이 있다. 아래 표의 두 ROUTER뿐이다.

  | socket | 이 host에게 요청이 오나 | `PAUSED`를 거나 |
  |---|---|---|
  | RouteMesh ROUTER-ROUTER | 다른 node가 보낸다 | **건다** |
  | ClientServer Server ROUTER | Client가 보낸다 | **건다** |
  | ClientServer Client DEALER | 오지 않는다. 자기가 보낸 호출의 답만 온다 | **걸지 않는다** |
  | PUB/SUB, Classic fanout, STREAM | — | **걸지 않는다.** 이 전송 방식은 Core byte HWM이 그대로 제어한다 |

  Client DEALER에 걸지 않는 이유는 둘이다. 거기서 막히는 것은 상대의 요청이 아니라 자기가
  기다리는 답이고, Server는 애초에 Client에게 요청을 보내지 않으므로 멈추라고 알릴 내용이
  없다.
- **`PAUSED`는 Core HWM 값을 바꾸지 않는다.** Core는 remote-pause blocker와 local
  byte-HWM blocker를 독립적으로 합성한다. `RUNNING`은 remote-pause 원인만 제거하므로
  local HWM이 계속 full이면 send는 계속 대기한다. Pressure 상태 자체는 route ready나
  transport liveness를 바꾸지 않는다.
- **Host queue owner는 pressure count 변경 같은 synchronization 경계에서 pressure 상태를
  계산한다.**
  - 상태가 바뀌면 지원 socket snapshot에 새 절대 상태를 적용한다. 상태를 바꾼 실행 흐름이 바로 적용하며, 작업 queue,
    thread pool이나 timer로 넘기지 않는다. 늦게 적용하면 그동안 상대가 계속 보낸다.
  - 한 socket에 적용하는 일은 한 번에 하나만 한다. 적용하는 쪽은 그 차례를 얻은 뒤에 현재 상태를 읽어 적용한다. 그래서 두 전이가
    겹쳐도 마지막에 적용된 값이 현재 상태다.
  - 같은 상태를 반복 적용하지 않고, stale transition이 최신 상태를 덮어쓰지 못하게 한다.
  - Shutdown은 마지막 상태 적용을 무기한 기다리지 않으며, 관측 counter를 정리해도 현재
    상태와 pause duration은 유지한다.
- **이 receive-flow state API가 Framework pressure와 Core send flow 사이의 유일한 runtime
  제어 지점이다.** Framework는 raw flow frame을 만들거나 Core control lane을 범용
  Framework channel로 사용하지 않는다.
- **경계를 넘어도 record를 버리거나 거부하지 않는다.** `PAUSED`는 상대에게 그만 보내라고
  알리는 것일 뿐, 이미 떠난 것을 되돌리지는 못하기 때문이다. 상대 queue와 OS buffer,
  network, 그리고 이쪽 Core queue에 이미 들어와 있던 것은 경계를 넘은 뒤에도 계속 도착한다.

  도착한 것은 `PAUSED`인 동안에도 §3 순서대로 받는다. 받은 application record를 포화를 이유로 버리거나 거부하지 않는다.

  Job memory가 상한에 닿으면 더 받지 않는다([§3](#job-memory)). 받지 않은 것은 이쪽 Core queue에
  그대로 쌓인다. 그러면 Core가 byte 상한에 걸리고, 보내는 쪽이 거기서 막힌다(§1).

내부 확인 조건 — 새 socket은 상태를 적용할 대상 registry에 먼저 게시하고, 자기 차례에 현재 host pressure 상태를
적용한 뒤에 receive를 시작한다. 그래서 게시와 겹친 전이도 그 socket에 적용된다. Close는 먼저 registry에서 socket을 제거한 뒤
진행한다. 이 순서는 registry 구현의 white-box 불변 조건이다. Binding 호출은 queue, registry와 user callback lock 밖에서
수행한다. Close와 경쟁한 lifecycle 결과 외의 설정 실패는 진단과 metric에 기록한다.

## 7. Send completion과의 합성

- **Send completion의 HWM 재시도와 재제출 경계는
  [Submit과 완료 §5](01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.**
- **Framework는 제거된 `send_ready` callback·event, readiness waiter 또는 retry adapter를
  두지 않는다.** 작업을 끝내야 하는 마지막 시점인
  [Deadline](../00-foundation/02-glossary.ko.md#deadline), cancellation, detach와 shutdown은
  기존 operation state
  machine의 첫 terminal 규칙을 따른다. Framework service-wire의 `SendReady` kind `12`는
  Framework service control record이므로 제거된 binding callback과 다른 계약이다.

## 8. 보낼 때의 대기

Binding operation의 제출 횟수와 HWM 대기 소유는
[Submit과 완료 §5](01-submit-and-completion.ko.md#5-backpressure와-오류-분류)가 정의한다.

- **대기의 종료는 operation 계약이 정한다.** Send 대기 종료는
  [Submit과 완료 §7](01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout),
  Logical Multicast 시작 전 대기는 [Submit과 완료 §6](01-submit-and-completion.ko.md#6-logical-multicast와-classic-fanout)과
  [Cancellation과 shutdown §4](03-cancellation-and-shutdown.ko.md#4-logical-multicast-cancellation),
  request timeout은 [Submit과 완료 §9](01-submit-and-completion.ko.md#9-request-completion--완료-경쟁과-timeout-budget)를 따른다.
  밀렸다는 사실 자체는 호출자가 받는 값이 아니다([`Backpressured`](../00-foundation/02-glossary.ko.md#backpressured)).
- **자리가 없다는 것은 오류가 아니다.** 어느 줄도 자리가 없다는 이유로 호출을 거부하거나
  받은 것을 버리지 않는다([오류 모델 §5](../00-foundation/07-framework-error-model.ko.md#bounded-queue-failure)).
- **이 규칙은 결과가 아직 정해지지 않은 구간에만 사용한다.** 이미 끝난 호출 뒤에 생긴 실패는
  호출자에게 돌려줄 결과가 없으므로 관측으로만 남긴다. publish가 시작된 뒤 local target을
  건너뛴 경우, 이동 중 one-way를 버린 경우, 끝난 send의 target이 받지 못한 경우가 그렇다.
- **Framework 내부 작업이 송신 공간을 기다리는 동안 실행 권한을 쥐는지는
  [§3 Permit 반환과 대기 중 자원 점유 금지](#permit-return-and-holding)를 따른다.**

StreamNode의 client→server complete-message
[`MaxMessageSize`](../00-foundation/02-glossary.ko.md#max-message-size)는 이 capacity와 독립된
wire guard다. 6-byte prefix를 제외한 header+payload를 검사하고 기본값은 `64 KiB`이며
server→client outbound에는 적용하지 않는다.

**한도 종류에 따라 terminal 의미를 구분하고 조용히 버리지 않는다.**

| 한도 | 무엇으로 재는가 | 포화 의미 |
|---|---|---|
| Core HWM | 방향별 queued/accounted byte | Core queue에서 sender까지 backpressure |
| Application job queue의 memory | host instance의 job memory([§3](#job-memory)) | cancellable shared-cap wait |
| Application job queue의 수 | STREAM·PUB/SUB·Classic fanout의 합한 수([§3](#job-memory)) | 이 세 종류의 source만 cancellable wait |

어느 경로도 별도 unbounded backlog, polling, busy-spin이나 silent replay를 만들지 않는다. [보낼 자리를 기다리는 ClientServer
reply](../02-channel-transport/03-client-server-channel.ko.md#reply-wait)만 예외로, 기다리는 reply가 있는 동안에 한해 정해진 간격으로 다시 낸다. 기다리는
reply로 job memory가 상한에 닿으면 새 일을 받지 않으므로 대기열이 끝없이 커지지 않는다.

## 9. 큰 payload

- **Pressure count는 job의 수만 센다.** 빈 payload와 큰 payload는 각각 job 하나다.
- **받은 job의 memory는 [§3](#job-memory)의 상한이 막는다.** 큰 payload가 몰리면 수가 적어도 이 상한에 닿아
  receive를 멈춘다. 그러면 byte가 local Core queue에 쌓이고, 그 뒤는 Core HWM의 계약을 따른다.
  `MaxQueuedApplicationJobs`를 payload 크기에 맞춰 조절할 필요가 없다.
- Job memory는 이미 받은 job과 보낼 자리를 기다리는 ClientServer reply만 센다. Core queue의 byte를 읽거나 Core HWM 값을 바꾸지 않는다.
- 단일 message 크기는 `MaxMessageSize`로 따로 제한한다. Core profile을 Framework profile에
  연결하거나 retained-credit lease를 되살리지 않는다.

## 10. 검증 요구

공개 표면(send·publish·request 결과 값, [Application job queue](../00-foundation/02-glossary.ko.md#application-job-queue)
pressure 상태 조회, socket receive-flow 절대 상태, [Runtime metric](../06-observability/02-runtime-metrics.ko.md)
이름)만으로 다음을 확인한다. 각 항목은 contract test 하나로 이어진다. Job memory의 값과 합한 수는 공개 표면에 없으므로, 그
값을 보는 항목은 내부 계상값을 읽는 시험으로 확인한다. "내부 확인 조건"이라고 적은 항목도 같다.

**두 capacity authority의 설정**

- Core profile과 Application job queue profile을 서로 다르게 설정할 수 있고, 둘의 기본값은
  각각 `Balanced`다.
- Pressure count는 record를 받아 owner queue에 넣을 때 늘고 callback의 첫 instruction 직전에 감소한다. 미리 확보한 supply
  permit은 세지 않는다. 받을 record가 없는 host는 `MaxQueuedApplicationJobs`가 `1`이어도 `RUNNING`을 유지한다.
- Job memory의 상한이 [§3](#job-memory)의 식과 같다. 5%가 512 MiB보다 작을 때와 클 때, 알려진 값이 없을 때, Java와 Kotlin에서
  heap의 최댓값이 더 작을 때를 확인한다.
- Job memory는 빈 payload, 여러 part, 1:N, 같은 host에서 만든 job에서 [§3](#job-memory)의 식과 같다. Callback 전에 끝난 job은
  한 번만 뺀다. 모든 job이 끝나면 0이다.

**Permit 획득과 순서**

- Permit이 없으면 다음 ordinary record를 먼저 receive하지 않는다.
- 대기 job 수가 `MaxQueuedApplicationJobs`를 넘어도 RouteMesh와 ClientServer Server의 record를 계속 받고, 받은 것은 모두
  handler로 간다.
- 답을 기다리는 handler 뒤에 `MaxQueuedApplicationJobs`보다 많은 job이 쌓여도, 같은 host의 다른 owner로 이미 도착한 record를 받는다. 이때 host는
  `PAUSED`이므로 상대가 새로 보내는 것은 확인하지 않는다.
- Job memory가 상한에 닿으면 모든 ordinary source가 받기를 멈추고, 내려가면 바로 다시 받는다. 작은 payload와 큰 payload에서
  모두 확인한다. 상한을 넘기 전에 얻은 permit으로 받은 유효한 application record는, callback 전에 취소되거나 끝난 것이
  아니면 모두 handler로 간다.
- STREAM·PUB/SUB·Classic fanout을 함께 쓸 때 합한 수가 effective maximum에 닿으면 이 셋만 멈추고 RouteMesh와
  ClientServer Server는 계속 받는다. 세 source가 동시에 permit을 확보해도 합한 수가 effective maximum을 넘지 않는다. RouteMesh에서 온
  job이 밀려 있어도 STREAM은 합한 수가 effective maximum 아래이면 받는다.
- STREAM에서 받아 같은 host의 Actor로 relay한 job이 밀려도 STREAM이 합한 수에서 멈춘다.
- 합한 수 때문에 기다리는 source가 있어도 뒤에 온 RouteMesh의 waiter가 permit을 얻는다. 두 source가 모두 조건을 만족하면 먼저 기다린
  쪽이 얻고, 기다리던 source를 닫거나 취소하면 다음 source가 얻는다.
- Job memory와 합한 수가 모두 상한에 닿아 있어도 1:N의 나머지 job, STREAM에서 온 relay와 보관했던 record는 기다리지 않고 실행 순서에
  들어간다. RouteMesh에서 온 것은 대기 job의 수와 job memory에만, STREAM·PUB/SUB·Classic fanout에서 온 것은 합한 수에도 더해진다.
- 합한 수의 마지막 자리를 확보한 source가 받을 record 없이 회전을 끝내거나 닫히면, 그 자리는 바로 돌아가고 job memory가 상한 아래이면 기다리던
  다른 source가 그것을 얻는다.
- 확인에 실패한 send·request는 owner queue의 sequence 관측값을 바꾸지 않는다.
- Permit을 기다리는 ordinary ingress는 cancellable하게 기다리고, 그동안에도 terminal
  reply·error completion은 계속 진행한다.
- ClientServer reply가 Core physical head에 도달해 completion으로 식별된 뒤에는 permit을 얻지
  않지만, 앞선 one-way DATA는 ordinary permit을 얻기 전 Core에서 dequeue하지 않는다. Permit
  우회가 Core single FIFO·HWM을 건너뛰지 않는다.
- 한 연결이 계속 보내는 동안에도 다른 연결의 수신이 진행된다.
- 수신 한도가 건수·byte·경과 시간 셋 중 먼저 닿는 것으로 끊기고, 다음 수신 회전이
  이번에 멈춘 연결의 다음부터 시작한다.
- 한 socket이 여러 peer를 대표할 때 회계가 peer 단위로 이루어진다.
- 형식이 맞지 않는 입력은 handler에 도달하지 않는다 — 응답을 기다리는 호출은
  `ProtocolError`로 끝나고, 기다리지 않는 호출은 기록만 남는다.

**Pressure 상태와 socket**

- 80% pause, 60% resume과 경계 사이 hysteresis가 정확하다.
- 새 socket 동기화, close 경쟁과 stale transition이 최신 절대 상태를 깨지 않는다. `PAUSED`와 `RUNNING` 전이가 겹쳐도 마지막에 적용된
  값이 현재 상태와 같다. 새 socket을 게시하는 도중에 전이가 일어나도 같다.
- 작업 queue와 timer를 막아 둔 채로도 상태를 바꾼 실행 흐름이 socket에 적용한다(내부 확인 조건).
- RouteMesh ROUTER-ROUTER socket과 ClientServer Server ROUTER에만 receive-flow state를
  적용하고, ClientServer Client DEALER에는 어떤 상태도 적용하지 않는다.
- Host가 `PAUSED`인 동안에도 Client가 보낸 request의 답이 Client에 도착한다.

**Backpressure와 Core HWM**

- Framework 내부 작업의 송신 공간 대기가 [§3 Permit 반환과 대기 중 자원 점유 금지](#permit-return-and-holding)를 지킨다.
- 송신 공간을 기다리는 send는 시간을 이유로 끝나지 않고, request는 request timeout이 다 되면
  `DeadlineExceeded`로 끝난다. 자리가 없다는 이유로 다른 오류를 받는 호출은 없다.
- 실행 객체별 FIFO에 얼마를 넣어도 record를 거절하지 않는다.
- 이미 완료된 호출 뒤의 실패(publish 시작 후 건너뜀, 완료된 send의 target 실패)는
  caller 결과를 바꾸지 않고 관측에만 남는다.
- Core receive byte HWM이 찼을 때 sender까지 backpressure가 전달되며 record를 버리지
  않는다.
- RouteMesh ROUTER-ROUTER Completion supply는 ordinary permit 포화와 독립적으로 진행한다.
- 송신 공간을 기다리다 재제출이 시작되기 전에 deadline이 지나거나 취소된 request는 자리가 난 뒤에도 전송되지 않는다. RouteMesh와
  ClientServer에서 각각 확인한다. 그런 request가 많이 쌓인 뒤 자리가 나면 살아 있는 request만 전송된다([Submit과 완료 §9](01-submit-and-completion.ko.md#9-request-completion--완료-경쟁과-timeout-budget)).
- 재제출의 시작과 deadline·취소가 겹치면 그 request는 전송될 수 있지만 caller의 결과는 하나다.
- ClientServer DEALER-ROUTER reply는 Core single FIFO의 앞선 DATA와 HWM·PAUSED 뒤에서 늦어질 수
  있으며 configured request timeout이 먼저 끝나면 late reply가 두 번째 terminal을 만들지 않는다.
- Framework가 retained receive, `send_ready` waiter 또는 별도 send retry를 사용하지
  않는다. 보낼 자리를 기다리는 ClientServer reply는 예외이며
  [ClientServer §9](../02-channel-transport/03-client-server-channel.ko.md#9-검증-요구)에서 확인한다.

설정의 구체적인 값은 [Framework API](../00-foundation/06-framework-api.ko.md)가, 상태와 metric 이름은
[Runtime 상태](../06-observability/01-runtime-monitoring.ko.md)와
[Runtime metric](../06-observability/02-runtime-metrics.ko.md)이 정의한다.

---

[Execution 주제 목차](README.ko.md) · [스펙 목차](../README.ko.md) · [이전: 03. 취소와 종료](03-cancellation-and-shutdown.ko.md) · [다음: 05. Payload 소유권과 codec](05-payload-ownership-and-codec.ko.md)

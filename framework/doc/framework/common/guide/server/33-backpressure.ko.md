# Backpressure — 처리보다 도착이 빠를 때

!!! info "이 장을 읽고 나면"

    Core HWM과 Application job queue가 backpressure를 만드는 경로와 운영 지표를 구분할 수 있다.
    이 장의 코드는 [언어별 예제 저장소](https://github.com/zlinksystems/zlink-<언어>-examples)에서 가져온다.

Core HWM은 Core queue의 byte를, Application job queue는 받아 둔 채 handler 시작을 기다리는 job의 memory를 제한한다.
이 장은 두 제한이 sender의 대기와 관찰 지표로 이어지는 경로를 설명한다.

## 1. 처리 능력을 넘는 유입이 발생할 때의 선택지

다음 중 하나가 일어난다.

- **버린다** — 처리량은 유지되지만 message가 사라지고, 무엇이 사라졌는지 확인할 방법도 없다.
- **무한히 쌓는다** — 아무것도 잃지 않지만 memory 사용량이 계속 늘어 결국 process가 종료된다.
- **보내는 쪽을 기다리게 한다** — 받는 쪽의 처리 지연이 보내는 쪽의 송신 지연으로 돌아온다.

ZLink는 세 번째 방식을 사용한다. 이렇게 **받는 쪽의 처리 지연을 보내는 쪽의 송신 대기로
되돌리는 흐름 제어를 backpressure라고 한다.** 한 번 받아들인 application message는 부하를
이유로 버리지 않는다. 따라서 부하가 걸린 상태에서 application에 나타나는 증상은
"message가 사라졌다"가 아니라 "`send`가 느려졌다"다. Classic fanout publish는 대기 상한에 도달하면 `DeadlineExceeded`로 끝난다.

## 2. Core HWM과 Application job queue

Framework host의 backpressure는 서로 다른 두 자원을 제한한다. Core HWM은 일반 send·receive
queue에 남아 있는 byte를 보낸 곳마다 제한한다. Framework의 Application job queue는 받아 둔 채 handler 실행을
기다리는 job을 host instance 전체에서 센다. 세는 것은 둘이고 쓰임이 다르다.

- **수**로는 상대에게 그만 보내라고 알린다. 상대가 멈출 때까지 도착하는 것은 memory에 여유가 있는 동안 계속 받는다.
- **memory**로는 받기를 멈춘다. 상한에 닿으면 새 일반 message를 받지 않는다. 그때 이미 받고 있던 것과, 받기 전에 최종
  reply·error로 식별되는 것은 이 제한을 받지 않는다.

RouteMesh와 ClientServer의 상대에게는 알릴 수 있으므로 memory로만 멈춘다. STREAM, PUB/SUB, Classic fanout의 상대에게는
알릴 방법이 없어 수로도 멈춘다. 정확한 규칙은
[Application job queue](../../../common/spec/server/01-execution/04-application-job-queue-and-backpressure.ko.md#job-memory)가 정한다.

Core queue가 application message를 binding·Framework에 넘기면 그 message는 Core receive HWM에
더는 포함되지 않는다.

Application job queue의 처리 자리는 receive 직전에 확보하고 실제 사용자 callback이 시작하는 순간
비운다. Handler가 시작된 뒤 비동기 I/O를 기다리는 동안에는 그 자리를 다시 차지하지 않는다.

Message payload는 최종 reply나 error가 필요할 때까지 Framework가 보관하지만 Core HWM을 계속
차지하지 않는다.

<iframe class="zlink-diagram" src="/common/diagrams/04-flow.html" title="Backpressure 경로 — 송신에서 수신까지, 응답은 점선으로" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/04-flow.html" target="_blank">↗ 크게 보기</a></p>

받아 둔 job의 memory가 상한에 닿으면, 받기 전에 최종 reply·error임을 알 수 있는 message를 제외한 일반 message는 다시 자리가 날
때까지 받지 않는다. 이미 받아들인 message를 부하 때문에 버리거나 capacity error로 바꾸지 않는다. 받지 않은 것은 Core 일반
receive queue에 쌓이고, 그 queue가 차면 보낸 곳별 byte HWM이 압력을 sender까지 전달한다.

## 3. 동작 원리

### 3.1 송신 잠금 판단 기준

보내기를 멈출지 여부는 **자기 process 안의 값 하나**로 판단한다. 상대에게 얼마나 보내도
되는지 묻지 않고, 아직 상대가 가져가지 않은 message의 byte 합이 송신 queue의 상한에 닿으면
그 상대로 가는 송신을 잠근다. 상한에 닿는 이유는 여럿이다.

<p><a href="/common/diagrams/zlink-tour.html#backpressure" target="_blank">▶ 둘러보기에서 직접 눌러 보기 — Backpressure</a></p>

- 짧은 시간에 평소보다 훨씬 많이 보냈다.
- 평소와 같은 건수를 보냈지만 payload가 커서 같은 byte를 더 빨리 채웠다.
- 네트워크가 느려 queue가 평소만큼 비워지지 않는다.
- 받는 쪽이 처리하지 못해 전송 경로가 막혔다.
- 연결이 끊겨 재연결하는 동안 내보낼 곳이 없다.

### 3.2 수신 지연이 송신으로 전파되는 경로

받는 쪽은 두 가지를 한다. 기다리는 job의 수가 경계에 닿으면 상대에게 그만 보내라고 알리고, 그 job의 memory가 상한에 닿으면
받기를 멈춘다. 둘은 따로 정해지므로, 큰 message가 몰리면 알리기 전에 받기를 먼저 멈출 수도 있다.

**수가 경계에 닿으면 — 상대에게 알린다.** 받는 쪽 handler가 처리 속도를 못 따라가 기다리는 job의 수가 경계(기본 80%)에 닿으면,
RouteMesh와 ClientServer의 상대에게 그만 보내라고 알린다. 알림을 받은 쪽의 새 `send`는 기다린다. 이미 보낸 것은 계속 도착하고,
받는 쪽은 memory에 여유가 있으면 그것도 받는다. 수가 다른 경계(기본 60%) 이하로 내려가면 다시 보내도 된다고 알린다.

알릴 수 없는 상대이거나 memory가 상한에 닿으면 아래 세 단계를 거친다.

**1단계 — 받아 둔 job의 memory가 상한에 닿는다.** Framework는 다음 일반 message를 받지 않는다. STREAM, PUB/SUB, Classic
fanout은 셋을 합한 수가 상한에 닿아도 받지 않는다.

**2단계 — 받는 쪽 Core receive queue의 byte 상한에 닿는다.** Framework가 일반 message를 더 받지 않으면
Core receive queue의 byte가 쌓인다. 보낸 곳별 receive HWM에 닿으면 sender 쪽 흐름이 늦어진다.

**3단계 — 보내는 쪽 송신 queue도 못 비운다.** 받는 쪽으로 더 보낼 수 없는 동안 sender의 일반 send
queue도 비워지지 않아 `send`가 기다린다. Binding은 고른 대상에 operation 하나를 제출하고, Core가 그
operation의 HWM 대기를 처리한다. Framework는 기다리는 operation을 다시 보내거나 다른 대상으로 바꾸지
않으며, deadline 안에 끝나지 않거나 대상 연결이 끊기면 그 operation은 오류로 끝난다.

```text
받는 쪽 handler가 처리 속도를 못 따라감
  → 기다리는 job 수가 경계에 닿아 상대에게 그만 보내라고 알림 (RouteMesh, ClientServer)
  → 그래도 쌓이면 job의 memory가 상한에 닿아 더 받지 않음
  → 받는 쪽 Core receive queue의 byte 상한에 닿음
  → 보내는 쪽 송신 queue도 못 비워 send가 기다림
```

조절할 수 있는 두 상한은 [영향을 주는 옵션](#5-영향을-주는-옵션)에 있다. 관찰할 수 있는 것은 `send`가
capacity를 기다린다는 사실뿐이며, 대기 시간만으로 어디에서 막혔는지는 알 수 없으므로
[정체 발생 확인 방법](#6-정체-발생-확인-방법)에서 양쪽 상태를 함께 확인한다. Framework는 message를
버리지도, 재시도하지도, 다른 대상으로 바꾸지도 않는다.

### 3.3 Reply 연결이 포화를 우회하는 경로

받아 둔 job은 handler가 시작하는 순간 하나 빠지고, handler가 기다리는 동안 다시 세지 않는다.
이미 보낸 요청의 답장과 오류는 다른 줄로 오므로 유입이 막혀도 계속 돌아온다.

자리가 나면 지금 받을 수 있는 source 가운데 가장 오래 기다린 것이 먼저 받는다. 수의 상한 때문에 기다리는 STREAM은
RouteMesh를 막지 않는다. receive 전에 최종 reply·error로 식별되는 record는 일반 처리 자리와 Core HWM을
사용하지 않지만, 그 밖의 control·잘못된 record는 분류를 마칠 때까지 처리 자리를 사용한다.

한 상대와 연결하면 두 개의 경로를 만든다.

**Application 연결**은 일반 message와 request뿐 아니라 Framework heartbeat, topology,
relocation과 service-wire `SendReady` kind `12`를 나른다. 이 Framework control은 이 연결의 FIFO에
남는다.

**Reply 연결**은 이미 보낸 request의 최종 reply와 error reply를 나르며 Framework의
범용 control channel이 아니다.

경로를 나누는 이유는 backlog가 차서 수신을 멈출 때 reply까지 같은 경로에 있으면 이미 보낸
request가 완료되지 못하고 그 handler도 끝나지 못해 backlog가 줄어들 방법이 없어지기
때문이다. Reply 연결은 application 수신이 멈춘 동안에도 계속 읽으므로 진행 중이던
request가 정상적으로 끝나고, 다음 job이 실행을 시작하면서 backlog가 내려간다.

두 경로 사이에는 공통 도착 순서가 없다. 같은 상대가 보낸 것이라도 Reply 연결의 최종
reply가 Application 연결의 message를 앞지를 수 있으므로, handler는 도착 순서로 선후 관계를
판단하지 않는다.

## 4. API에 드러나는 backpressure

### 4.1 send가 `async`인 이유 {#send-backpressure}

send는 응답을 기다리지 않지만, 기다려야 하는 대상이 하나 있다 — **보낼 자리**다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:channel-send-call"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Client/main.cpp:channel-send-call"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:channel-send-call"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/PlayerEndpoints.kt:channel-send-call"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Client/main.ts:channel-send-call"
    ```


Framework는 binding operation 하나만 시작한다. Core는 capacity 대기 토큰을, binding은 재제출과
`admitted` completion을 소유한다. Send는 시간 상한과 caller cancellation 없이 기다린다. Capacity 회복
뒤 admission이면 정상 완료하고, 대기 중 route 제거는 `Unavailable`, socket close나 runtime shutdown은
`ShuttingDown`으로 끝난다. Classic fanout publisher만 송신 timeout을 사용한다.
Application은 capacity 대기의 최종 결과를 받으며 내부 `EAGAIN`을 직접 관찰하지 않는다.

**Framework는 두 번째 operation을 만들거나 다시 보내지 않는다** — 최종 실패 뒤 새
operation으로 재시도할지, 버릴지, 사용자에게 실패를 알릴지는 application이 정한다.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:channel-request-call"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Client/main.cpp:channel-request-call"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:channel-request-call"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/PlayerEndpoints.kt:channel-request-call"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Client/main.ts:channel-request-call"
    ```


다시 보내도 되는지는 application이 업무 규칙에 따라 판단한다. **같은 명령이 두 번 도착해도
결과가 같을 때만** 재시도가 안전하다 — 주문 취소는 두 번 도착해도 취소된 상태 하나로
끝나지만, 결제 승인은 두 번 승인될 수 있다.

후자라면 재시도 대신 실패를 호출자에게 전달하거나, 명령에 고유 id를 실어 받는 쪽이 중복을
걸러내도록 한 다음에 재시도한다.

재시도하더라도 곧바로 다시 보내면 아직 비워지지 않은 queue에 요청을 다시 쌓아 정체를
키우므로, 재시도 사이에 간격을 둔다.

기다리는 동안 대기하는 것은 그 호출뿐이며, 실행 thread는 다른 작업을 처리한다.

Classic fanout publisher는 정해진 대기 상한까지 capacity가 회복되지 않으면 `DeadlineExceeded`로 끝난다.
일반 send에는 대기 시간에 따른 실패가 없으므로 보내는 쪽 동시성과 수신 처리량을 함께 확인한다.

Target은 binding operation을 시작하기 전에 한 번 확정한다. Node를 직접 지정하거나 Spot · Actor
ID로 보내는 호출은 지정한 exact target을 사용하고, channel 이름으로 보내는 호출은 operation을
시작하기 직전에 그 channel의 현재 후보 하나를 고른다. **Operation을 시작한 뒤 Core capacity 대기와 binding 재제출이
진행되는 동안에는 어느 호출도 target을 다시 선택하지 않는다.** 이후 시작한 새 channel
operation은 그때 바뀐 후보를 고를 수 있다.

### 4.2 request의 timeout 경계

request는 보낼 자리와 상대의 reply를 모두 기다리므로, 정체가 일어난 구간에서는
`Timeout(...)`이 실질적인 상한이다. 특히 **handler 안에서 다시 request를 보내는 흐름에는
유한한 timeout을 반드시 지정한다.**

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:mesh-register"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Server/main.cpp:mesh-register"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Server/src/main/java/systems/zlink/tutorial/server/ServerApplication.java:mesh-register"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Server/src/main/kotlin/systems/zlink/tutorial/server/ServerApplication.kt:mesh-register"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Server/main.ts:mesh-register"
    ```


timeout은 backpressure를 조절하는 수단이 아니라 **더 기다리지 않는 경계**다. 보낼 자리를 기다리는 동안 timeout이 지나거나
취소하면 Framework는 그 request를 거두고, 그 뒤에는 자리가 나도 새로 전송하지 않는다. 다만 거두는 순간 이미 시작한 전송은 나갈
수 있으므로, timeout이나 취소로 끝났다고 해서 전송되지 않았다고 볼 수는 없다. 이미 전송된 뒤에 호출자가 timeout으로 끝나면
remote handler의 실행은 취소되거나 되돌려지지 않는다.

## 5. 영향을 주는 옵션

| 옵션 | 무엇을 정하나 | 설정 자리 |
| --- | --- | --- |
| Classic fanout publisher의 send timeout | admission을 기다리는 상한 | channel의 fanout builder. 설정 계약은 [Channel messaging §7](../../../common/spec/server/02-channel-transport/02-channel-messaging.ko.md#7-classic-fanout과의-경계liveness-beacon-topic-예약)을 따른다. |
| — | 실제로 적용되는 값은 **보내는 경로마다 다르다**(아래) | — |
| `SendHighWaterMark` | 상대별로 **보내려고** 보관할 수 있는 byte. `0`은 무제한 | `ConfigureRouterSocket()` |
| `ReceiveHighWaterMark` | 상대별로 **받아서** 보관할 수 있는 byte. `0`은 무제한 | `ConfigureRouterSocket()` |
| `CoreHwmMemoryLimitBytes` · `CoreHwmBudgetBytes` · `CoreHwmProfile` | Core context의 ordinary queue byte budget | root inbound-dispatch 설정 |
| `ApplicationJobQueueProfile` · `MaxQueuedApplicationJobs` · pause/resume threshold | Profile이나 manual 값이 job 수를 정하고, 두 비율은 그 수에서 상대에게 알리는 경계를 계산한다. STREAM·PUB/SUB·Classic fanout은 비율이 아니라 그 수 자체에 닿으면 새로 받지 않는다 | root inbound-dispatch 설정 |

Send·reply·relay와 commit된 Logical Multicast의 target별 제출에는 시간 상한과 caller cancellation이 없다.
Route resolve와 ClientServer ready 대기도 같은 계약을 따른다. Request timeout은 outbound admission과
reply 대기를 함께 제한하며 socket send timeout과 결합하지 않는다. STREAM reply에는 client의 request
timeout을 전달하지 않는다.

Classic fanout publisher만 송신 timeout을 사용한다. 기본값과 값의 범위는
[Submit과 completion §7](../../../common/spec/server/01-execution/01-submit-and-completion.ko.md#7-one-way-send의-대기-종료와-classic-fanout-send-timeout)을 따른다.

두 HWM은 방향만 다를 뿐 성격이 같다. 각각 **자기 node가 들고 있을 byte**를 정하고, 그
한도가 상대 쪽 흐름으로 이어진다. 값을 정할 때는 다음을 확인한다.

- **올리면** 순간 폭주를 더 흡수하고, **내리면** 혼잡이 더 일찍 드러난다.
- **이 값은 socket 방향별 physical queue에 적용되는 manual 상한이다.** Core context 전체
  budget이나 Application job queue 상한으로 해석하지 않는다.
- **high-water mark를 올리는 것이 기본 대응은 아니다.** 상한을 키우면 혼잡이 memory로
  흡수되어 처리 지연이 커진다. 처리
  지연이 계속된다면 상한이 아니라 처리 쪽(수신 node 수, handler 실행 시간)을 확인한다.

Manual socket HWM을 지정하지 않아도 Framework가 connection 수 구간표를 계산하지 않는다.
Framework root는 Core memory 설정을 같은 Core context에 전달하고, Core가 physical queue census와
방향별 HWM을 계산한다. Application job queue는 이 byte 계산과 별도로 받아 둔 job을 센다.

### 5.1 Core HWM — Core가 소유하는 byte budget

Root inbound-dispatch 설정에서 다음 값을 지정한다. 정확한 언어별 표기는 `16. Options`와
exact interface에서 확인한다.

| 설정 | 용도 |
| --- | --- |
| `CoreHwmMemoryLimitBytes` | Core budget 계산과 연결 수용 판정에 쓰는 양수 memory limit(byte). 생략하면 Core가 감지한 process·container hard limit 또는 physical memory를 쓴다 |
| `CoreHwmBudgetBytes` | profile 계산보다 우선하는 양수 manual Core budget |
| `CoreHwmProfile` | Core Auto-budget profile. 기본값은 `Balanced` |

Framework와 binding은 profile 비율을 적용하거나 budget을 connection 수로 나누지 않는다. 실제
effective budget, 방향별 queue HWM, Core가 보유 중인 byte(`accounted byte`)와 blocked ratio는 Core snapshot을 그대로 읽는다.
`CoreHwmBudgetBytes`는 process RSS hard cap이 아니므로 RSS·managed heap과 allocator overhead는 별도로
관찰한다([runtime monitoring](../../../common/spec/server/06-observability/01-runtime-monitoring.ko.md)).

운영에서 manual budget을 사용할 때는 production과 같은 payload 분포와 connection 수에서 Core
snapshot의 current·peak byte, blocked ratio, throughput, latency와 process memory를 함께
측정한다. 측정 절차는 [perf §23](../../../common/perf/README.ko.md#23-core-hwm과-application-job-queue-운영값-측정)이
다룬다.

### 5.2 HWM을 직접 지정할 때

`SendHighWaterMark`나 `ReceiveHighWaterMark`는 socket 방향별 manual HWM이다. Core context의
`CoreHwmBudgetBytes`와 단위는 byte로 같지만 owner와 적용 범위가 다르다. Manual socket HWM은
해당 방향의 queue에 적용하고 Core Auto budget을 대신 계산하는 값이 아니다.

- **`0`은 무제한이라는 뜻이다.** 상한을 없애는 설정이므로 "기본값으로 두겠다"는 의미로
  `0`을 사용하지 않는다. Core Auto 계산을 사용하려면 manual 값을 지정하지 않는다.
- **한 방향씩 따로 적용된다.** 한쪽만 지정하면 반대 방향은 Core가 계산한 HWM을 사용한다.
- **Reply lane에는 적용하지 않는다.** Receive 전에 최종 reply·error임을 식별할 수
  있는 진행 경로에는 public send·receive HWM을 복사하지 않는다.

### 5.3 Application Job Queue HWM — host 전체에서 받아 둔 job

받아 둔 채 handler 시작을 기다리는 job을 Framework host instance 전체에서 센다. **그만 보내라고 알리는 것은 수로, 받기를 멈추는
것은 memory로** 정한다. Core HWM과 함께 backpressure를 만들지만 Core queue의 byte를 세지 않는다.

- **memory의 상한**은 설정하지 않는다. Core가 쓰는 memory limit의 5%이고 512 MiB를 넘지 않는다. Java와 Kotlin은 JVM heap의
  최댓값도 견줘 작은 쪽의 5%를 쓴다. Job 하나는 payload의 두 배에 4 KiB를 더해 센다.
- **수의 경계**는 아래 표의 설정으로 정한다.

| | Core HWM | Application Job Queue HWM |
| --- | --- | --- |
| owner | Core context의 origin별 ordinary queue | Framework host instance의 shared queue |
| 단위 | Core가 보유 중인 byte | 받아 둔 job의 수와 memory |
| 세기 시작 | Core queue admission | 받은 job을 실행 대기열에 넣을 때 |
| 반환 | Core queue가 frame 소유권을 내놓을 때 | 사용자 callback의 실제 첫 instruction 직전 |
| 포화 결과 | 해당 보낸 곳의 sender가 기다린다 | 수의 경계: 상대에게 그만 보내라고 알린다. memory의 상한: 다음 일반 message를 받지 않는다 |
| 설정 | `CoreHwmMemoryLimitBytes` · `CoreHwmBudgetBytes` · `CoreHwmProfile` | `ApplicationJobQueueProfile` · `MaxQueuedApplicationJobs` · `ApplicationJobQueuePauseThresholdPercent` · `ApplicationJobQueueResumeThresholdPercent` |

Manual `MaxQueuedApplicationJobs`는 `1..2,147,483,647` 범위의 정확한 job 수이고, 아래 두 경계를 이 수로 계산한다. RouteMesh와
ClientServer가 받는 수를 제한하지 않으므로 기다리는 job이 이보다 많을 수 있다. STREAM, PUB/SUB, Classic fanout은 셋의 기다리는
job과 미리 확보한 자리를 합한 수가 여기에 닿으면 새로 받지 않는다. 이미 받은 message 하나에서 job이 더 생기면 이 수를 넘을 수
있다. `0`은 unlimited가 아니라 startup configuration error다. Manual 값이 없으면 effective processor 수와 profile을 사용해
startup에서 한 번 계산한다.

Framework는 기본적으로 기다리는 job이 이 수의 80%에 도달하면 `paused`, 60% 이하로
회복되면 `running`으로 바꾼다. Pause 값은 올림, resume 값은 내림으로
계산한다. 받기 전에 미리 확보한 자리는 세지 않는다. `ApplicationJobQueuePauseThresholdPercent`(`1..100`)와
`ApplicationJobQueueResumeThresholdPercent`(`0..99`)로 조정할 수 있지만 resume 값은 pause
값보다 작아야 한다.

Pressure 상태 자체는 readiness나 liveness를 바꾸지 않는다.

상대에게 알리는 socket은 RouteMesh의 ROUTER와 ClientServer Server의 ROUTER뿐이다. PUB/SUB와 STREAM에는 이 pressure
상태를 적용하지 않는다.

| profile | effective processor 하나당 job |
| --- | ---: |
| `Compact` | 32 |
| `LowLatency` | 64 |
| `Balanced`(기본) | 128 |
| `Throughput` | 256 |

`CoreHwmProfile`과 `ApplicationJobQueueProfile`은 같은 label을 사용하지만 서로 다른 public type과
계산이다. Profile은 benchmark를 시작하기 위한 bootstrap 값이다.

운영에서는 목표 CPU 사용률과 허용 latency에서 queued job의 분포, payload 크기 분포와 process memory를 함께 측정해 manual job
수를 정한다.

큰 payload가 몰려도 이 수를 낮출 필요가 없다. 받아 둔 job의 memory가 상한에 닿으면 수가 적어도 받기를 멈춘다.

Memory가 상한에 닿으면 새 일반 message는 모두 자리가 날 때까지 기다린다. 합한 수가 상한에 닿으면 STREAM, PUB/SUB, Classic
fanout만 기다린다. 자리가 나면 그때 받을 수 있는 source 가운데 가장 오래 기다린 것이 먼저 받는다. Receive 전에 식별할 수 있는
최종 reply·error는 이 처리 자리를 사용하지 않는다.

## 6. 정체 발생 확인 방법

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/samples/ZoneWorld/Server/ZoneNode/Program.cs:doc-monitoring-flow"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/samples/TicTacToe/Server/Play/play_server_host_factory.hpp:doc-monitoring-flow"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/samples/java/ZoneWorld/Server/src/main/java/systems/zlink/samples/zoneworld/server/Program.java:doc-monitoring-flow"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/samples/kotlin/ZoneWorld/Server/src/main/kotlin/systems/zlink/samples/kotlin/zoneworld/server/Program.kt:doc-monitoring-flow"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/samples/ZoneWorld/Server/ZoneNode/zone-node-module.ts:doc-monitoring-flow"
    ```


message flow 기록에 `backpressured`가 남았다면 보낼 자리를 기다리는 일이 실제로 일어났다는
뜻이다. 함께 확인하는 메트릭은 `zlink.mesh_node.request.timeouts`(request가 경계에 걸린
횟수)다.

어느 실행 대상이 지연의 원인인지는 handler 실행 시간과 node별 처리 지표로 좁힌다
(`11. Monitoring` 장 · [12-operations](12-operations.ko.md)).

Byte 압력은 `zlink.host.core_hwm.effective_budget`, `applied`, `accounted`와 `blocked_ratio`를
함께 본다. Handler 시작 전 job 압력은 `zlink.host.application_job_queue.limit`, `jobs`,
`capacity_waiters`, `capacity_waits`와 `capacity_wait_duration`을 본다. Metrics reset은 current
gauge를 유지하고 peak를 current로 재기준화하며 현재 epoch의 count·duration만 0으로 만든다.

`zlink.mesh_node.messages.dropped`는 backpressure 지표가 아니다. 이 값이 오르면 부하가
아니라 별도의 확인된 사유로 message가 버려진 것이므로 `reason` attribute를 먼저 본다.

## 7. Framework runtime 적용 범위

공통 동작은 모든 언어에서 같고, 언어별 문서는 option과 monitoring API의 표기와 호출 형태만 다룬다.
설정과 status·reset 의미는 [Framework API](../../../common/spec/server/00-foundation/06-framework-api.ko.md)와
[runtime monitoring](../../../common/spec/server/06-observability/01-runtime-monitoring.ko.md)을 참고한다.

## 8. 자주 발생하는 문제

| 증상 | 원인과 확인할 것 |
| --- | --- |
| 흐름 제어 신호(FLOWSTATE)를 쉬지 않고 보내면 `DONTWAIT` 일반 송신이 `BACKPRESSURED`될 수 있다 | 흐름 제어 frame은 HWM admission을 우회하지만 같은 socket의 일반 송신과 byte 장부를 공유한다. 흐름 제어 신호는 송신 진행에 맞춰 보낸다 ([ZMP §4.1](../../../../../../core/doc/spec/core/protocol/01-zmp.en.md#41-request-reply-lane)). |
| Classic fanout publish가 `DeadlineExceeded`로 끝난다 | 보낼 자리가 끝까지 생기지 않았다. 상한을 올리기 전에 받는 쪽의 Core `blocked_ratio`, Application job queue waiter와 handler 실행 시간을 확인한다. |
| Core 보유 byte는 낮은데 수신이 기다린다 | 받아 둔 job의 memory가 상한에 닿았거나, STREAM·PUB/SUB·Classic fanout의 합한 수가 상한에 닿았을 수 있다. `queued`와 capacity waiter를 확인한다. |
| `queued`가 `limit`보다 크다 | 정상이다. `limit`은 상대에게 알리는 경계를 계산하는 수이고 RouteMesh와 ClientServer가 받는 수를 제한하지 않는다. 받기는 memory의 상한에서 멈춘다. |
| Handler가 시작됐는데 job 수가 줄지 않는다 | executor task 게시가 아니라 사용자 callback의 실제 첫 instruction에서 처리 자리를 비운다. 시작 gate가 열렸는지 확인한다. |
| `MaxQueuedApplicationJobs = 0`을 주었더니 시작이 실패한다 | `0`은 unlimited가 아니다. Auto 값을 사용하려면 manual 값을 지정하지 않는다. |
| 두 profile을 같은 값으로 바꿨는데 byte와 job 상한이 같은 비율로 움직이지 않는다 | `CoreHwmProfile`과 `ApplicationJobQueueProfile`은 label만 같고 계산과 단위가 다르다. |
| Application job queue가 포화됐는데 reply는 완료된다 | receive 전에 식별할 수 있는 최종 reply·error는 shared 처리 자리와 일반 Core HWM을 우회하므로 정상이다. |
| 상한을 올렸더니 증상이 늦게 나타난다 | 혼잡이 memory로 흡수되면 실패가 늦게 드러난다. 혼잡을 줄이려면 상한과 수신 처리량을 함께 검토한다. Classic fanout publisher의 대기 상한은 channel의 fanout builder에서 설정한다([Channel messaging §7](../../../common/spec/server/02-channel-transport/02-channel-messaging.ko.md#7-classic-fanout과의-경계liveness-beacon-topic-예약)). |
| `Publish`는 정상 완료했는데 구독자가 받지 못했다 | publish의 완료는 보낼 준비가 끝나 runtime이 제출을 받아들였다는 뜻까지다. 전달·재전송·ack는 제공하지 않는다([Channel 메시징](30-channel-patterns.ko.md#7-호출이-끝났다는-것의-의미)). |
| handler 안의 request가 오래 멈춘다 | 양쪽 처리가 동시에 지연되면 유한한 timeout이 회복의 시작점이다. nested request에 `Timeout(...)`을 지정한다. |
| 한 node가 느린데 다른 호출까지 늦다 | 송신 queue는 상대별로 따로 있지만, 같은 handler 안에서 기다리면 그 handler의 실행 자리도 함께 점유된다. 응답이 느린 대상으로 보내는 호출은 같은 handler에 함께 두지 않는다. |

## 9. 관련 문서

- 옵션 기본값과 변경 시점: `16. Options` 장 §3
- one-way submit과 완료 경계의 정식 계약:
  [비동기 실행 정책](../../../common/spec/server/01-execution/README.ko.md)
- Core HWM과 Application job queue 설정:
  [Framework API §2.1](../../../common/spec/server/00-foundation/06-framework-api.ko.md#3-core-memory-budget과-application-job-queue-설정)
- status·metric과 reset 의미:
  [runtime monitoring](../../../common/spec/server/06-observability/01-runtime-monitoring.ko.md) ·
  [runtime metrics](../../../common/spec/server/06-observability/02-runtime-metrics.ko.md)
- 소켓 설정 표면: [언어별 topology 공개 계약](../../../common/spec/server/languages/README.ko.md)
- socket option의 byte 단위 계약: [core guide의 socket option](../../../../../../core/doc/guide/12-socket-options.ko.md)
- 다음 축: [Channel 메시징](20-channel-messaging.ko.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>

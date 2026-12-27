# 12. 운영 — 런타임 메트릭 · graceful drain · readiness

!!! info "이 장을 읽고 나면"

    runtime metric을 수집하고 readiness·drain을 배포 절차에 연결할 수 있다.
    각 언어 code tab은 운영에 사용하는 public runtime surface를 보여 준다.

## 1. 제공하는 기능

서비스를 운영에 올리면 `11. Monitoring` 장의 이벤트 관측 외에 다음 항목이
더 필요하다.

1. **메트릭** — CCU, queue 깊이, 요청 지연 같은 수치를 대시보드로 본다.
2. **graceful drain** — 배포·축소로 node를 내릴 때 접속 유저를 튕기지 않고 정리한다.
3. **readiness** — "이 node가 새 요청을 받아도 되는가"를 배포 인프라에 알린다.

framework는 메트릭 계기와 host 종료 시의 drain 절차를 제공한다. application은 meter 이름을 수집
파이프라인에 넣고, 배포 환경이 호출할 readiness endpoint를 공개 runtime 조회 API로 구성한다.
대규모 접속을 계획할 때는 배포 host의 파일·소켓·포트 한도도 함께 확인한다([운영체제 연결 한도](#os-connection-limits)).

처음 나오는 용어는 다음과 같다.

| 용어 | 한 줄 풀이 |
|---|---|
| Meter / 계기(instrument) | 언어 표준 메트릭 방출 단위. counter·gauge·histogram이 계기다 |
| OpenTelemetry(OTel) | 메트릭·트레이스 수집 표준. Prometheus 등 exporter로 내보낸다 |
| Relocate | stateful object를 compatible target으로 이전하고 host를 `Relocated` 상태로 만드는 operation |
| Shutdown | 새 relocation 없이 local resource를 bounded cleanup하는 operation |
| readiness probe | "새 요청을 받아도 되는가"를 묻는 배포 인프라의 상태 확인 |

## 2. 런타임 메트릭

Framework의 계기와 message-flow 기록은 언어별 collector에 연결한다. Application이
각 언어의 provider와 exporter를 구성하며, Framework는 내장 scrape server를 두지 않는다.

=== "C#/.NET"

    ```csharp
    builder.Services.AddOpenTelemetry()
        .WithMetrics(metrics => metrics
            .AddMeter("zlink.framework")
            .AddPrometheusExporter());
    ```

=== "C++"

    ```cpp
    auto sdk = std::make_shared<opentelemetry::sdk::metrics::MeterProvider>();
    // SDK에 application 소유 reader와 exporter를 구성한다.
    app.use_metric_provider(
        opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider>(sdk));
    app.logging().use_file("zlink.log");
    auto &options = app.add_zlink_framework();
    options.configure_dispatch().message_flow(
        zlink::framework::message_flow_log_mode_t::normal);
    ```

=== "Java"

    ```java
    // Spring Boot starter가 application의 MeterRegistry를 Framework 계기에 연결한다.
    @EnableZLinkFramework
    @SpringBootApplication
    class Application {}
    ```

=== "Kotlin"

    ```kotlin
    // Spring Boot starter가 application의 MeterRegistry를 Framework 계기에 연결한다.
    @EnableZLinkFramework
    @SpringBootApplication
    class Application
    ```

=== "Node/TypeScript"

    ```typescript
    // Exporter를 포함해 구성한 SDK provider를 OpenTelemetry global API에 등록한다.
    const meterProvider = new MeterProvider({ readers: [prometheusExporter] });
    ```


언어별 수집 이름은 다음과 같다.

=== "C#/.NET"

    .NET metric 이름은 `zlink.framework`, trace source 이름은 `Zlink.Framework`다. OTel tracing 설정에서
    `AddSource("Zlink.Framework")`를 등록한다. OTel을 쓰지 않는 .NET application은 `MeterListener`에서
    `zlink.framework`를 구독할 수 있다.

=== "C++"

    C++은 `app_t::use_metric_provider(...)`로 metric provider를 연결하고, message-flow 기록은 application이
    구성한 logger로 보낸다. C++에는 OpenTelemetry `Tracer` source가 없다.

=== "Java"

    Java/Kotlin Spring Boot starter는 application의 Micrometer `MeterRegistry`에 `zlink.*` 계기를
    연결한다. Message-flow 기록은 SLF4J logger category
    `systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer`로 전달하며 OTel `Tracer`는
    없다.

=== "Kotlin"

    Java/Kotlin Spring Boot starter는 application의 Micrometer `MeterRegistry`에 `zlink.*` 계기를
    연결한다. Message-flow 기록은 SLF4J logger category
    `systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer`로 전달하며 OTel `Tracer`는
    없다.

=== "Node/TypeScript"

    Node.js는 `metrics.setGlobalMeterProvider(...)`와 `trace.setGlobalTracerProvider(...)`로
    OpenTelemetry SDK provider를 등록한다. Framework는 meter `zlink.framework`와 tracer `@zlink-
    systems/framework`를 조회한다.

대시보드와 exporter 선택은 application 몫이다.

계기 카탈로그는 다음 표가 MeshNode, object·STREAM, location·fanout의 측정값과 단위를 정리한다.
세부 라벨·단위·종류는 [Runtime Metrics](../../../common/spec/server/06-observability/02-runtime-metrics.ko.md)와
[Host relocation 전체 흐름](../../../common/spec/server/05-location-relocation/05-host-relocation-flow.ko.md#16-관측-정보)을 참고한다.

| 계기 | 무엇을 재나 |
|---|---|
| `zlink.stream.connections.active` | 활성 STREAM 연결 수(CCU) |
| `zlink.stream.connections.opened` | 누적 STREAM 연결 시작 수 |
| `zlink.stream.connections.closed` | 누적 STREAM 연결 종료 수 |
| `zlink.spot.count` | 활성 spot 수 |
| `zlink.actor.count` | 활성 Actor 수 |
| `zlink.relocation.started` | Actor·User·Instance Spot relocation 시작 누계 |
| `zlink.relocation.completed` | relocation terminal 결과 누계 |
| `zlink.relocation.duration` | prepare부터 terminal phase까지의 시간 |
| `zlink.relocation.bytes` | 이동한 relocation payload의 encoded 크기 |
| `zlink.instance_spot.activations` | Instance Spot activation 결과 누계 |
| `zlink.instance_spot.activation.duration` | 첫 주소 확인부터 Ready 또는 terminal 실패까지의 시간 |
| `zlink.instance_spot.pending.messages` | activation barrier 앞에서 기다리는 message 수 |
| `zlink.instance_spot.pending.bytes` | activation barrier 앞에서 예약한 payload byte 수 |
| `zlink.instance_spot.claim.conflicts` | Instance location claim 충돌 누계 |
| `zlink.mesh_node.peers.configured` | descriptor에 존재하는 peer 수 |
| `zlink.mesh_node.peers.connected` | transport가 연결된 peer 수 |
| `zlink.mesh_node.peers.ready` | admission과 handler readiness를 통과한 peer 수 |
| `zlink.mesh_node.channels.ready_members` | ChannelName select-one에 사용할 수 있는 member 수 |
| `zlink.mesh_node.channel.selection_failures` | Select-one에 사용할 member가 없었던 횟수 |
| `zlink.mesh_node.requests.inflight` | reply를 기다리는 request 수 |
| `zlink.mesh_node.request.duration` | request submit부터 terminal completion까지의 시간 |
| `zlink.mesh_node.request.timeouts` | request timeout 누계 |
| `zlink.mesh_node.messages.dropped` | Framework가 원인을 확인한 one-way drop 누계 |
| `zlink.fanout.published` | classic fanout publish 누계 |
| `zlink.fanout.received` | classic fanout receive 누계 |
| `zlink.fanout.dropped` | Framework가 원인을 확인한 classic fanout drop 누계 |
| `zlink.location.store.errors` | Location Store의 read·write·lease failure 누계 |
| `zlink.location.owner_lease.renew.failures` | owner lease 갱신 실패 누계 |
| `zlink.location.owner_lease.renew.lateness` | 예정 시각 대비 owner lease 갱신 지연 |
| `zlink.observability.events.overflow` | monitoring·trace observer queue overflow 누계 |
| `zlink.host.state` | 현재 host Framework runtime state |
| `zlink.host.core_hwm.effective_budget` | 시작 시 고정한 유효 Core HWM byte budget |
| `zlink.host.core_hwm.applied` | completion lane을 제외한 일반 방향별 queue HWM 합계 |
| `zlink.host.core_hwm.accounted` | 현재 또는 epoch peak Core accounted byte (`state=current|peak`) |
| `zlink.host.core_hwm.completion_accounted` | 현재 또는 epoch peak completion accounted byte (`state=current|peak`) |
| `zlink.host.core_hwm.blocked_ratio` | ppm 단위 Core blocked ratio |
| `zlink.host.application_job_queue.limit` | 시작 시 고정한 유효 job 수. pressure 경계를 계산하는 수이며 `queued`가 이보다 클 수 있다 |
| `zlink.host.application_job_queue.jobs` | 예약·대기·사용 중·peak permit (`state=reserved|queued|in_use|peak`) |
| `zlink.host.application_job_queue.capacity_waiters` | job memory나 합한 수의 상한 때문에 지금 받기를 기다리는 source 수 |
| `zlink.host.application_job_queue.capacity_waits` | 현재 measurement epoch의 permit capacity wait 누계 |
| `zlink.host.application_job_queue.capacity_wait_duration` | 현재 epoch의 permit capacity wait 누적 시간 |
| `zlink.host.application_job_queue.pressure_state` | 현재 `running`·`paused` 상태 (`state`) |
| `zlink.host.application_job_queue.pressure_transitions` | 상태별 전이 누계 (`state=running`·`paused`) |
| `zlink.host.application_job_queue.pause_duration` | 현재·누적 pause 초 (`state=current`·`cumulative`) |
| `zlink.host.application_job_queue.flow_state_config_failures` | Core flow 절대 상태 적용 실패 누계 |
| `zlink.host.relocation.duration` | Host `Relocate` 시작부터 terminal result까지의 시간 |
| `zlink.host.relocation.blocked` | `Blocked`로 끝난 host `Relocate` 수 |
| `zlink.host.shutdown.duration` | Host `Shutdown` 시작부터 terminal result까지의 시간 |
| `zlink.host.shutdown.forced` | Bounded teardown으로 끝난 host `Shutdown` 수 |

### 2.1 capacity snapshot과 measurement reset

Host runtime의 capacity snapshot은 Core HWM과 Application Job Queue 상태를 함께 제공한다.
시작 시 고정한 구성·유효 limit과 현재·peak accounted byte, 예약·대기·사용 중 permit,
capacity wait를 연관 지어 볼 때 사용한다. 정확한 type과 member 이름은 해당
[언어별 monitoring 계약](../../../common/spec/server/languages/README.ko.md)에서 확인한다.

Measurement reset은 capacity를 바꾸지 않고 새 epoch를 시작한다. 현재 pressure state와 current
pause duration을 포함한 gauge와 구성은 유지한다. 각 peak는 현재값으로 재설정하고 epoch wait,
pressure transition, cumulative pause duration과 flow-state config failure 누계를 0으로 만든다.
동시에 발생한 event는 정확히 한 epoch에만 속한다. Always-on metric은 의도적으로 모든 job에
timestamp를 찍거나 job별 queue-wait histogram을 만들지 않는다. 그런 분포는 bounded perf
fixture 안에서만 기록한다. 정확한 snapshot·reset 규칙은
[Runtime 상태 조회와 운영 진단](../../../common/spec/server/06-observability/01-runtime-monitoring.ko.md),
metric 이름·단위·label은
[runtime 메트릭](../../../common/spec/server/06-observability/02-runtime-metrics.ko.md)이 소유한다.

## 3. Relocate — 상태를 유지한 채 다른 host로 옮기기

`Relocate(...)`는 이 host에서 살아 있는 User Spot·Instance Spot·Actor를 다른 Serving node로
옮긴다. Host 전체를 대상으로 하는 operation이며, 이 호출 자체가 host를 종료하지는 않는다.

옮긴 뒤에도 논리 id와 아직 실행하지 않은 작업과 timer가 그대로 남고, application 상태만
factory에 등록한 adapter가 담아 옮긴다. 무엇이 남고 절차가 어떤 순서로 진행되며 어디까지
되돌릴 수 있는지는 [Relocation](37-relocation.ko.md)이 다룬다.

이 절은 **운영이 호출하는 쪽**을 다룬다 — 언제 호출할 수 있고, 무엇을 설정하며, 언제 종료해도
되는지다.

**호출할 수 없는 경우.** 받을 수 있는 대상이 없으면 이 host의 상태를 바꾸지 않고 막힘으로
끝난다. 이미 옮기는 중이거나 종료 중이면 새 호출을 받지 않는다.

### 3.1 옮기는 단위

무엇을 하나로 묶어 옮기는지는 Spot 종류와 execution mode가 정한다 —
[Relocation](37-relocation.ko.md#4-execution-mode가-정하는-이동-단위)이 그 구분을 다룬다.
운영에서 이것이 중요한 이유는 **묶음이 클수록 한 번에 멈추는 범위가 넓기** 때문이다.

<iframe class="zlink-diagram" src="/common/diagrams/12-relocation.html" title="execution mode별 relocation 이전 단위 — SpotWide vs PerActor" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/12-relocation.html" target="_blank">↗ 크게 보기</a></p>

Actor를 각각 옮기는 User Spot은 Spot 자체가 옮길 상태를 갖지 않으므로, 그 factory는
도착 쪽에서 새로 만드는 정책만 사용할 수 있다. 소속 Actor의 정책은 각 Actor factory가 따로 정한다.

### 3.2 이동 state 전송 설정

이동 state는 source–target mesh 연결로 chunk 단위로 전송되며, 같은 연결의 일반
message 전송이 지연되지 않도록 다음 server 설정으로 조정한다. 기본값으로 시작해도
되고, runtime이 자동으로 조정하지 않으므로 배치별로 관측한 값을 기준으로 바꾼다.

| 설정 | 기본값 | 목적과 조정 기준 |
| --- | --- | --- |
| `RelocationPayloadChunkLimit` | 256 KiB | chunk 하나의 크기. chunk 전송이 같은 연결의 일반 message 지연 목표를 침범하면 낮춘다 |
| `RelocationInFlightPayloadBudget` | 16 MiB | peer 연결 하나에서 동시에 전송 중일 수 있는 relocation byte 총량. 0은 미적용. relocation 전송이 일반 message 대역폭을 잠식하면 낮추고, host 이전 처리량이 이 예산에 막히면 올린다 |
| `RelocationNodeInFlightPayloadBudget` | 0(미적용) | node 전체의 동시 전송 상한. peer 연결이 많은 node에서 총 점유를 제한해야 할 때만 설정한다 |
| `RelocationCutoverWaitTimeout` | 1,000ms | target이 cutover 재전송을 기다리는 상한. `cutover_timeout` counter가 0이 아니면 배치의 왕복 시간에 맞게 조정한다 |

예산이 차 있으면 새 relocation unit은 seal 전에 대기하고, 대기하는 동안 그
Actor·Spot은 message를 정상적으로 처리한다 — 예산 때문에 시작하지 못하는 payload
크기는 없다. Chunk 형식·검증 규약 같은 내부 protocol은
[Relocation Flow](../../../common/spec/server/05-location-relocation/04-relocation-flow.ko.md)가 다룬다.

### 3.3 SafeToShutdown — 종료해도 안전한 시점

`Relocated`는 source가 cutover 전송을 마쳤다는 뜻이지, 이전 route를 cache한 호출자가
모두 새 owner를 향하게 됐다는 뜻이 아니다. Source runtime은 모든 unit의 Message Follow를
끝낼 수 있고 cutover 재전송 창이 닫힌 뒤 `SafeToShutdown` 상태를 자기 runtime status에
게시한다. Deployment orchestrator는 `Relocated`를 확인한 뒤 이 상태까지 관찰하고 나서
`Shutdown`을 호출하는 것을 권장한다 — 게시 전에 종료해도 되지만, 남아 있던 follow
route가 사라져 이전 route를 cache한 호출자의 request가 `Unavailable`로 끝날 수 있다.
상태 조회·변화 관찰 방법은
[Runtime 상태 조회와 운영 진단](../../../common/spec/server/06-observability/01-runtime-monitoring.ko.md)을 따른다.

Relocation 구간은 세 지표로 나눠 관찰한다 — source 정지(seal부터 cutover 전송까지),
target 재개(target의 owner 확정부터 dispatch 개방까지), route 수렴(cutover 전송부터
Message Follow route를 제거할 수 있을 때까지). Cutover를 기다리다 검증 없이 진행한
fallback 횟수는 `cutover_timeout` counter로 게시된다. 지표 이름·단위·label은
[runtime 메트릭](../../../common/spec/server/06-observability/02-runtime-metrics.ko.md)이 소유한다.

## 4. Shutdown — 옮기지 않고 종료하기

`Shutdown(...)`는 이 host를 종료한다. [Relocate](#3-relocate--상태를-유지한-채-다른-host로-옮기기)와 달리 **상태를 다른 node로 옮기지 않는다.**

호출하면 새 relocation을 시작하지 않고, 진행 중인 작업을 주어진 deadline 안에서 끝내거나
실패로 확정한다. 그다음 Entry·User·Instance Spot에 `OnClosing`를 `HostShutdown` reason으로
알리고, 그 callback이 끝난 뒤 scope·authority·session·topology resource를 정리한다. deadline을
주지 않으면 30초다.

여기서 정리되는 Spot의 state는 남지 않는다. 배포 자동화가 상태를 살려서 내려야 한다면 종료
전에 `Relocate(...)`를 먼저 호출하고 그 결과가 `Relocated`인지 확인한 뒤 이 호출로
넘어간다([운영 호출과 readiness 연결](#5-운영-호출과-readiness-연결)의 예제). 가능하면 `SafeToShutdown` 게시까지 확인한다([SafeToShutdown](#33-safetoshutdown--종료해도-안전한-시점)).

Spot의 수명은 request와 무관하다. 일반 request가 끝났다는 이유만으로 User·Instance Spot을 닫지
않는다. 없는 Instance Spot을 준비시키는 것도 마찬가지로 별도 address나 manager create가 아니라,
SpotId direct 호출에 Instance intent를 붙였을 때만 시작한다([Spot](21-spot.ko.md)).

## 5. 운영 호출과 readiness 연결

앞의 두 operation은 자동으로 일어나지 않는다. Application이 framework runtime으로 직접
호출한다. 이 interface는 host maintenance를 소유하는 DI singleton이다.

배포에서 사용하는 순서는 "먼저 옮기고, 성공했으면 종료한다"다. `Relocated`를 확인한 뒤
`SafeToShutdown` 게시([SafeToShutdown](#33-safetoshutdown--종료해도-안전한-시점))까지 관찰하고 종료하면 이전 route를 cache한 호출자의 실패를
피할 수 있다.

=== "C#/.NET"

    ```csharp
    var runtime = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();
    var result = await runtime.RelocateAsync(
        new ZLinkFrameworkRelocationOptions
        {
            Mode = ZLinkFrameworkRelocationMode.RollingUpdate,
            TargetApplicationVersion = 12,      // 지정한 새 버전의 eligible node만 사용한다.
            Deadline = TimeSpan.FromSeconds(25)
        },
        cancellationToken: ct);

    if (result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated)
        await runtime.ShutdownAsync(TimeSpan.FromSeconds(10), ct);
    else
        Console.Error.WriteLine($"host relocation blocked: {result.Reason}");
    ```

=== "C++"

    ```cpp
    relocation_options_t relocation;
    relocation.mode = relocation_mode_t::rolling_update;
    // 지정한 새 버전의 eligible node만 사용한다.
    relocation.target_application_version = 12;
    relocation.deadline = std::chrono::seconds (25);

    auto result = co_await runtime.relocate (relocation);
    if (result.outcome == relocation_outcome_t::relocated)
        co_await runtime.shutdown (std::chrono::seconds (10));
    else
        _logger.error ("host relocation blocked");
    ```

=== "Java"

    ```java
    ZLinkFrameworkRelocationResult result = runtime.relocate(
        new ZLinkFrameworkRelocationOptions(
            ZLinkFrameworkRelocationMode.ROLLING_UPDATE,
            12L,                            // 지정한 새 버전의 eligible node만 사용한다.
            Duration.ofSeconds(25)))
        .toCompletableFuture().join();

    if (result.outcome() == ZLinkFrameworkRelocationOutcome.RELOCATED) {
        runtime.shutdown(Duration.ofSeconds(10)).toCompletableFuture().join();
    } else {
        logger.error("host relocation blocked: {}", result.reason());
    }
    ```

=== "Kotlin"

    ```kotlin
    val result = runtime.relocate(
        ZLinkFrameworkRelocationOptions(
            ZLinkFrameworkRelocationMode.ROLLING_UPDATE,
            12L,                            // 지정한 새 버전의 eligible node만 사용한다.
            Duration.ofSeconds(25)))
        .await()

    if (result.outcome() == ZLinkFrameworkRelocationOutcome.RELOCATED) {
        runtime.shutdown(Duration.ofSeconds(10)).await()
    } else {
        logger.error("host relocation blocked: {}", result.reason())
    }
    ```

=== "Node/TypeScript"

    ```typescript
    const result = await runtime.relocate({
      mode: ZLinkFrameworkRelocationMode.RollingUpdate,
      targetApplicationVersion: 12n,   // 지정한 새 버전의 eligible node만 사용한다.
      deadlineMs: 25_000
    });

    if (result.outcome === ZLinkFrameworkRelocationOutcome.Relocated) {
      await runtime.shutdown({ deadlineMs: 10_000 });
    } else {
      logger.error(`host relocation blocked: ${result.reason}`);
    }
    ```


`PlannedMaintenance`는 source와 같은 application version의 target만 사용한다.
`RollingUpdate`는 source보다 큰 `TargetApplicationVersion`을 요구하고 그 version과 정확히 같은 target만
사용한다. Eligible target이 없으면 deadline까지 기다린 뒤 `Blocked/TargetUnavailable`을 반환한다.
Cancellation은 해당 waiter만 끝내며 이미 시작한 shared lifecycle operation은 계속 실행된다.

Readiness는 host framework runtime의 준비 여부와 업무에 필요한 component runtime의 readiness를 함께
확인해 기존 HTTP endpoint에 연결한다.

=== "C#/.NET"

    ```csharp
    app.MapGet("/healthz/ready", (IZLinkFrameworkRuntime runtime) =>
        runtime.Status.IsReady
            ? Results.Ok()
            : Results.StatusCode(StatusCodes.Status503ServiceUnavailable));
    ```

=== "C++"

    ```cpp
    // readiness endpoint는 host runtime의 상태 하나만 본다.
    const bool ready = runtime.status ().is_ready;
    // ready가 false면 503을 응답한다.
    ```

=== "Java"

    ```java
    // readiness endpoint는 host runtime의 상태 하나만 본다.
    boolean ready = runtime.status().isReady();
    // ready가 false면 503을 응답한다.
    ```

=== "Kotlin"

    ```kotlin
    // readiness endpoint는 host runtime의 상태 하나만 본다.
    val ready = runtime.status().isReady
    // ready가 false면 503을 응답한다.
    ```

=== "Node/TypeScript"

    ```typescript
    // readiness endpoint는 host runtime의 상태 하나만 본다.
    const ready = runtime.status.isReady;
    // ready가 false면 503을 응답한다.
    ```


Kubernetes 배포에 연결하면 다음 개념이 된다.

```yaml
# readiness probe → /healthz/ready — Draining 진입 즉시 신규 트래픽 대상에서 제외
# preStop hook + terminationGracePeriodSeconds ≥ drain deadline — 자동 drain이 끝날 시간을 확보
```

### 5.1 다시 부르거나 겹쳐 불렀을 때

배포 자동화는 실패하면 재시도한다. 그래서 **같은 호출을 두 번 하면 어떻게 되는지**가
계약으로 정해져 있다.

| 상황 | 결과 |
| --- | --- |
| 같은 mode로 `Relocate`를 겹쳐 부름 | 최초 operation과 deadline을 공유한다. 뒤의 호출이 deadline을 늘리지 않는다 |
| 다른 mode로 `Relocate`를 겹쳐 부름 | 기다리지 않고 `Blocked` — 진행 중인 operation이 있다는 뜻이다 |
| `Blocked` 뒤에 다시 `Relocate` | `Blocked`는 저장하지 않으므로 host 조건을 처음부터 다시 검사한다. **재시도가 의미 있는 유일한 결과다** |
| `Relocated`에서 다시 `Relocate` | 최초 성공 결과를 그대로 돌려준다. 다시 옮기지 않는다 |
| `Shutdown`을 겹쳐 부름 | 같은 operation을 공유하고 terminal 결과를 저장한다 |
| `Stopped`에서 다시 `Shutdown` | 저장한 결과를 돌려준다 |
| 시작 중이거나 오류·정지 상태에서 `Relocate` | admission을 건드리지 않고 `Blocked`다 |

**호출자 취소는 그 호출만 끝낸다.** 공유하고 있는 operation 자체는 취소되지 않는다.

**`Shutdown`은 막히지 않는다.** target이 없어도, capacity가 부족해도
진행한다. 그래서 `Relocate`를 기다리는 중에 `Shutdown`이 확정되면 기다리던 쪽이
`Blocked`로 끝난다 — **먼저 옮기고 성공을 확인한 뒤 종료한다**는 순서를 지켜야 하는
이유다.

`Shutdown`이 deadline 안에 끝나지 않으면 제한된 정리만 하고 강제 종료 결과로 끝난다.
deadline 초과와 callback 실패는 서로 다른 결과값으로 구분된다.

### 5.2 전이 중에도 살아 있는 것

`Relocating` · `Relocated` · `Draining`은 "아무것도 안 받는 상태"가 아니다. **새로
시작하는 것만 막고 이미 수락한 것은 끝까지 처리한다.**

| | `Relocating` | `Relocated` | `Draining` |
| --- | --- | --- | --- |
| channel 이름으로 고르기 | 새 선택에서 제외. 기존 owner 경로는 유지 | 새 선택에서 제외 | 새 admission 닫음 |
| node를 직접 지정한 요청 | unit seal 전까지 수락 | 받지 않음 | shutdown 결과로 끝냄 |
| Spot · Actor 생성과 join | 거부 | 거부 | 거부 |
| STREAM | 새 binding 제외. 기존 session은 barrier로 처리 | 새 binding 제외 | 새 session 받지 않음 |
| 이미 수락한 request | reply · error · timeout · shutdown 중 하나로 **한 번만** 끝난다 | 〃 | 〃 |

**monitoring이나 observer callback은 종료를 붙잡지 않는다.** 상태를 관찰하는 코드가
오래 돌아도 maintenance가 그것을 기다리지 않는다.

## 6. Location readiness와 운영 조회

운영 코드는 location readiness 표면으로 필요한 peer가 Ready인지 확인한다. 전체 상태와 paged
topology는 location runtime query로 조회한다.

=== "C#/.NET"

    ```csharp
    app.MapGet("/ops/location", async (
        IZLinkLocationReadiness readiness,
        IZLinkLocationRuntimeQuery query,
        CancellationToken ct) =>
    {
        var status = await query.GetStatusAsync(ct);
        var page = await query.ListTopologyAsync(
            new ZLinkLocationTopologyFilter(MeshName: "play"),
            new ZLinkPageRequest(PageSize: 100),
            ct);

        var objectPeerReady = await readiness.IsPeerReadyAsync(
            "play",
            ZLinkLocationRole.Spot,
            cancellationToken: ct);

        return Results.Ok(new
        {
            status.StoreHealthy,
            status.OwnerLeaseHealthy,
            objectPeerReady,
            topology = page.Items
        });
    });
    ```

=== "C++"

    ```cpp
    auto status = co_await query.get_status ();
    auto page = co_await query.list_topology (
      location_topology_filter_t{.mesh_name = "play"},
      location_page_request_t{.page_size = 100});

    auto object_peer_ready = co_await readiness.is_peer_ready ("play", location_role_t::spot);

    // status.store_healthy · status.owner_lease_healthy · object_peer_ready · page.items를
    // 운영 endpoint의 응답으로 직접 만든다.
    ```

=== "Java"

    ```java
    ZLinkLocationRuntimeStatus status = query.getStatus().toCompletableFuture().join();
    ZLinkLocationPage<ZLinkLocationTopologyEntry> page = query
        .listTopology(new ZLinkLocationTopologyFilter("play"), new ZLinkPageRequest(100))
        .toCompletableFuture().join();

    boolean objectPeerReady = readiness
        .isPeerReady("play", ZLinkLocationRole.SPOT, null)
        .toCompletableFuture().join();

    // status.storeHealthy() · status.ownerLeaseHealthy() · objectPeerReady · page.items()를
    // 운영 endpoint의 응답으로 직접 만든다.
    ```

=== "Kotlin"

    ```kotlin
    val status = query.getStatus().await()
    val page = query
        .listTopology(ZLinkLocationTopologyFilter("play"), ZLinkPageRequest(100))
        .await()

    val objectPeerReady = readiness.isPeerReady("play", ZLinkLocationRole.SPOT, null).await()

    // status.storeHealthy() · status.ownerLeaseHealthy() · objectPeerReady · page.items()를
    // 운영 endpoint의 응답으로 직접 만든다.
    ```

=== "Node/TypeScript"

    ```typescript
    const status = await query.getStatus();
    const page = await query.listTopology({ meshName: 'play' }, { pageSize: 100 });

    const objectPeerReady = await readiness.isPeerReady('play', ZLinkLocationRole.Spot);

    // status.storeHealthy · status.ownerLeaseHealthy · objectPeerReady · page.items를
    // 운영 endpoint의 응답으로 직접 만든다.
    ```


운영 query는 health와 사람이 확인할 topology만 반환한다. Store key, authority version, owner token과
relocation record는 Framework 내부 정보이므로 반환하지 않는다. `NodeRid`는 실제 transport node를
운영 정보와 대응할 때만 사용한다.

## 7. MeshNode runtime 제어와 관측

RouteMesh로 등록한 MeshNode는 runtime 옵션과 상태 조회 표면으로 운영한다 — 등록 호출과 주입 이름은 언어를 따른다.

**runtime 옵션.** serving 중에 바꿀 수 있는 값은
다음과 같다. 나머지 소켓 옵션(HWM·timeout)은 시작 전 `ConfigureRouterSocket()`
전용이다.

=== "C#/.NET"

    ```csharp
    var meshOptions = app.Services.GetRequiredService<IZLinkRouteMeshRuntimeOptions>();
    meshOptions.Mesh("game.room").PlacementWeight = 0; // 새 object 배치 대상에서 제외
    meshOptions.Channel("game.room").Weight = 0;       // 새 channel select-one 대상에서 제외
    ```

=== "C++"

    ```cpp
    mesh_options.placement_weight (0);              // 새 object 배치 대상에서 제외
    mesh_options.channel ("game.room").weight (0);  // 새 channel select-one 대상에서 제외
    ```

=== "Java"

    ```java
    meshOptions.mesh("game.room").setPlacementWeight(0); // 새 object 배치 대상에서 제외
    meshOptions.channel("game.room").weight(0);      // 새 channel select-one 대상에서 제외
    ```

=== "Kotlin"

    ```kotlin
    meshOptions.mesh("game.room").setPlacementWeight(0) // 새 object 배치 대상에서 제외
    meshOptions.channel("game.room").weight(0)      // 새 channel select-one 대상에서 제외
    ```

=== "Node/TypeScript"

    ```typescript
    meshOptions.mesh('game.room').placementWeight = 0; // 새 object 배치 대상에서 제외
    meshOptions.channel('game.room').weight = 0;       // 새 channel select-one 대상에서 제외
    ```


두 weight는 독립적이며 실행 중 새 선택에 반영된다. Placement weight는 Actor·Spot create와 relocation
target 선택에만 사용한다. Channel weight는 해당 server membership의 새 select-one 대상 선택에만
사용한다. 등록되지 않은 mesh나 membership을 조회하면 설정 오류다.

**상태 조회 — RouteMesh runtime.** Mesh 하나에 대해 일관된 snapshot 한 장과 순서 있는
component 이벤트 스트림을 제공한다. Host termination은 framework runtime이 소유한다.

=== "C#/.NET"

    ```csharp
    var meshRuntime = app.Services.GetRequiredService<IZLinkRouteMeshRuntime>();

    // 노드·peer·channel의 immutable 현재 상태
    var status = meshRuntime.GetStatus("game.room");
    var ready = status.IsReady;

    await foreach (var observed in meshRuntime.ObserveAsync("game.room", cancellationToken: ct))
    {
        // observed.Status에 state/peer 전이가 Sequence 순서로 온다.
        // observed.Loss는 이 관찰자가 놓친 개수다 — 공통 규칙은 모니터링 장이 다룬다.
    }
    ```

=== "C++"

    ```cpp
    // 노드·peer·channel의 immutable 현재 상태
    const auto snapshot = mesh_runtime.snapshot ("game.room");
    const bool ready = snapshot->is_ready;

    // state/peer 전이가 순서대로 온다. capacity를 넘기면 느린 관찰자는 건너뛴다.
    auto observation = mesh_runtime.observe (
      "game.room", 64,
      [] (const observed_status_t<mesh_node_snapshot_t> &observed) {
          record (observed.status);
          //  observed.loss가 이 관찰자가 놓친 개수다.
      });
    ```

=== "Java"

    ```java
    // 노드·peer·channel의 immutable 현재 상태
    ZLinkMeshNodeSnapshot snapshot = meshRuntime.snapshot("game.room");
    boolean ready = meshRuntime.isReady("game.room");

    // subscriber는 ZLinkObservedStatus<ZLinkMeshNodeSnapshot>을 받는다.
    // status()에 전이가, loss()에 놓친 개수가 담긴다 — 공통 규칙은 모니터링 장이 다룬다.
    meshRuntime.observe("game.room", 64).subscribe(subscriber);
    ```

=== "Kotlin"

    ```kotlin
    // 노드·peer·channel의 immutable 현재 상태
    val snapshot = meshRuntime.snapshot("game.room")
    val ready = meshRuntime.isReady("game.room")

    // subscriber는 ZLinkObservedStatus<ZLinkMeshNodeSnapshot>을 받는다.
    // status()에 전이가, loss()에 놓친 개수가 담긴다 — 공통 규칙은 모니터링 장이 다룬다.
    meshRuntime.observe("game.room", 64).subscribe(subscriber)
    ```

=== "Node/TypeScript"

    ```typescript
    // 노드·peer·channel의 immutable 현재 상태
    const snapshot = meshRuntime.snapshot('game.room');
    const ready = meshRuntime.isReady('game.room');

    for await (const observed of meshRuntime.observe('game.room', 64, signal)) {
      // observed.status에 전이가, observed.loss에 놓친 개수가 담긴다 —
      // 공통 규칙은 모니터링 장이 다룬다.
    }
    ```


## 8. Host lifecycle

Framework runtime은 host의 **수명주기 서비스**로 시작·종료에 묶인다.
channel·SPOT·STREAM runtime은 startup에서 등록한 역할을 보고 생성되어 shutdown에서
정리된다.

<iframe class="zlink-diagram" src="/common/diagrams/12-lifecycle.html" title="Host lifecycle — 구성·서비스·종료" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/12-lifecycle.html" target="_blank">↗ 크게 보기</a></p>

- **구성 단계** — `app.Run()` 전에 모든 선언을 끝낸다. 잘못된 구성은 host
  startup에서 예외로 거부된다.
- **종료** — host shutdown 신호가 오면 hosted service `stop()` → channel/SPOT/STREAM
  runtime 정리 순으로 내려간다.
- 백그라운드 작업은 host의 표준 수명주기 서비스로 같은 수명주기에 편입시킨다.

### 8.1 상태 관측

Host `Relocate`·`Shutdown` 상태 전이는 framework runtime의 bounded status stream에서 관측한다. MeshName별
runtime은 component snapshot을 제공하지만 별도 termination authority나 partial drain operation을 만들지 않는다.

=== "C#/.NET"

    ```csharp
    var runtime = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();

    await foreach (var observed in runtime.ObserveAsync(cancellationToken: ct))
    {
        // Host 전체 state, effective intent와 terminal outcome을 sequence 순서로 기록한다.
        var hostEvent = observed.Status;
        logger.LogInformation(
            "host lifecycle: {State} {Relocation} {Termination}",
            hostEvent.State,
            hostEvent.RelocationResult,
            hostEvent.TerminationResult);
    }
    ```

=== "C++"

    ```cpp
    // Host 전체 state, effective intent와 terminal outcome을 순서대로 기록한다.
    auto observation = runtime.observe (
      64, [&] (const observed_status_t<framework_runtime_status_t> &observed) {
          _logger.info ("host lifecycle state changed");
          //  observed.status가 상태, observed.loss가 놓친 개수다.
      });
    ```

=== "Java"

    ```java
    // Host 전체 state, effective intent와 terminal outcome을 sequence 순서로 기록한다.
    runtime.observe().subscribe(new Flow.Subscriber<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>>() {
        @Override
        public void onNext(ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus> observed) {
            ZLinkFrameworkRuntimeStatus status = observed.status();
            logger.info("host lifecycle: {} {} {}",
                status.state(), status.relocationResult(), status.terminationResult());
        }
        // onSubscribe · onError · onComplete는 생략했다.
    });
    ```

=== "Kotlin"

    ```kotlin
    // Host 전체 state, effective intent와 terminal outcome을 sequence 순서로 기록한다.
    runtime.observe().asFlow().collect { observed ->
        val status = observed.status()
        logger.info("host lifecycle: {} {} {}",
            status.state(), status.relocationResult(), status.terminationResult())
    }
    ```

=== "Node/TypeScript"

    ```typescript
    for await (const observed of runtime.observe(signal)) {
      // Host 전체 state, effective intent와 terminal outcome을 sequence 순서로 기록한다.
      const status = observed.status;
      logger.log(
        `host lifecycle: ${status.state} ${status.relocationResult} ${status.terminationResult}`
      );
    }
    ```


host lifecycle 상태(preparing · serving · relocating · relocated · draining ·
stopped · error)을 그대로 관측한다. 표기는 언어를 따른다. Status의 relocation·termination 결과는 해당 operation의 terminal 결과와 같아야 한다.
수치로 보려면 [런타임 메트릭](#2-런타임-메트릭)의 `zlink.host.*` 계기를 사용한다.

#### 8.1.1 요청 수락 전 Serving 대기 {#wait-for-serving}

응용에서 요청을 받기 전에 runtime 상태를 구독하고 `Serving`을 확인한다. 구독의 첫 상태에는
등록 시점의 상태가 반영되므로 이미 `Serving`이면 다음 전이를 기다릴 필요가 없다. 첫 상태도
더 최근 snapshot과 합쳐질 수 있다. 업무에 필요한 component readiness는
[운영 호출과 readiness 연결](#5-운영-호출과-readiness-연결)에서 함께 확인한다.

`Serving`을 확인하면 시작 대기를 끝내고 해당 관찰을 종료한다. 먼저 `Error` 또는 `Stopped`를
관찰하거나, 관찰이 실패하거나 취소되거나 상태를 확인하기 전에 끝나면 요청 수락을 시작하지 않는다.
관찰을 취소해도 runtime과 다른 구독은 계속 동작한다.

=== "C#/.NET"

    `ObserveAsync(cancellationToken)`의 `Status.State`를 `ZLinkFrameworkRuntimeState.Serving`과 비교한다. 확인하면 `await foreach`를 끝내고, 대기를 중단하려면 token을 취소한다. 열거 중 예외는 시작 대기 실패로 처리한다.

=== "C++"

    `observe(capacity, observer)`의 callback에서 `status.state`를 `framework_runtime_state_t::serving`과 비교한다. 대기가 끝나면 반환된 observation handle의 소유권을 해제한다.

=== "Java"

    `observe()`가 반환한 `Flow.Publisher`를 구독한다. `onNext`에서 `status().state()`를 `ZLinkFrameworkRuntimeState.SERVING`과 비교하고, 확인하거나 대기를 취소할 때 `Flow.Subscription.cancel()`을 호출한다. `onError`와 `Serving` 전의 `onComplete`는 시작 대기 실패로 처리한다.

=== "Kotlin"

    `observe().asFlow()`에서 `status().state()`를 `ZLinkFrameworkRuntimeState.SERVING`과 비교한다. 확인하거나 대기를 취소할 때 수집을 끝낸다. 수집 중 예외는 시작 대기 실패로 처리한다.

=== "Node/TypeScript"

    `observe(signal)`의 `status.state`를 `ZLinkFrameworkRuntimeState.Serving`과 비교한다. 확인하면 `for await`를 끝내고, 대기를 중단하려면 `AbortSignal`로 취소를 전달한다. 비동기 반복 중 rejection은 시작 대기 실패로 처리한다.

### 8.2 같은 RoutingId로 재시작

Fixed RoutingId를 사용하는 서버를 강제 종료한 직후 다시 시작하면 이전 process의 owner lease가
아직 유효할 수 있다. 같은 MeshName과 RoutingId의 descriptor를 게시할 때 `REJECTED_CONFLICT`가
발생하며 host startup이 실패한다. 모든 언어에서 host 시작 호출이 실패로 끝난다. 열린 포트만으로
readiness를 판정하지 않고, 시작이 성공한 뒤 공개 runtime 상태를 확인한다.

배포 절차는 이전 서버의 정상 종료 결과를 확인한 뒤 replacement를 시작한다. 강제 종료했다면
이전 owner lease가 만료된 뒤 새 process를 시작한다. Owner lease TTL의 기본값은 30초이며
설정에 따라 달라진다. 재시작한 node는 이전 lease 무효를 처음 관찰한 뒤 Location runtime §6.1의
해제 대기(기본값 35초)를 스스로 기다리고 같은 RID를 재claim한다. Host 시작 호출은 끝나도
그동안 runtime은 `Preparing`이다. 이전 process가 정상 종료했거나 처음 시작하는 것이면 기다리지 않는다
([MeshNode §3.3](../../../common/spec/server/03-spot-actor/03-mesh-node.ko.md#33-fixed-rid)).
강제 종료 뒤 이전 lease가 유효한 동안 시작하면 startup error로 끝나며, supervisor의 재시작은
lease 만료 뒤에야 성공할 수 있다. 그 lifecycle은 다시 해제 대기(기본값 35초)를 기다린다.
기본값과 정상 시계에서 종료부터 `Serving`까지 보통 60~65초가 걸리며, 관찰 지연·재시작은 더
늦출 수 있다([Location runtime §6.1](../../../common/spec/server/05-location-relocation/01-location-runtime.ko.md#61-read와-cas)).
같은 시작 operation 안에서 유효 lease의 충돌을 재시도하거나 다른 RoutingId로 바꾸지 않는다.
두 process가 동시에 같은 fixed RoutingId를 사용하는지도 확인한다.

정상 shutdown은 자신이 소유한 descriptor와 owner lease를 정리한다. 강제 종료에서는 이 정리가
실행되지 않을 수 있으며, owner lease의 갱신이 끊겨 만료될 때까지 active claim이 남는다.
Shutdown이 기한 안에 정리를 마쳤는지는 termination 결과로 확인한다. Process가 종료되었거나
shutdown을 호출했다는 사실만으로 즉시 재시작할 수 있다고 판단하지 않는다.

### 8.3 절전이나 오래 멈춘 뒤 깨어날 때 {#resume-after-pause}

노트북의 절전, 가상 머신의 일시 정지, 디버거의 중단점처럼 process 전체가 멈췄다 깨어나는 경우다. Location Store를 쓰는
host는 자기 등록을 주기적으로 갱신한다. 기본값에서 직전 갱신을 시작한 뒤 **8초**가 넘도록 다음 갱신을 시작하지 못했으면,
깨어나도 바로 일을 이어 가지 않는다. 멈춘 동안 다른 node가 자기 Spot과 Actor를 다시 만들었을 수 있기 때문이다. 직전 갱신부터
재므로 멈춘 시간이 8초보다 짧아도 해당할 수 있다.

1. 새 handler 실행을 막고 등록을 갱신한다. 연결된 다른 node마다 응답이 오거나 연결이 끊길 때까지 기다린다. 이 확인은 길어도
   15초다.
2. 등록이 유효하고 실행을 막은 까닭이 모두 없어지면 남아 있는 Spot과 Actor로 이어 간다.
3. 등록이 만료됐거나 다른 등록으로 바뀌었으면 가지고 있던 **Spot과 Actor를 모두 버리고** 다시 참여한다. 메모리에만 있던
   상태는 사라진다. 등록의 유효 시간은 `OwnerLeaseTtl`이고 기본값은 30초다.
4. 등록은 유효하고 Spot이나 Actor 하나만 다른 node로 넘어갔으면 그 하나만 버린다.

멈추지 않았어도 Location Store와 다른 node 모두에서 오래 끊기면 같은 일이 생긴다. 다른 host가 Spot과 Actor를 맡을 수 있는
환경에서, 마지막으로 성공한 갱신을 시작한 뒤 기본 60초가 지났고 같은 Location Store를 쓴다고 알려 온 연결된 node가 하나도 없으면 새
handler 실행을 막는다. 그 뒤 15초 동안에도 그런 node가 없으면, 등록이 만료됐는지 확인하지 못했어도 모두 버린다.

STREAM 연결도 끊어질 수 있다. client는 다시 연결하고 로그인부터 다시 한다. 절전하는 PC에 설치하는 앱은 깨어났을 때 잃으면
안 되는 상태를 자기 저장소에 기록해 두고, Spot과 Actor를 만들 때 그 기록에서 읽는다. 판정 규칙은
[Location runtime §5.1](../../../common/spec/server/05-location-relocation/01-location-runtime.ko.md#51-실행권을-판정하고-다시-참여한다)에 있다.

### 8.4 운영체제 연결 한도 {#os-connection-limits}

배포와 부하 시험 전에 host, proxy, NAT gateway, 부하 시험기의 운영체제 한도를 점검한다. 동시 접속 목표에는 로그인 대기 중인 연결도 포함하고, 연결마다 필요한 자원과 내부 연결을 더해 여유를 둔다.

**열 수 있는 파일 수(`nofile`)**는 process의 file descriptor 한도다. 각 동시 STREAM client 연결과 내부 mesh·Store 소켓, 로그 파일이 descriptor를 소비한다. Linux의 흔한 기본 soft limit인 `1024`는 동시 접속이 많은 서비스에서 부족할 수 있다. process 한도에 닿으면 `EMFILE`, 시스템 전체 파일 한도에 닿으면 `ENFILE`이 발생한다. 목표 동시 접속 수와 내부 소켓·로그 등 추가 descriptor를 합산하고 여유를 더해 process 한도를 올린다. 시스템 전체의 `fs.file-max`와 process별 상한인 `fs.nr_open`도 확인한다.

**수신 대기열(listen backlog)**은 새 TCP 연결이 accept될 때까지 기다리는 대기 공간이다. 로그인 버스트처럼 짧은 시간에 연결이 몰릴 때 backlog가 작으면 연결 수립이 지연되거나 드롭될 수 있다. Linux에서는 완료된 연결 대기열의 상한인 `net.core.somaxconn`과 SYN 대기열에 관련된 `net.ipv4.tcp_max_syn_backlog`를 함께 확인한다. 애플리케이션이 요청한 backlog도 커널 상한의 영향을 받는다.

**발신 접속 포트(ephemeral port)**는 한 출발 IP에서 목적지 `IP:포트`로 여는 TCP 연결마다 `(출발 IP, 출발 포트, 목적 IP, 목적 포트)` 조합을 사용한다. 서버의 다른 mesh node, Location Store, 인증·DB backend 연결과 proxy·load balancer에서 앱 서버로 향하는 연결이 여기에 포함된다. 단일 출발 IP와 단일 목적지 `IP:포트` 조합에서 동시에 쓸 수 있는 포트 수는 OS 임시 포트 범위가 제한한다. Linux의 기본 예시는 `32768..60999`(약 28,232개), Windows의 기본 TCP 동적 범위 예시는 `49152..65535`(16,384개)다. 실제 동시 사용 가능량은 범위 전체와 같지 않을 수 있다. 특히 부하 시험기, L4/L7 proxy, NAT gateway 한 곳에서 한 서버 주소와 포트로 수만 개 연결을 만들면 이 한도에 먼저 닿는다. 예를 들어 5만 동시 연결은 임시 포트 범위 확장만으로 단일 출발 IP에서 충족하지 못할 수 있으므로, 출발 IP 또는 목적지 서버 포트를 분산한다.

| 플랫폼 | 확인·조정 지점 |
|---|---|
| Linux | `ulimit -n`, systemd unit의 `LimitNOFILE=`, PAM 세션의 `/etc/security/limits.conf`; `sysctl`의 `fs.file-max`, `fs.nr_open`, `net.core.somaxconn`, `net.ipv4.tcp_max_syn_backlog`, `net.ipv4.ip_local_port_range` |
| Windows | `netsh int ipv4 show dynamicport tcp`와 `netsh int ipv4 set dynamicport tcp`; 레거시 구성의 `MaxUserPort`·`TcpTimedWaitDelay`; 컨테이너와 host 사이 포트 매핑 |
| macOS | `launchctl limit maxfiles`, `ulimit -n`, `kern.ipc.somaxconn`, `net.inet.ip.portrange.first`·`net.inet.ip.portrange.last` |

컨테이너에서는 process `nofile` ulimit과 host의 시스템 한도 및 포트 매핑을 각각 확인한다. 적용 범위와 재시작 필요 여부는 사용하는 init system, 컨테이너 runtime, OS 버전에 따라 다르므로 배포 환경에서 실제 적용값을 확인한다.

## 9. 관련 문서

- 이 챕터 계약의 실행 검증 예문: [주요 타입 사용 색인](13-interface-catalog.ko.md) — 검증 클래스 `FrameworkRuntimeContracts`
- 정식 계약: [Host relocation 전체 흐름](../../../common/spec/server/05-location-relocation/05-host-relocation-flow.ko.md) · [Runtime Metrics](../../../common/spec/server/06-observability/02-runtime-metrics.ko.md)
- 상태 관측과 진단: `11. Monitoring` 장
- relocation 경계를 application이 정하는 Spot: [상태를 담는 시점](37-relocation.ko.md#3-상태를-저장하는-시점--factory-등록이-정한다)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>

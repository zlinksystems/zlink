# Backpressure — When Arrival Outpaces Processing

!!! info "What you get from this chapter"

    You can distinguish the paths through which Core HWM and the application job queue create
    backpressure, and the metrics that show them.
    The code in this chapter comes from the [per-language example repositories](https://github.com/zlinksystems/zlink-<language>-examples).

Core HWM limits bytes in Core queues, and the application job queue limits the memory of received
jobs that wait to start a handler. This chapter explains how those limits become sender waits and observable metrics.

## 1. Options When Inflow Exceeds Processing Capacity

One of the following happens.

- **Drop it** — throughput is preserved, but the message disappears, with no way to check
  what was lost.
- **Queue it indefinitely** — nothing is lost, but memory usage keeps growing until the
  process eventually dies.
- **Make the sender wait** — the receiver's processing delay comes back as the sender's send
  delay.

ZLink uses the third approach. **Flow control that propagates the receiver's processing delay
back to the sender by making it wait is called backpressure.** An application message that has
already been accepted is never dropped because of load. So under load, the application-visible
symptom isn't "the message vanished" — it's "`send` got slow." A Classic fanout publish ends with `DeadlineExceeded` when its wait limit is reached.

## 2. Core HWM and the Application Job Queue

Framework host backpressure limits two different resources. Core HWM limits accounted bytes
held by ordinary send/receive queues per origin. The framework's application job queue counts the
received jobs that wait to start a handler across the whole host instance. It counts two things, for
two purposes.

- **By their number** it tells peers to stop sending. What arrives until a peer stops is still received
  while there is memory to spare.
- **By their memory** it stops receiving. At the limit, no new ordinary message is received. What was
  already being received then, and what is identified as a terminal reply or error before it is received,
  are not limited.

A RouteMesh or ClientServer peer can be told, so these stop by memory only. There is no way to tell a
STREAM, PUB/SUB, or Classic fanout peer, so these also stop by number. The exact rules are in the
[application job queue specification](../../../common/spec/server/01-execution/04-application-job-queue-and-backpressure.en.md#job-memory).

When a Core queue hands an application record to the binding/framework, Core receive-HWM
accounting for that record ends.

The framework acquires an application job queue permit immediately before receive/claim and
returns it immediately before the actual user callback's first instruction. A handler that has
started and is awaiting asynchronous I/O therefore does not reacquire the queue permit.

A framework-side owner keeps the record payload valid until its required terminal outcome, but
it does not continue to occupy Core HWM budget.

<iframe class="zlink-diagram" src="/common/diagrams/04-flow-en.html" title="Backpressure path — send to receive, replies dashed" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/04-flow-en.html" target="_blank">↗ View larger</a></p>

When the memory of the received jobs reaches its limit, no ordinary message other than a terminal
reply/error completion identifiable before receive is received until room appears. Load does not turn an
accepted message into a drop or capacity error. What is not received stays in the Core ordinary receive
queues, and as they fill, their per-origin byte HWMs propagate pressure back to the sender.

## 3. How It Works

### 3.1 The Basis for Locking Sends

The decision to stop sending is based on **one value inside your own process.** It doesn't ask
the peer how much it's OK to send — once the byte sum of messages the peer hasn't yet taken
reaches the send queue's ceiling, sends to that peer are blocked. There are several reasons the
ceiling gets reached.

<p><a href="/common/diagrams/zlink-tour-en.html#backpressure" target="_blank">▶ Try it in the interactive tour — Backpressure</a></p>

- Sent far more than usual in a short time.
- Sent the usual count, but the payload was larger, filling the same byte total faster.
- The network is slow, so the queue isn't draining as fast as usual.
- The receiver can't keep up processing, so the send path is blocked.
- The connection dropped and there's nowhere to send while reconnecting.

### 3.2 How Receive-Side Delay Propagates to Sends

The receiver does two things. When the number of waiting jobs reaches a threshold, it tells its peers to
stop sending, and when the memory of those jobs reaches its limit, it stops receiving. The two are
decided separately, so with large messages it can stop receiving before it tells anyone.

**When the number reaches its threshold — it tells the peers.** When handlers fall behind and the number
of waiting jobs reaches its threshold (80% by default), the receiver tells its RouteMesh and ClientServer
peers to stop sending. A new `send` on a peer that was told waits. What was already sent keeps arriving,
and the receiver takes it too while there is memory to spare. When the number falls to the other
threshold (60% by default) or below, it tells them that they can send again.

When a peer can't be told, or the memory reaches its limit, it passes through three stages.

**Stage 1 — the memory of the received jobs reaches its limit.** The framework does not receive the next
ordinary message. STREAM, PUB/SUB, and Classic fanout also stop when their combined number reaches its
limit. Saturation does not turn into reject/drop or an unbounded temporary queue.

**Stage 2 — Core receive queues fill.** When the framework stops taking ordinary ingress,
accounted bytes accumulate in Core queues. A queue reaching its per-origin receive HWM slows
the sender's corresponding path. Other origins and terminal reply/error completion identifiable
before receive remain separate from this saturated queue.

**Stage 3 — the sender's Core submit waits.** While the receiver cannot take more records,
the sender's ordinary send queue stops draining. The binding submits the selected exact-target
operation once, and Core owns the HWM wait/retry and completes the per-operation completion.
The framework installs no separate readiness callback or retry adapter and does not reselect
the route of a waiting operation. Deadline expiry or target detach is terminal for that operation.

```text
The receiving handler can't keep up
  → the number of waiting jobs reaches its threshold and peers are told to stop (RouteMesh, ClientServer)
  → if work still piles up, job memory reaches its limit and ordinary receiving waits
  → Core ordinary receive queues reach their accounted-byte HWM
  → per-origin backpressure propagates into the sender's Core queue
  → send waits until it can be accepted
```

The sender only knows that its submit wasn't accepted. The duration of that wait cannot
distinguish a remote handler delay, network delay, or local Core queue pressure, so inspect
Core HWM and application job queue status on both sides
([12-operations](12-operations.en.md) §1).

### 3.3 Permit Return and Wait Resumption

An application job queue permit is returned immediately before the user's callback's first
instruction, not when a queue publishes a job or an executor task is created. A returned
permit goes to the source that has waited longest among those that can receive now. A STREAM source
that waits because of the limit on the number does not hold back RouteMesh. A handler does not reacquire the permit after it starts and awaits.

Terminal reply/error completion identifiable before receive uses neither an ordinary-ingress
permit nor the ordinary Core byte HWM. A record received first on an ordinary connection does
not gain this bypass after classification.

Every other control or malformed record acquires before receive and returns the permit
immediately after being classified as creating no handler job.

This separation allows terminal completion of an already-started request to progress while
ordinary traffic is saturated.

### 3.4 Splitting the Application Connection and Completion Connection

Connecting to one peer creates two paths.

The **Application connection** carries ordinary messages and requests as well as Framework
heartbeat, topology, relocation, and service-wire `SendReady` kind `12`; this Framework control
remains on the data-line FIFO.

The **Completion connection** carries terminal replies and error replies for already-sent
requests. It is not a general-purpose Framework control channel.

The reason for splitting the path is that if the reply were on the same path when the
backlog fills and receiving stops, an already-sent request could never complete, its handler
could never finish, and there'd be no way for the backlog to shrink. The Completion
connection keeps reading even while application receiving is stopped, so an in-flight
request finishes normally, and the backlog drops as the next job starts executing.

There's no shared arrival order between the two paths. Even from the same peer, a terminal reply
on the Completion connection can overtake a message on the Application connection, so a handler
never infers ordering from arrival order.

## 4. Backpressure Visible in the API

### 4.1 Why send Is `async` {#send-backpressure}

`send` doesn't wait for a response, but there's one thing it does have to wait for — **a
slot to send into.**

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


The framework starts one binding operation. Core owns the capacity-wait token; the binding owns
resubmission and the `admitted` completion. A send waits with no time limit or caller cancellation.
Admission after capacity recovers completes normally. Route removal while pending ends with
`Unavailable`; socket close or runtime shutdown ends with `ShuttingDown`. Only a Classic fanout
publisher uses a send timeout.
The application observes the final outcome of the capacity wait. The binding handles internal
`EAGAIN` without exposing it as a send result.

**The framework does not create or resend a second operation** — after a terminal failure,
whether to start a new operation, drop it, or tell the user it failed is up to the
application.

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


Whether it's OK to resend is judged by the application's business rules. Retry is safe
**only when the same command arriving twice produces the same result** — canceling an order
twice still ends in one canceled state, but approving a payment twice can approve it twice.

For the latter, either surface the failure to the caller instead of retrying, or carry a
unique id on the command so the receiver can filter duplicates before you retry.

Even when retrying, sending again immediately returns the request to a queue that
hasn't drained yet and grows the congestion, so leave a gap between retries.

Only that call is suspended during the wait; the execution thread handles other work.

A Classic fanout publisher ends with `DeadlineExceeded` if capacity does not recover within its wait
limit. An ordinary send has no failure due to elapsed time; inspect sender concurrency and receiver
throughput together.

The target is fixed once, before the binding operation starts. A call that directly names a
node or sends by Spot/Actor ID uses that exact target; a channel call selects one current channel
candidate immediately before starting the operation. **After the operation starts, no call
reselects its target while Core waits for capacity and the binding resubmits.** A later, new channel operation
can observe and select a candidate that has changed by then.

### 4.2 request's Timeout Boundary

A request waits for both a slot to send into and the peer's reply, so in a congested
stretch, `Timeout(...)` is the real ceiling. In particular, **always give a finite timeout
to a flow that sends another request from inside a handler.**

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


A timeout isn't a knob to tune backpressure — it's **the boundary where you stop waiting.**
When the timeout passes, or you cancel, while the request waits for a send slot, the framework withdraws
it and starts no new transmission after that, even when a slot opens. A transmission that had already
started at that moment can still go out, so a timeout or a cancellation doesn't prove that the request
wasn't sent. When the caller ends on a timeout after the request was sent, the remote handler's execution
isn't cancelled or rolled back.

## 5. Options That Affect This

| Option | What it sets | Where it's configured |
| --- | --- | --- |
| Classic fanout publisher send timeout | Admission wait limit | The channel's fanout builder; see [Channel messaging §7](../../../common/spec/server/02-channel-transport/02-channel-messaging.en.md#7-the-boundary-with-classic-fanout-reserved-liveness-beacon-topic). |
| — | The value actually applied **differs by send path** (below) | — |
| `SendHighWaterMark` | Bytes that can be held **to send**, per peer. `0` means unlimited | `ConfigureRouterSocket()` |
| `ReceiveHighWaterMark` | Bytes that can be held **after receiving**, per peer. `0` means unlimited | `ConfigureRouterSocket()` |
| `CoreHwmMemoryLimitBytes` · `CoreHwmBudgetBytes` · `CoreHwmProfile` | The Core context's ordinary-queue byte budget | root inbound-dispatch configuration |
| `ApplicationJobQueueProfile` · `MaxQueuedApplicationJobs` · pause/resume thresholds | The profile or the manual value sets a number of jobs, and the two percentages turn it into the thresholds at which peers are told. STREAM, PUB/SUB, and Classic fanout stop receiving at that number itself, not at a percentage of it | root inbound-dispatch configuration |

Send, reply, relay, and each target submission of a committed Logical Multicast have no time limit
or caller cancellation. Route resolution and ClientServer ready waits follow the same contract.
A request timeout bounds outbound admission and reply waiting together, without combining with a
socket send timeout. A STREAM reply does not receive the client's request timeout.

Only a Classic fanout publisher uses a send timeout. Its default and value rules follow
[Submit and completion §7](../../../common/spec/server/01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout).

The two HWMs differ only in direction, not in character. Each sets **how many bytes your own
node will hold**, and that limit carries through to the peer's flow. When deciding a value,
check the following.

- **Raising it** absorbs more of a momentary burst; **lowering it** surfaces congestion
  sooner.
- **Keep `MaxMessageSize` finite.** If it's unlimited, one message can exceed the ceiling by
  any amount, making it impossible to compute the worst-case memory a queue can occupy.
- **This is a manual ceiling for a socket-direction physical queue.** Don't interpret it as
  a Core-context-wide budget or an application job queue limit.
- **Raising the high-water mark isn't the default response.** A larger ceiling absorbs
  congestion into memory, which makes `DeadlineExceeded` show up later — and that delays
  diagnosing the cause just as much. If processing delay keeps happening, check the
  processing side (receiving node count, handler execution time) instead of the ceiling.

Leaving manual socket HWMs unset does not make the framework calculate a connection-count
bucket table. The framework root forwards Core memory settings to the same Core context;
Core computes its physical-queue census and directional HWMs. The application job queue
counts received jobs independently of that byte calculation.

### 5.1 Core HWM — The Byte Budget Owned by Core

Set the following values through the root inbound-dispatch configuration. See `16. Options` and the
exact interface for each language's precise spelling.

| Setting | Purpose |
| --- | --- |
| `CoreHwmMemoryLimitBytes` | Positive memory limit in bytes used for Core budget calculation and connection admission. When omitted, Core uses the process/container hard limit it detects, or physical memory |
| `CoreHwmBudgetBytes` | A positive manual Core budget that takes precedence over profile calculation |
| `CoreHwmProfile` | The Core Auto-budget profile. The default is `Balanced` |

The framework and binding do not apply the profile ratio or divide the budget by connection
count. They read Core's effective budget, directional queue HWMs, accounted bytes, and
blocked ratio directly from the Core snapshot. `CoreHwmBudgetBytes` is not a hard process
RSS cap, so observe RSS, the managed heap, and allocator overhead separately
([Runtime Monitoring](../../../common/spec/server/06-observability/01-runtime-monitoring.en.md)).

For a manual production budget, measure current/peak Core-accounted bytes, blocked ratio,
throughput, latency, and process memory under production-like payload distribution and
connection count. [Perf §23](../../../common/perf/README.en.md#23-measuring-production-values-for-core-hwm-and-the-application-job-queue)
defines the measurement procedure.

### 5.2 Setting an HWM Directly

`SendHighWaterMark` and `ReceiveHighWaterMark` are per-socket-direction manual HWMs. They use
bytes like `CoreHwmBudgetBytes`, but have a different owner and scope. A manual socket HWM
applies to that directional queue; it is not a replacement calculation for the Core Auto
budget.

- **`0` means unlimited.** It removes the ceiling, so don't use `0` to mean "leave it at the
  default." Leave the manual value unspecified to use Core Auto calculation.
- **Each direction applies separately.** If only one is set, Core's calculated HWM applies
  to the opposite direction.
- **It does not apply to the completion lane.** Public send/receive HWMs are not copied to
  progress identifiable before receive as terminal reply/error completion.

### 5.3 Application Job Queue HWM — The Jobs a Host Has Received

The jobs that were received and wait for a handler to start are counted across a framework host
instance. **Telling peers to stop is decided by their number, and stopping to receive by their memory.**
This participates in backpressure alongside Core HWM, but does not count the bytes of a Core queue.

- **The memory limit** is not a setting. It is 5% of the memory limit that Core uses, and at most 512 MiB.
  Java and Kotlin also look at the maximum size of the JVM heap and use 5% of the smaller value. One job
  counts as twice its payload plus 4 KiB.
- **The thresholds on the number** are set with the options in the table below.

| | Core HWM | Application Job Queue HWM |
| --- | --- | --- |
| Owner | A Core context's per-origin ordinary queues | The framework host instance's shared queue |
| Unit | Accounted bytes | The number and the memory of received jobs |
| Counted from | Core queue admission | When a received job enters an execution queue |
| Release | When the Core queue releases frame ownership | Immediately before the user callback's actual first instruction |
| Saturation result | The sender for that origin waits | Threshold on the number: peers are told to stop sending. Memory limit: the next ordinary message is not received |
| Settings | `CoreHwmMemoryLimitBytes` · `CoreHwmBudgetBytes` · `CoreHwmProfile` | `ApplicationJobQueueProfile` · `MaxQueuedApplicationJobs` · `ApplicationJobQueuePauseThresholdPercent` · `ApplicationJobQueueResumeThresholdPercent` |

Manual `MaxQueuedApplicationJobs` is an exact number of jobs in `1..2,147,483,647`, and the two
thresholds below are calculated from it. It does not limit what RouteMesh and ClientServer receive, so
more jobs than this can wait. STREAM, PUB/SUB, and Classic fanout stop receiving when their waiting jobs
and the room they reserved in advance together reach this number. When one received message creates more
jobs, the total can go above it. `0` is not unlimited; it is a startup configuration error. Without a manual value, the framework
calculates the value once at startup from the effective processor count and profile.

By default, the framework changes to `paused` when the waiting jobs reach 80% of this number
and back to `running` at or below 60%. It rounds the pause value up and the resume value down.
Permits secured before receiving are not counted. Tune these boundaries with `ApplicationJobQueuePauseThresholdPercent`
(`1..100`) and `ApplicationJobQueueResumeThresholdPercent` (`0..99`); resume must be below
pause.

Pressure state itself does not change readiness or liveness.

Only the RouteMesh ROUTER and the ClientServer Server ROUTER tell their peers. This pressure state is
not applied to PUB/SUB or STREAM.

| Profile | Jobs per effective processor |
| --- | ---: |
| `Compact` | 32 |
| `LowLatency` | 64 |
| `Balanced` (default) | 128 |
| `Throughput` | 256 |

`CoreHwmProfile` and `ApplicationJobQueueProfile` use the same labels but are different
public types and calculations. A profile is a bootstrap value for starting a benchmark.

In production, measure the distribution of `queued` jobs, payload-size distribution, and process
memory at the target CPU usage and acceptable latency, then set the manual number of jobs.

There is no need to lower this number for large payloads. When the memory of the received jobs reaches
its limit, receiving stops even when they are few.

At the memory limit, all new ordinary ingress waits for room. When the combined number reaches its limit,
only STREAM, PUB/SUB, and Classic fanout wait. When room appears, the source that has waited longest among
those that can receive at that moment goes first. Terminal reply/error completion identifiable before receive does not use this permit, and
`MaxMessageSize` remains an independent single-message cap.

## 6. How to Confirm Congestion Is Happening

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


If `backpressured` shows up in the message flow record, it means waiting for a send slot
genuinely happened. The metric to check alongside it is `zlink.mesh_node.request.timeouts`
(how many times a request hit the boundary).

Use handler execution time and per-node processing metrics to narrow down which execution
target is causing the delay (the `11. Monitoring` chapter ·
[12-operations](12-operations.en.md)).

For byte pressure, inspect `zlink.host.core_hwm.effective_budget`, `applied`, `accounted`,
and `blocked_ratio` together. For pre-handler-start job pressure, inspect
`zlink.host.application_job_queue.limit`, `jobs`, `capacity_waiters`, `capacity_waits`, and
`capacity_wait_duration`. A metrics reset preserves current gauges, rebases peak to current,
and clears only the current epoch's counts and duration.

`zlink.mesh_node.messages.dropped` isn't a backpressure indicator. If this value rises, a
message was dropped for another confirmed reason, not load, so check the `reason`
attribute first.

## 7. Framework Runtime Coverage

Common behavior is the same in every language; per-language guides differ only in the spelling and
call form of their options and monitoring APIs. See [Framework API](../../../common/spec/server/00-foundation/06-framework-api.en.md)
and [Runtime Monitoring](../../../common/spec/server/06-observability/01-runtime-monitoring.en.md) for
settings and status/reset semantics.

## 8. Common Problems

| Symptom | Cause and what to inspect |
| --- | --- |
| Continuously sending flow-control signals (FLOWSTATE) can leave ordinary `DONTWAIT` sends `BACKPRESSURED` | Flow-control frames bypass HWM admission but share the socket's byte accounting with ordinary sends. Send flow-control signals in step with send progress ([ZMP §4.1](../../../../../../core/doc/spec/core/protocol/01-zmp.en.md#41-request-reply-lane)). |
| Classic fanout publish ends in `DeadlineExceeded` | A send slot never opened up. Before raising the ceiling, inspect the receiver's Core `blocked_ratio`, application job queue waiters, and handler execution time. |
| Core-accounted bytes are low, but receiving waits | The memory of the received jobs may be at its limit, or the combined number of STREAM, PUB/SUB, and Classic fanout. Inspect `queued` and capacity waiters. |
| `queued` is larger than `limit` | This is normal. `limit` is the number the thresholds are calculated from and does not limit what RouteMesh and ClientServer receive. Receiving stops at the memory limit. |
| A handler appears scheduled, but the job count has not dropped | Permit release occurs at the user's actual first callback instruction, not executor task publication. Check the handler-start gate. |
| `MaxQueuedApplicationJobs = 0` fails startup | `0` is not unlimited. Omit the manual value to select Auto. |
| The same profile label does not move byte and job limits by the same ratio | `CoreHwmProfile` and `ApplicationJobQueueProfile` share labels only; their units and calculations are independent. |
| Replies still complete while the application job queue is full | Terminal reply/error completion identifiable before receive bypasses the shared permit and ordinary Core HWM, so this is expected. |
| Raising the ceiling made the symptom show up later | Congestion absorbed into memory surfaces the failure later. Review the queue ceiling and receiver throughput together. Set the Classic fanout publisher's admission wait limit on the channel's fanout builder; see [Channel messaging §7](../../../common/spec/server/02-channel-transport/02-channel-messaging.en.md#7-the-boundary-with-classic-fanout-reserved-liveness-beacon-topic). |
| `Publish` completed normally, but the subscriber never received it | Publish completion means only that it was ready to send and the runtime accepted the submission. Delivery, resend, and ack aren't provided ([Channel Messaging](30-channel-patterns.en.md#7-what-it-means-for-a-call-to-be-finished)). |
| A request inside a handler hangs for a long time | If both sides' processing is delayed at the same time, a finite timeout is where recovery starts. Give a nested request a `Timeout(...)`. |
| One slow node is also delaying other calls | The send queue is separate per peer, but waiting inside the same handler also occupies that handler's execution slot. Do not put a call to a slow-responding target in the same handler as other calls. |

## 9. Related Documents

- Option defaults and when they can change: `16. Options` chapter §3
- The formal contract for one-way submit and the completion boundary:
  [Async Execution Policy](../../../common/spec/server/01-execution/README.en.md)
- Core HWM and application job queue settings:
  [Framework API §2.1](../../../common/spec/server/00-foundation/06-framework-api.en.md)
- Status, metrics, and reset semantics:
  [Runtime Monitoring](../../../common/spec/server/06-observability/01-runtime-monitoring.en.md) ·
  [Runtime Metrics](../../../common/spec/server/06-observability/02-runtime-metrics.en.md)
- The socket configuration surface:
  [per-language topology public contract](../../../common/spec/server/languages/README.en.md)
- The byte-unit contract for a socket option: [the core guide's socket option](../../../../../../core/doc/guide/12-socket-options.en.md)
- Next axis: [Channel Messaging](20-channel-messaging.en.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>

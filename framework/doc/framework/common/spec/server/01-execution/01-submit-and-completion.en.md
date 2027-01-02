---
title: "Submit and Completion"
---

# Submit and Completion

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Next: 02. Handler Turn And Execution Gate](02-handler-turn-and-execution-gate.en.md)

> This document defines when a ZLink Framework Messaging/Worker call completes, when a
> one-way submit is accepted, what confirms completion for a request, and the structure the
> runtime uses to confirm that completion exactly once. The order in which handlers run, and
> the scope a `Yield` releases, belongs to
> [Handler Turn And Execution Gate](02-handler-turn-and-execution-gate.en.md); what
> cancellation and shutdown do to work already accepted belongs to
> [Cancellation And Shutdown](03-cancellation-and-shutdown.en.md). Spot timer completion
> belongs to [Spot Timer](../03-spot-actor/10-spot-timer.en.md), and the relationship between the Core byte
> HWM and the Application Job Queue belongs to
> [Application Job Queue And Backpressure](04-application-job-queue-and-backpressure.en.md).

## 1. Messaging/Worker Call Overview and Scope

When an application calls a Messaging call builder or a Worker call builder, that call
completes with exactly one terminator this document defines. This document defines what
each terminator treats as completion, how far a one-way submit waits for admission, whether
a request completes with a reply, an error, a timeout, a cancellation, or a shutdown, and
the internal structure that confirms that completion.

This section's naming rules apply to Messaging call builders and to Worker call builders
returned by `RunCpuWorker`/`RunIoWorker`. Messaging calls include Framework Send/Request/
Publish/Reply, [Spot](../00-foundation/02-glossary.en.md#spot)/Actor Send/Request,
[Stream Connector](../00-foundation/02-glossary.en.md#stream-connector) Send/Request/Wait, and
HTTP request. Here a Spot is a logical instance with an address and state, reachable at the
same ID even when the executing node changes, and a Stream Connector is a client library that
connects to the server Framework's STREAM model to exchange packets. They do not apply to
network topology/endpoint/node connection, Host/runtime/
client configuration, handler/Channel membership/codec/security/retry registration, or
object lifecycle builders. Direct methods that don't return a builder, such as
`RelayAsync(...)`, are also out of scope.

## 2. Completion Meaning per Terminator and Per-Language Names

A call object offers only the terminator that fits its operation kind.
[Actor Model §6.2](../03-spot-actor/04-actor-model.en.md#62-create-and-getorcreate-input) owns Actor Create/GetOrCreate single-use rules,
duplicate-option handling, and terminal re-invocation errors. Per-language interfaces
project the names and types of this contract. For other operations, each per-language
interface defines single-use rules, repeated-option handling, and terminal re-invocation errors.

| terminator | completion meaning after acceptance | owner turn |
|---|---|---|
| one-way async terminal | Completes with no return data if [source-local admission](../00-foundation/02-glossary.en.md#source-local-admission), the source-side acceptance boundary, succeeds, or with an exception on failure | Does not make the current turn wait unless awaited |
| general async terminal | Waits until the request, worker, or create's application result reaches a terminal state | Holds the current execution object's [handler turn](../00-foundation/02-glossary.en.md#handler-turn) until the completion continuation finishes |
| synchronous blocking terminator | **Blocks the calling thread** until the application result (or one-way admission). Fails immediately with `InvalidOperation` in a runtime execution context (§4 F2-a) | Application-thread only — holds no runtime turn or gate |
| `Yield` | Submits the operation, then releases the shared [Spot turn](../00-foundation/02-glossary.en.md#spot-turn) — the unit in which a callback occupies the execution gate from an application queue to run — while waiting for the application result | The completion continuation re-acquires the same Spot gate and resumes in a new turn |

The synchronous blocking terminator name follows the binding policy
[async-coroutine-policy §6](../../../../../../../bindings/doc/spec/async-coroutine-policy.en.md#6-per-language-terminal-interfaces)
— Java `submit_sync()`, .NET `Submit()`, C++ `submit()` (Kotlin adds none and exposes the Java surface's
`submit_sync()`). **Node.js provides no synchronous blocking terminator (§4.1).**

The general async terminal name per language is .NET `Async`, C++ `async`, Java/Node.js `submit`,
and the dedicated Kotlin wrapper's `await`. An immediate submit that returns no async
completion uses `Submit`/`submit`. Only the terminal that actually releases the shared Spot
gate uses the name `Yield`/`yield`.

<a id="request-admitted-stage"></a>
**A request that passes Core request admission also returns its admission stage.** Among server runtime
requests, those that pass Core request admission — operations submitted as a Core REQUEST, such as node,
Channel, Spot and Actor requests — provide a terminal that returns an async result awaiting the reply,
and that result has an `admitted` stage as a member. Stream Connector and HTTP requests do not pass Core
request admission, so they have no such stage. `admitted` ends at the call's [source-local admission](../00-foundation/02-glossary.en.md#source-local-admission)
with the same meaning as the one-way async terminal — it completes without data on success and
completes with the failure if the call fails before admission. If `admitted` fails, the reply ends
with the same cause. Each stage ends exactly once. Send and request therefore give the caller the
same admission boundary: a caller that wants to delay its next submission waits for the previous
call's admission. `admitted` does not reveal a `Backpressured` status (§5) — it simply stays
incomplete while capacity is awaited. The result type and the names of that terminal and member are
set by the per-language interface in §16.

**[The binding rule for isolation between submissions](../../../../../../../bindings/doc/spec/async-coroutine-policy.en.md#submission-stage-isolation) also applies to asynchronous completion representations returned by the Framework.** When an asynchronous terminator covered by this document returns an admission or application result, directly or by transforming a binding result, completion-state changes, cancellation, consumption, or detachment applied to one call must not propagate to another call's completion state or ability to consume its result through a shared returned representation or shared state behind it. This also applies to shared representations of already-completed results. Progress of other calls due to normal resource reclamation follows the existing admission and lifecycle contracts.

Verification uses the completion representations and outcomes actually exposed by Framework terminators to check that shared state does not contaminate results already returned for other calls or results of later calls. It does not require the Framework to expose a `Backpressured` result.

**Concurrent submission from several application threads.** Different calls may be submitted at the same time from any application thread; the Framework puts no lock shared between calls on the submission path and completes each call independently (the same as the binding's concurrent send rule). When several threads submit the same call's terminal at the same time, exactly one submission is admitted and the others end with `InvalidOperation`. Whether that failure is a synchronous exception or a failed completion representation is decided by the language interface in §16.

**The same receive result object is never used by two concurrent recvs.** Each socket's receiving is owned by one ingress owner ([Messaging Hot Path "4.4"](08-messaging-hot-path.en.md#44-placing-the-execution-resource--handing-off-the-receive-role)), and that role is handed over exclusively, so inside the Framework two recvs never overlap on the same binding result object (`Received`, `StreamPacket`, and so on). This holds for every language runtime, Python included.

The layer returning the completion representation owns its isolation. [Cancellation and shutdown §3](03-cancellation-and-shutdown.en.md#3-handling-the-cancellation-race) owns the boundaries between cancellation of Framework queue waits, caller-wait cancellation of binding operations, and late-completion cleanup. Isolating a returned representation must not remove the cancellation connection of a pending stage that supports cancellation or introduce binding operation state, registries, or resubmission logic into the Framework.

**Asynchronous results completed by the application, and bounded observation.** The application can create an asynchronous result that an external event completes, and can observe that result for a bounded time on an application thread.

- A completion source settles only the first completion, and later completion attempts don't change the result. The result is a success value or a failure, and each language's error contract defines how a failure is represented (typed Framework error, cancellation, or the original exception). Every result handle obtained from the same completion source observes the same original result. Destroying the completion source or a result handle neither completes nor cancels the original result.
- Bounded observation that the Framework provides follows the same context rule as a synchronous blocking terminator — in a runtime execution context it is `InvalidOperation`. When the time passes it only reports "not completed"; it neither completes nor cancels the original result, and a late completion stays on the original result. An observation timeout isn't an operation terminal.
- .NET, Java, and Node.js provide this capability through their standard types (`TaskCompletionSource`, `CompletableFuture`, `Promise`), so the Framework adds no separate API there. C++ puts a completion source and bounded observation on the Framework task type. A continuation awaiting this completion source's result resumes in the execution context that registered the await, not on the completing thread, and an await inside a handler keeps that handler turn like a general asynchronous terminal. [C++ common runtime](../languages/cpp/interfaces/01-common-runtime.en.md) fixes the names and shapes, and [Cancellation and shutdown §5.1](03-cancellation-and-shutdown.en.md#51-ending-waits-on-an-application-completion-source) owns the boundary with host shutdown.

[Handler turn and execution gate §16](02-handler-turn-and-execution-gate.en.md#yield-call-eligibility)
owns the execution contexts and calls that offer `Yield`.

What claim a `Yield` keeps and what gate alone it releases is defined by
[Handler Turn And Execution Gate 「3. Gate And Claim On `Yield`」](02-handler-turn-and-execution-gate.en.md#3-gate-and-claim-on-yield).
Actor Join is not a terminator this section covers — the completion boundary for `Defer()`
is defined by
[Handler Turn And Execution Gate 「5. Actor Join And The `Defer()` Completion Boundary」](02-handler-turn-and-execution-gate.en.md#5-actor-join-and-the-defer-completion-boundary).

## 3. Worker Offload

- CPU work and async I/O work are submitted to a worker scheduler owned by the
  Framework.
- A CPU execution slot is occupied only while an application CPU callback is actually
  running. Async I/O does not occupy a CPU execution slot while waiting for an
  operating-system, transport, or Store completion.
- I/O admission and completion bookkeeping also use bounded resources, but a full CPU worker
  queue does not turn an already-submitted I/O completion into an error.
- More I/O operations than the configured CPU-worker thread count may wait for completion.
  The Framework does not bound that count separately — starting I/O requires a handler to be
  running, so the caller's own concurrency is the ceiling.
- This isolation contract does not require a separate public I/O thread-count or queue
  setting. A language runtime may implement it with native async I/O, an event loop, or a
  completion executor.
- A worker call keeps the type of the application result it computes, and in the permitted
  `SpotWide`/Instance contexts, that same result can be awaited with `Yield`.
- When the queue is full the call waits for room. If the wait passes the operation's allowed
  [deadline](../00-foundation/02-glossary.en.md#deadline) it ends with
  [`DeadlineExceeded`](../00-foundation/02-glossary.en.md#deadlineexceeded), and if the work
  itself fails it ends with `InternalFailure`.
- Work that finishes late, after a timeout or cancellation, does not produce a second
  terminal result.
- The timeout of a worker call is measured from when the work is submitted. It includes the time spent waiting for its turn to run.

## 4. One-Way Submit — The Admission Boundary

Send, publish, bound session send, session Actor relay, and explicit STREAM send/reply
provide an async submit terminator and the synchronous blocking terminator of the §2 table,
with **no nonblocking try family**. The only alternative that gives nonblocking completion is a
callback, which is complex and confusing, so the synchronous terminator is blocking only. There
is no normal-completion value; completion only means the source-local admission boundary
defined by the operation family accepted the message. Remote handler execution, subscriber
receipt, remote Spot queue acceptance, or application callback completion are not awaited.

An already settled one-way result is carried directly by the language's completion representation. The Framework does not create another operation or intermediate completion owner solely to deliver it. This rule does not change the inter-submission stage isolation in §2 or completion delivery in §11.

<a id="41-nodejs-provides-no-synchronous-blocking-terminator"></a>
### 4.1 Node.js Provides No Synchronous Blocking Terminator

The Node.js runtime is **single-threaded**. Blocking that thread leaves the framework with no way
to deliver the completion. When a request's target handler lives in the same process, the caller
would have to produce the very reply it is waiting for, and the call deadlocks. Java, .NET, and
C++ do not have this problem because the execution context that carries completions is separate
from the calling thread (Java uses a dedicated platform-thread pump).

Whether the target is local or remote is not always known at submit time, so a "block only when
remote" rule is not available either. **A promise that cannot be kept does not belong on the
surface** — the Node.js framework surface has no synchronous blocking terminator. Node
applications use the async terminator (`submit(...)` returning a `Promise`).

This decision applies to the framework surface only. **The Node binding keeps its `submit_sync()`**
([async-coroutine-policy §6](../../../../../../../bindings/doc/spec/async-coroutine-policy.ko.md#6-언어별-terminal-interface))
— the binding does not depend on the framework runtime to deliver completions.

**The synchronous blocking terminator cannot be called from a runtime execution context (F2-a).**
It fails with `InvalidOperation` in every runtime execution context (handler turn, Spot turn, state
lane), regardless of whether it holds a gate. Blocking while holding a gate waits for completion and
deadlocks; blocking without a gate still occupies a runtime execution resource until completion. By the same principle as [State Ownership And Lanes §5](06-state-ownership-and-lanes.en.md#completion-before-return)
(completion before return) and [handler turn §2](02-handler-turn-and-execution-gate.en.md), calling a
synchronous terminator from a runtime execution context fails immediately with `InvalidOperation`. The
synchronous terminator is for application threads (main, tests, scripts).

The transport-facing stream write used from a session callback (synchronous `bool` return) is not a
call of this section; it follows the transport execution-context contract of
[STREAM session](../04-session/01-stream-session.en.md).

| Target kind | admission boundary |
|---|---|
| Remote target | Local transport queue |
| Local target | The matching mailbox or relay queue |
| One-way session Actor relay to a binding under a relocation seal | The Session owner's seal holding store ([Session–Actor Binding §8.1](../04-session/02-session-actor-binding.en.md#81-seal-held-messages-and-route-switchover)) |
| [Classic fanout](../00-foundation/02-glossary.en.md#classic-fanout) — a separate PUB/SUB path that sends events only to targets that finished connecting and subscribing — /STREAM | The matching socket queue |

Global Spot/Actor send waits from the current [Ready](../00-foundation/02-glossary.en.md#ready) authority
resolve through this source-local admission.

**The order between a call and the next one submitted before it completes is not defined. This holds for
sends and requests alike.** When two calls to the same Spot or Actor are submitted back to back, each one
finishes finding the location on its own, so the later call may be accepted first. An application that needs
the order submits the next call after the previous send completes normally or the previous request's
[`admitted`](#request-admitted-stage) succeeds. The FIFO rule of
[Interaction Model §4](../00-foundation/04-interaction-model.en.md#4-send-and-request) follows the order in which
calls were accepted, not the order in which they were submitted.

```mermaid
sequenceDiagram
    participant App as Application
    participant Src as Source-local admission
    participant T as Target-kind queue

    App->>Src: one-way call submit
    alt Global Spot/Actor send
        Src->>Src: current Ready authority resolve
    end
    Src->>T: admission boundary (see table)
    alt Acceptance succeeds
        T-->>App: Completes normally with no return data
    else Acceptance fails
        T-->>App: Completes as an exception (see §5 error classification)
    end
    Note over App,T: Remote handler execution, subscriber receipt, and<br/>remote queue acceptance are not awaited
```

## 5. Backpressure and Error Classification

When local Framework capacity is unavailable, the Framework waits until capacity recovers or
the runtime stops accepting new admissions. When a binding operation waits on Core HWM, Core owns the WRITABLE
notification, and the binding owns resubmission of the payload it kept and completion of the per-operation
completion awaitable (the binding result object's `admitted`). The Framework does not
create a separate readiness callback, retry waiter, or separate binding adapter, and follows these rules.
The one exception is a ClientServer reply: a raw reply has no Core wait token, so it follows
[ClientServer §5.4](../02-channel-transport/03-client-server-channel.en.md#reply-wait).

- [`Backpressured`](../00-foundation/02-glossary.en.md#backpressured) — an internal state in
  which a send path or queue's capacity is temporarily unavailable — is not a public terminal
  result.
- If capacity becomes available first, the message is submitted exactly once and completes
  normally.
- A one-way send's wait has no time limit and no caller cancellation. The cases that end the
  wait are defined by [§7](#7-one-way-send-wait-termination-and-classic-fanout-send-timeout).
- The Framework builds no waiting queue of its own.
- If Core reports a capacity shortage without a wait token (for example, a saturated request
  completion slot), there is nothing to wait on, so the Framework ends the call immediately with
  `Unavailable`.
- In no case is the `Backpressured` status exposed, nor is the message submitted again later.

| Failure | Error classification |
|---|---|
| No Actor authority | `NotFound` |
| No Spot authority | `NotFound` |
| No Mesh | `NotFound` |
| ChannelName target selection fails | Follows [the Framework API channel selection result](../00-foundation/06-framework-api.en.md#channel-selection-result) |
| No route available | `Unavailable`. A remote request first follows "Requests before the connection is ready" below |
| The route is lost while waiting | Follows [§7](#7-one-way-send-wait-termination-and-classic-fanout-send-timeout) |
| Runtime not accepting new admission | `ShuttingDown` |
| Same call's terminal invoked twice | `InvalidOperation` |
| The binding doesn't admit a one-way send (`NOT_ADMITTED`) | `Rejected` |

Pending admission keeps the caller-specified Node RID, global Spot/Actor ID, and session
binding token. A select-one Channel in a
[RouteMesh](../00-foundation/02-glossary.en.md#routemesh) — the scope in which multiple
MeshNodes participate to exchange node and Channel messages — picks one
current eligible member of the same
[ChannelName](../00-foundation/02-glossary.en.md#channelname) immediately before starting the
first binding operation. It may choose another eligible member only while checking route
eligibility or source-local admission before any binding operation has started. ClientServer has no such
stage. It submits straight to the channel's `DEALER`, and Core picks, waits, and goes around a blocked
Server ([ClientServer §4](../02-channel-transport/03-client-server-channel.en.md#4-weight-and-target-selection)).

On RouteMesh and on calls that name a RID, starting the binding operation fixes the selected target. On ClientServer
it is fixed when Core accepts the message into one Server's queue. The binding owns resubmission and
completion after an HWM wait; the Framework does not reselect for capacity or resubmit the binding operation.
There is no automatic resubmission after completion. Termination of a send wait follows [§7](#7-one-way-send-wait-termination-and-classic-fanout-send-timeout). A new select-one operation may choose members eligible when it starts.

**Requests before the connection is ready.** After a remote request fixes a valid target and owner
under the existing rules, it checks, under the rules below, that owner's descriptor, the connection to that owner and
[service admission](../02-channel-transport/05-transport-liveness.en.md#5-ready-and-failure-determination) before
starting a binding operation. Lifecycle requests that the Framework starts (Actor create and Join, session bind,
relocation PREPARE) do the same. Each language decides this in one logical request admission point.

- HELLO, ADMIT, and REJECT are control records that drive the handshake and aren't subject to this wait. This rule
  applies to RouteMesh. A ClientServer request is submitted without a separate connection readiness check and waits on
  Core's wait token until there is a Server it can be sent to. [§10.1](#101-pending-entry-and-deadline-index) below
  defines the deadline while it waits. When the calling host is `Draining`, both paths follow
  [Host relocation §15](../05-location-relocation/05-host-relocation-flow.en.md#outgoing-calls-while-draining).
- When a request first starts waiting, it keeps the target intent's `intent_id` and `last_failure_id` as baselines.
  The socket's single observer handles the snapshot that read the baselines and the change subscription in the same
  turn, so no change between them is missed. If, while waiting, the target intent disappears, its `intent_id`
  changes, or its `last_failure_id` changes, the request ends with `Unavailable`, even if the current snapshot shows
  the connection and service admission already recovered. This check is made before deciding whether to submit a
  waiting request. A request that started waiting because there was no Core row yet makes no baseline, and the
  first row's appearance isn't an intent replacement. If the first row already has a failure history
  (`last_failure_id` isn't 0), the request ends with `Unavailable` even if the current state recovered; otherwise it
  keeps waiting with that row's identifiers as baselines. Before the first row is seen, removal of the target,
  descriptor, or logical intent, and the deadline and shutdown, are handled by notifications from their existing
  owners, and the Framework doesn't make up Core identifiers or keep a separate physical intent list.
- If the target RID has a Core selected route and that route's service admission has finished, the binding request
  starts once with the remaining timeout. A failure of another physical connection unrelated to that route doesn't
  invalidate it, and a new request using an already ready route isn't rejected for a past failure alone. This
  readiness check only reads the state the observer has already applied; the connection state snapshot is read
  only when `ZLINK_POLLCONNECT` is ready. The wait and baseline handling below applies only to requests that
  aren't ready.
- If the owner is settled from authority but no descriptor matching that owner's lifecycle generation is in the
  topology yet, the request waits for the existing discovery refresh to bring that descriptor, within the same
  remaining request timeout as below. It doesn't re-read the Store per request. When the descriptor appears, the
  connection readiness check of this section continues; when the timeout expires, the result is `DeadlineExceeded`.
  If the authority changes while it waits, the existing fence rule ends it with `Unavailable`.
- If there's no selected route and the target endpoint's [connection state](../../../../../../../core/doc/spec/core/socket/README.en.md#zlink_socket_connection_attempts_snapshot) is
  `ATTEMPT_FAILED`, the request ends at once with `Unavailable`. It doesn't wait even while Core is reconnecting.
- If the connection state is `CONNECTING`, or a valid descriptor exists but there's no Core connection row yet, or a
  Core connection exists but the selected route or service admission isn't ready yet, the request waits within the
  remaining request timeout of [§9](#9-request-completion--the-completion-race-and-timeout-budget). While it waits,
  invalidation of the target, descriptor, or authority fence, or an explicit service rejection ends it with
  `Unavailable`. If the runtime no longer takes new admission, it's `ShuttingDown`. A synchronous failure of the
  connect call itself isn't rewritten as a failure in the connection state row.
- Once a binding operation starts, neither an application request nor a lifecycle request resubmits the same
  operation. Connection loss, handover, a selected-route change, and a lost reply end with the binding's typed
  result. Relocation relay and cutover batches and Store authority settlement follow their own transaction
  contracts and aren't implemented as request restarts. The authority-following procedure after a pre-admission stale-route refusal of an Instance-intent request follows [Spot address messaging §9](../03-spot-actor/06-spot-address-messaging.en.md#9-failure-and-observability), retaining the same terminal entry. Picking again after an answer that the first request couldn't be started follows [Location runtime §7.1](../05-location-relocation/01-location-runtime.en.md#instance-first-request-refusal).
- The wait of a one-way send is defined by [§7](#7-one-way-send-wait-termination-and-classic-fanout-send-timeout), and
  this rule doesn't apply to it.

## 6. Logical Multicast and Classic Fanout

[Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast) follows these rules.

- It fixes a target snapshot when the operation starts and attempts each target exactly
  once.
- If the operation itself cannot be submitted to the local executor, it waits until a worker
  slot is secured or the runtime stops accepting new admissions. This wait has no time limit and
  can be ended by caller cancellation only before commit
  ([Cancellation and shutdown §4](03-cancellation-and-shutdown.en.md#4-logical-multicast-cancellation)).
- Once the source-local room has been secured to start the
  transaction, the public terminal completes normally with no return data, and per-target
  submission continues internally.
- Once started, an individual target's failure does not roll back the whole publish or turn
  it into an exceptional completion.
- Per-target acceptance/failure results are not surfaced as a public return value or as
  publish-only monitoring values.
- It completes normally even with zero targets.

[Classic fanout](../00-foundation/02-glossary.en.md#classic-fanout) completes normally once the publisher
socket queue accepts the message, even with no subscribers. Subscriber count and receipt are
not exposed as a public result.

## 7. One-Way Send Wait Termination and Classic Fanout Send Timeout

**A one-way send has no time limit and no caller cancellation.** This covers RouteMesh
node/Channel, Spot, Actor, ClientServer, bound session and session Actor relay sends, per-target
submission of a committed Logical Multicast, and STREAM send/reply. Stages before a binding
operation starts, such as route resolve, are the same. A pending
send ends only with one of these three events.

| Ending event | Result |
|---|---|
| Admission after capacity recovers | Normal completion |
| The route is lost while waiting — Core target removal ([Core wait-token termination](../../../../../../../core/doc/spec/core/socket/README.en.md#whole-message-send-and-pending-admission)), STREAM connection close | `Unavailable` — the route of a target that existed at submit time was lost, so it is distinguished from target absence (`NotFound`) |
| Socket close, runtime shutdown | `ShuttingDown` |

The Framework does not end a send operation by timeout or caller cancellation. Binding-operation
cancellation does not withdraw a resubmission already started
([Binding async execution model §6](../../../../../../../bindings/doc/spec/async-execution-model.en.md#6-caller-wait-cancellation)),
so ending a send by time or cancellation could let the message go out after a "not sent" result.
A JVM caller's wait cancellation follows
[Cancellation and shutdown §1](03-cancellation-and-shutdown.en.md#1-cooperative-cancellation). An
application that needs the delivery result uses a request. The request timeout is defined by
[§9](#9-request-completion--the-completion-race-and-timeout-budget).

A [Classic fanout](../00-foundation/02-glossary.en.md#classic-fanout) publish is a blocking
submission, so it waits for admission up to the publisher socket send timeout and ends with
`DeadlineExceeded` if not accepted by then. The publisher send timeout follows these value rules.

- It must be a finite duration whose value, rounded up to milliseconds, falls in
  `1..INT_MAX`.
- A positive sub-millisecond value rounds up to 1ms.
- `0`, negative values, infinity, and values above the upper bound are rejected no later than
  host startup, and are never silently substituted with a valid default.
- If no value is specified, the 1-second default is chosen.
- [Channel messaging §7](../02-channel-transport/02-channel-messaging.en.md#7-the-boundary-with-classic-fanout-reserved-liveness-beacon-topic)
  defines where it is set, and an invalid value is rejected immediately at the setter call.

## 8. STREAM Reply Token

Bound session and session Actor relay do not retroactively turn a remote failure that occurs
after the local relay has accepted the message into a failure of the same submit, and do not
automatically replay it.

The one-shot [reply token](../00-foundation/02-glossary.en.md#reply-token) rules for STREAM reply are:

- The request sequence and the token are preserved when the call is created.
- The first valid terminator invocation atomically claims and consumes the token before the
  transport admission attempt.
- Even if that terminator completes with a failure, the token cannot be reused.
- If two calls made from the same token race, only the one that wins the claim starts
  transport admission; the other ends as an exceptional completion with no transport
  attempt.
- The reply's wait follows [§7](#7-one-way-send-wait-termination-and-classic-fanout-send-timeout). The caller's request timeout is not carried on the
  reply wire and does not end the reply's wait.
- Even if a late-accepted reply doesn't match on the client's correlation, the transport
  admission result does not become the request's result.

## 9. Request Completion — The Completion Race and Timeout Budget

A request prepares its final result consumer before submission. The existing terminal owner delivers its settled result through value conversions owned by the codecs to one final typed publisher. No separate asynchronous results or observation links are introduced solely for conversions between internal layers.

Early completion of the public result does not release the final consumer prepared before submission or the resources it needs until physical-result processing finishes. This also applies when admission fails. That consumer owns the handling of delivered physical failures and their route-cache effects, regardless of whether the public result has completed ([Routing §2.2](../03-spot-actor/08-routing.en.md#22-the-condition-for-using-a-recent-ready-route)). A successful physical reply delivered to that consumer passes through each codec owner's conversion once, regardless of whether the public result has completed. The value or failure from this processing does not change or re-complete an already settled public result, and the payload is cleaned up exactly once. [Cancellation and Shutdown §3](03-cancellation-and-shutdown.en.md#3-handling-the-cancellation-race) owns the handling of late native replies that are not delivered to the final consumer because the correlation is closed.

The caller of a request observes exactly one result: whichever of reply, remote error, timeout,
cancellation, or shutdown is decided first. Timeout and cancellation end the caller's wait,
but do not roll back work the remote handler already started. A late reply for a Framework
service operation is not redelivered to a closed correlation. Binding-operation lifetime and native
completion cleanup follow the ownership boundary in
[Cancellation and shutdown §3](03-cancellation-and-shutdown.en.md#3-handling-the-cancellation-race).

```mermaid
flowchart LR
    R["Request starts"] --> W{"Which result is decided first?"}
    W -->|reply| C1["Completes normally"]
    W -->|remote error| C2["Completes as an exception"]
    W -->|timeout| C3["Completes as an exception<br/>(remote handler is not rolled back)"]
    W -->|cancellation| C4["Completes as an exception"]
    W -->|shutdown| C5["Completes as an exception"]
    C1 -.->|any other result that arrives late| D["Public result unchanged<br/>Delivered results handled by the consumer"]
    C2 -.-> D
    C3 -.-> D
    C4 -.-> D
    C5 -.-> D
```

The request timeout covers outbound admission and the reply wait as a whole; a global object
request also covers the current Ready authority resolve and the handler. A source only passes the
remaining time, after subtracting what earlier stages used, to the next stage. The reference is one absolute
deadline fixed on the monotonic clock when the request enters, and time spent waiting for a selector or operation
owner turn is also taken out of that deadline. No stage starts a new timeout. The time limit of
outbound admission is the remaining request timeout, and it is not combined with a socket send
timeout.

**When a timeout or cancellation is decided first while the request waits for outbound admission, the Framework also withdraws
the waiting transmission.** A withdrawn request is not sent when room appears. Otherwise requests whose callers already left
would go out first whenever room appears, and new requests would fall behind while the target runs them. The Framework
withdraws through the [binding's cancellation](../../../../../../../bindings/doc/spec/async-execution-model.en.md#6-caller-wait-cancellation) and does not take over resubmission.
The caller gets its result only after the withdrawal is decided. The withdrawal is decided once no new resubmission can start.
If a resubmission has already started by then, the language's binding decides whether to wait for its result; in a language that
does not wait, that message can be sent after the caller gets its result. The withdrawal does not wait for Core's wait token to be taken out.

Even so, a timeout or cancellation does not mean that the request was not sent — a resubmission that the binding had already
started at the moment of withdrawal can still be sent, and a reply the binding discards on a closed correlation is not delivered to the Framework. The resubmission boundary for a request after timeout or connection failure is defined by
[§5](#5-backpressure-and-error-classification). The wait for connection readiness in §5 is part of outbound admission
and uses the same request timeout. If the deadline is reached before any binding operation starts, the result is
still `DeadlineExceeded`.

In a scope with a gate, how a request sent within the same handler turn releases and reacquires the gate while
waiting is defined by
[Handler Turn And Execution Gate 「4. Waiting And Returning Within The Same Turn」](02-handler-turn-and-execution-gate.en.md#4-waiting-and-returning-within-the-same-turn).

When reply, timeout, cancellation, and Spot shutdown race, only the terminal result decided
first is used. If the Spot has already terminated, or a new generation was created under the
same Spot ID, a late reply from the previous activation is not delivered to the new Spot.
The resubmission boundary after target connection closure or timeout is defined by
[§5](#5-backpressure-and-error-classification).

Before the Framework publishes a cancellation, deadline, or failure result to the caller, it finishes
releasing the local admission the request held (application job permit and capacity wait) and
invalidating any stale route. When the caller observes the result, this cleanup is already reflected.
A request that the target queue already accepted but whose handler has not started still runs at its existing FIFO
position regardless of the caller's cancellation or deadline. A request that returned its permit while it was held acquires one
again, without waiting, when it can run ([Application job queue §3](04-application-job-queue-and-backpressure.en.md#3-ordinary-ingress-permit-order)). This matches the rule that a remote handler's work is not rolled back.
The only exception is a request held while the host confirms its execution right. If its deadline has already passed when the gate opens again, it does
not run, as [Location runtime §5](../05-location-relocation/01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage) defines.

## 10. Operation Identity and Where Completion Happens (Implementation)

The final typed result delivery structure follows [§9](#9-request-completion--the-completion-race-and-timeout-budget).

Each call has one completion slot, and several paths compete for it. Only the path that
claims it releases the caller's wait. The losing paths do nothing.

```mermaid
flowchart LR
    R["response arrives"] --> S["completion slot<br/>(one)"]
    T["timeout"] --> S
    C["cancellation"] --> S
    D["shutdown"] --> S
    X["disconnect"] --> S
    S --> W["only the path that claimed it<br/>finalizes the caller"]
```

**Atomically taking an entry from the in-progress call table is the completion contention
point.** The response, timeout, cancellation, and shutdown paths all try to take the same
entry. Only the successful path gains completion authority; the others observe that the call
is already complete and stop. This operation confirms completion authority and removes the
in-progress call together. It therefore needs neither a separate completion marker nor a
second slot reservation. Every completion path uses the same approach so that adding a path
cannot introduce a different contention rule.

This contention exists only for an operation whose completion arrives later. The admission
result of a binding send is decided as in [§15](#15-consuming-binding-send-terminals-implementation).
A send admitted immediately completes with that result and creates no entry in the in-progress
call table. No other completion path can contend for it — a one-way send has no timeout or
cancellation input (§7), and shutdown does not change a result already decided. A send that
waits for a later admission with `BACKPRESSURED`, and every request except a ClientServer request accepted at once
([§10.1](#101-pending-entry-and-deadline-index)), registers an entry and
decides completion authority with the take-out above. Either way the caller continuation
follows the new-execution-turn condition of
[§11](#11-the-execution-turn-of-the-completion-callback-implementation).

A service-wire request preserves two different values. Both are Framework-internal values
and are not exposed to the application.

| Value | Form | Responsibility |
|---|---|---|
| `OperationId` | `{ high: u64, low: u64 }` | Terminal-deduplication identity for one operation. It stays unchanged through relocation and reply relay |
| `ReplyRouteId` | non-zero `u64` | Connects a terminal reply to a pending entry within the source lifecycle. It does not replace operation identity |

An operation that expects a terminal result cannot have an `OperationId` with both words
zero.

Registries and durable completion records preserve both words. Using only the `low`
word as a key can make two different operations appear to be the same entry.

A
`ReplyRouteId` is also unique among requests pending in one source-owner lifecycle, but it
does not by itself decide terminal deduplication after relocation.

**The sending runtime first creates `OperationId`/`ReplyRouteId` and only submits to
transport after registering the pending completion entry, a slot in the [completion dispatcher](../00-foundation/02-glossary.en.md#completion-dispatcher) that delivers completion callbacks, and reply route.**
This is so that even an immediate in-process response cannot be processed before
registration, avoiding the need for a separate early-response map and the race-handling that
would cross-check that map with the pending table. The wire request preserves the two values
in separate fields; neither value is used as an alias for the other.

```mermaid
sequenceDiagram
    participant S as Source runtime
    participant P as Completion and reply-route registry
    participant T as Transport
    S->>S: create OperationId and ReplyRouteId
    S->>P: register full OperationId, reply route, and dispatcher slot
    S->>T: submit the registered request
    T-->>P: terminal reply arrives
    P->>P: atomically take the registered entry
    P-->>S: deliver completion in a new execution turn
```

<a id="101-pending-entry-and-deadline-index"></a>
### 10.1 Pending Entry and Deadline Index

**One Framework logical request has one pending entry.** Reply, remote error, timeout, caller
cancellation, and shutdown all compete for the terminal through one atomic take of this entry. The
typed caller receiver is registered in this entry's dispatcher slot. There is no separate outer slot
that ends the caller wait plus a second Framework pending entry, each cancelled on its own. Native
operation lifetime and late-reply observation after the caller wait ends follow the binding contract,
and no Framework pending entry is kept until the deadline for that purpose.

**The deadline is a value of the entry.** No timer object (timer callback, timeout task, or
cancellation source with its own deadline) is created per request. The same holds for route resolve,
readiness waits, and admission (HWM) waits — they read the same absolute deadline
([§9](#9-request-completion--the-completion-race-and-timeout-budget)) from the entry, and expiry is decided by the
operation owner's deadline index.

**For a ClientServer request, Core measures the time after it is sent.** When the binding accepts the submit at once
(`OK`), one Core request timeout, given the remaining time, decides expiry, and Core and the binding decide once which
of reply, timeout, and disconnect came first. The Framework doesn't register this request in the pending entry table or
the deadline index. Core's time doesn't run while the request waits as `BACKPRESSURED`, and the binding's later
resubmission still uses the timeout it was first given. So in that case an entry is registered and kept until the request
ends. When the original absolute deadline passes, the waiting transmission is withdrawn and then the caller's wait ends
([§9](#9-request-completion--the-completion-race-and-timeout-budget)). Caller cancellation uses the binding's
cancellation. The request ends with one Core request and doesn't go through relocation, so what the other rules of this
section protect — bringing the results of several paths together under one `OperationId` — isn't needed.

**A call that must learn from authority which mesh owns the entry may create the entry after the mesh is determined.**
The authority reads and waits before that point also finish within the remaining time of the same absolute deadline
fixed when the request entered. No entry exists in this interval, so one per-request cancellation means carrying that
deadline may be used; it is not used after the entry is created.

The state splits in two.

| State | Class | Ownership and rule |
|---|---|---|
| terminal authority table | C1 — atomic take only | Taken where the completion notification arrives, and leaves pending there. No round trip to the owner turn. Whether a request is pending is decided by this table alone. |
| deadline index and visit cursor | C2 — operation owner's state lane | A visiting reference used to find expiry candidates. It holds no terminal authority, and remaining in the index never means the request is pending. Registration and close acceptance are serialized by the operation owner together with the terminal authority table. |

The two tables are different components; "C2 wins" in
[State Ownership and Lanes "4"](06-state-ownership-and-lanes.en.md#4-state-classifications-and-how-to-tell-them-apart) is a rule
within one component. The same completion fact is not stored again as a completed flag.

**An index reference to a completed entry is cleaned at the next management visit.** A completed entry
does not wait for its original deadline or remaining rounds; it becomes a visit target of its slot within
one index rotation from completion (the default index is 256 slots of 1 ms, one rotation 256 ms). If the
visit cannot finish within the time budget, the cursor is kept and the next management turn continues it.
No owner turn or separate queue is created per completion only to clean the index. The dispatcher slot is
kept until just before the result is handed to the caller. After the callback returns, a reference left in the index holds no caller
continuation, result payload, or cancellation callback. An implementation that removes the entry from the
index immediately also satisfies this rule.

**One index decides the next management visit.** Let L be the reference time of the preceding
management visit and R the rotation duration. The next visit is the earlier of L+R and the earliest
absolute deadline at or before L+R among unfinished entries remaining in the index; if there is no
candidate, it is L+R. A visit already scheduled isn't cancelled when the index becomes empty.
When a visit finds no entry in the index, no next visit is scheduled; the next registration schedules it. Candidates are determined by this absolute time window rather than a slot's stored
rounds, accounting for cursor and round progress over skipped time — visiting every slot that holds only
entries with rounds remaining would create owner turns in proportion to the request count and to time.
An implementation that scans a single table returns the earlier of a lower bound no later than the real
earliest deadline and L+R. There is no second index for the earliest deadline, whether inside or outside
the deadline-index object; the next visit is computed from the entries, slots and visit cursor of that
same index. When an earlier visit appears, the
existing wait is woken and brought forward, and a visit that is already due is not pushed back by a fixed
floor. The management work uses the owner turn only at that time and creates no management turns in
proportion to the request count. [Messaging Hot Path "4.2"](08-messaging-hot-path.en.md#42-management-work-per-receive-turn) defines how the I0
wait bound is composed.

**Index quantization never decides a timeout before the deadline.** When a late management visit makes a
reply and a timeout race, the one taken first from the terminal authority table is the result. There is
no second expiry check that re-reads the clock per reply.

## 11. The Execution Turn of the Completion Callback (Implementation)

**An application callback does not run inside the lock held while confirming completion.**
If the callback calls back into the runtime, it would require the same lock, causing a
deadlock. Timer cancellation and payload cleanup also occur outside the lock.

Releasing the lock and immediately invoking the callback on the same call stack is still
insufficient. It lets application code re-enter the runtime before the current transport
response or timeout handling has returned. The completion callback is placed on a
process-shared completion dispatcher and runs under the new-execution-turn conditions defined
below.

The order is as follows.

1. Confirm completion authority.
2. Release the lock.
3. Enqueue the callback on the dispatcher.
4. Run the callback on a new execution turn.

**A new execution turn does not mean another thread.** When the callback runs on the same execution
resource, it starts in the next turn after the call stack and lane-current scope of the completion
decision and post have returned. When it runs on another execution resource, it starts in an independent
turn that receives neither the lock of the completion decision nor the lane-current scope; a global order
in which the other resource's whole upper call stack has returned is not required.
[Messaging Hot Path "4.4"](08-messaging-hot-path.en.md#44-placing-the-execution-resource--handing-off-the-receive-role)
decides which execution resource runs that turn.

**Where a wait started doesn't change this condition.** Even when it started outside a runtime execution
context, such as on an application thread, and has no lane to return to, the completion callbacks and
asynchronous resumptions that the Framework delivers follow the new-execution-turn conditions above and the
execution-resource placement in Messaging Hot Path "4.4".

**Python asyncio completion representations.** The Python runtime creates the `asyncio.Future` on the **running event loop at that moment** of the coroutine that submitted the asynchronous terminal (it doesn't use a loop captured at runtime start). Completion is posted to that loop through its thread-safe entry point (`call_soon_threadsafe`) and settled in a new execution turn; even when the thread settling the completion is that loop's thread, it isn't completed inline. Calling a synchronous blocking terminal on that event loop thread fails with `InvalidOperation`, because the Framework completion would have to be delivered to that same loop and would deadlock (the same reason as Node.js in §4.1).

Value conversion and resource cleanup for internal results are not application callback delivery. Callbacks and suspended continuations delivered by the Framework follow this section's new execution turn regardless of whether the result settles immediately. Directly consuming an already completed value or registering dependent actions on a language completion representation follows that language API's contract. The thread on which a synchronous blocking wait returns also follows that language API's contract. However, the Framework completes a language completion representation returned by a public API (including Request and Send results and Actor and Spot lifecycle results such as Create, GetOrCreate, and Destroy) in this section's new execution turn. It doesn't complete it directly on the call stack that processes a Store or transport response, or on that client's I/O thread. Dependent actions that the application registers directly on that representation therefore don't hold an infrastructure execution resource.

**Putting a completion callback on the dispatcher cannot fail.** The dispatcher has no limit.
Nothing rejects a request for lack of a slot, and nothing throws away the completion of a
call already accepted.

The number of callbacks waiting or running on the dispatcher never exceeds the number of
calls in progress, because one call uses one completion slot, as §10 defines.

The Framework does not count the calls in progress. Core does. Core keeps a fixed number of
completion slots per socket, and once they are taken it stops accepting new calls and says so
with `ZLINK_SUBMIT_BACKPRESSURED` and no wait token
([Core socket contract](../../../../../../../core/doc/spec/core/socket/README.en.md)). There is
nothing to wait on, so the call ends as classified in [§5](#5-backpressure-and-error-classification).
The same holds when work piles up on the peer host — its `PAUSED` stops this side from
sending, and Core and the binding wait for room
([§6](04-application-job-queue-and-backpressure.en.md#6-pressure-state-and-socket-control),
[§7](04-application-job-queue-and-backpressure.en.md#7-composition-with-send-completion)).

This number counts the calls this host has **sent**. Framework pressure counts the work this
host has **received** and that waits for a handler. The two count different things, so they
are never merged
([§1](04-application-job-queue-and-backpressure.en.md#1-two-independent-capacity-authorities)).

The dispatcher does not create a thread per callback, and shutdown drains every accepted
callback.

**Completing host shutdown means the results of all accepted calls have been decided, not that the application code receiving those results has returned.** Because that code may close the host, waiting for it to return would make shutdown wait on itself. A synchronous call to close the host from inside a completion callback does not hang: it either finishes shutdown or fails immediately in languages that do not allow closing in that context. Where a language-specific document specifies waiting until the callback returns, that contract applies.

An exception from one callback does not stop
later callbacks from running.

## 12. Once Accepted, It Is Never Resent

The resubmission boundary after transport acceptance is defined by
[§5](#5-backpressure-and-error-classification).
The application judges the possibility of duplicate execution when starting a new call.

## 13. The Completion Point of a Call That Does Not Wait for a Reply

The completion boundary for a call that does not await a reply is defined by
[§4](#4-one-way-submit--the-admission-boundary).
In this product local acceptance and transport acceptance are the same socket send-queue event. Documentation and code comments call this event `send acceptance`.

## 14. Failures Are Not Classified by String (Implementation)

The completion path must distinguish cancellation, timeout, and shutdown. This distinction
decides the result the caller receives.

Judging cancellation by running a regex against the error message string causes the
classification to change silently when the message wording changes. Conversely, a business
error whose message contains "cancel" is misclassified as cancellation and swallowed.

**Failure is classified by type or a dedicated value.** The message string is for humans to
read, not a branch condition. The error kind value itself is owned by the
[Framework Error Model](../00-foundation/07-framework-error-model.en.md); this document only
defines which completion path picks that value.

## 15. Consuming Binding Send Terminals (Implementation)

When the framework runtime consumes a binding's HWM-managed send family
(PAIR send, routed send, `Received.send()`), it uses the **result object** of the
**async terminal** (C++ `async()`, .NET `Async()`, `submit()` elsewhere) (F1). It
decides immediately from the returned `result`, waits on `admitted` only when
`result == BACKPRESSURED`, and consumes `reply` for a request. This implements "wait
only when blocked at HWM" precisely — until now a single stage could not distinguish
admission from reply, so [three-stage backpressure](04-application-job-queue-and-backpressure.en.md)
waiting was imprecise. The framework's public terminals do not expose the binding `result`
(§5, `Backpressured` is not a public result). The completion of a one-way terminal and the public `admitted`
stage of a messaging request ([§2](#request-admitted-stage)) happen when this consumption ends at admission. Core send-completion notification drives the completion, so the
framework doesn't wrap it in a separate executor or offload. The contracts for the binding
terminal names, return types, and result object are owned by
[the binding routed-transfer contract and asynchronous completion surface policy](../../../../../../../bindings/doc/spec/async-coroutine-policy.en.md)
— this section owns only the framework's consumption rule.

The binding's **synchronous blocking terminator** (§2, §4) is an application-thread-only public
surface. When implementing a public synchronous contract (the completion-before-return that
[State Ownership And Lanes §5](06-state-ownership-and-lanes.en.md#completion-before-return)
requires), waiting at HWM saturation is an observable property of that public contract, not a
violation. The path that observed immediate backpressure through a sync `DONTWAIT` terminal is
removed — the admission result comes from the async terminal result object's `result`.

Publish is HWM-free and uses a synchronous terminal. Raw reply depends on peer
topology. A RouteMesh ROUTER-ROUTER reply is HWM-free on the separate [Completion
connection](../00-foundation/02-glossary.en.md#completion-connection). A raw reply from a ClientServer ROUTER to a Client DEALER is subject
to HWM, `PAUSED`, and `SNDTIMEO` admission on the single Application connection,
so it can end as `BACKPRESSURED`.
[ClientServer §5.4](../02-channel-transport/03-client-server-channel.en.md#reply-wait) defines how the
Framework submits that reply again. The binding spec owns the synchronous one-shot
terminal in both cases. After a raw reply enters the Framework completion queue,
the Application Job Queue permit bypass and first-terminal rules continue to
apply.

### Framework Typed Session Reply

The framework's typed Session reply is not a surface that turns the raw
binding reply into an async terminator. The framework runtime owns typed
serialization and the per-request one-shot reply token; the terminator
atomically claims the token and then waits for source-local admission. A
second reply on the same token ends as an exceptional completion without
attempting transport. Token claim rules are owned by
[§8](#8-stream-reply-token).

| Framework language | Typed Session reply terminal | Completion expression |
|---|---|---|
| C++ | `.reply_packet(...).async()` | `co_await`-able framework task |
| .NET | `.Reply(...).Async(ct)` | `ValueTask` |
| Java | `.reply(...).submit()` | `CompletionStage<Void>` |
| Kotlin | `.reply(...).await()` | suspending `Unit` |
| Node | `.reply(...).submit(signal?)` | `Promise<void>` |

In languages that use the `submit` name, the return type and
owning layer distinguish it from the raw binding reply (a synchronous
one-shot).

## 16. Per-Language Representation

The common contract does not mandate a specific async type name. This document owns
completion ordering, cancellation, and error semantics; each language's per-language interface owns
the specific return type and error representation.

| Language | General async completion | Synchronous blocking | Returning the Spot turn | per-language interface owner |
|---|---|---|---|---|
| .NET | `Async(...)` | `Submit(...)` | `Yield(...)` | [per-language interface index](../languages/dotnet/interfaces/README.en.md) |
| Java | `submit(...)` | `submit_sync(...)` | `yield(...)` | [Channel messaging](../languages/java/interfaces/channel-messaging.en.md) |
| Kotlin | Uses the dedicated call wrapper's suspending `await()` | the Java surface's `submit_sync(...)` | The dedicated wrapper's `yield()` | [Channel messaging](../languages/kotlin/interfaces/channel-messaging.en.md) |
| Node.js | `submit(...)` | **not provided (§4.1)** | `yield(...)` | [interface index](../languages/node/interfaces/README.en.md) |
| C++ | `async(...)` | `submit(...)` | `yield(...)` | [framework interfaces](../languages/cpp/interfaces/README.en.md) |

The synchronous blocking terminator fails with `InvalidOperation` in a runtime execution context (§4 F2-a).

Each per-language interface fixes the return type, cancellation argument, and callback or coroutine
representation per terminator. Even when the language's standard idiom differs, the same
operation's completion timing, ordering, and error classification do not change.

Because C++'s `task_t` starts the operation when it's called, `async()` can be used in the
following two ways depending on whether the result is consumed. The two lines below show two
distinct single-use calls.

```cpp
sendCall.async();                      // Starts the operation only, with no result.
auto reply = co_await requestCall.async(); // Awaits the async application reply.
```

No overload differing only by return type is created. The C++ Messaging call wrapper offers both
the async `async()` and the synchronous blocking `submit()` (the two terminators have
different names, so they are not overloads). `submit()` is application-thread only and fails with
`InvalidOperation` in a runtime execution context (§4 F2-a). A callback overload can be provided as
`submit(callback)` since its parameter list differs.

## 17. Verification Requirements

The following are confirmed from the public surface alone (each language's terminator return
type, returned error kind, one-way submit's normal/exceptional completion, a request's
reply/error/timeout/cancellation/shutdown completion, and STREAM reply token claim results).
Each item corresponds to one test. Conditions confirmable only through internal structure —
that there is one completion-confirmation approach within the runtime, and when the dispatcher
slot is registered — are owned, with their rules, by §10/§11 and are not repeated here.

**Submit and admission**

- Verify one-way completion and failure against [§4](#4-one-way-submit--the-admission-boundary) and [§5](#5-backpressure-and-error-classification).
- A send whose local capacity is unavailable or that received a wait token never ends because
  time has passed; when capacity recovers it is submitted exactly once and completes normally.
  Route loss and runtime termination while waiting end with the results of [§7](#7-one-way-send-wait-termination-and-classic-fanout-send-timeout). A
  rejection without a token ends with `Unavailable` as
  [§5](#5-backpressure-and-error-classification) states.
- Logical Multicast completes normally with no return data even with zero targets, and an
  individual target's failure after starting does not change the public return value.
- Verify completion of Classic fanout with no subscribers against the publish rule in [§6](#6-logical-multicast-and-classic-fanout).

**Send timeout and reply token**

- Setting the Classic fanout publisher send timeout to `0`, a negative value, infinity, or a
  value above the upper bound is rejected at host startup or at the setter call.
- If two calls made from the same STREAM reply token are submitted at the same time, only
  one starts transport admission; the other ends as an exceptional completion with no
  transport attempt.

**Request completion**

- A request completes with whichever of reply, remote error, timeout, cancellation, or
  shutdown is decided first, and the remaining results are not delivered to the caller.
- A reply from a previous activation that arrives after the Spot has terminated, or after a
  new generation was created, is not delivered to the new Spot.
- Verify resubmission after timeout or connection failure against the boundary in [§5](#5-backpressure-and-error-classification).
- In ClientServer DEALER-ROUTER, if earlier one-way DATA or `PAUSED`/HWM delays
  a reply until the configured request timeout is decided first, the request
  completes once with timeout and the late reply doesn't complete the caller
  again.
- In RouteMesh ROUTER-ROUTER, a raw reply for an already-started request can
  progress on the separate Completion connection while the Application Job
  Queue is `PAUSED`.

**Raw reply admission**

- A raw reply to a DEALER peer is subject to HWM, `PAUSED`, and `SNDTIMEO` on
  the single Application connection, so it can be `BACKPRESSURED`.
- A raw reply to a ROUTER peer retains HWM-free admission on the separate
  Completion connection.

**Completion confirmation and the ban on resending**

- Even if a response, timeout, cancellation, and shutdown occur at the same time for the
  same operation, the caller completes exactly once.
Binding cancellation observations reference
[Binding async execution model §7](../../../../../../../bindings/doc/spec/async-execution-model.en.md#7-implementation-and-contract-test-verification-requirements).

- The completion callback runs on a new execution turn, not the call stack at the moment of
  confirmation.
- Each request ends with a reply, an error, a timeout, a cancellation, or shutdown. A saturated
  Core completion slot ends the request with `Unavailable` as
  [§5](#5-backpressure-and-error-classification) states.
- Verify resubmission after acceptance and disconnection against the boundary in [§5](#5-backpressure-and-error-classification).
- A result completed by cancellation, timeout, or shutdown is distinguished by a dedicated
  type or value, not by the error message string.
- Closing the host synchronously from inside a completion callback either completes shutdown
  or fails immediately, without hanging.

---

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Next: 02. Handler Turn And Execution Gate](02-handler-turn-and-execution-gate.en.md)

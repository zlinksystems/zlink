---
title: "Handler Turn and Execution Gate"
---

# Handler Turn and Execution Gate

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 01. Submit And Completion](01-submit-and-completion.en.md) · [Next: 03. Cancellation And Shutdown](03-cancellation-and-shutdown.en.md)

> This document defines handler execution order, gate sharing by execution mode, gate and Actor
> claim lifetime across `Yield`, and the completion boundary of `Defer()`. [§2](#execution-gate)
> owns gate and turn rules; [§3](#yield-gate-and-claim) owns Yield and Actor claim rules.
> Spot, Actor, Stage, and timer documents reference these execution rules from their own contracts.

## 1. Separating Queue from Gate

The runtime's work splits along two axes. One is the split between "where
you line up" (queue) and "who currently holds the right to run" (the
[execution gate](../00-foundation/02-glossary.en.md#execution-gate), which limits concurrent handler execution). The other is the split between the application work a
handler runs and the infrastructure work — peer connection, completion
confirmation, relocation — that must progress independently of a handler's
wait. Here, application work refers to handler execution processed by a
[Spot](../00-foundation/02-glossary.en.md#spot) — a logical instance with an
address and state — or by an Actor inside it.

| Domain | What it does | Progress condition |
|---|---|---|
| application | Handler execution, Spot/Actor messages, timer callbacks, session callbacks | Follows execution gate order in §2 |
| infrastructure | Peer acceptance, binding operation completion, call completion confirmation, owner information updates, relocation procedures, shutdown procedures | Progresses independently of application waiting |

This table is the place referenced throughout this document. [§13](#13-separating-application-progress-from-infrastructure-progress)
covers application-side progress in detail. This domain split is a different axis from the
application/lifecycle FIFO classification in [§7](#execution-lanes). User callbacks from both
FIFOs belong to the application domain; infrastructure progress is independent of their waits.

Reserving infrastructure-only slots within the same executor isn't enough
— even if a queue slot remains, there may be no one to run it. So instead
of reservation, the progress domains themselves are separated. Limits with
different purposes (Core byte HWM, the shared supply permit queue an
application callback holds until it starts, the
[Application job queue](../00-foundation/02-glossary.en.md#application-job-queue),
per-owner queues) do not merge under this
separation either — even where they share a profile label or unit, they do
not share type, computation, or error meaning.

Queues distinguish waiting payloads; gates serialize state access by running callbacks.
[§2](#execution-gate) and [§3](#yield-gate-and-claim) own the execution rules that separate these
responsibilities. The diagrams show how queues and gates connect in the two execution modes.

```mermaid
flowchart TB
    subgraph SW["SpotWide — a queue per Actor, one gate"]
        direction TB
        QA["Actor A queue"] --> G["shared execution authority<br/>only one passes at a time"]
        QB["Actor B queue"] --> G
        QS["Spot's own work"] --> G
        QT["timer"] --> G
    end
```

```mermaid
flowchart TB
    subgraph PA["PerActor — both queue and execution authority are separate"]
        direction TB
        PQA["Actor A queue"] --> PGA["Actor A execution authority"]
        PQB["Actor B queue"] --> PGB["Actor B execution authority"]
        PQS["Spot's own work"] --> PGS["Spot execution authority"]
        PT1["timer 1"] --> PG1["timer 1 execution authority"]
        PT2["timer 2"] --> PG2["timer 2 execution authority"]
    end
```

Missing this structure breaks in the following two ways.

| Wrong structure | Result |
|---|---|
| A queue per Actor, but the execution authority is also per Actor | In `SpotWide`, two Actor handlers of the same Spot run at the same time. The application is touching that Spot's state without synchronization, so it becomes a race condition immediately |
| In `SpotWide`, the queue itself is merged into one | This violates the requirement that a payload addressed to an Actor is always in that Actor's queue. When moving, the remaining work must be split out per Actor, but it's already mixed together and can't be split |

<a id="execution-gate"></a>
## 2. Execution Gate — The Owner's Processing Order

A [handler turn](../00-foundation/02-glossary.en.md#handler-turn) is the following interval. For a
scope with a gate, it extends from gate acquisition to release, and a continuation after `Yield`
runs in a new turn. For a Node or ChannelName handler without a gate, it extends from the record's
handler start through terminal completion.

- **Actor payloads are submitted to that Actor's queue regardless of execution mode.** Keeping
  queues separate from execution authority preserves each Actor's waiting order and relocation work.
- **A `SpotWide` User Spot or Instance Spot applies a shared Spot gate to Actor handlers, Spot
  handlers, timers, and lifecycle callbacks.** These callbacks access the same Spot state, so one
  gate serializes their execution.
- **An Entry Spot shares its Spot gate across its own handlers, timers, and lifecycle callbacks.**
  This serializes the Spot’s own state separately from Entry Actor gates.
- **Entry Spot Actors and `PerActor` User Spot Actors use per-Actor gates.** This scope allows
  different Actors to progress independently.
- **In `PerActor`, Spot work and each timer use separate gates.** Sharing one gate between two
  timers would make different timers wait on each other.
- **Each Spot and each Actor process records in the order of their applicable gate.** An ordinary
  async terminal keeps that authority through its completion continuation, so the next application
  record cannot overlap the current handler's state access. `LeaveActor` follows [§3](#leave-actor-gate).
- **Node handlers and [ChannelName](../00-foundation/02-glossary.en.md#channelname) handlers have no
  execution gate.** Each record's handler turn is independent. These handlers hold no state; state
  that must persist is owned by Spots and Actors. Workers take records from the owner queue in FIFO
  order, but the order of entry into each record's filter and handler pipeline and into handler
  bodies is not defined. Taking a record from the queue does not start its handler turn; the turn
  starts at actual entry into that record's filter and handler pipeline. The next record's pipeline
  may execute on another application worker before the preceding handler suspends or completes.
  The application owns synchronization of application state shared between handlers.
- **Two application turns on the same gate never run concurrently.** `Yield` transfers authority
  as specified in [§3](#yield-gate-and-claim); [§16](#yield-call-eligibility) specifies availability
  by execution mode and call.

<a id="yield-gate-and-claim"></a>
## 3. Gate and Claim on `Yield`

For an eligible call, `Yield` releases the shared Spot gate while waiting and places the
completion continuation on the same Spot queue as one resume record to resume in a new turn. The reply payload is not dispatched as a new Spot packet. This section explains
gate and claim lifetime; [§16](#yield-call-eligibility) owns availability by call.
Create/get-or-create is an object-execution exception that does not widen terminator naming scope.

**One call per turn uses `Yield`.** Calling `Yield` on a second call in the same turn ends in
`InvalidOperation` before submission or queue change, whether or not the first `Yield` has already released the
gate. When the gate is released may differ by language (at the call or when the wait starts), but a turn must
have exactly one resume record for the turn in which the continuation resumes to be determined.

<a id="yield-await-at-call"></a>
**Await the result where `Yield` is called.** In a language that releases the gate at the call, the next turn of
the same gate can run and change the state of the Spot and of other Actors even before the caller starts to wait.
The caller reads and writes that state again only after it resumes with the result. The runtime cannot know at the
call whether the caller will wait at once, so it does not reject the call for not being awaited.

For a call whose result is awaited later or not at all, use the ordinary async terminal where that call offers
it. That terminal does not release the gate at the call. The turn ends when the handler finishes, even if work that
was not awaited is still pending.

<a id="leave-actor-gate"></a>
**Await the result where `LeaveActor` is called as well, and read the state again afterwards.** `LeaveActor` returns
the Actor to the Entry Spot. In `SpotWide`, that work needs the gate the current handler holds. So that a handler
waiting for the result and that work do not wait for each other, the runtime does one of the following, even when the
application does not choose `Yield`.

- **It releases the gate while the caller waits.** As with `Yield`, other turns can run first. The call completes with
  the result of returning the Actor.
- **It postpones the work until the current processing ends.** The gate is not released. Success means that the request
  was accepted, and the Actor stays a member of this Spot until then. A failure while returning it later is not visible
  through this call.

In `SpotWide`, .NET, Java, and Node release the gate. .NET, however, postpones the work when an Actor removes itself
while it handles a request from its bound session. C++ postpones it when the current turn is a turn of this Spot, of
the Actor being removed, or of the Entry Spot. When a handler of one Actor removes another Actor in `PerActor`, the
gates of the two Actors are independent, so C++ does not postpone the work either and waits for the result of returning
the Actor.

**When a member Actor of a `SpotWide` User Spot calls `Yield`, only the
shared Spot gate is returned — the Actor queue claim is held.**

- The same Actor's next record does not run, but other member
  Actors/Spot handlers/timers can take the gate and proceed.
- The continuation re-acquires the gate, finishes the current Actor record,
  and only then releases the Actor queue claim.
- A request the Actor sends to itself is not turned into a reentrant call
  or run inline either — the reentrancy-prohibition rule of
  [§6](#6-the-trap-in-acquiring-processing-authority-implementation) applies here as well.
- Mutable state read before waiting may already have been changed by
  another handler, so it must be checked again.

```mermaid
sequenceDiagram
    participant AQ as Actor A queue
    participant SG as User Spot gate
    participant Other as Other Actor/Spot handlers/timers

    AQ->>SG: Acquires gate, starts Actor A job
    Note over AQ: Holds the Actor A queue claim
    AQ->>SG: Calls Yield — releases only the gate
    Note over AQ: Still holds the Actor A queue claim
    SG->>Other: Gate is redistributed
    Note over Other: Can run — but Actor A's<br/>next job still can't run first
    AQ->>SG: Completion arrives — re-acquires gate
    AQ->>AQ: Actor A job ends
    Note over AQ: Releases the Actor A queue claim
```

## 4. Waiting and Returning Within the Same Turn

A request sent within the same handler turn can be awaited.

- Because infrastructure work such as reply completion and binding
  operation completion proceeds separately from the application turn, the
  current turn can resume without running the Spot's or Actor's next
  application message. A RouteMesh ROUTER-ROUTER reply reaches this boundary
  through the separate [Completion connection](../00-foundation/02-glossary.en.md#completion-connection). A ClientServer DEALER-ROUTER
  reply is processed as infrastructure work, but can be delayed behind earlier
  DATA, HWM, and `PAUSED` on the single connection.
- This rule holds even when a Channel request's target is a different
  mesh group or ClientServer Channel. The Framework ties the completion of
  the chosen send path to the original Spot activation and generation.
- Ordinary async turn retention follows [§2](#execution-gate); Yield continuations follow [§3](#yield-gate-and-claim).

**On resuming after release, it resumes as new work.** One piece of work is
not kept alive across the wait span.

```mermaid
sequenceDiagram
    participant A as Request A
    participant G as Execution authority
    participant B as Request B
    participant R as Remote target

    A->>G: Acquires authority, starts running
    A->>R: Remote call
    A->>G: Releases authority
    G->>B: Request B runs
    B->>G: Releases
    R-->>A: Response arrives
    A->>G: Re-acquires authority, resumes as new work
```

Only the normal path is drawn. If the Spot shuts down while waiting to
resume, or the unit gets sealed for a move, it ends in failure instead of
resuming. A move merely starting isn't enough to stop it — existing
messages and timers keep being processed until sealing
([Host relocation §14](../05-location-relocation/05-host-relocation-flow.en.md#14-the-race-between-shutdown-and-relocate)).

"One piece of work goes from start to finish uninterrupted" is not a
guarantee. The only guarantee is "two pieces of work never run
concurrently in one execution authority." Code straddling a release point
cannot assume a value read before release is still valid after resuming —
another request to the same Spot may have changed the state in between.
This constraint affects the handler author, not the implementation.

Release can only be used on a `SpotWide` User Spot or Instance Spot.
Calling it anywhere else ends in failure before the remote request goes
out, before the queue changes. If it fails after the request has gone out,
only a side effect is left remotely and the caller receives a failure.

## 5. Actor Join and the `Defer()` Completion Boundary

Actor Join is not subject to Messaging/Worker terminator naming. Inside a
handler, a synchronous `Defer()` is called once to register a barrier that
runs after the handler terminal.

### The Nature of `Defer()`

`Defer()` is not an API that starts an async operation immediately. It is a
synchronous terminal that registers an intent and an inactive queue barrier
to run the Join after the current handler ends normally. In every language
it is an ordinary function with no result, and does not return an
awaitable, promise, or coroutine. It does not start target I/O, and does
not release the Spot gate or the Actor FIFO claim.

### The Difference Between `Defer()` and `Yield`

| Function | What it does when called | Current execution right |
|---|---|---|
| `Yield` | Submits an async operation and releases the shared Spot gate while waiting for the result | Keeps the Actor queue claim but releases the permitted `SpotWide` gate |
| `Defer()` | Registers only the Join intent and an inactive barrier on the current handler, with no target lookup or Store I/O | Keeps both the Spot gate and the Actor claim, and keeps running the current handler |

If a SpotWide handler already called `Yield` first, the barrier terminal is
the point where the continuation re-acquires the gate and finally ends. The
existing rule prohibiting `Yield` on `PerActor` and Entry does not change
either. The Join call is not offered an ordinary async terminal, `Yield`,
or a one-way terminal.

### Barrier Activation and Disposal

- A handler may register a Join before `Yield`, or in a continuation after
  `Yield`.
- Even then, the barrier is activated only at the point where the last
  awaited continuation ends normally.
- If the handler ends in an exception, cancellation, or a reply-encoding
  failure, every inactive barrier that handler registered is discarded.
- The Join result is not returned as a value that resumes the original
  handler — it is delivered as a completion callback to the Actor being
  moved.

```mermaid
sequenceDiagram
    participant H as Current handler
    participant B as Registered barrier
    participant T as Target Actor for the move

    H->>B: Defer() — registers intent and inactive barrier
    Note over H: Keeps gate/claim, handler keeps running
    H->>H: Handler ends normally
    B->>B: Barrier activates
    B->>T: Join runs
    T-->>T: Completion delivered to the target Actor<br/>(does not return to the original handler)
```

### Where It Can Be Called

The Framework allows `Defer()` only inside the registration scope a
handler has open. Calling it after the scope closes raises
`InvalidOperation`. Calling it from a detached task the handler started but
did not await is an application-contract violation, and the Framework does
not guarantee that this misuse is caught, in every language, before the
scope closes.

### When It Completes

One-way terminals and `Defer()` are both single-use, but their completion
timing differs.

- A one-way terminal waits for source-local outbound admission.
- `Defer()` returns immediately once local registration validation
  finishes.
- Registration errors, such as an invalid execution context or an exceeded
  limit, occur synchronously, before target I/O.
- Failure to find the target, insufficient capacity, relocation policy, and
  callback failure are delivered as an Actor completion after the handler
  ends.

Actor Join is not subject to the terminator naming of
[01. Submit And Completion](01-submit-and-completion.en.md) — this section
owns the completion boundary.

## 6. The Trap in Acquiring Processing Authority (Implementation)

Execution authority can be built either by chaining the next work to the
completion of the previous one, or with a lock and a queue. Use whichever
fits the language. But each implementation approach comes with its own
constraints.

**Acquiring it also acquires exclusivity.** Only one processing
authority per owner with a gate exists at a time. Each processing authority is given a
non-reusable identity used to decide whether a late completion belongs to
it. It may be a monotonically increasing number or the identity of an object kept alive
until the processing authority ends. Either way it can never equal the identity of a
processing authority that already ended on the same owner (with object identity, the
object is kept until every late completion has finished checking it, so its address is
not reused). This fencing identity is an internal confirmation condition.

**Handing work off between threads rules out thread-bound storage.**
Execution authority can guarantee "only one at a time" while not fixing
which thread it runs on. In this case, two consecutive pieces of work run
on different threads, so any state placed in thread-bound storage between
the two pieces of work disappears. The approach itself isn't a problem —
porting code that assumes a fixed thread and stores context in
thread-local storage makes the context disappear when the next work item
runs on another thread.

**Running in place when the queue is full is not an option.** Running work
in place instead of reporting a submission failure makes it run
concurrently with work already in progress, which erases the premise of
serial execution entirely. Queue admission and error classification have separate owners.
[Backpressure §8](04-application-job-queue-and-backpressure.en.md#8-waiting-to-send)
owns Send/one-way/publish waiting;
[Spot messaging §5.3](../03-spot-actor/02-spot-messaging.en.md#53-work-put-on-the-spot-application-queue)
owns Spot control-claim submission boundaries;
[Framework error model §5](../00-foundation/07-framework-error-model.en.md#5-request-completion-and-failure)
owns error selection for local and remote bounded resources.
The boundary between send HWM waiting and binding completion follows
[Backpressure §7](04-application-job-queue-and-backpressure.en.md#7-composition-with-send-completion).

**Don't open a cut-in path at the front of the queue.** If there's work
that must be handled first, add another queue and state the priority
explicitly. The work classification and priority rules for the two FIFO lanes
kept per owner are owned by
[§7](#7-lane-separation-and-priority-implementation).

**Do not allow reentrancy.** Running right there without going through the
queue when execution is already in progress within that authority can
avoid a deadlock from a call waiting on itself, but this is an observable
difference in meaning — allowing reentrancy lets a nested call run as part
of the current work and finish before other work already in the queue. A
call that keeps the current turn while waiting for a result that requires
the same gate, or an Actor waiting for a request it sent to itself, is
rejected with `InvalidOperation` before submission. An eligible call on a
`SpotWide` User Spot or Instance Spot that selects `Yield` first releases
the current shared gate, so this is not reentrancy.

The prohibition applies to public operations. The following table
distinguishes exactly which are prohibited.

| Call | Verdict |
|---|---|
| A handler sends a public request to its own Actor and waits for the result | Prohibited. The Actor queue claim remains held even after `Yield`, so `InvalidOperation` before submission |
| A handler uses a terminal that keeps the current turn while waiting on its own Spot or another target that requires the same gate | Prohibited. `InvalidOperation` before submission. A close of its own Spot follows the close rules below |
| A handler uses a terminal that keeps the current turn while waiting on a target that uses another gate, and that target waits for a result that needs this Spot gate (for example, an Entry Spot handler waits for an Actor, and that Actor waits while it creates an Actor in the same Entry Spot) | Not rejected. Neither call waits directly for a gate that it holds, so this can't be known before submission. The earlier of the two deadlines ends it with `DeadlineExceeded` |
| An eligible `SpotWide`/Instance context waits with `Yield` on a request or Actor/Spot create/get-or-create call | Allowed. Releases the shared gate and resumes in a new turn at the back of the queue |
| The runtime internally composes an execution context to run a handler | Allowed. This isn't a submission of new work |
| A handler submits work to its own target without waiting for the result | Allowed. It's appended to the back of the queue |
| A Spot lifecycle callback (Join, Leave, and so on, [§7](#7-lane-separation-and-priority-implementation)) calls close on that same Spot | Forbidden. `InvalidOperation` at call time, whether or not the result is awaited. Close returns its terminal at call time, so awaiting cannot be told apart from not awaiting, and that Close can proceed only after the current callback ends |
| A Spot handler or timer callback calls close on that same Spot | Requesting it is allowed. Waiting for it to complete is forbidden, but the runtime can't know at call time whether the caller will wait, so it doesn't reject the call ([Spot address messaging §7](../03-spot-actor/06-spot-address-messaging.en.md#self-close-wait)) |
| One of the two turns in [Actor model §6.8](../03-spot-actor/04-actor-model.en.md#68-termination-and-destroy) destroyed an Actor and calls `GetOrCreate` for the same ActorId in that turn (except where the runtime can't know the current turn) | Prohibited. That destroy can need the current turn to end, so `InvalidOperation` before submission ([Actor model §6.5](../03-spot-actor/04-actor-model.en.md#65-the-difference-between-create-and-getorcreate)) |

"Before submission" matters. If it fails after the request has gone out,
only a side effect is left remotely and the caller receives a failure.

## 7. Lane Separation and Priority (Implementation)

<a id="execution-lanes"></a>
**Keep two FIFO lanes per serial execution object, such as a Spot, Actor, or Session.** Here,
owner means that execution object, distinct from the MeshNode
[Owner](../00-foundation/02-glossary.en.md#owner) identified by Location Store authority.
This distinction keeps ordering scoped to each execution object.

| Lane | Holds |
|---|---|
| [application lane](../00-foundation/02-glossary.en.md#application-lane) | Business payload, timer callback |
| [lifecycle lane](../00-foundation/02-glossary.en.md#lifecycle-lane) | join/leave/relocation/lifecycle control |

**Neither lane has a bound of its own.** Splitting the lanes orders and prioritises the work;
how much has piled up is counted in one place per host, as the number of jobs and their memory
([Application Job Queue And Backpressure §3](04-application-job-queue-and-backpressure.en.md#job-memory)).

At a turn boundary, which lane to run is decided by a single atomic
judgment. If both are ready, the lifecycle lane goes first.

**Priority alone doesn't prevent starvation.** Two different ceilings are
involved here.

| Ceiling | Fairness between what | Unit counted |
|---|---|---|
| owner occupancy bound | Between different owners | Time |
| lifecycle consecutive-execution bound | Between the two lanes of the same owner | Number of consecutive turns in which the lifecycle lane was picked |

The default owner-occupancy time budget is 10 ms, and the lifecycle lane
may be selected for at most 8 consecutive turns. The time budget is
checked at the boundary after one handler finishes, and it is the same value
and the same check point as the batch time budget of
[§9](#9-time-budget-and-batch-processing-implementation).

Even if a turn is given up due to hitting the owner occupancy bound, if
both lanes are still ready when this owner's turn comes back around, the
same priority rule picks lifecycle again. So a **[yield debt](../00-foundation/02-glossary.en.md#yield-debt)** marks the need to prioritize an application turn —
when the lifecycle lane's consecutive selection hits its bound, a debt is
marked on that owner, and while the debt exists, lifecycle isn't picked
until one application turn has run, as long as the application lane is
ready. Running it clears the debt. The marking of the debt itself is an
internal confirmation condition.

With this rule, even if lifecycle work keeps arriving without a break, an
application turn eventually gets picked at the handler boundary. The 10 ms
value does not interrupt a running handler. One handler may run longer
than 10 ms, so this rule does not guarantee a maximum wait time for an
application turn.

- **The consecutive count and the yield debt are kept per serial execution
  object (its own pair of queues).** The application turn that clears the debt must
  be that object's own application work. If one Actor's lifecycle burst counted as
  cleared by another Actor's turn, that Actor's application work would keep being
  pushed back. The execution mode changes only the gate-sharing scope ([§2](#execution-gate)),
  not the unit of the debt.

| Situation | Handling |
|---|---|
| The lifecycle lane was empty, so the application lane was picked | Resets the consecutive count to 0 |
| There is debt but the application lane is not ready | Keeps the debt and keeps running the lifecycle lane. No application work means no starvation either |
| The turn was given up at the occupancy cap and came back | Keeps the debt and the consecutive count as they are |
| The execution object terminates or relocates | Discards the debt and the consecutive count together |

The order within each lane is exactly the order accepted. Neither lane has
front insertion.

**An item of the lifecycle lane ends when the result of its operation is
settled.** For Join and leave that is the membership outcome, for relocation
the commit or abort, and for a lifecycle control the result of that control.
Until then the next item of the same lane does not start. Until that result is
settled, the operation retains its position in the lifecycle FIFO; releasing a
turn does not admit the next lifecycle item. When it waits for infrastructure
outside a user callback, it releases the turn and resumes through the execution
gate. Application turns remain eligible under the operation's admission and seal
rules ([§13](#13-separating-application-progress-from-infrastructure-progress)).

The two lanes exist per owner as physically distinct FIFOs and do not affect
each other's ordering. However much work has piled up in the application
FIFO, lifecycle work still runs in its own lane.

## 8. Cleanup and the Turn Boundary (Implementation)

Deferred post-processing can overlap the next turn when it runs in the
following order after work finishes.

1. Clear the in-progress mark.
2. If anything remains in the queue, schedule the next run.
3. Release the lock.
4. After that, run the deferred post-processing.

The next work scheduled at step 2 can run concurrently with the
post-processing at step 4. If the post-processing touches that owner's
state, seriality breaks.

**Post-processing must finish before releasing execution authority, or be
put back on the queue as new work.** Post-processing that runs outside the
authority is only allowed to avoid touching that owner's state.

## 9. Time Budget and Batch Processing (Implementation)

Once processing authority is taken, several items are processed in a row
within a fixed time budget. After finishing each item, the budget is checked;
if it remains, the next item is processed, otherwise authority is
released.

- Measured by time, not item count, because per-handler processing time
  differs.
- A running handler is not interrupted.
- A byte total is used only as a proxy — meaningful only when processing
  time is roughly proportional to payload size.

This time budget is the same value as the occupancy cap of
[§7](#execution-lanes) (default 10 ms), and the same value applies per execution
object even where execution units already have separate gates, as in `PerActor`.

For a Node or ChannelName owner without a gate, apply the same budget to each worker's consecutive
drain interval. The interval starts when that worker first selects a record of the owner; selecting
the same owner again, or another worker taking a record, does not reset it. It ends when the worker
processes another owner's work or actually becomes idle. Check the budget when W3 completes
synchronously or suspends and the worker returns to W5. Waiting for a suspended handler's terminal
completion occupies neither the worker nor its budget. Do not sum several workers' time into an
owner-wide total. After budget exhaustion, selection of the worker's next owner follows the scheduler
fairness rule in [Framework API §11](../00-foundation/06-framework-api.en.md#11-handler-execution-object-and-dependency-lifetime).

## 10. Execution Resources Do Not Scale with the Number of Spots (Implementation)

**Execution resources are proportional to core count, not Spot count.** How
execution authority is built is free, but attaching a dedicated execution
resource per authority is not allowed. Two workers per Spot require 20,000
workers for 10,000 Spots. Using two only masks the structural problem of a
returned task waiting on the same worker — the problem of resource count
being proportional to Spot count remains.

Splitting only the authority over shared execution resources doesn't have
this problem. Authority is "the right to run this owner's work right now,"
and which resource runs the work holding that right is a separate matter.
The problem of a return-wait waiting on itself isn't solved by adding more
resources, but by putting the returned work back onto the queue of the
same authority.

**Resources are allocated per process, and don't grow with topology or
Spot count.** Infrastructure work is mostly short and non-blocking, so it's
covered by fewer resources than application work.

**The contract is not "a dedicated thread" but "infrastructure progresses
whenever application is entirely waiting."** This is because the four
languages' execution models differ.

| Language | Execution resource | How dedication is satisfied |
|---|---|---|
| C++ | OS worker pool | Keeps a dedicated worker for infrastructure |
| .NET | Serial drain over a thread pool | Submits infrastructure work to a separate lane |
| Java | Virtual thread per task | Attaches the infrastructure lane to a separate executor |
| Node | A single event loop | Physical separation is impossible. Only the lane is separated |

Node can't physically build a dedicated resource since it has a single
event loop. So the contract is split as follows.

- **Guaranteed** — after an application handler yields, infrastructure
  work progresses. This holds even when every application work item is
  waiting for a result.
- **Not guaranteed** — progress while an application handler holds the CPU
  without yielding. This isn't a contract violation but the application's
  own responsibility. The guidance is to move a long-running synchronous
  computation to a worker.

`Task`, `Promise`, and virtual thread are all recognized as execution
resources under this contract. The criterion isn't the data type but
**whether it progresses after yielding.**

## 11. Making the Two Synchronization Points Cheap (Implementation)

In `SpotWide`, an Actor message passes through two points — enqueuing onto
the Actor queue, and acquiring the shared authority. Neither point can be
eliminated, so the cost is lowered instead.

**Don't put an independent lock on the Actor queue.** In `SpotWide`, only
one thing runs at a time anyway, so the dequeuing side already holds the
authority. Only the enqueuing side needs protection.

**Make uncontended authority acquisition finish in a single atomic
operation.** If no work is currently running, acquiring authority is just
flipping one mark. Only under contention does it go into a queue.

Without these two, every message acquires a lock twice. For a frequently
used Spot, this lock cost determines the throughput ceiling.

## 12. Cache Cost When Handing Off Execution (Implementation)

The hand-off approach ([§6](#6-the-trap-in-acquiring-processing-authority-implementation))
has no correctness problem, but it has a cost. When two consecutive pieces
of work run on different execution resources, that Spot's state is left
only in the cache of the previous resource. If one Spot handles thousands
of operations per second, the cache-miss cost accumulates.

| Approach | State cache | Resource utilization |
|---|---|---|
| Hand off | Can be lost per work item | Used evenly across resources |
| Pinned to one resource | Retained | A hot Spot piles onto one resource |

**Per-language discretion.** Whether to pin to one execution resource is
constrained by the language — a language that runs on a single event loop
has no room to choose. Both satisfy the contract, so either is fine, but it
must not be picked by taste — in a language where you can choose, if hot
Spots are few and throughput matters, pinning is chosen. The check
criterion is that the observable execution order and completion meaning
are the same across both approaches, and the confirmation criterion is
whether that language's documentation records which one was chosen — the
first value to check when comparing performance.

## 13. Separating Application Progress from Infrastructure Progress

Each language's service runtime advances the application domain and the
infrastructure domain independently, as in the table in
[§1](#1-separating-queue-from-gate).

- Payload decoding, user callbacks, and exception mapping are handled on
  the application turn.
- The receive boundary between service-wire control and Core completion follows
  [Application job queue §3](04-application-job-queue-and-backpressure.en.md#3-ordinary-ingress-permit-order).
  Processing in infrastructure does not imply assignment to a physical Completion connection.
- Peer connection state changes and the shutdown barrier are also handled
  on infrastructure tasks.
- Infrastructure tasks must be able to proceed even while an application
  handler is waiting.
- Jobs that invoke user callbacks, such as Actor/Spot lifecycle, are
  counted as part of the application turn.

The relationship between application/infrastructure domains and per-object FIFOs follows
[§1](#1-separating-queue-from-gate). [§7](#execution-lanes) owns work classification, bounds,
and priority for application and lifecycle FIFOs.

**A context marker confirms which region is currently executing, and an
invalid combination fails without waiting.** If an
infrastructure-only work item is called from an application context, or the
reverse, the point of splitting the two regions disappears — treating it as
a wait would deadlock, and letting it pass through would break the
separation, so failure is correct.

Tying this marker only to a thread kind
cannot represent Node's single event loop or a .NET path running over a
thread pool. The execution mechanism differs by language, but a call from
the wrong region must fail the same way, without waiting, in every
runtime.

The context marker itself and its enforcement are internal
confirmation conditions.

A status subscriber or metric collector does not hold the progress
authority of either region. If a slow subscriber slowed down message
processing, turning on observation would slow the service down. The slot
for sending to a subscriber has a bound, and on overflow, entries are
coalesced into the latest status per source to catch up. A full slot does
not cut the stream, and conversely, it does not slow down message
processing either ([Runtime State And Operational Diagnostics 「3. Querying
Current State And Observing Changes」](../06-observability/01-runtime-monitoring.en.md)).

## 14. Object Placement and Activation

Object placement and activation follow these rules:

- They are handled on infrastructure tasks.
- Only the owner that the
  [Location Store](../00-foundation/02-glossary.en.md#location-store) reservation confirms —
  the store that lets multiple nodes check each Spot's current owner — runs the
  [factory](../00-foundation/02-glossary.en.md#factory).
- AuthorityOwnerGeneration and the owner lease are used only for Store and
  runtime fencing.
- ObjectGeneration is also used for public refs, for mutation scoped to
  that one incarnation, and for session bind.

Instance cold activation follows this order.

1. Commit [`Ready`](../00-foundation/02-glossary.en.md#ready) — the state where object
   creation and initialization and the Location Store record are finished, so it can
   receive application messages. The first message stays at the local queue head.
2. Apply the [execution right](../05-location-relocation/01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage) of the
   [Owner](../00-foundation/02-glossary.en.md#owner) — the MeshNode that currently runs the
   Actor or Spot.
3. Open the Framework activation barrier.

## 15. Error Handling

When a handler returns an exception, the send handler records the failure as a
`zlink.dispatch_error` with `reason=handler_exception`. Whether it is recorded follows the
diagnostics level in [Message flow tracing §4](../06-observability/03-message-flow-tracing.en.md#4-how-the-application-sets-the-recording-scope--level-and-sampling);
at `Off` it isn't recorded. No separate metric exists for this failure. A request handler
generates the same request's framework error reply. Provider failure does
not change the original dispatch result, and no separate public error
observer is provided.

## 16. Verification Requirements

The following are confirmed only through observable side effects — `Yield`
and `Defer()` operations and their error (`InvalidOperation`), the Actor
Join completion callback, handler execution order — and observable
application/infrastructure progress events — timeout, shutdown, peer
acceptance. Conditions confirmable only through internal structure
(fencing identities, the yield-debt mark, the FIFO wakeup mechanism,
non-use of thread-local, lock count, independence of execution resources
from Spot count) are owned by each rule paragraph as an "internal
confirmation condition" and are not listed here.

**Yield and Reentrancy**

<a id="yield-call-eligibility"></a>

- Channel/Spot/Actor requests and CPU/I/O workers in a `SpotWide` User Spot or Instance Spot turn
  offer an ordinary async terminal and `Yield`.
- Actor/Spot create/get-or-create in the same turn offer an ordinary async terminal and `Yield`
  as an object-execution exception.
- In Entry Spot, `PerActor`, Entry Actor, Node, and Channel handlers, these calls offer only an
  ordinary async terminal.
- Actor join, send, publish, timer registration, close, and destroy do not offer `Yield`.
- A handler that waits for the result of `LeaveActor` finishes. If the move succeeds, the Actor is a member of the Entry
  Spot. For a call that postpones the move, this is checked after the handler ends ([§3](#leave-actor-gate)).
- A `Yield` call outside an owner turn ends in `InvalidOperation` before submission or queue change.
- Calling `Yield` on a second call in the same turn (for example, waiting on two `Yield` results together)
  ends in `InvalidOperation` before submission or queue change whether or not the first `Yield` released the
  gate, and the first `Yield` still resumes ([§3](#yield-gate-and-claim)).
- After a `SpotWide` member Actor calls `Yield`, the same Actor's next
  record does not run first, while other Actor/Spot handlers/timers do
  run.
- A call that waits on itself within the same execution authority (an
  Actor sends a request to itself and waits, a current-turn terminal
  waits on the same gate) ends in `InvalidOperation` before submission. A
  close of the caller's own Spot isn't part of this item.
- A call that waited with `Yield` in an eligible context resumes, after
  completion, in a new turn at the back of the original queue.

**Actor Join and `Defer()`**

- `Defer()` returns as a synchronous function with no result, and does not
  start target I/O until the handler ends normally.
- If the handler ends in exception, cancellation, or reply-encoding
  failure, every barrier that handler registered is discarded and Join
  does not run.
- The Join result is delivered to the target Actor's completion callback,
  not to the original handler.
- Calling `Defer()` after the registration scope has closed ends in
  `InvalidOperation`.

**Handler Order and Lane**

- In a `SpotWide` Spot, two handlers of different Actors never run at the
  same time; in a `PerActor` Spot, handlers of different Actors run at the
  same time.
- In a `SpotWide` Spot, a timer callback never runs at the same time as a
  handler; in a `PerActor` Spot, callbacks of different timers run at the
  same time.
- An Actor payload is submitted to that Actor's queue regardless of
  execution mode.
- A handler submitted while the queue is full does not run immediately at the calling site.
  Completion results follow [Framework error model §9](../00-foundation/07-framework-error-model.en.md#9-verification-requirements)
  and [Backpressure §10](04-application-job-queue-and-backpressure.en.md#10-verification-requirements).
- Lifecycle lane work does not count against the application lane's bound,
  and when both lanes are ready, the lifecycle lane
  runs first.
- Even if lifecycle work keeps arriving without a break, an application
  turn runs within finite time.
- Submitting a large volume of empty payloads still hits the count bound.
- Post-processing does not overlap the execution of the next work item and
  does not change owner state twice.

**Application and Infrastructure Progress**

- With an application handler kept waiting, that call's timeout fires.
- With an application handler kept waiting, the shutdown procedure
  progresses.
- With an application handler kept waiting, a new peer connection is
  accepted.
- A slow status subscriber does not slow down message processing speed.
- Even while RouteMesh application handlers and the Application Job Queue are
  `PAUSED`, a reply for an already-started cross-node request completes through
  the ROUTER-ROUTER Completion connection.
- In ClientServer, if the Client doesn't process earlier one-way DATA, the
  reply on the same DEALER-ROUTER connection can be delayed until request
  timeout completes first; the late reply doesn't create a second terminal.

---

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 01. Submit And Completion](01-submit-and-completion.en.md) · [Next: 03. Cancellation And Shutdown](03-cancellation-and-shutdown.en.md)

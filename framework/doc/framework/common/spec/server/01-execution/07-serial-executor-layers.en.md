---
title: "Serial Executor Layers"
---

# Serial Executor Layers

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 06. State Ownership And State Lanes](06-state-ownership-and-lanes.en.md)

> This document defines which serial execution unit each Spot, Actor, and STREAM session puts
> its work on, who owns that unit's lifetime, and which entry points put work on it. The names
> and entry points set here are used verbatim by all four language runtimes, with spelling
> changes only. What may run concurrently under each execution mode is
> owned by the glossary; this document defines only the queue path a piece of work takes under
> that mode.

## 1. Serial Executor Overview

When an application registers a Spot handler, an Actor handler, a timer callback, or a session
callback, the runtime does not run it on an arbitrary thread. It queues each callback on one
**serial execution unit** and runs them one at a time. This document sets how many such
lines each layer has, who creates and destroys them, and who decides which line a piece of work
goes on.

| Party | What this document sets |
|---|---|
| Application | Picks the execution mode at registration time. Does not pick which queue its work goes to |
| Runtime | Decides which queue each entry point uses, and owns that queue's lifetime |

[State ownership and state lanes](06-state-ownership-and-lanes.en.md) and this document address
different problems. A state lane is how one component lets only one turn at a time touch **its
own mutable state**; the serial executor here is how **application work** runs in order. Within
one runtime there is a state lane per component that owns state, and a serial executor per Spot,
Actor, and session instance.

What may run concurrently under each execution mode is owned by
[User Spot execution mode](../00-foundation/02-glossary.en.md#user-spot-execution-mode) — the
registration option deciding which execution gate the Spot handler, member Actor handlers, and
timer callbacks share. This document sets only the queue path work takes under that mode.

## 2. Layers and Ownership

Three layers each hold a serial execution unit. **Each layer has one coordinator, and that
coordinator owns the lifetime of its own layer's queue together with any subordinate queues it
created.** Without a coordinator, decisions about which work runs on which queue are scattered
across call sites, and the ordering guarantee can no longer be read from the code.

```text
ZLinkSpotSerialExecutor          ← one coordinator per Spot
 ├── Spot queue                     one
 ├── Actor queue                    one per Actor      ─┐ these go away when
 └── timer queue                    one per timer name ─┘ this Spot goes away

ZLinkActorSerialExecutor         ← one coordinator per Actor
 └── Actor queue                    one                ← no map

ZLinkSessionSerialExecutor       ← one coordinator per session
 └── session queue                  one                ← no map
```

```csharp
// contract pseudocode, not the real API — the real signatures are owned by each language interface.
class ZLinkSpotSerialExecutor            // one per Spot
{
    ZLinkUserSpotExecutionMode executionMode;   // fixed at registration
    ZLinkSerialExecutionQueue  spotQueue;
    ZLinkStateLane             lane;            // owns the two maps below
    Map<ZLinkActorId,   ZLinkSerialExecutionQueue> actorQueues;
    Map<ZLinkTimerName, ZLinkSerialExecutionQueue> timerQueues;
}

class ZLinkActorSerialExecutor           // one per Actor
{
    ZLinkSerialExecutionQueue queue;     // singular — no subordinates, so no map
    ZLinkStateLane            lane;
}
```

- **Spot is the only layer with subordinate queues.** The lifetime of an Actor queue and a timer
  queue is bound to the Spot — when that Spot goes away, that Spot's Actor and timer queues go
  with it. Actor and session have no subordinate whose lifetime is bound to them, so they carry
  no map for finding a queue by name; each instance holds exactly one queue.
- **The queue map is owned by a [state lane](06-state-ownership-and-lanes.en.md).** A
  lookup-only map would be class C1 of 06 §4, but this one is not — closing the coordinator has
  to empty the map and complete every queue in it together, which makes it class **C2**. So a
  state lane owns it rather than a lock, and the map itself stays an ordinary structure.

**Internal check condition** — no code outside a coordinator holds an Actor queue or a timer
queue in a field. The Actor coordinator and the session coordinator have no queue map field.

## 3. Entry Points

**A caller does not know which queue its work goes to.** The coordinator decides. Do not provide
an argument or a surface that lets a caller pick a queue directly — once a caller can pick, §4's
path rules vary per call site and the execution mode's guarantee breaks. Here a caller is whoever calls a coordinator's
entry point. A coordinator choosing a lane of its own queue primitive (§6.2) while implementing an entry point is not covered
by this rule.

| Coordinator | Entry point | What is submitted | Which queue it runs on |
|---|---|---|---|
| Spot | `executeSpot` | Spot handler work | the Spot queue |
| Spot | `executeActor(actorId)` | that Actor's handler work | the path in §4 |
| Spot | `executeTimer(timerName)` | the timer callback of that name | the path in §4 |
| Spot | `executeLifecycle` | lifetime control such as join, leave, relocation | the Spot queue's lifecycle lane |
| Actor | `executeActor` | that Actor's handler work | its own queue |
| Actor | `executeLifecycle` | that Actor's lifetime control | its own queue's lifecycle lane |
| STREAM session | `executeApplication` | a packet to hand to the session callback | its own queue |
| STREAM session | `executeControl` | a session control command | its own queue |
| STREAM session | `executeInfrastructure` | lower-level work such as a connection state update | its own queue |
| STREAM session | `executeFinal` | the last work before shutdown | its own queue |

The verb is `execute` at all three layers. If `enqueue` and `execute` diverge from layer to
layer, the same call has to be looked up again every time work crosses a layer.

## 4. Spot Execution Mode and Queue Path

Which queues Actor work and timer work pass through depends on the
[User Spot execution mode](../00-foundation/02-glossary.en.md#user-spot-execution-mode).

The execution-mode gate scopes and Actor queue rule are defined by
[Execution gate §2](02-handler-turn-and-execution-gate.en.md#execution-gate).
The diagrams in this section show the queue paths implementing that rule. Entry Spots use
the Actor path in the `PerActor` diagram, and Instance Spots use the `SpotWide` path. Only
Actor work under `SpotWide` passes through two queues.

The diagrams below show which queue each entry point connects to in each mode. The example Spot
has two Actors (A and B) and two timers (`tick` and `beat`).

**`PerActor`** — every entry point has its own queue.

```text
  executeSpot ──────────┐
                        ├──▶ [  Spot queue   ] ──▶ run
  executeLifecycle ─────┘

  executeActor(A) ─────────▶ [ Actor A queue ] ──▶ run   ┐
  executeActor(B) ─────────▶ [ Actor B queue ] ──▶ run   │ five independent queues.
  executeTimer("tick") ────▶ [  tick queue   ] ──▶ run   │ up to five run at once.
  executeTimer("beat") ────▶ [  beat queue   ] ──▶ run   ┘
```

**`SpotWide`** — everything ends up passing through the single Spot queue.

```text
  executeSpot ──────────────────────────────────┐
  executeLifecycle ─────────────────────────────┤
  executeTimer("tick") ─────────────────────────┤ ← no timer queue is created
  executeTimer("beat") ─────────────────────────┤
                                                │
  executeActor(A) ─▶ [ Actor A queue ] ─────────┤ ← the Actor queue is where
  executeActor(B) ─▶ [ Actor B queue ] ─────────┤   payload is held
                                                ▼
                                       [   Spot queue   ] ← takes only execution turns
                                                │
                                                ▼
                                            one at a time
```

What crosses into the Spot queue here is **the execution turn, not the payload.** The Actor
payload stays in that Actor's queue —
[Actor Model "3. Actor Queue"](../03-spot-actor/04-actor-model.en.md#3-actor-queue) specifies
that the Actor payload is never placed in the Spot application queue. The head of the Actor queue,
on its own turn, acquires the shared execution authority (the gate) of
[02 §1](02-handler-turn-and-execution-gate.en.md#1-separating-queue-from-gate), and the four
current implementations realize that acquisition by placing one execution turn on the Spot
queue. That is why execution order is decided by the Spot queue alone.

- **Under `SpotWide`, Actor work goes through the Actor queue first to preserve its claim, not
  its order.** Execution order is already settled by the upper Spot queue alone. What the Actor
  queue does is **stop the next record of an Actor that has yielded from running** — owned by
  [Handler Turn And Execution Gate "3. Gate And Claim On `Yield`"](02-handler-turn-and-execution-gate.en.md#3-gate-and-claim-on-yield):
  when a `SpotWide` member Actor yields, it hands back only the shared Spot gate and keeps its
  Actor queue claim. Without the Actor queue, that Actor's next record runs while the gate is
  handed back, and that Actor's handler overlaps itself.
- **Merging the queues also breaks relocation.**
  [02 "1. Separating Queue From Gate"](02-handler-turn-and-execution-gate.en.md#1-separating-queue-from-gate)
  names "merging the queues into one under `SpotWide`" as a wrong structure — relocation has to
  separate each Actor's remaining work, and once mixed it cannot be separated.
- **Timer work crosses one queue.** A timer callback carries no application payload, so it has
  no per-Actor bytes to count, and under `SpotWide` the Spot queue already puts everything in
  one line — so there is no reason to create a per-timer-name queue.

Here is the path one piece of Actor work takes under `SpotWide`.

```mermaid
sequenceDiagram
    participant Caller
    participant Coord as Spot coordinator
    participant AQ as Actor queue
    participant SQ as Spot queue
    participant Handler as Actor handler

    Caller->>Coord: executeActor(actorId, work)
    Coord->>AQ: find or create that Actor's queue
    AQ->>SQ: on its own turn, place an execution turn (payload stays in AQ)
    SQ->>Handler: hold one Spot turn and run
    Handler-->>Caller: complete
```

Only the normal path is drawn. How the two queues relate is explained in §5, and the branch
where one owner holds its turn too long and yields is explained in §6.4.

The pseudocode below expresses the two diagrams above. One entry point carries the whole §4
path decision, and the caller never sees a queue.

```csharp
// contract pseudocode, not the real API — the real signatures are owned by each language interface.
ExecuteActor(actorId, work)
{
    // the queue map is owned by a state lane (§2). no lock is taken.
    actorQueue = lane.Run(() => GetOrCreateActorQueue(actorId));

    if (executionMode == PerActor)
    {
        // ends at the one Actor queue. can overlap with other Actors.
        actorQueue.Enqueue(work);
        return;
    }

    // SpotWide — the Actor queue holds the work, and on its own turn
    // places an execution turn on the Spot queue. execution order is decided by the Spot queue.
    // queues do not reserve payload bytes (§5).
    actorQueue.Enqueue(() => spotQueue.Enqueue(work));
}

ExecuteTimer(timerName, work)
{
    if (executionMode == SpotWide)
    {
        // no timer queue is created. the Spot queue already puts everything in one line.
        spotQueue.Enqueue(work);
        return;
    }

    timerQueue = lane.Run(() => GetOrCreateTimerQueue(timerName));
    timerQueue.Enqueue(work);
}
```

## 5. How the Two Queues Relate

**Neither queue has a bound of its own.** How much has piled up is counted once, as the host's
job count, and `PAUSED` goes out when that number reaches 80%
([04 §1](04-application-job-queue-and-backpressure.en.md#1-two-independent-capacity-authorities)).
Splitting the work into two queues orders it and isolates owners; it never decided how much
each may hold.

Measuring memory in bytes is Core's byte HWM. When this host stops reading, those bytes
accumulate in the Core queue and the sender is held there.

## 6. The Serial Queue Primitive

`ZLinkSerialExecutionQueue` does more than run work in order. **Stopping one owner from
holding its turn too long is part of its own contract.**
Leaving those to callers means each call site handles them differently, and then no real-time
guarantee — that latency is bounded under any load — can be stated.

### 6.1 Policy

The following values are injected as a policy object, `ZLinkExecutionLanePolicy`. They are not
baked into the queue as constants, because Spot, Actor, and session use different values.

These set execution order and fairness; they do not decide how much a queue may hold, nor the
rate of inbound work. Admission for ordinary ingress is owned by
[04](04-application-job-queue-and-backpressure.en.md).

The **defaults** of these values (10 ms hold, 8 consecutive turns) and the yield-debt mechanism
are owned by
[02 "7. Lane Separation And Priority"](02-handler-turn-and-execution-gate.en.md#7-lane-separation-and-priority-implementation).
This document fixes only the injected names.

The following is contract pseudocode explaining the meaning; it is not the real API. The exact
signature is defined by each language's exact interface.

```text
ZLinkExecutionLanePolicy {
    lifecycleBurstLimit          // how many lifecycle items may consecutively overtake
                                 //   application work (count, > 0). past this count, one
                                 //   application item runs
    ownerTimeBudget              // how long one owner may consecutively hold a turn
                                 //   (milliseconds, > 0)
}
```

### 6.2 Entry Points

```text
enqueue(work)                    // application lane
enqueueLifecycle(work)           // lifecycle lane; overtakes queued application work
isCurrent()                      // does the calling thread hold this queue's turn
awaitQuiescence()                // wait until all queued work has finished
close()                          // accept no new submissions; finish what was already accepted
```

A barrier is submitted to the lifecycle lane through `enqueueLifecycle`. Lane FIFO and
priority follow [Execution gate §7](02-handler-turn-and-execution-gate.en.md#7-lane-separation-and-priority-implementation).

### 6.3 Atomic Scope of Sequence-Number Issuance and Insertion

Sequence-number issuance and queue insertion **either both happen or neither happens.** For one
caller's submission the two are not split apart.

Do not substitute a concurrent queue data structure that handles them separately. Split apart,
work that took a number first can be inserted later, inverting the order. The two must move
together, which makes them class C2 of
[06 §4](06-state-ownership-and-lanes.en.md#4-state-classifications-and-how-to-tell-them-apart).

### 6.4 Fairness

When the current owner holds a turn longer than `ownerTimeBudget`, it **returns its remaining
work to the ready state and cuts its own turn.** Without this, one owner with a lot of work piled
up can hold the execution resource indefinitely, and then no bound can be stated for when other
owners on the same node start.

**Which owner it goes to next is not decided by this queue.** One queue knows only its own
owner's work. The order among owners returned to ready is owned by the scheduler contract in
[Framework API "11. Handler Execution Objects And Dependency Lifetime"](../00-foundation/06-framework-api.en.md) —
this document defines only **cutting the turn** so that contract can decide the order. The bound
is checked at handler boundaries only; a single handler running past it is outside this contract.

### 6.5 Who Starts the Loop

**There is no thread per owner.** A queue normally runs no work; the moment work arrives,
the submitter wakes the drain loop. If it is already running, nobody wakes it.

That decision is the heart of the submit path.

```csharp
// contract pseudocode, not the real API — the real signatures are owned by each language interface.
Enqueue(work)
{
    bool startDrain;

    lock (gate)                      // §6.3 — issuing the number and inserting are one region
    {
        queue.Add(work, nextSequence++);

        // if someone is already driving this queue, enqueuing is the whole job.
        // that loop will pick this item up on its turn.
        startDrain = !draining && !drainScheduled;
        if (startDrain) drainScheduled = true;
    }

    if (startDrain) ScheduleDrain();  // wake it outside the section. starting inside means
                                      //   execution begins while still holding the section
    return Accepted;
}
```

- **Do not start a loop that is already running.** Starting one per submission drives the same
  queue from two places, and "one at a time" breaks.
- **Whoever puts the first item into an empty queue must wake it.** If nobody does, that work
  does not run until someone else happens to submit.
- **The wake-up call happens outside the critical section.** Starting inside it can begin
  executing work while that section is still held.

**The loop does not start on the submitter's call stack.** A submission enqueues, wakes, and
returns — running the loop right on the submitter's stack removes any bound on submission
latency, and runs a handler's synchronous stretch under whatever lock the submission site holds.
[Messaging Hot Path "4.4"](08-messaging-hot-path.en.md#44-placing-the-execution-resource--handing-off-the-receive-role) decides which execution resource runs it.

| runtime | where the loop is posted |
|---|---|
| multi-threaded (.NET·java·cpp) | the **shared execution resource** of [02 §10](02-handler-turn-and-execution-gate.en.md#10-execution-resources-do-not-scale-with-the-number-of-spots-implementation) — proportional to cores, never a dedicated thread per owner |
| single-threaded (node) | the **event loop's next turn** (a microtask) — the loop starts after the submitting call's synchronous stretch has finished |

On a single-threaded runtime, §6.4's yielding crosses a boundary at which the event loop can
service I/O and timers (a macrotask). Yielding only through microtasks starves the event loop
itself.

**What this pattern is called.** The overall shape — enqueue invocations and let a scheduler
take them one at a time — is **Active Object** in the pattern literature (Lavender & Schmidt,
PLoP 1995 · *Pattern Languages of Program Design 2*, 1996). That original gives each object its
own scheduler thread, though. Running on shared resources with no thread per owner, and the flag
decision that splits "drive it yourself" from "just publish" in order to do so, belong to the
**combining** lineage — Oyama, Taura, and Yonezawa, *Executing parallel programs with
synchronization bottlenecks efficiently* (1999), and flat combining (Hendler, Incze, Shavit, and
Tzafrir, SPAA 2010). That all four language runtimes arrived at the same shape without
referencing each other is not a coincidence; each followed this lineage.

### 6.6 The Loop That Drives Turns

Once woken, the loop **allows only one invocation to enter at a time.** It takes one work item,
runs it on a turn, and moves to the next when it finishes. §6.4's yielding is implemented as
this loop cutting its slice.

```csharp
// contract pseudocode, not the real API — the real signatures are owned by each language interface.
Drain()
{
    // this gate is what guarantees "one at a time". if another call is already
    // inside, just return.
    if (!TryEnterDrain()) return;

    sliceStartedAt = Now();
    while (TryTakeNext(out work))      // prefers lifecycle, but honors lifecycleBurstLimit (§6.1)
    {
        turn   = new Turn();
        result = RunOnTurn(work, turn);          // §6.7

        if (result == Completed) Release(work);
        // Suspended means the work handed the turn back. its completion is handled
        // later, and this loop moves straight on to the next work item. While a
        // lifecycle item is suspended, TryTakeNext may select its ready continuation
        // but no later lifecycle item. The continuation remains subject to the
        // lifecycle burst limit and yield debt; eligible application work may run
        // while it waits (handler turn and execution gate §7).

        if (Now() - sliceStartedAt >= policy.ownerTimeBudget)
            break;                     // §6.4 — this is where the owner yields
    }
    ExitDrain();

    // whatever was cut off resumes on a new slice.
    if (HasQueuedWork()) ScheduleDrain();
}
```

### 6.7 Driving One Work Item and Handing the Turn Back

One work item is an execution unit that stops at its first waiting point and resumes afterwards —
in C# the compiler turns an `async` method into exactly such a state machine. **The drain loop
only starts that state machine, then decides whether to wait for it to finish or to take the turn
back partway.**

Being able to hand the turn back matters because of external calls. If work holds the turn while
waiting for a remote reply, the whole queue stops for that long. What to hand the turn back for
and what to hold it through is owned by
[Handler Turn And Execution Gate "3. Gate And Claim On `Yield`"](02-handler-turn-and-execution-gate.en.md#3-gate-and-claim-on-yield)
and [Async And Yield](../00-foundation/02-glossary.en.md#async-yield). What is shown here is only
how that hand-back is driven.

```csharp
// contract pseudocode, not the real API — the real signatures are owned by each language interface.
// drain loop side — start the work and wait for one of two endings.
RunOnTurn(work, turn)
{
    Turn.Current = turn;                   // plant "the turn we are on" for the duration
    operation = work();                    // start the state machine — runs synchronously
                                           //   up to the first waiting point

    if (operation.IsCompleted) return Completed;   // finished without ever waiting

    // whichever arrives first decides the ending.
    //   operation    — the work finished
    //   turn.Yielded — the work handed the turn back to wait on an external call
    if (WaitAny(operation, turn.Yielded) == turn.Yielded)
        return Suspended;                  // the loop moves on to the next work item

    Await(operation);
    return Completed;
}
```

Work hands the turn back where it wraps an external call.

```csharp
// contract pseudocode, not the real API — the real signatures are owned by each language interface.
// work side — wrapping an external call.
YieldFrameworkCall(submit)
{
    operation = submit();
    if (operation.IsCompleted)
        return operation.Result;      // never waited, so nothing to hand back

    turn.SignalYielded();             // → the drain loop moves on to the next work item
    result = Await(operation);

    // arriving results do not resume execution immediately. the work queues up again
    // for a turn, which is what keeps that queue "one at a time".
    AwaitResumePermit();
    return result;
}
```

**A handed-back turn must be taken again before execution resumes.** Resuming right where the
result arrived would put two work items on that queue at the same moment, breaking §6's serial
guarantee.

**Internal check condition** — no resume path at a hand-back point continues directly without
going through a queue submission.

## 7. The Turn Boundary for State Reads

State values needed while handling one message are **read together in one state lane turn and
carried as an immutable snapshot.** Do not create a separate turn per read.

```csharp
// contract pseudocode, not the real API — the real signatures are owned by each language interface.
snapshot = lane.Run(() => new ActorStateSnapshot(
    registry.Actor(actorId),        // all three read in one turn.
    registry.Context(actor),        // read separately, the Actor can vanish in between.
    registry.ActorType(actorId)));
```

Splitting reads into separate turns causes two problems at once. The values come from different
points in time, so old and new values mix within the handling of one message, and that one
message waits for several separate turns to complete.

Do not read the same value twice on one handling path. Carry the first result as it is. When a handling path itself changes the
registry (for example, creates an Actor), reading the changed value is not a re-read but the first read of a new value, and it is read
once in a new turn.

Name the type of a state bundle read together on a state lane `<Target>StateSnapshot`. A type that holds a decision made from that
state is not covered by this naming rule.

**Internal check condition** — no handling path reads the same registry value twice.

## 8. Check the Ownership Premise

Even where an upper serial execution unit guarantees "this is already serial", **do not trust
that premise without checking it.** When the premise breaks and nobody is checking, it surfaces
as a deadlock rather than an exception, and which call broke the premise is then hard to find in
the code.

| Position | Check |
|---|---|
| component entry boundary | `isOnLane` — is this running on that lane right now |
| a point where reentrancy is possible | `throwIfReentrant` — is this re-entering an already held turn |

[State ownership and state lanes §7](06-state-ownership-and-lanes.en.md#state-lane-reentrancy)
owns the reentrancy check on waiting state-lane entry.
The table's general `isOnLane` diagnostic assertion is required in debug builds and optional
in release builds; components with actual reentrancy history retain that assertion in release builds.

**Internal check condition** — every location that assumes upper-level serial ownership has an
`isOnLane` or `throwIfReentrant` call.

## 9. Language Mapping

Use the names set in §2, §3, and §6; convert only the spelling to each language's idiom.

| Language | Type | Method | Field |
|---|---|---|---|
| .NET | `ZLinkSpotSerialExecutor` | `PascalCase`, `Async` suffix when asynchronous | `_camelCase` |
| java | `ZLinkSpotSerialExecutor` | `camelCase` | `camelCase` |
| cpp | `spot_serial_executor_t` | `snake_case` | `_snake_case` |
| node | `ZLinkSpotSerialExecutor` | `camelCase` | `camelCase` |

Do not rename in a way that changes meaning. Writing `executeActor` as `execute_actor` in cpp is
spelling conversion; writing it as `dispatch_actor` is inventing a different name.

All four languages carry §4's two-stage structure. node's `executeActor` also acquires a per-Actor
mailbox claim (`actorClaims.submit(actorId, …)`) first and only then uses the shared Spot
execution unit — it does not skip the Actor queue; it is exactly §4's "a queue per Actor, a gate
shared by the Spot".

## 10. Verification Requirements

The following are checked using the public surface only (the §3 entry-point calls and their
return values, backpressure rejection, the order and timing in which handlers and callbacks ran,
and the exception a reentrant call receives). Each item maps to one test.

**Submission path**

- Registering a Spot handler, an Actor handler, a timer callback, or a session callback gives
  the application no means of naming which queue that work will run on.

**Concurrency and order per execution mode**

- In a User Spot registered with `PerActor`, submitting long-running work to two different Actors
  results in the two handler executions overlapping.
- In a User Spot registered with `SpotWide`, the same submission results in the second handler
  starting only after the first has finished.
- Work submitted back to back to the same Actor runs in submission order under both modes.
- Under `PerActor`, callbacks with different timer names overlap, and callbacks with the same
  timer name run in submission order.

**Submission and order**

- However much work is piled onto one Actor, no submission ends for want of room, and
  submissions to other Actors in the same Spot are still accepted.
- Work submitted with `enqueueLifecycle` runs ahead of already queued application work, and the
  consecutive overtaking stops at `lifecycleBurstLimit` so one application item runs.

**Fairness**

- When an owner with a lot of work piled up holds past `ownerTimeBudget`, its remaining work
  does not keep running in one stretch; its turn is cut. The order among owners after that is
  owned by the scheduler contract in
  [Framework API §11](../00-foundation/06-framework-api.en.md).

**A yielded Actor**

- While a member Actor's handler has yielded under `SpotWide`, the next record addressed to that
  same Actor does not run, while other Actor handlers, the Spot handler, and timers in the same
  Spot do proceed (§4).

**Point-in-time agreement of state reads**

- Changing an Actor's registration information while one message is being handled does not
  result in the pre-change and post-change values being observed mixed within that one handling.

**Reentrancy**

- Synchronously waiting for the completion of the same coordinator's `execute*` from inside work
  that coordinator is running does not hang; an exception is observed immediately at that call
  site.

**Cross-language equivalence**

- The items above produce the same result in .NET, java, cpp, and node. In node, "overlap" is
  observed as two async handlers making progress alternately across an `await`.

---

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 06. State Ownership And State Lanes](06-state-ownership-and-lanes.en.md)

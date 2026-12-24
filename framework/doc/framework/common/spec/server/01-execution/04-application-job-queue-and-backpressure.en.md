---
title: "Application Job Queue and Backpressure"
---

# Application Job Queue and Backpressure

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 03. Cancellation and Shutdown](03-cancellation-and-shutdown.en.md) · [Next: 05. Payload Ownership and Codec](05-payload-ownership-and-codec.en.md)

> This document defines the order in which ordinary ingress passes through two independent
> capacity authorities — Core's [Core byte HWM budget](../00-foundation/02-glossary.en.md#core-hwm-budget)
> and Framework's [Application job queue](../00-foundation/02-glossary.en.md#application-job-queue) —
> and when and how Framework observes and propagates the resulting pressure state. It states
> the responsibility boundary among Application, Core, Framework host, and provider as a
> contract that callers depend on, together with the common implementation structure that
> every language runtime must satisfy.

## 1. Two Independent Capacity Authorities

Core and Framework observe different overloads.

- Core knows the frame bytes currently held by transport queues and limits queue-memory
  bursts caused by connection count and payload size.
- Framework knows how many application jobs are waiting before handler start and how much
  memory they use. By the number it tells a peer that sends faster than the application
  processes to stop, and by the memory it stops receiving.

- **Core byte HWM and the Application job queue do not share settings, profiles, units,
  accounting boundaries, or observations.** Copying one authority's values into the other
  authority's counter creates overlapping responsibility — Core must not infer handler
  processing capacity, and Framework must not calculate socket-queue bytes.
- **Core byte HWM is the transport path's last safety boundary, and the Application job
  queue is the safety boundary for handler ingress speed — both are required, but they
  are not the same protection.** Even when Framework pressure reduces remote traffic
  early, data can already be present in the remote Core queue, OS buffers, the network,
  and the local Core queue. Conversely, a Core queue can be empty while a handler job
  waits for a long time.

| Authority | What it limits | Accounting or acquisition | Release |
|---|---|---|---|
| Core byte HWM | Physical-frame charge currently owned by a Core application-direction queue | When the Core queue owns a frame | When the Core queue gives up frame ownership, including receive dequeue |
| Application job queue | Memory of the application jobs a host accepted before callback start ([§3](#job-memory)). For a source whose peer cannot be told to stop, also their number | Reserve immediately before receiving or claiming ordinary ingress, then transfer to a handler turn | Immediately before the callback's actual first instruction, or at a pre-callback terminal |

- **Core byte HWM charge includes the payload and metadata bytes defined by the
  contract, and once the Core queue hands a record to the binding, that record's charge
  ends.** Framework does not request a retained-credit lease or extend Core byte charge
  through handler or reply lifetime.
- Post-receive payload storage follows the ordinary message-ownership rules in [Payload
  Ownership And Codec](05-payload-ownership-and-codec.en.md). Copying, moving, and
  releasing that storage is payload lifetime management; it is not Core byte HWM credit
  or a second Application job queue permit. The memory of received jobs is counted only by
  the rule of [§3](#job-memory).

The Framework pressure count is **the number of application jobs that wait for a handler to
start (queued application jobs)**. The following are not counted.

- Supply permits secured before receiving. They hold no record yet, so they are not work that
  fell behind. If they were counted, a host with a small limit would keep alternating between
  `PAUSED` and `RUNNING` with nothing to receive.
- Capacity waiters that wait for a permit.

A record that creates 1:N callbacks counts as one job, and uses one permit, for each actual
callback turn.

## 2. Configuration and Profile Boundary

Core and Framework profiles may use the same labels, but they are different public
types with different calculations.

| Setting group | Owner | Default profile | Manual override |
|---|---|---|---|
| `CoreHwmMemoryLimitBytes`, `CoreHwmBudgetBytes`, `CoreHwmProfile` | Core | `Balanced` | Core memory or budget bytes |
| `ApplicationJobQueueProfile`, `MaxQueuedApplicationJobs` | Framework host | `Balanced` | The precise number of jobs from which the `PAUSED` and `RUNNING` thresholds are calculated ([§6](#6-pressure-state-and-socket-control)). For a source to which `PAUSED` cannot be applied, it also limits the number received ([§3](#job-memory)) |

- **Framework only passes Core configuration values to binding context options at
  startup; it does not calculate profile ratios or divide a budget by connection
  count.** Projecting a Core snapshot into Framework status is also read-only
  observation and is not an input to Framework pressure calculation.
- **The only feedback that Framework job pressure gives Core is one absolute
  `RUNNING`/`PAUSED` receive-flow state applied to supported sockets.** Framework does
  not change Core HWM settings or queued-byte counters to match this state transition.
- **One host instance owns one limit on the number and one limit on the memory.** However many
  MeshNodes, ClientServer channels, sockets, and connections a host contains, they all share the
  one `MaxQueuedApplicationJobs` and the one limit on [job memory](#job-memory). The limits are
  neither divided among components nor multiplied by their number, and one host never holds more
  than one place that counts jobs and their memory. The pressure
  state is likewise computed once per host and applied as the same absolute state to every
  supported socket (§6).

## 3. Ordinary Ingress Permit Order

Ordinary ingress — every path that receives or claims a record from Core or the binding
that has not yet received a permit — follows the same rule regardless of the context in
which it arrives.

**A job created inside this host follows it too.** A send to a Spot or Actor on the same host,
or the local target of a publish, goes straight into an execution queue without crossing the
network; it still takes the same host permit before it is enqueued. Otherwise such a job could
wait in a queue without appearing in the number and memory of waiting jobs, `PAUSED` would never
go out under §6, and a host could overrun itself.

**Counting and applying are different layers.** The pressure count covers every job this host has
received and that waits for a handler, **whatever it arrived from**. `PAUSED` is applied only
to the sockets that have a peer to tell (§6). Forcing the two to the same scope either leaves
jobs uncounted or applies the state to a socket that cannot act on it.

**Messaging ingress is the bulk of this path.** It arrives from two places.

| Where it arrives | What arrives |
|---|---|
| The ROUTER-ROUTER socket of a RouteMesh MeshNode | Requests and sends from another node, and [Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast) |
| The Server ROUTER of a [ClientServer Channel](../00-foundation/02-glossary.en.md#clientserver-channel) | Requests and sends from a Client DEALER |

Logical Multicast arrives here too. The sender sends it once per remote node, and the
receiving node decides which of its local Spots take it. When one record goes to N Spots on
this node, it uses N permits.

In a ClientServer Channel the Server ROUTER never sends to the Client DEALER first. What the
Client DEALER receives is therefore only the reply to a call it sent itself. A reply bypasses
the permit, as defined later in this section, so nothing in that direction uses one.

Beyond them, STREAM application packets,
cross-node Session application records (see [STREAM Server Session](../04-session/01-stream-session.en.md),
[Session And Actor Binding](../04-session/02-session-actor-binding.en.md)),
handshake/bind/unbind, and every other ordinary application job ingress follow this order
without exception.

<a id="job-memory"></a>
**Memory stops receiving. The number of jobs does not.** What the peer already sent keeps arriving after `PAUSED` goes
out. If the number stopped receiving, that work would stay in the Core queue, the host would announce `RUNNING` without
knowing how far behind it is, and new requests would pile up behind it again. So the host receives and counts everything that
arrives, and withholds a permit only when memory reaches its limit.

- **Job memory** is the sum of `4 KiB + payload bytes × 2` for every job that waits for a handler to start. It is added when
  the job enters the owner queue and removed when the permit is returned. The payload bytes are the sum of all parts of the
  received record, header included. A same-host job without a received record adds the header and payload that the queue holds.
  1:N jobs that share one payload each add it.
- **The limit** is 5% of the memory limit that Core uses (`CoreHwmMemoryLimitBytes`, or the value Core detects when it is not
  set), and at most 512 MiB. A runtime that keeps received payloads in its own heap uses 5% of the smaller of that heap's limit
  and Core's value. When Core does not know the value, the limit is 512 MiB. It is fixed at startup. There is no separate public
  setting.
- At the limit no new permit is given, and permits are given again as soon as job memory falls below it. Unlike `PAUSED`, there
  are not two thresholds.
- The payload size is known only after receiving. A source that got its permits below the limit can therefore exceed the limit
  by what it receives in that receive rotation (§4). A record already received is not dropped.

**A source to which `PAUSED` cannot be applied also stops by number.** There is no way to tell a STREAM, PUB/SUB, or Classic
fanout peer to stop sending (the table in §6). For these sources, not reading is the only way to tell the peer.

| Source | A permit is withheld when |
|---|---|
| RouteMesh ROUTER-ROUTER, ClientServer Server ROUTER, a job created on the same host | job memory reaches its limit |
| STREAM, PUB/SUB, Classic fanout | job memory reaches its limit, or the waiting jobs **that came from these three kinds of source** together reach `MaxQueuedApplicationJobs` |

- The number in the second row does not count jobs from other sources. If it did, STREAM could receive nothing while jobs from
  another node are backed up. A new job created by handing something received from STREAM to an Actor on the same host counts
  toward the source that received it. The side that hands it over does not wait because of this number.
- The room left in this number also excludes the permits that these three kinds of source secured in advance. The newly received
  jobs therefore never exceed `MaxQueuedApplicationJobs` together, however many sources there are. This is a different
  calculation from the pressure count (§1), which does not count permits secured in advance.
- **A source that waits because of the number does not hold back the permits of other sources.** The waiters of the two
  conditions are kept apart, and oldest-source order holds within each.

Ordinary ingress follows this order.

1. Wait for a host-shared permit in oldest-live-source order.
2. Receive or claim a record from Core or the binding only after acquiring the permit.
3. Transfer an application record's permit to its handler turn in an owner mailbox or
   serial queue.
4. Return the permit after finite internal handling of a control or malformed
   ordinary record.
5. Each job retains its Application job queue permit and remains counted as a queued job until
   immediately before its callback handler's actual first instruction. A worker's earlier take from
   the owner queue changes neither this accounting nor permit ownership. A pre-callback terminal
   returns the permit exactly once during cleanup; otherwise it is returned immediately before the
   callback handler's actual first instruction. Node, Spot, and Actor handlers and different ingress
   kinds do not use different release points.

```mermaid
sequenceDiagram
    participant S as Socket / connection
    participant P as Host-shared permit
    participant Q as Owner queue
    participant H as Handler callback

    S->>P: Request permit in oldest-waiting-source order
    alt permit acquired
        P-->>S: permit granted
        S->>S: receive/claim record
        alt identified pre-receive as terminal reply/error completion
            S->>H: bypass permit, process immediately, release right after internal handling
        else application record
            S->>Q: transfer permit to owner queue's handler turn
            Q->>H: assign handler turn
            H-->>P: release permit immediately before actual first instruction
        else control/malformed record
            S-->>P: release permit after finite internal handling
        end
    else cancel/close/shutdown while waiting
        P-->>S: cancellable wait ends (not a reject/drop)
    end
```

An `await`, coroutine suspension, continuation, or reply wait after handler start does
not acquire the same permit again. A non-runnable durable backlog such as relocation
returns its initial reservation after a finite handoff to the payload owner defined by
that relocation specification, and a record acquires a permit again when it becomes runnable
at the head of the owner queue defined by its existing execution contract. **A permit acquired again does not wait.** The
record is already in memory, so holding it back frees nothing. It is still added to the number of waiting jobs, to job memory,
and to the number of the source that received it, and may exceed both limits for a short time. **While the Actor FIFO owns a durable record that has not
started, an application record accepted after it is also taken over, in order, by the same
payload owner, which returns its initial permit.** This decision and the record's acceptance
happen in the same owning turn, so no later record waits behind an earlier durable record
while holding a permit. The permit of a record cancelled before execution or moved to another
handoff is cleaned up exactly once.

**Only supply that is identified before receive as a terminal reply or error completion
bypasses this permit.** A record first received from an ordinary connection cannot be
classified later and retroactively gain this bypass. This separation lets terminal
completions of operations already in progress continue while the ordinary queue is
saturated.

A reply to a ClientServer Client DEALER traverses Core's single Application
connection FIFO and byte HWM/`PAUSED` before it reaches the Framework permit
boundary. It bypasses the permit after Core identifies it as a completion, but
that bypass neither skips earlier DATA nor guarantees Core transport progress.
A RouteMesh ROUTER-ROUTER reply reaches this permit boundary through the
separate [Completion connection](../00-foundation/02-glossary.en.md#completion-connection).

Each source has one outstanding permit waiter, handed off in oldest-waiter
order. A source that processed a batch moves to the tail of the queue.

Neither a
batch nor a 1:N callback publishes more application jobs than the permits it secured.

Framework heartbeat, topology, relocation, and service-wire `SendReady` kind `12` do
not constitute this completion supply. Those control records remain on the application data
line
under its existing FIFO and liveness contract; they are not moved to the Core
completion connection or to a separate Framework control queue.

The following are not allowed:

- Receiving first without a permit and only afterward incrementing a separate counter
- Reimplementing Core HWM with a retained-credit lease or a Framework byte HWM
- Replacing saturation with rejection, dropping, fixed-delay polling, or busy spinning
- Storing a record in an unbounded or hidden side backlog not owned by a specification

### The Set of Ready Owners (Implementation)

The set of ready owners represents the runnability of records admitted to owner queues with a
permit. The same owner is present at most once.

A Node or ChannelName owner without a gate remains in the set while runnable records not yet taken
by a worker remain. It is not excluded because another worker is already executing one of its
handlers. A take transfers one record at the queue head to exactly one worker and updates membership
according to the remaining records. The same scheduling state owner orders enqueue, removal on the
last take, and registration on a subsequent enqueue. Selecting the queue-head record does not grant
exclusive ownership of the owner. Runnability of owners with a gate follows the existing gate and
claim rules.

Before actually waiting, a worker registers so it can receive a notification and then rechecks the
ready set; it waits only if no work is available to it. Publication of ready state and transition to
waiting are coordinated so that either the publisher observes the waiting worker or the worker
observes the published work. A woken worker also rechecks the set. Loss of a transient notification,
or a race between publication and waiting, must not leave runnable work indefinitely unprocessed
with all available workers waiting.

Initial scheduling of ready work may wake a waiting worker even for a single record. Assigning an
additional worker to an owner without a gate requires records not yet taken and an idle resource
available for application execution with no wake or execution already scheduled for it. Check this
condition at work publication and at transitions to worker idleness. Do not repeat the same wake
for a worker already scheduled or running. Coalesce notifications according to the published batch
and worker availability, rather than notifying unconditionally on every record enqueue or take.
Resources holding or reserved for the receive role do not count as idle application workers.

Make these decisions within the existing scheduler state management and deliver notifications after
leaving its state-change span. Do not invoke handlers or filters within that span. Create no separate
per-record notification queue or dispatch task.

Internal confirmation conditions — each record has exactly one execution owner; registration of an
owner without a gate has no omission or duplicate while runnable records remain; races between
enqueue and the last take, and between ready publication and transition to waiting, lose no work.
Notifications for additional workers satisfy the availability conditions above and do not duplicate
an already scheduled wake. These are white-box invariants of scheduling state management.

### Do Not Separate the Admission Decision from Enqueueing (Implementation)

Deciding which owner's queue to put a message into requires checking several
conditions — whether that owner is still on this node, whether there is a slot, and
whether it is sealed for a move.

- **These checks and the actual enqueue occur within the same span.** If the owner
  changes between the check and the enqueue, the message ends up in the queue of a node
  that is no longer the owner, and no one processes that queue — the sender waits
  until timeout.

Handle the following as one commit inside that span.

1. Check host/unit admission as specified in [Host relocation §14–§15](../05-location-relocation/05-host-relocation-flow.en.md#14-the-race-between-shutdown-and-relocate).
2. Is the target object on this node and is the owner information valid
3. Is it not sealed for a move, not waiting for creation, and not waiting for a session
   connection
4. Commit the accepted-order sequence and append the message to the owner queue
5. If the queue was empty, publish the owner's ready state and immediately request scheduling under
   this section's ready-owner rules. Deliver the actual notification after leaving the commit span.

- **A message that fails a check does not appear in the queue.** It is not implemented as
  enqueue-then-remove — enqueuing and then removing lets it possibly execute in
  between, and the removal cannot be distinguished in observations either. A call
  waiting for a response receives the failure reason as its result. A failed
  reservation or enqueue also leaves the item/byte usage and accepted sequence
  unchanged. A failed attempt does not change the ordering or admission result of the
  next valid work item.
- **When a check itself ends with an unexpected error or a cancellation, only that
  message fails.** It does not enter the queue, and a call waiting for a response
  receives that error as its result with its classification from
  [error model §5](../00-foundation/07-framework-error-model.en.md#5-request-completion-and-failure)
  unchanged. A one-way that has already completed is only recorded, as in
  [error model §4](../00-foundation/07-framework-error-model.en.md#4-send-completion-and-failure).
  The error is not turned into another failure such as a missing owner. The other
  messages of the same claim continue with their own checks. When step 1 fails because
  host or unit admission has closed, the remaining messages end with the same decision.

**Per-language discretion.** Implementations are free to use a lock or another method
for this span. The criterion is that only the check and the enqueue are inside this span,
and that work that would lengthen the span — such as deserialization or handler lookup —
happens outside it. As long as that condition holds, the observable result — that the
span stays short and the owner does not change between the check and the enqueue — is
the same no matter which implementation method is used.

Internal confirmation condition — that a message whose owner changed between the check
and the enqueue does not go into the old owner's queue is a white-box
invariant confirmed only by the fact that the above commit procedure is a single atomic
span.

<a id="permit-return-and-holding"></a>
### Permit Return and No Resource Holding While Waiting (Implementation)

An application permit is released at the actual first instruction of its own
target's callback; a control or malformed record's permit is released immediately after
internal handling. This release point is the same point at which a
[STREAM session](../00-foundation/02-glossary.en.md#stream-session) — the server-side
execution unit kept alive from accepting one STREAM connection until it closes —
callback starts — no separate rule exists per context. Cancellation, source close, and
shutdown clean up waiters and handed-off permits exactly once.

- **Framework-internal work must not wait for a new permit from the same authority while
  holding a gate, execution authority, or resource needed to return a permit.**
  Framework-internal work is the same-host relay, fanout, serial-owner, and relocation
  paths and a request's deadline and terminal handling. A sustained wait/capacity cycle in
  this scope is not grounds for a bypass — it is a protocol or runtime bug. A request's
  deadline handling does not wait for an application gate or a permit.
- **An application handler that keeps its gate while awaiting a request that
  [Handler turn §6](02-handler-turn-and-execution-gate.en.md#6-the-trap-in-acquiring-processing-authority-implementation)
  allows is not subject to the prohibition above.** While saturation delays the target
  ingress, the request's result follows the completion race of
  [Submit and completion §9](01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget).
  A request that ends because its deadline settles first is a normal result of saturation.
  The gate lifetime is defined by
  [Handler turn §2](02-handler-turn-and-execution-gate.en.md#execution-gate), which does not
  guarantee target admission, handler completion, or relief of saturation.

## 4. Reading Multiple Items from the Socket (Implementation)

Separately from batch-processing after taking ownership, the same problem exists at
**the step of pulling from the socket.** If only one item is read from the socket per
wake-up before returning, waking and reading repeat as many times as messages piled up,
and cost grows as load rises.

- **On each wake-up, read multiple items in a row within a bound.** Reading
  indefinitely while the peer keeps sending would let one connection monopolize the
  receive stage, delaying other connections and binding-operation completion
  processing.
- **The bound sets count, bytes, and elapsed time together, and applies whichever is
  hit first.** Count alone makes large messages take too long, and time alone reads the
  clock too often for small messages.
- **The next rotation starts right after the connection where the current rotation stopped
  (keeping a cursor).** Always iterating from the start means earlier connections keep being
  processed first, and later connections get delayed even with a bound in place.

This rule applies to **every multi-connection receive path**, including fanout,
[RouteMesh](../00-foundation/02-glossary.en.md#routemesh), ClientServer, service connections, and
STREAM. If there is leftover work when the bound is hit, it continues reading on the
next wake-up.

**The count bound is fixed at 64 items per rotation.** The byte bound and the elapsed-
time bound are **per-language discretion** — even with different values, the observable
result is the same: the rotation start point always resumes right after the connection
where the previous rotation stopped, and no connection monopolizes the receive stage
indefinitely, so other connections get a chance to progress. The check is whether one
connection with a slow consumer still leaves other connections' progress unblocked.

Wiring the directional socket options of RouteMesh's
[MeshNode](../00-foundation/02-glossary.en.md#meshnode) — the runtime node that
participates in a RouteMesh to send or receive messages — `SendHighWaterMark`,
`ReceiveHighWaterMark`, `ReceiveTimeout` — is not covered by this
document. The channel-transport topic owns the public configuration defined by
[RouteMesh Topology](../02-channel-transport/01-channel-topology.en.md) and [MeshNode
Startup](../03-spot-actor/03-mesh-node.en.md).

## 5. Separating Receipt Handling from State Change (Implementation)

- **The receive callback moves ownership of the received data to a runtime-side value
  and returns immediately.** The receive context is usually owned by the transport
  layer, so lingering here delays other receives on that connection.
- **Format validation finishes before calling the handler.** Malformed input does not
  reach the handler — a call waiting for a response ends in `ProtocolError`, and a call
  not waiting leaves only a record.

Internal confirmation condition — that the receive callback does not call the handler
or change the state of a [Spot](../00-foundation/02-glossary.en.md#spot) — a logical
instance with an address and state that can receive messages — is a white-box invariant
so that the receive path does not create
a path that changes state without going through the [handler execution
gate](02-handler-turn-and-execution-gate.en.md#1-separating-queue-from-gate).

## 6. Pressure State and Socket Control

For effective maximum `M` (the number of jobs set by `MaxQueuedApplicationJobs` or the profile) and configured pause
and resume percentages `P` and `R`, startup computes:

```text
pause job count  = ceil(M * P / 100)
resume job count = floor(M * R / 100)
```

`P` is in `1..100` and defaults to `80`; `R` is in `0..99`, defaults to `60`, and must
satisfy `R < P`. In `running`, the state transitions to `paused` when the pressure count
([§1](#1-two-independent-capacity-authorities)) reaches the pause count, and in `paused`, it
transitions to `running` when it falls to the resume count. Between the two thresholds, the current
state is retained. `M` is the number these thresholds are calculated from, not the maximum number of
jobs the host can receive. The pressure count can exceed `M`.

- **The state is applied only to the sockets on which a request reaches this host.** `PAUSED`
  says "stop sending to me", so it only means something toward a peer that sends requests. It
  is the same set of sockets the permit-consuming ingress of §3 arrives on.

  | Socket | Does a request reach this host here | Is `PAUSED` applied |
  |---|---|---|
  | RouteMesh ROUTER-ROUTER | Another node sends them | **Yes** |
  | ClientServer Server ROUTER | The Client sends them | **Yes** |
  | ClientServer Client DEALER | No. Only replies to calls it sent itself | **No** |
  | PUB/SUB, Classic fanout, STREAM | — | **No.** Core's byte HWM controls these transports as before |

  There are two reasons not to apply it to a Client DEALER. What it would hold back is not
  anyone's request but the reply this host is waiting for, and the Server never sends the
  Client a request in the first place, so there is nothing to ask it to stop.
- **`PAUSED` does not change a Core HWM value.** Core independently composes a
  remote-pause blocker and a local byte-HWM blocker. `RUNNING` removes only the
  remote-pause reason, so a send remains waiting while local HWM is still full.
  Pressure state itself does not change route readiness or transport liveness.
- **The host queue owner computes pressure state at a synchronization boundary such as
  a pressure-count change.**
  - When the state changes, it applies the new absolute state to
    a snapshot of supported sockets. The execution flow that changed the state applies it at once
    and does not pass it to a work queue, a thread pool, or a timer. Until it is applied, peers keep
    sending.
  - It does not repeat an already-applied identical
    state, and a stale transition cannot overwrite the latest state.
  - Shutdown does not
    wait indefinitely for a final state application, and resetting observation counters
    preserves the current state and pause duration.
- **This receive-flow state API is the only runtime control point between Framework
  pressure and Core send flow.** Framework does not create raw flow frames or use the
  Core control lane as a general Framework channel.
- **Crossing a threshold never drops or rejects a record.** `PAUSED` does not recall data
  already sitting in the remote Core queue, OS buffers, the network, or the local Core
  queue, so records keep arriving after the pressure count crosses the pause threshold. Every
  record that arrives is received in the order §3 defines, also while the host is `PAUSED`, and is
  delivered to a handler, without exception. When job memory reaches its limit ([§3](#job-memory)), the host
  simply stops receiving the next record; a record left unreceived stays in the local Core
  queue, where the Core byte HWM of §1 and transport flow control carry backpressure back to
  the sender. Crossing the limit is never by itself a reason to drop or reject a record.

Internal confirmation condition — the order in which a new socket applies the current
host pressure state before publication in the receive-target registry, and close
removes the socket from the registry first before proceeding, is a white-box invariant
of the registry implementation. Binding calls run outside queue, registry, and
user-callback locks. Configuration failures other than lifecycle results racing with
close are recorded in diagnostics and metrics.

## 7. Composition with Send Completion

- **The HWM retry and resubmission boundary for Send completion is defined by
  [Submit and completion §5](01-submit-and-completion.en.md#5-backpressure-and-error-classification).**
- **Framework does not retain the removed `send_ready` callback or event, a readiness waiter,
  or a retry adapter.** [Deadline](../00-foundation/02-glossary.en.md#deadline) — the final time
  point by which work must finish — cancellation, detach, and shutdown follow the existing
  first-terminal rule of the operation state machine. Framework service-wire
  `SendReady` kind `12` is a Framework service-control record and is a different
  contract from the removed binding callback.

## 8. Waiting to Send

The binding operation's submission count and HWM waiting owner are defined by
[Submit and completion §5](01-submit-and-completion.en.md#5-backpressure-and-error-classification).

- **The operation's contract decides how the wait ends.** A send wait ends as
  [Submit and completion §7](01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout)
  states, the wait before a Logical Multicast starts follows
  [Submit and completion §6](01-submit-and-completion.en.md#6-logical-multicast-and-classic-fanout) and
  [Cancellation and shutdown §4](03-cancellation-and-shutdown.en.md#4-logical-multicast-cancellation), and the
  request timeout follows [Submit and completion §9](01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget).
  Being backpressured is not itself a value the caller receives
  ([`Backpressured`](../00-foundation/02-glossary.en.md#backpressured)).
- **Having no room is not an error.** No queue rejects a call or throws away what it received
  because it is full ([error model §5](../00-foundation/07-framework-error-model.en.md#bounded-queue-failure)).
- **This rule applies only before the result is settled.** A failure after a call has already
  finished has no result to return to the caller, so it is recorded only as an observation —
  a local target skipped after publish started, a one-way dropped during a move, or a target
  that could not take a finished send.
- **Whether Framework-internal work holds execution authority while waiting for send space
  follows [§3 Permit Return and No Resource Holding While Waiting](#permit-return-and-holding).**

StreamNode's client-to-server complete-message
[`MaxMessageSize`](../00-foundation/02-glossary.en.md#max-message-size) is an independent
wire guard from this capacity. It checks header plus payload excluding the 6-byte prefix,
defaults to `64 KiB`, and does not apply to server-to-client outbound.

**Terminal meaning is distinguished by kind of limit and is not silently dropped.**

| Limit | What it measures | Meaning of saturation |
|---|---|---|
| Core HWM | Directional queued/accounted bytes | Backpressure from Core queue to sender |
| Memory of the Application job queue | Host-instance job memory ([§3](#job-memory)) | Cancellable shared-cap wait |
| Number in the Application job queue | Waiting jobs that came from STREAM, PUB/SUB, or Classic fanout | Cancellable wait of that source only |

No path creates a separate unbounded backlog, polling, busy-spin, or silent replay.

## 9. Large Payloads

- **The pressure count counts jobs only.** An empty payload and a large payload each count as one
  job.
- **The limit of [§3](#job-memory) bounds the memory of received jobs.** When large payloads arrive together,
  they reach this limit first, even when they are few, and receiving stops. Bytes then accumulate in the
  local Core queue, and Core's HWM plus TCP flow control hold the sender back. There is no need to tune
  `MaxQueuedApplicationJobs` to the payload size.
- Job memory counts only jobs already received. It neither reads the bytes of a Core queue nor changes a
  Core HWM value.
- Limit an individual message size separately with `MaxMessageSize`. Do not connect the Core
  profile to the Framework profile or restore retained-credit leases.

## 10. Verification Requirements

The public surface alone — send/publish/request result values, [Application job
queue](../00-foundation/02-glossary.en.md#application-job-queue) pressure-state queries, the socket
receive-flow absolute state, and [Runtime metric](../06-observability/02-runtime-metrics.en.md)
names — confirms the following. Each item leads to one contract test.

**Configuration of the two capacity authorities**

- The Core profile and the Application job queue profile can be configured differently,
  and each defaults to `Balanced`.
- The pressure count rises when a received record enters an owner queue and falls immediately before the
  callback's first instruction. Supply permits secured in advance are not counted. A host with nothing to
  receive stays `RUNNING` even when `MaxQueuedApplicationJobs` is `1`.
- The job memory limit follows the formula in [§3](#job-memory). It is 512 MiB when Core does not know its memory limit.

**Permit acquisition and order**

- Without a permit, the next ordinary record is not received first.
- A host keeps receiving RouteMesh and ClientServer Server records after the number of waiting jobs exceeds
  `MaxQueuedApplicationJobs`, and everything it received reaches a handler.
- When more jobs than `MaxQueuedApplicationJobs` pile up behind a handler that waits for a reply, the host still
  receives the records that have already arrived for its other owners. The host is `PAUSED` then, so this does not check
  anything that peers send afterwards.
- When job memory reaches its limit, every ordinary source stops receiving, and receiving starts again as soon as
  it falls below. This is checked with small and with large payloads.
- When the waiting jobs that came from STREAM, PUB/SUB, and Classic fanout together reach `MaxQueuedApplicationJobs`,
  only those sources stop, and RouteMesh and the ClientServer Server keep receiving. While jobs from RouteMesh are
  backed up, STREAM still receives as long as its own number is below the limit.
- STREAM also stops at this number when the jobs it received and handed to an Actor on the same host back up.
- A record that was held runs again even while job memory is at its limit.
- A send/request that failed a check does not change the owner queue's observed
  sequence values.
- Ordinary ingress that waits for a permit waits cancellably, and terminal
  reply/error completion continues to progress meanwhile.
- Once a ClientServer reply reaches the Core physical head and Core identifies
  it as a completion, it acquires no permit. Earlier one-way DATA isn't dequeued
  from Core before an ordinary permit is acquired, so the permit bypass doesn't
  skip the Core single FIFO or HWM.
- While one connection keeps sending, another connection's receiving still progresses.
- The receive bound cuts off at whichever of count/bytes/elapsed time is hit first, and
  the next receive rotation starts right after the connection this one stopped at.
- When one socket represents multiple peers, accounting is done per peer.
- Malformed input does not reach the handler — a call waiting for a response ends in
  `ProtocolError`, and a call not waiting leaves only a record.

**Pressure state and sockets**

- The 80% pause, 60% resume, and hysteresis between the thresholds are precise.
- New-socket synchronization, close races, and stale transitions do not break the
  latest absolute state.
- Receive-flow state is applied only to the RouteMesh ROUTER-ROUTER socket and the
  ClientServer Server ROUTER, and no state at all is applied to a ClientServer Client DEALER.
- While a host is `PAUSED`, the reply to a request the Client sent still reaches the Client.

**Backpressure and Core HWM**

- Framework-internal work waiting for send space follows [§3 Permit Return and No Resource Holding While Waiting](#permit-return-and-holding).
- A send waiting for send space never ends because of time, and a request ends with
  `DeadlineExceeded` when its request timeout runs out. No call receives a different error for
  lack of room.
- However much is put into a per-execution-object FIFO, no record is rejected.
- A request whose deadline passed, or that was cancelled, while it waited for send space is not sent after room
  appears. New requests do not wait behind many expired ones
  ([Submit and completion §9](01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget)).
- A failure after an already completed call (a skip after publish has started, a
  target failure of a completed send) does not change the caller's result and is recorded
  only as an observation.
- When the Core receive byte HWM fills, backpressure is carried to the sender and a
  record is not dropped.
- RouteMesh ROUTER-ROUTER Completion supply progresses independently of
  ordinary permit saturation.
- A ClientServer DEALER-ROUTER reply can be delayed behind earlier DATA,
  HWM, and `PAUSED` in the Core single FIFO. If the configured request timeout
  ends first, the late reply doesn't create a second terminal.
- Framework does not use retained receive, a `send_ready` waiter, or a separate send
  retry.

The specific configuration values are defined by [Framework API](../00-foundation/06-framework-api.en.md);
status and metric names by [Runtime Status](../06-observability/01-runtime-monitoring.en.md) and
[Runtime Metric](../06-observability/02-runtime-metrics.en.md).

---

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 03. Cancellation and Shutdown](03-cancellation-and-shutdown.en.md) · [Next: 05. Payload Ownership and Codec](05-payload-ownership-and-codec.en.md)

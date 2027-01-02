---
title: "Complete Host Relocation Flow"
---

# Complete Host Relocation Flow

[Location·Relocation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Previous: 04. Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md) · [Next: 06. Failure Handling And Failover Scope](06-failure-failover-policy.en.md)

> **What this document defines** — the complete sequence and results in which Host
> `Relocate` fixes the stateful workload as relocation units, selects a target, moves the
> units, returns `Relocated`, and removes source resources through Message Follow and
> `Shutdown`. The single source for one unit's owner transition and message processing
> order is [Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md); this
> document adds only how the host operation enumerates those units, the modes, and the
> completion conditions.

## 1. Questions This Document Answers

This document defines which operations the application calls when moving a host's
stateful workload to another node or shutting the host down, the order in which the
Framework processes them, and what result each call ends with.

The unit that runs message handlers and Actors is called a
[Spot](../00-foundation/02-glossary.en.md#spot). In this document, stateful workload means the
Actors/Spots a host is processing and the not-yet-finished messages and timers.

To inspect or reboot a node while keeping the application version, call `Relocate` with
`PlannedMaintenance`. To switch to a prepared new application version, call it with
`RollingUpdate`. The way the target version is chosen is called a
[relocation mode](../00-foundation/02-glossary.en.md#relocation-mode).

On success, both modes only detach the stateful workload from the source host. The host
and infrastructure connections are kept. The application or deployment orchestrator
confirms this result and then separately calls
[Shutdown](../00-foundation/02-glossary.en.md#shutdown), which stops the runtime and
refuses new operations.

To shut down a host without guaranteeing stateful workload continuity, call `Shutdown`
alone, without `Relocate`.

### 1.1 Failure-Handling Scope

`Relocate` only supports a graceful handoff that runs until the source runtime, the
chosen target runtime, and the
[Location Store](../00-foundation/02-glossary.en.md#location-store) — the store where
multiple nodes together confirm each Spot's current owner and location — finish the
operation. A transient Store or
transport error within the same process can be retried within the deadline. But once the
source or target process terminates, a different runtime doesn't take over the
relocation, and there's no automatic recovery by picking a different target. Recovery
after the source or target process terminates is outside this contract.

The rule against creating two owners at once still applies here too. If a Location Store
change's result isn't received, success or failure isn't guessed — the same record is
re-read. Source admission isn't reopened, and target application message processing
isn't started, before confirming the actual owner.

A connection group in which several nodes exchange messages is called a
[RouteMesh](../00-foundation/02-glossary.en.md#routemesh). The name that identifies the group of
nodes connected under the same name is called a
[MeshName](../00-foundation/02-glossary.en.md#meshname). The name selecting a target among
nodes participating in the same Channel is
[ChannelName](../00-foundation/02-glossary.en.md#channelname). The application doesn't directly
assemble a shutdown sequence by picking only some components via MeshName, ChannelName,
or node RID.

A RouteMesh, a runtime node participating in that group
([MeshNode](../00-foundation/02-glossary.en.md#meshnode)), a ClientServer server, and a
[Classic fanout](../00-foundation/02-glossary.en.md#classic-fanout) publisher are all coordinated
together at the host level.

This document owns the host lifecycle the application observes, the method for fixing
Actor/Spot relocation units, the complete order for removing source resources after
cutover, and the handoff result. The node currently processing an Actor/Spot is called
the [owner](../00-foundation/02-glossary.en.md#owner). The record by which multiple nodes together
judge an Actor/Spot's owner and location is called
[authority](../00-foundation/02-glossary.en.md#authority). The order in which the Framework uses
authority and the Location Store is defined by
[Location Runtime](01-location-runtime.en.md). The provider contract for the
[Location Store](../00-foundation/02-glossary.en.md#location-store), which stores the current owner
and location, is defined by
[Location Store](02-location-store.en.md). The application state and
unexecuted queue/timer payload being moved doesn't pass through a store — it's sent
directly from source memory to the target, and that transfer contract is owned by
[Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md). This document doesn't
repeat the transfer format — it only defines the public order of host operations.

## 2. Operations the Application Chooses

### 2.1 Choosing a Relocate Mode

The caller must specify a mode when calling `Relocate`. The only difference between the
two modes is the target application version. The subsequent queue seal, state restore,
authority transition, and session handoff rules are the same.

| Value | Mode | Value the caller specifies | Target the Framework selects |
|---:|---|---|---|
| 0 | `PlannedMaintenance` | Doesn't specify `TargetApplicationVersion`. | Selects only a node whose application version exactly matches the source. |
| 1 | `RollingUpdate` | Specifies a `TargetApplicationVersion` greater than the source. | Selects only a node whose application version exactly matches what the caller specified. |

`PlannedMaintenance`'s effective target version is the source's `ApplicationVersion`.
Specifying a target version alongside it is an argument error. `RollingUpdate` is an
argument error if there's no target version or it's at or below the source version. The
Framework rejects these invalid combinations before changing runtime state or admission.

The final time an operation must finish is called a
[deadline](../00-foundation/02-glossary.en.md#deadline). Both modes use 30 seconds if `Deadline` is
omitted. A specified value must be greater than 0.

### 2.2 Public Operation

The following .NET declaration is one expression of the common contract. The name
and signature in other languages are defined by that language's interface document.

```csharp
public enum ZLinkFrameworkRelocationMode
{
    PlannedMaintenance = 0,
    RollingUpdate = 1
}

public sealed record ZLinkFrameworkRelocationOptions
{
    // choose whether this is maintenance at the same version or a new version rollout.
    public required ZLinkFrameworkRelocationMode Mode { get; init; }

    // only for RollingUpdate — specify one version, greater than the source.
    public long? TargetApplicationVersion { get; init; }

    // uses 30 seconds if omitted.
    public TimeSpan? Deadline { get; init; }
}

public readonly record struct ZLinkFrameworkRelocationResult(
    ZLinkFrameworkRelocationMode Mode,
    long TargetApplicationVersion,
    ZLinkFrameworkRelocationOutcome Outcome,
    ZLinkFrameworkRelocationReason Reason);

public interface IZLinkFrameworkRuntime
{
    // provides the current host lifecycle state and last result.
    ZLinkFrameworkRuntimeStatus Status { get; }

    // observes host state and terminal result changes in order.
    IAsyncEnumerable<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>> ObserveAsync(
        CancellationToken cancellationToken = default);

    // moves stateful workload; stays in the Relocated state on success.
    ValueTask<ZLinkFrameworkRelocationResult> RelocateAsync(
        ZLinkFrameworkRelocationOptions options,
        CancellationToken cancellationToken = default);

    // cleans up accepted work and host resources without a new relocation.
    ValueTask<ZLinkFrameworkTerminationResult> ShutdownAsync(
        TimeSpan? deadline = null,
        CancellationToken cancellationToken = default);
}
```

A typical rolling-update call sequence looks like this.

```csharp
var relocation = await runtime.RelocateAsync(
    new ZLinkFrameworkRelocationOptions
    {
        // only use nodes prepared as N+1 as target candidates.
        Mode = ZLinkFrameworkRelocationMode.RollingUpdate,
        TargetApplicationVersion = currentVersion + 1,
        Deadline = TimeSpan.FromSeconds(30)
    },
    cancellationToken);

if (relocation.Outcome == ZLinkFrameworkRelocationOutcome.Relocated)
{
    // once relocation success is confirmed, clean up host resources separately.
    // shutting down immediately also removes the Message Follow routes and
    // the cutover retransmission copies (§14).
    await runtime.ShutdownAsync(cancellationToken: cancellationToken);
}
```

Calling `Shutdown` right after `Relocated`, as in the example above, is allowed. A
deployment that wants to use both old-route message forwarding and cutover
retransmission to the end waits until
[`SafeToShutdown`](../00-foundation/02-glossary.en.md#safe-to-shutdown) — the observation value
indicating the source runtime can shut down safely — is published in the runtime status
before calling `Shutdown`; the publication condition is explained by
[§14](#14-the-race-between-shutdown-and-relocate).

A `Relocate` result always includes the mode and effective target version. Even when no
target is found, the same values are preserved so the caller can confirm what condition
it was waiting on. If `Relocate` ends `Blocked`, the caller can retry, or `Shutdown`
without continuity.

## 3. Host State and Completion Results

The host lifecycle is owned by a single `FrameworkRuntimeState`.

Information a host publishes to the Store — its endpoint, run generation, and
capabilities — is called a [descriptor](../00-foundation/02-glossary.en.md#descriptor). The state
where it's ready to accept new application work is called
[ready](../00-foundation/02-glossary.en.md#ready).

| Value | State | Meaning |
|---:|---|---|
| 0 | `Preparing` | Proceeds with registration, bind, descriptor verification, and recovery; doesn't accept application messages. |
| 1 | `Serving` | The host is ready and accepts new application work. |
| 2 | `Relocating` | Excluded from new placement and selection, but local units not yet sealed keep processing messages and timers. |
| 3 | `Relocated` | Target authority commit is confirmed for every unit and source dispatch is detached. Host and infrastructure connections are kept. |
| 4 | `Draining` | `Shutdown` has closed new admission and is cleaning up already-accepted work and resources. |
| 5 | `Stopped` | Application resource, infrastructure resource, and listener cleanup are finished. |
| 6 | `Error` | Can't serve due to a startup or runtime error. |

`IsReady` is true only in `Serving`. A component lifecycle snapshot provides information
about each component's state and doesn't substitute for host state. Per-component
`Drain`, `AwaitDrained`, `Stop`, or a public operation targeting only some Meshes isn't
provided.

```mermaid
stateDiagram-v2
    [*] --> Preparing
    Preparing --> Serving: required component ready
    Preparing --> Error: startup error
    Serving --> Relocating: Relocate intent published
    Serving --> Draining: Shutdown seals admission
    Serving --> Error: runtime error
    Relocating --> Serving: source processing restored after Blocked
    Relocating --> Relocated: every target authority commit confirmed
    Relocating --> Error: source fence wins for a unit after another unit committed
    Relocating --> Draining: Shutdown requested
    Relocated --> Draining: Shutdown requested
    Error --> Draining: bounded cleanup starts
    Draining --> Stopped: resource cleanup complete
```

Source processing for each unit resumes after an explicit failure before relay-ready or
a successful source `Preserve` fence under [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
A unit with confirmed target commit does not return to source. If every unit remains or
returns to source, the host returns to `Serving`; if another unit already committed to
target, the host transitions to `Error`.

Relocation outcome is fixed to the following values. Among the reasons in the table,
[`DeadlineExceeded`](../00-foundation/02-glossary.en.md#deadlineexceeded) means the call ended
because it did not finish within its allotted time; it does not mean the remaining work was
cancelled.

| Value | Outcome | Allowed reason | Meaning |
|---:|---|---|---|
| 0 | `Relocated` | `None` | Target authority CAS succeeded for every unit. |
| 1 | `Blocked` | `TargetUnavailable`, `StoreUnavailable`, `RelocationDisabled`, `StateIncompatible`, `DeadlineExceeded`, `RelocationFailed`, `RuntimeNotReady`, `ManualTopologyUnsupported`, `ShutdownRequested`, `OperationInProgress` | Relocation couldn't start, or the whole workload move didn't finish. |

The wire values are `Relocated=0`, `Blocked=1`. Reason is `None=0`,
`TargetUnavailable=1`, `StoreUnavailable=2`, `RelocationDisabled=3`,
`StateIncompatible=4`, `DeadlineExceeded=5`, `RelocationFailed=6`, `RuntimeNotReady=7`,
`ManualTopologyUnsupported=8`, `ShutdownRequested=9`, `OperationInProgress=10`. An
undefined outcome/reason combination is a protocol error.

Shutdown outcome is `Stopped=0`, `ForceStopped=1`, and reason is `None=0`,
`DeadlineExceeded=1`, `TeardownFailed=2`. `ForceStopped` isn't a separate host state —
it's the result of finishing cleanup after the deadline, with host state `Stopped`.
Relocation failure is owned by the relocation result and isn't mixed into the
termination reason.

## 4. Conditions Checked Before Selecting a Target

`Relocate` started from `Serving` checks the whole host at once before changing host
state and application admission. At this point it doesn't block new work for the moving
targets or pre-secure target capacity.

The way of saving application state as bytes and restoring it on the target is the
[Preserve-state relocation policy](../00-foundation/02-glossary.en.md#preserve-state-relocation-policy).
The period during which a host keeps current owner eligibility is called an
[owner lease](../00-foundation/02-glossary.en.md#owner-lease).

| Check item | Passing condition |
|---|---|
| Concurrently in-progress work | If there's new object creation, join, Instance placement, session binding, or inbound relocation, the work to finish first is confirmed. |
| Local workload | Checks every MeshNode's Actors, Spots, timers, sessions, and in-progress infrastructure operations. |
| Store | The Location Store's current location record and the target descriptor's owner lease must be usable. The payload being moved is sent directly from source memory. |
| Unit compatibility | The relocation policy and state adapter used by an explicitly application-created User Spot, an Instance Spot created on demand by its first message, and the Actors within them, are all compatible with the target [factory](../00-foundation/02-glossary.en.md#factory) and capacity. |
| Topology | Every service topology the host uses finds remote endpoints via Store descriptors. This method is called [automatic discovery](../00-foundation/02-glossary.en.md#automatic-discovery). |

If even one manual RouteMesh peer, ClientServer client endpoint, fanout subscriber
endpoint, or manual fanout publisher not publishing a descriptor is registered, it's
`Blocked/ManualTopologyUnsupported`. Registration is checked, not current connection
status. A setting where an automatic component explicitly binds a listener address isn't
manual topology.

The scope the runtime checks is local registration. It doesn't check connections another
process made outside the Framework, so the condition that the whole set of participating
processes uses only automatic discovery is guaranteed by the deployment.

## 5. Selecting a Target Matching the Mode

The Framework narrows down targets in this order.

| Order | Condition |
|---:|---|
| 1 | `PlannedMaintenance` keeps only the same application version as the source. `RollingUpdate` keeps only the version the caller specified, excluding both lower and higher versions. |
| 2 | Keeps only an Object Server that isn't the source and is in `Serving` state. |
| 3 | Keeps only nodes compatible in [factory](../00-foundation/02-glossary.en.md#factory) — the function the application registered to create objects — [stable type](../00-foundation/02-glossary.en.md#stable-type) — the language-independent object type name — relocation policy, and state adapter. |
| 4 | Keeps only nodes with sufficient remaining capacity, and, if the source has a [maintenance wave](../00-foundation/02-glossary.en.md#maintenance-wave) set, only nodes with a different value. Maintenance wave is an application setting distinguishing hosts in the same maintenance operation. |
| 5 | Keeps only nodes whose RID and [lifecycle generation](../00-foundation/02-glossary.en.md#lifecycle-generation) both match in the same-point-in-time descriptor list and the Core peer table. Lifecycle generation distinguishes different process runs using the same RID. That peer must be `Admitted` and `Ready`. |

Version is checked before capacity and placement weight. So a different-version node's
remaining space or higher weight doesn't affect the selection result. The relative share
by which new work is assigned among several candidates is called
[weight](../00-foundation/02-glossary.en.md#weight). This value only applies when there are multiple
targets satisfying the conditions.

A published descriptor or a created connect intent alone doesn't establish that a target
is ready. The result of copying state at a specific point in time into a
read-only value is called a [snapshot](../00-foundation/02-glossary.en.md#snapshot). If the descriptor
snapshot is empty, contains only the source itself, or every remote peer is draining,
there's no target.

### 5.1 When There's No Target Yet

Before searching for a target, the Framework first checks whether there's a unit to move. If
the source owns no Actor, User Spot, or Instance Spot, there's nothing to move, so a target
isn't searched for and it ends with `Relocated/None`. Relocation's purpose is workload
migration — a host with no workload to move isn't blocked just because it has no target.
Even in this case, the host state transition and admission closing are the same as any
other relocation.

If there's a unit to move but no target of the requested version exists, source state
and admission are kept while waiting up to the deadline for the descriptor and Core peer
table to converge. A process with multiple Meshes must satisfy the condition on every
Mesh. If no target is secured by the deadline, tentative coordination is cleaned up and
`Blocked/TargetUnavailable` is returned. If every unit to move is gone while waiting, the wait
stops and it ends with `Relocated/None`.

```mermaid
sequenceDiagram
    participant Target as Replacement node
    participant Source as Source host
    participant Store as Location Store
    participant App as Deployment orchestrator

    Target->>Store: [request] publish replacement Serving descriptor
    Store-->>Target: [reply] descriptor version fixed
    App->>Source: [request] relocate host workload to requested-version target
    Source->>Source: [local] check requested-version peer is Ready
    Source->>Store: [request] transition source host to Relocating
    Store-->>Source: [reply] Relocating state fixed
    Source->>Target: [request] prepare temporary queue, Restore, and relay for every unit
    Target-->>Source: [reply] relay reception ready for every unit
    Source->>Target: [send] ingress-hold relay and cutover for every unit
    Target->>Store: [request] target authority CAS for each unit after relay verification
    Store-->>Target: [reply] all target authorities committed
    Source->>Store: [request] confirm every target owner
    Store-->>Source: [reply] every target owner confirmed
    Source->>Store: [request] transition source host to Relocated
    Store-->>Source: [reply] Relocated state fixed
    Source-->>App: [reply] host relocation result Relocated
    App->>Source: [request] clean accepted work and shut down host
    Source->>Source: [local] clean up accepted work and infrastructure
    Source-->>App: [reply] shutdown result Stopped or ForceStopped
```

`Relocated` means target authority succeeded as defined by [§13](#13-relocate-completion-and-failure).
Descriptor, connection, listener, and infrastructure resources remain. Without a target, the
preceding deadline rule returns `Blocked/TargetUnavailable`.

Automatic ClientServer clients and fanout subscribers build new connections using the
replacement descriptor and reflect the source's state in selection. An existing
connection with accepted work and a remaining barrier isn't closed immediately just
because the descriptor changed.

## 6. Concurrent Calls and Cancellation

| Situation | Result |
|---|---|
| Concurrent `Relocate` with the same mode and effective target version | Shares the deadline of the first operation. A later call doesn't change the deadline. |
| Concurrent `Relocate` with a different mode or effective target version | `Blocked/OperationInProgress` without waiting. |
| `Relocate` again after `Blocked` | `Blocked` isn't stored, so host conditions are re-checked from the start. |
| `Relocate` again in `Relocated` | Returns the first `Relocated/None`'s mode and effective target version. |
| Concurrent `Shutdown` | Shares the same operation and stores the terminal result. |
| `Shutdown` again in `Stopped` | Returns the stored result. If none, `Stopped/None` with no new work. |
| `Relocate` in `Preparing`, `Error`, or `Stopped` | `Blocked/RuntimeNotReady` without changing admission. |

Caller cancellation ends only that waiter — it doesn't cancel the shared operation.
`Shutdown` interrupts startup in `Preparing` and starts bounded cleanup in `Error`.

## 7. Relocation Units and Batch Order

The bundle of Actors or a Spot the Framework can move independently is called a
[relocation unit](../00-foundation/02-glossary.en.md#relocation-unit). The relationship of which Entry
Spot or User Spot an Actor currently belongs to is
[Actor membership](../00-foundation/02-glossary.en.md#actor-membership).

| Relocation unit | Boundary |
|---|---|
| `SpotWide` User Spot aggregate | The User Spot and every member Actor at the moment new work is blocked |
| Actor | One Actor belonging to an Entry Spot or `PerActor` User Spot |
| `PerActor` Spot authority transition | The target's stateless Spot shell and Spot-level queue authority |
| Instance Spot | One Spot with no Actor membership |

The Entry Spot itself doesn't move. A source Entry Spot's Actor moves as an Actor unit to
the target node's Entry Spot. A `PerActor` User Spot also moves its Actors as the same
unit without moving Spot application state.

Once the source runtime has secured a target, or has confirmed that there is no unit to move, it stops accepting new creates,
Joins, and `LeaveActor` calls. It keeps accepting them while it waits for a target ([§5.1](#51-when-theres-no-target-yet)).
A host with a create, Join, or `LeaveActor` in progress does not count as having no unit to move. For a Join, this moment is the
`Relocate` seal, and a Join that obtained its claim before it counts as accepted. When everything accepted before that has reached a terminal state, it reads active state once, fixes the inventory, and moves the host to
`Relocating`. It waits no longer than the deadline of `Relocate`. If the host does not become `Relocating` and stays
`Serving`, acceptance opens again. If the target is gone after acceptance was closed and before the host becomes
`Relocating`, the runtime opens acceptance again and waits as in §5.1.

An Actor in a User Spot membership appears exactly
once, either as a `PerActor` Actor unit or inside a `SpotWide` aggregate, according to
the Spot's execution mode. An Entry Spot Actor and a standalone Actor not included in a
User Spot membership each become an Actor unit. The same Actor never appears in both a
Spot unit and a standalone unit. No new stateful placement is admitted after the
inventory is fixed.

**After acceptance is closed, Actor membership does not change either,** because a changed membership is not in the
inventory and would belong to no unit. All three of the following are rejected with `Unavailable`.

- A Join started by an Actor of this host
- A Join that arrives from another node at a Spot this host owns
- A `LeaveActor` that sends an Actor of this host to the Entry Spot

A rejected request changes no membership and does not call `OnLeaveActor`. When the move succeeds, an Actor of this host is on
the target with its original membership, and an Actor that requested the Join from another node stays on its original node.
Closing acceptance does not by itself reject an Actor destroy or a Spot `Close`; their result follows whichever
of the `Closing` CAS and the source seal is settled first. After the authority of a `PerActor` User Spot has moved to the
target, the target handles a Join to that Spot.

**After acceptance is closed, this host does not start creating an Actor or User Spot either.** From then on, `Create` and
`GetOrCreate` called on this host end with `Unavailable` before the Location Store is read, and no factory runs. This holds
even when the object already exists or another node could host it. Use `Find` to look up an object that already exists. When
acceptance was closed for a shutdown, the call ends with `ShuttingDown`.

- An error for misusing the call, such as `InvalidOperation`, is decided before this rule.
- When this coincides with the execution right being [temporarily closed](01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage), this rule applies first.
- When a creation request from another node is received after acceptance was closed, this host counts as a target that is not
  `Serving` and answers according to the table in [Location runtime §7](01-location-runtime.en.md#7-creating-an-actor-or-user-spot).
  If the operation already has a final result, the rule to answer with that result still applies.
- A message that causes an Instance Spot to be created is outside this rule. This host is left out of that placement. A message
  that arrives after admission closed is answered under the table in
  [Location runtime §7.1](01-location-runtime.en.md#instance-first-request-refusal).

Host relocation runs the following batch order. A batch means units with the same
dependency; it isn't a fixed-size chunk based on a numeric unit count.

| Batch | Units | Start condition |
|---:|---|---|
| 1 | Stateless Spot shell and Spot-level queue authority for each `PerActor` User Spot | Inventory and target preflight are complete and the current Spot turn has ended. |
| 2 | Entry Spot Actors, `PerActor` member Actors, and standalone Actors | Each Actor's current turn has ended; a `PerActor` member also waits for its Spot shell transition. |
| 3 | `SpotWide` User Spot aggregates and Instance Spots | The entire aggregate's current turn and application safe point have ended. |

The next batch starts after the previous batch reaches a terminal state. Units without a
dependency in the same batch may run concurrently. A `PerActor` member Actor never starts
before its Spot shell, and a `SpotWide` member Actor isn't split into a separate Actor
unit. When a unit fails, no later batch starts. Units that have already started continue
to a safe terminal state.

```mermaid
flowchart LR
    I[Fix active inventory] --> S[Batch 1: PerActor Spot shells]
    S --> A[Batch 2: Entry, PerActor, and standalone Actors]
    A --> G[Batch 3: SpotWide and Instance aggregates]
    G --> C[Finish every cutover submit attempt]
    C --> R[Publish Host Relocated]
```

For relocation correctness, the Framework sets no separate cap on concurrent unit count,
participant count, or relay record count. How much moves concurrently per unit is paced
by the in-flight payload budget, which limits the bytes occupied by in-progress relocation
payloads on a peer connection at the same time; the budget's calculation and waiting rules
are owned by
[Complete Actor And Spot Relocation Flow
§5.3](04-relocation-flow.en.md#53-no-relocation-specific-capacity-limit). When the
budget is full, the next unit waits before its source admission seal is applied, and a
waiting Actor/Spot keeps processing messages normally in the meantime — the coordinator
doesn't set a separate cap on concurrent unit count. Existing runtime and Store provider
memory, frame, and page-size limits still apply, and if a resource isn't immediately
available, it waits before blocking source application dispatch. Reaching a limit
doesn't fail a relocation that has already started.

If the target is already saturated, chunk intake slows down, so the source's budget
releases come later and the next unit's start is also delayed — a move meant to shed
load is slowed by that load. This is the intended result of the backpressure contract
that never bypasses saturation; no bypass path is created for relocation. If the move
doesn't finish within the host operation deadline, the existing §8 rule against starting
any new unit relocation applies, so the operator first decides between extending the
deadline and relieving target load. Deadline sizing uses the transfer throughput
observed in that deployment as input, not a formula.

This batch order isn't an Application Job Queue capacity chunk. Each target's
pre-dispatch temporary queue and saved work form an ordered durable backlog owned by a
retained-byte owner; permit handoff for staging ingress and runnable callbacks follows [Application job queue §3](../01-execution/04-application-job-queue-and-backpressure.en.md#3-ordinary-ingress-permit-order). So a compatible target whose `MaxQueuedApplicationJobs` is smaller than an aggregate backlog
executes it progressively instead of failing the aggregate as a capacity blocker or
leaving members at the source.

`SpotWide` moves the Spot and every member Actor at the end of the current turn as one
unit. `PerActor` and Entry Spot move each Actor once that Actor's current turn ends. A
`PerActor` Spot lane is only briefly blocked during authority transition and doesn't
wait for every member Actor to become ready at the same time.

A `SpotWide` User Spot using `ApplicationSignaled` readiness uses the turn boundary the
application registers via `RelocationReady().Defer()` after target preparation. If no
relocation is prepared, a `Continued` completion callback runs on the source in the next
application turn. Cancellation before relay-ready is accepted restores the source queue
and then calls `Continued`. After that boundary, cancellation or cutover-submit failure
doesn't restore source. After owner commit, `Relocated` runs as the first application
turn on the target queue.

## 8. Interruption Budget Target

| Target | Measurement unit |
|---|---|
| Entry Spot Actor | One Actor |
| `PerActor` User Spot | One [Spot direct](../00-foundation/02-glossary.en.md#spot-direct) admission — targeting by Global Spot ID — and each Actor |
| `SpotWide` User Spot | One aggregate including the Spot and member Actors |
| Instance Spot | One Spot |

Measurement starts when the source admission seal is applied. Wait time for target
selection, target preparation including temporary-queue registration, and waiting for
the current turn or an application safe point are excluded. This preparation must finish
before source admission is blocked. Capture, encoding, chunk transfer to the target,
checksum verification, authority change, target Restore, and queue/timer restore run
after the seal and are all included in measurement. Measurement ends when the source's
ordered-relay-then-one-way-cutover submit reaches a terminal result, whether success or
failure. What this metric measures is the time the source is stopped — not the full
interruption the application observes until the target resumes processing.

Each relocation unit records the following points in time. Each point is recorded, on
its own clock, by the node where the event happens.

| Point | Meaning | Recorded by |
|---|---|---|
| S0 | Source admission seal applied | Source |
| S1 | Terminal result of the one-way cutover submit | Source |
| S2 | Target's Location Store CAS confirmed | Target |
| S3 | Target application dispatch opened | Target |
| S4 | The moment the [Message Follow](../00-foundation/02-glossary.en.md#message-follow) route — which keeps relaying messages that arrive at the old address to the target — may be removed. Based on `MessageFollowDuration` expiry; the source owns the Message Follow route, so this is a source-side point. | Source |

| Metric | Interval | Meaning |
|---|---|---|
| Source stop time | S0→S1 | Same as the measurement interval defined above. |
| Target resume time | S2→S3 | Target-local interval from owner confirmation to opening application dispatch. |
| Route convergence time | S1→S4 | Source-local interval that grounds how long the source must keep the Message Follow route. |

No metric subtracts timestamps of different nodes directly. A whole interval crossing
nodes, like S0→S3, is observed only through same-flow correlation in
[message flow tracing](../06-observability/03-message-flow-tracing.en.md). S3 is the
dispatch-open moment, so because of backlog and permit ordering, the moment the
application observes its first handler result can be later. The formal definition of
metric names and instruments is owned by
[Runtime monitoring](../06-observability/01-runtime-monitoring.en.md) and
[Runtime metrics](../06-observability/02-runtime-metrics.en.md); this section fixes only
the point definitions and who measures them.

Each unit has a default target of under 1 second. **This value is neither a timeout nor a
correctness condition** — it shares the same number as
[Complete Actor And Spot Relocation Flow's `RelocationCutoverWaitTimeout` (default
1,000 ms)](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover) but is a
different value: this 1 second is an observation-only target used solely as a warning
threshold, while `RelocationCutoverWaitTimeout` is the cutover-wait Warning threshold. The conditions for CAS
and queue opening are owned by [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
Exceeding it doesn't cancel the relocation or roll back to the source. The Framework
keeps the same operation going until the one-way cutover submit reaches a terminal result, and records
a warning and the `zlink.relocation.interruption` histogram. Source application close
runs after the cutover submit's success or failure terminal. The target sends no
processing-start ACK; target admission opening is observed through target-local status
and traces.

Once the host operation deadline ends, no new unit relocation is started. A unit already
started performs a safe abort only when target explicitly fails before sending its
relay-ready reply. If the reply result is indeterminate, target's complete-relay verification may still be pending, so source dispatch doesn't reopen. After relay-ready, neither a cutover-submit result nor an earlier read naming source reopens source dispatch. A confirmed source `Preserve` fence under [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover) returns retained work to source dispatch; confirmed target commit does not. If source doesn't attempt every unit's cutover, the host
doesn't become `Relocated`; success or failure of an attempted submit isn't a completion
condition.

## 9. The Order for Relocating One Unit — Owned by 04

The single source for one Actor or Spot unit's owner transition, ordered relay,
temporary-queue installation, checksum verification, cutover, Location Store CAS, queue
merge, and Session route transition is
[Complete Actor And Spot Relocation Flow "4. Normal Processing
Order"](04-relocation-flow.en.md#4-normal-processing-order). Once host relocation
starts, the Framework moves the source host's workload to the target node without the
application calling a separate move API per Actor or Spot. Actor and Spot IDs are kept,
and once moved, a target continues message processing in existing queue order.

This section adds only **how many units the host divides that common order into and in
what order it opens them** — the batch rules dividing units are defined in §7. This
section covers only the **differences**, per unit kind, in what the target prepares and
what values it changes together, and which callbacks it calls or doesn't call, in §10.

| Participant | What it does (same as 04) |
|---|---|
| Application | Calls the host's `Relocate`. Only a `SpotWide` User Spot that chose `ApplicationSignaled` signals a safe move moment via `RelocationReady().Defer()`. |
| Source runtime | Finishes currently running work and stops application dispatch. Fixes application state and the not-yet-executed queue/timers as a payload in source memory and sends it directly to the target, and relays to the target only messages that arrive at the old address after capture. It doesn't change the Location Store. |
| Target runtime | Assembles the received chunks and verifies the checksum, then creates an Actor or Spot using the same ID and restores state and existing work. After verifying the complete relay and cutover under [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover), it CASes the Location Store from source to target and opens the queue only if that succeeds. |
| Location Store | Records which node currently processes an Actor or Spot. When multiple values must change together, changes all or none. |

`RelocationCutoverWaitTimeout` (the wait time from the relay-ready reply until cutover
arrives, **default 1,000 ms**) is owned by
[Framework API](../00-foundation/06-framework-api.en.md).

What the target factory does, per policy, is as follows.

| Policy | Handling |
|---|---|
| `DisableRelocation` | If that object remains, `Blocked/RelocationDisabled`. |
| `RecreateOnRelocation` | Runs the target factory with the same object ID. Application state isn't moved, but not-yet-finished Framework work is moved. |
| `PreserveStateWith` | Stores the bytes the adapter returned and `Restore`s them into the target factory instance. The application manages the bytes' format, version, and migration. |

The Framework doesn't add a separate state contract ID or generic state type.

Accepted-record permit handoff in a relocation unit follows [Application job queue §3](../01-execution/04-application-job-queue-and-backpressure.en.md#3-ordinary-ingress-permit-order). The Framework creates no additional temporary queue for the same object.

## 10. Differences by Unit Kind

### 10.1 An Actor Belonging to an Entry Spot

An Entry Spot instance belongs to the Object Server lifecycle, so it isn't moved to
another node. Only Actors belonging to a source Entry Spot are moved, each as an
independent relocation unit. The target runtime restores the Actor into the Entry Spot
the target node already created at startup. Since this move isn't a join the
application requested, it doesn't call the target Entry Spot's `OnJoinedActor` or the
source Entry Spot's `OnLeaveActor`/`OnActorJoin`.

### 10.2 PerActor User Spot

A `PerActor` User Spot changes the node handling Spot messages and the node handling each
Actor separately. So even while some Actors are still on the source, already-moved Actors and
new Spot messages can be handled on the target.

1. The target runtime creates an empty Spot instance using the same SpotId and
   ObjectGeneration as the source. Before the Location Store's current location
   changes, this instance isn't returned as an external lookup result.
2. The source runtime finishes the current Spot handler and in-progress Actor
   Create/Join. Spot messages arriving afterward are briefly held on the source.
3. The target runtime registers a Spot relocation temporary queue. The source runtime
   keeps relaying held Spot messages and later messages arriving on the previous route
   to this queue.
4. Once the target's Spot is ready, the Location Store changes the node handling Spot
   messages from source to target. Held Spot messages move to the real Spot queue, the
   temporary queue registration is removed, and new `ToSpot`, Actor Create, and Join are
   handled via the existing dispatch path.
5. Each source member Actor finishes its current turn and then moves to the target as
   an Actor unit. `ToActor` for a not-yet-moved Actor goes to the source; for a moved
   Actor it goes to the target.
6. Once the last Actor and all messages held on the source are delivered to the target,
   `OnClosing(RelocationOut)` is called on the source Spot.

The Framework doesn't create a temporary SpotId during the move. Once the Location
Store records the target as the current node handling Spot messages, the source Spot no
longer handles new `ToSpot`, Create, or Join. The source Spot only continues handling
not-yet-moved Actors and delivering messages during the move.

The empty Spot created on the target doesn't restore the source Spot's application
fields, so it doesn't call the Spot relocation adapter. Each member Actor uses its own
relocation policy and Actor adapter. Applying the Session command 44 route update
doesn't block processing of each Actor or the next Actor relocation.

### 10.3 SpotWide User Spot

A `SpotWide` User Spot moves the Spot and every member Actor, as of the moment new work
is blocked, as a single move operation. If even one Actor fails to satisfy the
relocation policy, state adapter, or target capacity condition, the Location Store isn't
changed and the whole move is aborted. The ID distinguishing this move is a non-zero
128-bit value.

The target registers the Spot and every member Actor in the same relocation temporary
queue group. Each record preserves the actual target Spot or Actor identity. Only after
every participant's Restore and the aggregate owner change does it split saved work,
pre-boundary relay, and remaining temporary work into the real Spot and Actor queues,
then switch to the regular route. It next finishes `OnRelocationReadyCompleted` and
opens dispatch. If one participant fails, no work in the temporary queue is run and the
whole group is discarded.

There's no 1,024 cap on the total number of Actors belonging to a User Spot. The
Framework splits the relocation target list across multiple Location Store pages. One
page records at most 1,024 entries, and one encoded page's size is at most 1 MiB. For
example, with 2,500 Actors, at least three pages are used. The Framework confirms the
total Actor count and each page's content matches the originally stored list. Only when
everything matches does it change the node processing the User Spot and all Actors from
source to target, all at once. If a conflict occurs mid-way, it doesn't change the
locations of only some Actors. This method — changing everything or nothing, only if the
first-read
Store version is unchanged — is called
[CAS](../00-foundation/02-glossary.en.md#compare-and-set).

Member Actors' `OnActorJoin`, `OnJoinedActor`, and `OnLeaveActor` aren't called. Bound
Session location updates proceed per Actor after the Spot and Actors start message
processing, and one Session owner's response doesn't block processing of a different
Actor or Spot.

### 10.4 Instance Spot

An Instance Spot can't contain Actors, so one Spot is the relocation unit. Once the
source's current handler finishes, direct messages and timers are held. The target
runtime creates the Instance Spot with the same SpotId, and if it's `PreserveStateWith`,
restores the directly transferred application state via `Restore`. Once the Location
Store records the target as the current processing node, the target processes the
restored queue and timers. Since an Instance Spot has no Actor, Actor location or
Session binding isn't updated.

Host relocation only moves an Instance Spot that already exists on the source. It doesn't
start [cold activation](../00-foundation/02-glossary.en.md#cold-activation), which creates an
Instance Spot not on the source from its first message.

### 10.5 Callbacks Not Called During the Move

Entry Spot and `PerActor` User Spot Actor relocation isn't a join or leave requested by
the application. So `OnActorJoin`, `OnJoinedActor`, and `OnLeaveActor` aren't
called. The Framework moves Actor state, not-yet-executed queue, and timers, and
changes the current processing node. An Entry Spot Actor ends up in the target node's
Entry Spot.

A `SpotWide` User Spot also only changes the processing node without changing which
Spot each Actor belongs to, so member Actors' join/joined/leave callbacks aren't
called. If `ApplicationSignaled` was used, only `OnRelocationReadyCompleted(Relocated)`
is called on the target after the regular-route switch and immediately before dispatch
opens.

`OnClosing(RelocationOut)` is called on a User Spot's or Instance Spot's source instance
after the Location Store's location change. Since an Entry Spot instance doesn't move,
the Entry Spot's closing callback isn't called. An Instance Spot has no Actor, so there's
no Actor lifecycle callback at all.

A cross-node Actor join uses the same policy and adapter, but the specific lifecycle is
owned by [Spot and Actor membership](../03-spot-actor/05-spot-actor-membership.en.md). A same-node join doesn't
call the adapter. Instance Spot maintenance relocation doesn't newly create an Instance
Spot not present on the source.

## 11. Which Location Is Kept on a Mid-Way Failure

If the target explicitly fails before the relay-ready reply is accepted, the source
keeps processing messages. The Framework doesn't expose the target instance, discards
the temporary queue, and restores source messages and timers to the original queue. The
target doesn't create a request terminal result or run a one-way message from the
temporary queue.

Source resumption and target cutover verification after relay-ready follow [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover); authority settlement and staging terminals follow [Location runtime §10](01-location-runtime.en.md#10-when-a-store-response-isnt-received).

Once the Location Store records the target as the current processing node, it isn't
rolled back to the source. If the target runtime is still running, a failed stage can be
retried. Target CAS resubmission and staging terminals follow [Location runtime §10](01-location-runtime.en.md#10-when-a-store-response-isnt-received). If the source or target process terminates, a different
runtime doesn't take over this relocation. If the target terminates after commit, it
isn't rolled back to the source — that object is left unavailable. Automatic recovery
afterward isn't part of the contract. The source sends one-way cutover, waits for no
completion reply, and changes to Message Follow. After CAS and queue opening, the target
sends the Session route update one-way. This choice doesn't guarantee exactly-once
behavior or global ordering across a process-crash window. The specific failure result the
application observes is defined by [§13 Relocate Completion and
Failure](#13-relocate-completion-and-failure).

## 12. Moving Pending Messages, Timers, and Sessions

The number distinguishing whether an object under the same ID was deleted and
re-created is called [ObjectGeneration](../00-foundation/02-glossary.en.md#objectgeneration). The
value distinguishing one operation, to avoid processing a message or request twice, is
[operation identity](../00-foundation/02-glossary.en.md#operation-identity). The window during which
the source temporarily holds new messages during a move is called
[relocation ingress hold](../00-foundation/02-glossary.en.md#relocation-ingress-hold).

| Resource | Move rule |
|---|---|
| A message arriving after new work is blocked | The source retains it under [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover); permit handoff follows Application job queue §3. Target commit delivers it with original operation identity and ObjectGeneration; winning source `Preserve` returns it to the source queue in order. The same §4.4 decides when a User Spot's Logical Multicast subscription moves. |
| `SpotWide`/Instance Spot timer | The runtime handle and continuation aren't moved. Logical registration, next fire time, and pending tick are moved, and the target automatically restores them in queue order. The application doesn't duplicate-capture a timer or re-register it in restore. |
| Entry/`PerActor` Actor timer | Moves with the Actor queue to the Actor owner. Spot-level application timers aren't moved — a schedule that must be kept is managed in the application's external state. |
| A session connected to an Actor | The physical STREAM connection is kept. The specific seal/route-transition order and timeouts are summarized by [04 §7](04-relocation-flow.en.md#7-session-during-actor-relocation) and owned by [Session and Actor Binding "8"](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation). |

The Message Follow duration, preserved values, and generation check for a message arriving
at a previous owner are defined by
[Location runtime §7.3](01-location-runtime.en.md#73-delivering-a-message-arriving-at-a-previous-owner-to-the-new-owner).
The application must rebind an Actor newly created under the same ActorId.

**An object whose authority became `Closing` before the source seal isn't moved.** This holds for an Actor, a User Spot,
and an Instance Spot alike. What counts is the success of the `Closing` CAS, not the moment destroy or `Close` was called.
The source runtime doesn't seal an object until the result of its `Closing` CAS in progress is settled. If the CAS
response isn't received, the runtime reads the authority again to settle it.

| Situation | Result |
|---|---|
| `Closing` came first. | The destroy or `Close` continues, and the object's unit isn't moved. This unit isn't a failure. The remaining target selection and the host result in [§13](#13-relocate-completion-and-failure) are decided without it, and a unit that already committed doesn't change. An Instance Spot's `Close` creates no new generation on a relocating host (step 3 of [Spot address messaging §7](../03-spot-actor/06-spot-address-messaging.en.md#7-close-and-the-generation-boundary)). |
| The `Closing` CAS failed. | The object stays `Ready` and is moved. |
| The host lost its execution right during the move and discarded the object ([Location runtime §5.1](01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)). | A discard isn't a successful `Closing` CAS, so the object's unit isn't left out. The unit fails and the result is `Blocked/RelocationFailed`. [§13](#13-relocate-completion-and-failure) defines the host state. |
| The source seal is in place. | The source starts no new destroy or `Close`. [Actor model §6.8](../03-spot-actor/04-actor-model.en.md#68-termination-and-destroy) and [Spot address messaging §7](../03-spot-actor/06-spot-address-messaging.en.md#7-close-and-the-generation-boundary) define the result the call receives. The Framework doesn't resubmit the call automatically. |

`Close` of a User Spot that has members returns `false`, so a Spot without members becoming `Closing` is the only case in
which a `SpotWide` aggregate isn't moved.

The host becomes `Relocated` without waiting for the remaining cleanup of an object it doesn't move. That cleanup is work
already accepted, and [§14](#14-the-race-between-shutdown-and-relocate) handles it if `Shutdown` starts meanwhile.

## 13. Relocate Completion and Failure

Only after every unit is detached from source dispatch and target Location Store authority
CAS succeeds for every unit does the host transition to `Relocated` and return
`Relocated/None`. The source's cutover submit terminal is not evidence of target success.
Without waiting for a separate target reply, the source confirms the authoritative owner
result under [Location runtime §10](01-location-runtime.en.md#10-when-a-store-response-isnt-received).
Descriptor, owner lease, listener, and transport resources remain.
The source Spot's `OnClosing(RelocationOut)` isn't part of this condition. The result doesn't
change when that callback finishes late, fails, or runs past its deadline.

| Completion point | Observer | Meaning |
|---|---|---|
| Restore and relay-ready reply | Source unit | Target staging is ready; the source is still owner. |
| One-way cutover submit terminal | Source unit | Only the submit result is settled; target authority is not yet known. |
| Successful Location Store CAS | Target unit | Target is owner and can open the verified relay and existing queue ([common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover)). |
| `Relocated/None` reply | Source host and caller | Target authority succeeded for every unit. |
| Applied Session route update | Session owner | Owned by [Session–Actor binding §8](../04-session/02-session-actor-binding.en.md#8-the-sessions-responsibility-during-actor-relocation). |

The source creates no acknowledgement journal or numeric high-water to await target CAS.
[Common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover) owns
pre-boundary batch retention, retransmission, and terminals for undelivered operations.

The result when an operation doesn't satisfy its completion condition by the deadline is
called [`DeadlineExceeded`](../00-foundation/02-glossary.en.md#deadlineexceeded).

| Timing and cause | Result |
|---|---|
| No target candidate satisfying the requested application version and registered factory/type eligibility is ready by the deadline. | `Blocked/TargetUnavailable` |
| Store read, write, or owner lease check fails before relay-ready reply acceptance. | Cleans up temporary records without changing owner and returns `Blocked/StoreUnavailable` |
| A `DisableRelocation` policy remains. | `Blocked/RelocationDisabled` |
| After target selection, the transferred state schema/type adapter is incompatible, or `Capture` and `Restore` both fail across every allowed retry. | `Blocked/StateIncompatible` |
| Before relay-ready reply acceptance, the Framework cancels a callback due to the deadline or work exceeds the deadline. If connection loss or handover made the transfer result unknown first, the connection loss or handover row below applies even if the deadline passes during `Preserve` confirmation. | `Blocked/DeadlineExceeded` |
| Target explicitly rejects Restore before relay-ready reply, so the source queue can be restored. This includes a PREPARE rejected by the target's Shutdown admission seal. | Restores source workload that hasn't attempted cutover and returns `Blocked/RelocationFailed` |
| Connection loss or handover makes the result unknown before the relay-ready reply is accepted. | Starts `Preserve` right away under [common relocation §9](04-relocation-flow.en.md#9-timeout-failure-and-cancellation). Only after its success is confirmed, restores the source workload and returns `Blocked/RelocationFailed` |
| Target commit remains unconfirmed at Restore expiry after relay-ready. | The source settles authority with the `Preserve` fence in [Location runtime §6.1 and §10](01-location-runtime.en.md#61-read-and-cas). If every unit's source fence wins, the host returns to `Serving` with `Blocked/RelocationFailed`; if every target commit is confirmed, it returns `Relocated/None`; if units committed on both sides, it ends in `Error` with `Blocked/RelocationFailed`. An indeterminate fence retains the work under the existing Store-failure policy while the source lease is valid. |
| [Location runtime §10](01-location-runtime.en.md#10-when-a-store-response-isnt-received) ends source work under the expired-owner terminal (source owner lease expiry or authority `Missing`). When a host that didn't lose its owner lease had already discarded the object under [Location runtime §5.1](01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin), the row below applies, no matter who deleted the authority that became `Missing`. | The unit fails under the expired-owner terminal in [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover); the host enters `Error` and returns `Blocked/RelocationFailed`. The cause is the condition §10 settled. Target staging follows [Location runtime §10](01-location-runtime.en.md#10-when-a-store-response-isnt-received). |
| The host lost its execution right during the move and discarded an object ([Location runtime §5.1](01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)), but didn't lose the source owner lease. | The discarded object's unit fails and the result is `Blocked/RelocationFailed`. Once the authority of the remaining units is settled as well, the host returns to `Serving` if no unit committed on a target, and enters `Error` if at least one did. If the source owner lease is lost before that, the host enters `Error` under the row above. The discarded object isn't revived and its queue isn't resumed. |

An explicit failure before relay-ready or a successful source `Preserve` fence
resumes that unit's source authority and queue. A discarded object isn't resumed. A unit with confirmed target commit does
not return to source. The host result follows the settled per-unit authority in the table.

At Restore expiry, an unconfirmed target commit is settled by the source `Preserve`
fence under [Location runtime §10](01-location-runtime.en.md#10-when-a-store-response-isnt-received).
An indeterminate Store response keeps the prepared unit and retained accepted work while the source lease is valid. The expired-owner terminal follows the row above. The host result follows the table above. A Session route-update failure
follows the Session seal-timeout result and does not revert confirmed target authority.

If the directly transferred payload's checksum differs from the assembly result, the
target doesn't restore from a partial assembly and answers with an explicit failure
before the relay-ready reply, and the source restores its queue from the payload kept in
memory — the same path as `Blocked/RelocationFailed` in the table above. If the
`SpotWide` relocation target list's content checksum differs from the originally stored
list, it's an unrecoverable `DataLost` even on retry. It doesn't guess a previous list or
roll back to the source.

If the host finds that it can't reach the Location Store before it changes any descriptor, it
changes nothing, ends as `Blocked/StoreUnavailable`, and stays `Serving`. The next paragraph
applies only after a descriptor write was attempted.

If some MeshNodes' `Relocating` descriptor write result can't be confirmed, every
attempted descriptor is rolled back to `Serving`. Only once every rollback is confirmed
is it `Blocked/StoreUnavailable`. If even one can't be confirmed, no new work is
accepted, cleanup proceeds for a fixed maximum time, and it ends as
`ForceStopped/TeardownFailed`. The caller of `Relocate` then receives `Blocked/RelocationFailed`.

The host also rolls every MeshNode's descriptor back to `Serving` when the `Relocating` descriptor
writes were confirmed but the relocation then ends as `Blocked` and the host returns to `Serving`.
Only once every rollback is confirmed does it reopen new placement, transition to `Serving`, and
return that `Blocked` result. If even one can't be confirmed, it accepts no new work, cleans up, and
ends as `ForceStopped/TeardownFailed`, as in the paragraph above. The caller of `Relocate`
then receives `Blocked/RelocationFailed`, not the initial blocked reason. If Shutdown interrupted the
relocation, the host doesn't roll back and follows [§14](#14-the-race-between-shutdown-and-relocate).

## 14. The Race Between Shutdown and Relocate

`Shutdown` isn't blocked by an absent target, policy, or capacity. The
action that changes state to stop accepting new application work is called
[admission seal](../00-foundation/02-glossary.en.md#admission-seal). Shutdown first applies an
admission seal to the whole host. It doesn't guarantee stateful workload continuity and
proceeds in this order.

1. Changes the host to `Draining` and closes new application admission and the start of
   new relocation units. The mesh node follows the same seal: it neither starts nor accepts
   a new peer admission (sends no Hello, answers no inbound Hello with Admit) and sends
   already-admitted peers only the `Draining` Update. A
   peer's transport loss, liveness expiry, or send failure after the seal does not move the
   node state back before `Draining`. Automatic discovery polling, which looks for new peers,
   stops with the seal: no new discovery query starts after the seal, and a query in progress
   is cancelled at the Shutdown deadline.
2. Publishes a `Draining` descriptor, excluding it from new selection and placement. Only
   the publication's terminal (success or failure) is awaited; there is no timed wait for
   propagation after publishing.
3. Processes already-accepted handlers, request completions, relocation units, and
   session barriers up to the deadline. This includes requests this host has sent and not yet
   received a result for. A request that hasn't been sent yet doesn't delay the shutdown. A
   relocation attempt accepted as target that is still before a verified cutover ends with this
   seal, per
   [Common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).
4. Doesn't start new object relocation. After following [Cancellation and shutdown §5.1](../01-execution/03-cancellation-and-shutdown.en.md#51-ending-waits-on-an-application-completion-source),
   delivers a `HostShutdown` closing context to every Entry, User, and Instance Spot while Actor
   membership and local instances remain valid. A User or Instance Spot that never became `Ready`
   doesn't receive it ([Spot model §3.4](../03-spot-actor/01-spot-model.en.md#34-the-callback-called-when-a-spot-instance-terminates)).
   Per-Actor closing callbacks aren't called.
5. After Spot callbacks, cleans up local Actor and Spot scope, owner record,
   descriptor, listener, and transport, in order.
6. If finished within the deadline, ends with `Stopped/None`. If not, completes
   [shutdown after the deadline](#shutdown-after-deadline) below and ends with
   `ForceStopped/DeadlineExceeded` or `ForceStopped/TeardownFailed`.

Calling the public API that closes the host (`close()` in Java and Kotlin) without `Shutdown`
doesn't wait for replies to the requests this host has sent and not yet received a result for.
Those requests end with `ShuttingDown`.

Store cleanup uses the single absolute Shutdown deadline. No new Store operation starts
after it expires. At expiry the runtime requests cancellation of in-flight Store calls. A
provider call whose terminal has not been observed by then is handed to that call's
**lifetime keeper**, which holds only the call input, the provider instance reference, and
the state needed to receive a late completion, and references no host, execution context, or
runtime. Before the handoff the framework ends the runtime continuation waiting on the call and
any follow-up Store submission; after it, a late result never runs runtime code. Whether a late
write committed is treated as the uncertain result of
[Location Store §6](02-location-store.en.md#6-cancellation-result-loss-and-errors).
Local teardown does not wait longer because a provider does not respond. After observing local
resource cleanup, the runtime returns `ForceStopped/TeardownFailed` exactly once if it handed
over a call, otherwise `ForceStopped/DeadlineExceeded`. No runtime callback remains after the
return. There is no separate Store cleanup budget.
Records whose deletion was not confirmed may remain and follow owner lease expiry and
the existing conditional release rules in
[Location runtime §11](01-location-runtime.en.md#11-cleaning-up-store-records-when-a-host-shuts-down).

<a id="shutdown-after-deadline"></a>
**`Shutdown` ends only after all running application code has returned.** The deadline isn't an upper
bound on waiting for that code; it's the time at which cancellation is requested. Application code
means handlers, timer and lifecycle callbacks, and worker jobs. This wait has no upper bound. If
application code doesn't return, `Shutdown` doesn't end either, and the process is ended from the
outside. Reporting completion earlier would drop work in progress and hide the fact that some code
doesn't return.

When the deadline expires, the runtime proceeds as follows.

1. It requests cancellation of running application code and ends the waits that the runtime owns under
   [Cancellation and shutdown §5.1](../01-execution/03-cancellation-and-shutdown.en.md#51-ending-waits-on-an-application-completion-source).
   A request that hasn't started yet isn't started and ends with `ShuttingDown`. A one-way message that
   hasn't started isn't run, and its payload and reservation are released. From this point, a new
   Framework call made by application code ends with `ShuttingDown` before it accesses a transport or
   Store. A reply produced by an already-running handler when it returns is sent as usual.
2. If any application code hasn't returned, it puts all of it into one diagnostic record, and records it
   again every 30 seconds while any remains. For each piece
   of code, the record states the object running it (the Spot or Actor ID, or the host if there is
   none), its kind and name, and the time elapsed since it started.
3. For each `Ready` Spot, once all application code of the Spot and its member Actors has returned, it
   calls the closing callback once. A closing callback that started before the deadline isn't called
   again; the runtime waits for it. The deadline passed to the callback has already expired. Code that doesn't return in one Spot doesn't delay the
   callbacks of other Spots. The runtime waits for this callback to return as well.
4. Once all application code and callbacks have returned, it cleans up from step 5 above. This cleanup
   doesn't wait for a peer's response or for transmission to complete. A connection whose peer doesn't
   read is closed and its unsent data is dropped.

Owner lease renewal continues while waiting, so that another host doesn't create an object whose work
is still running. It's the only exception to the rule that no new Store operation starts after the
deadline. The reads and confirmation records required by the renewal procedure are included. Renewal
stops when the cleanup in item 4 starts. If the lease is lost meanwhile, objects are discarded under
[Location runtime §5.1](01-location-runtime.en.md) and the closing callbacks of those Spots aren't newly
called. The runtime keeps waiting for application code that has already started.

Resources used by the prepared final consumer in
[Submit and Completion §9](../01-execution/01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget)
are released after the consumer has finished processing. Even during forced shutdown, processing is
completed or cancelled and cleaned up, and resources are released only after confirming that no further access can occur.

When a listener and transport are cleaned up, already-accepted transport callbacks and
in-flight read/write operations are completed or cancelled first. In particular,
TLS/WebSocket resources and a per-connection write queue aren't destroyed until
cancellation completion has been observed on the owning transport execution context. A
late callback accessing a destroyed resource or turning an accepted operation terminal
twice isn't a valid shutdown.

| Operation confirmed first | Handling |
|---|---|
| `Shutdown`'s admission seal | Returns any capacity secured on the target (a whole `SpotWide` User Spot move), and ends a pending Relocate call with `Blocked/ShutdownRequested`. |
| `Relocating` publication | Only confirms the current unit to a terminal state and doesn't start the rest. Preserves published authority; the waiter gets `Blocked/ShutdownRequested`. |

`Shutdown` in `Relocated` only cleans up accepted work and infrastructure. Calling it
directly from `Serving` doesn't move objects.

While `Relocated`, the source retains Message Follow routes (except units with no route under
[Location runtime §10](01-location-runtime.en.md#10-when-a-store-response-isnt-received)'s chained-move exception) and the descriptors, peer
connections, and listeners required to forward sends and requests that still arrive at
the old address, and also keeps each unit's cutover retransmission copy until its
authority settlement and retransmission-copy cleanup end (common relocation §4.4). A deployment that needs the full configured
`MessageFollowDuration` calls `Shutdown` after that period. Calling `Shutdown` earlier
removes the remaining Message Follow routes and retransmission copies with the source
transport.

For a relocation operation it started, the source runtime publishes `SafeToShutdown` —
the observation value saying it's safe to shut down — into its own runtime status after
every unit has reached the moment its Message Follow route may be removed (S4, §8) and
every unit's authority settlement and retransmission-copy cleanup have ended. Both conditions are events happening
on the source, so no other node's clock is needed for this judgment. The value is not a
completion ACK sent by the target or anyone else — the source publishes it and other
parties observe it; the specific status surface is owned by
[Runtime monitoring](../06-observability/01-runtime-monitoring.en.md). A deployment
orchestrator can confirm it via status queries and observation of changes before calling
`Shutdown`. Calling `Shutdown` before publication is also allowed, but as the first
paragraph of this section says, the remaining Message Follow routes and retransmission
copies disappear with it — a request from a sender that still caches the previous route
can end with `Unavailable`.

Descriptor publication and owner lease renewal continue during `Draining`. To avoid losing owner
eligibility before already-accepted requests, relocation, and session route changes
finish, lease use ends only after all work finishes. The cleanup order is as follows.

Information a fanout publisher publishes to the Store — its endpoint, identity, and run
generation — is called a
[fanout publisher descriptor](../00-foundation/02-glossary.en.md#fanout-publisher-descriptor).

1. While keeping Actor membership and local instances, finishes the Spot closing
   callback and cleans up local scope.
2. Only the source holding current authority changes or removes owner and relocation
   target records to the next state.
3. Releases the MeshNode, ClientServer server, and fanout publisher descriptor and
   owner lease.
4. Closes peer connections, listeners, executors, and binding transport. The time a RouteMesh socket waits for
   its remaining messages when it closes is defined by
   [Transport liveness §7](../02-channel-transport/05-transport-liveness.en.md#mesh-close-linger).

A language supporting standard cooperative cancellation passes a cleanup cancellation
signal representing the remaining deadline to the Spot closing callback. An
already-accepted handler's token isn't reused. A callback exception is
`ForceStopped/TeardownFailed`; deadline expiry is `ForceStopped/DeadlineExceeded`. A relocation unit whose authority is still
unsettled at the stop deadline isn't treated as an expired owner lease. The unit is recorded as a relocation failure, no
expired-owner cleanup runs for it (such as failing its pending backlog at once), and its Store authority isn't changed. The
unit's next owner lookup decides the outcome from the Store authority. No completion is delivered
to the source Actor that started that unit's Join, because the target may already have settled the result of the same
`OperationId` ([Spot and Actor membership §4](../03-spot-actor/05-spot-actor-membership.en.md#4-actor-join-and-commit-order)). After the stop deadline, the Store isn't called or retried
again for that unit. The deadline is judged with the monotonic clock when a Store call is accepted ([Drain deadline](../00-foundation/02-glossary.en.md)). A call accepted before the deadline may enter the provider just after it; that isn't a second call, and a late result of that call doesn't change the unit's terminal result (a relocation failure) or deliver a completion to the source Actor. No new call is accepted after the deadline. The runtime creates one diagnostic record carrying that unit, the `OperationId` of the Join waiting on it if there is one, and the reason (authority unsettled at the stop deadline). **The host releases its telemetry lease only after handing every diagnostic record of terminal results decided at the stop deadline to the diagnostic delivery worker**: the order is settle the terminal result, hand over its diagnostic record, then release the telemetry lease, and a forced stop doesn't release the lease before settlement cancellation (dropping a stopping host's records under [Observability §1](../06-observability/README.en.md) applies only to records created after the lease is released). A `Draining` source starts `Preserve` for an accepted
relocation no later than the stop deadline minus the time of one management request (or at the Restore deadline if that's
earlier). It may start earlier (for example, as soon as shutdown is requested).
Callback execution isn't guaranteed on hardware failure or `SIGKILL`. It doesn't
guarantee that a different runtime automatically takes over an interrupted relocation or
cleanup.

## 15. Admission per State

The way the Framework picks one Server candidate among several under the same
ChannelName is called [select-one](../00-foundation/02-glossary.en.md#select-one). A call where the
caller directly specifies a node RID is [Node direct](../00-foundation/02-glossary.en.md#node-direct).
A feature that sends a message to several Spots participating in the same Channel is
[Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast).

The path from the source runtime to the current owner is called an
[owner route](../00-foundation/02-glossary.en.md#owner-route).

| Public feature | `Relocating` | `Relocated` | `Draining` |
|---|---|---|---|
| ChannelName select-one | Excluded from new selection, but existing direct owner routes are kept. | Excluded from new selection; infrastructure connections are kept. | Closes new admission; only already-submitted operations process to a terminal state. |
| Logical Multicast | Excluded from the new target snapshot; already-accepted submissions are kept. | Excluded from the new target snapshot. | Closes new admission; only already-accepted submissions are processed. |
| Node direct application request | An existing owner's requests are accepted until unit seal. | No local stateful owner, so new requests aren't accepted. | New requests end with a shutdown result. |
| Node direct infrastructure control | Keeps accepting relocation, completion, binding, and recovery control. | Keeps accepting monitoring and shutdown control. | Only accepts the control needed for the termination barrier, up to the deadline. |
| Spot/Actor direct | Keeps processing payload and timers until unit seal. | No local stateful owner, so new payload isn't accepted. | Rejects new payload; only already-accepted turns are processed. |
| Spot/Actor create, Join, and `LeaveActor` | Rejects new owner and membership admission. The error is `Unavailable` (§7). | Keeps the same rejection. | Rejects new admission. The error is `ShuttingDown`. |
| Instance Spot placement | Excluded from new target claims; existing direct routes are kept until seal. | Excluded from new target claims. | Only activations accepted before seal are processed to a terminal state. |
| STREAM | Excluded from new binding; existing sessions are handled via unit barrier. | Excluded from new binding; infrastructure connection is kept. | Doesn't accept new sessions; only pending reply and binding barrier are processed. |
| ClientServer server | Excluded from new selection; accepted handlers and reply routes are kept. | Service connection is kept but excluded from new selection. | Closes handler admission; only accepted requests' reply routes are kept. |
| Classic fanout publisher | Doesn't create new automatic subscriber connections; processes accepted events. | Infrastructure is kept but new publish admission isn't accepted. | Closes publish admission; only accepted events are processed. |

<a id="outgoing-calls-while-draining"></a>
**The table above covers the work a host receives. An application call that leaves a `Draining` host is submitted under
the usual rules, but it doesn't wait for a peer to become ready.** Where the usual rules would have it wait for a peer it can be
sent to, or for a connection to that peer, it ends with `ShuttingDown`. A call that is already waiting that way when
`Draining` starts ends the same way. Shutdown waits for accepted handlers to finish, so a handler waiting for a peer that
never comes would hold it until the stop deadline. A publish follows the table above.

- When the peer is ready and only room to send is missing, the call waits as
  [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification) and
  [§7](../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout) define. Results that
  don't wait under the usual rules, such as `NotFound` and `Unavailable`, don't change.
- A ClientServer call is submitted first. When Core returns a wait token, the connections and weights the Framework has
  observed tell the two cases apart: if no connected Server has a weight above 0, the peer isn't ready. If that
  observation changes while the call waits, the cases are told apart again.
- A call that waits after it was submitted is ended by withdrawing its transmission with the
  [binding's cancellation](../../../../../../../bindings/doc/spec/async-execution-model.en.md#6-caller-wait-cancellation). If a resubmission
  already in progress when the withdrawal starts is accepted, a send completes normally because it has been sent, and a
  request ends with `ShuttingDown` without waiting for the reply. If that resubmission fails with an error, the call ends
  with that error.

An already-accepted request only ends once, via reply, error, timeout, or shutdown. Even
while an application callback waits, infrastructure execution keeps proceeding with
request completion, peer lifecycle, recovery, and session binding. An observer or
monitoring callback doesn't own a claim that blocks maintenance.

## 16. Observability Information

State and relocation result changes are observed via
`zlink.runtime.host.relocation_changed`; shutdown result changes via
`zlink.runtime.host.termination_changed`. A terminal status isn't overwritten by an
intermediate status; the observer's terminal retention bound and discard rule are owned by
[runtime monitoring §7.2](../06-observability/01-runtime-monitoring.en.md#72-coalescing). Relocation events and a limited set of diagnostic states include mode and
effective target version. Version isn't added as a metric label.

Host state and terminal results are checked in host status and structured logs. When
aggregation is needed, host state, relocation mode/outcome/reason, and shutdown
outcome/reason are recorded on the instruments defined by
[Runtime metrics](../06-observability/02-runtime-metrics.en.md). Object relocation
instruments and host-wide operation instruments use different names.

The point definitions and measuring parties for the per-unit points S0–S4 and the three
interval metrics (source stop S0→S1, target resume S2→S3, route convergence S1→S4) are
fixed by §8. The status surface of the `SafeToShutdown` observation value (§14) is owned
by [Runtime monitoring](../06-observability/01-runtime-monitoring.en.md); the
interval-metric instruments and the `cutover_timeout` counter, which counts cutover-wait
Warnings, are owned by
[Runtime metrics](../06-observability/02-runtime-metrics.en.md).

The global string address for finding a Spot system-wide is called a
[Spot ID](../00-foundation/02-glossary.en.md#spot-id). Metric labels don't include Actor ID, Spot ID,
node RID, endpoint, session ID, or relocation ID. Individual blockers and relocation
states are checked via count-limited diagnostic queries and traces. Telemetry provider
failure doesn't block operation progress. The full observability contract is owned by
[Runtime monitoring](../06-observability/01-runtime-monitoring.en.md) and
[Runtime metrics](../06-observability/02-runtime-metrics.en.md).

## 17. Implementation and Contract-Test Verification Requirements

The following is confirmed using only the public surface (`Relocate`/`Shutdown`'s
options and return values, the return values of destroy and `Close`, the completion of a Join, the result of
`LeaveActor` and the number of `OnLeaveActor` calls, host status/observe stream, Location Store record lookup, metrics/events). Verification of one unit's handoff mechanics is owned by
[Complete Actor And Spot Relocation Flow
§13](04-relocation-flow.en.md#13-implementation-and-contract-test-verification-requirements);
this section covers only items observable at the host level. Each item maps to one test.

**Mode and target selection**

- Planned maintenance selects only the same version, and rolling update selects only
  the requested higher version.
- Version applies before capacity and weight, and excludes the same wave.
- The Framework proceeds only once that Core peer is `Ready` on every Mesh. If there's no
  target, it waits and blocks on manual topology.

**Lifecycle and concurrency**

- A blocked preflight keeps `Serving`; success becomes `Relocated` with infrastructure
  kept.
- `Shutdown` is called separately, with a default deadline of 30 seconds.
- Caller cancellation ends only the waiter, and doesn't change admission in an invalid
  runtime state.
- Relocations with the same option share one operation, as do concurrent shutdowns.
- A different relocation option ends with `OperationInProgress`; shutdown during
  relocation ends with `ShutdownRequested`; repeated calls return the same terminal
  result.

**Inventory and batches**

- Entry Spot Actors, `PerActor` shells and member Actors, `SpotWide` aggregates,
  Instance Spots, and standalone Actors each appear exactly once, while the Entry Spot
  instance is excluded.
- The `PerActor` shell, Actor, and aggregate batch order and its dependencies are kept,
  and only independent units in the same batch start concurrently.
- No relocation-specific cap on unit count, participant count, or relay record count is
  required. Reaching the in-flight payload budget appears only as waiting before the
  seal, and doesn't fail a unit that already started.
- While a unit of an earlier batch is still in progress, a destroy of an Entry Spot Actor of a later batch, or a `Close` of
  a `SpotWide` User Spot without members or of an Instance Spot, that returns `true` creates no such object on the target.
  Moving every other unit gives `Relocated/None`.
- When `Relocate` is called with an object to move and no target, creates, Joins, and `LeaveActor` calls started on this host
  and new STREAM sessions are accepted as usual during the wait. When a target then becomes ready with enough time
  left to finish the move and nothing else fails, the call ends with `Relocated/None`.
- With no create, Join, or `LeaveActor` in progress, destroying or closing the last object while waiting for a target ends with `Relocated/None` without waiting for the
  deadline.
- When the host loses its execution right during the move, an Actor or Spot not yet committed on a target is discarded, and
  nothing else fails, the call ends with `Blocked/RelocationFailed` no matter which step of the move the discard
  overlaps. If the owner lease was lost, the host is in `Error`. If the lease wasn't lost and no unit committed on a target,
  the host returns to `Serving` and can create new objects; if a unit already committed, it is in `Error`. The result is the
  same whether this host cleaned up the discarded object's authority or the authority was already `Missing`.
- After that discard, if the owner lease is lost while the remaining units are being settled, the host is in `Error` even when
  no unit committed.
- While `Capture` runs for an Actor or a Spot that preserves its state, a destroy or `Close` called on the owner node ends
  with `Unavailable`. When the move then succeeds, the object is on the target.
- While the host is `Relocating` and the source is the owner of a User Spot and its member Actors A and B, make the following
  three requests: before the aggregate is sealed for `SpotWide`, and before A and B are each sealed for `PerActor`. All three end
  with `Unavailable` and `OnLeaveActor` is not called.
  - `LeaveActor` on A
  - A Join by B to a Spot on another node
  - A Join to this User Spot by Actor C, which another node owns

  When the call then ends with `Relocated/None`, A and B are on the target with their original membership and C stays on its
  original node.
- When the host is `Relocating` or `Relocated`, calling `Create` or `GetOrCreate` for an Actor or User Spot on it ends with
  `Unavailable`. The call runs no factory, and with a new ID there is no authority record for that ID after it ends. `GetOrCreate` with an ID that already exists ends the
  same way. When the host is `Draining`, the call ends with `ShuttingDown`.
- In any of these three states, a creation called on another node with a new ID does not run a factory on this host.
- When `Relocate` is called while a create, Join, or `LeaveActor` accepted before acceptance was closed is in progress, the host
  does not become `Relocating` until it reaches a terminal state. When the call then ends with `Relocated/None`, each Actor
  the source owned when the inventory was fixed is relocated once with its final membership, and an Actor that joined a Spot on
  another node before that stays on that node.

**SpotWide/PerActor handoff**

- A `SpotWide` User Spot aggregate commits at once and moves queue, timer, and pending
  tick together.
- The target dispatcher registers the Spot and every member Actor in the same
  relocation temporary queue group while preserving each record's actual target.
- After every Restore and aggregate commit, the target moves saved work, pre-boundary relay,
  and remaining temporary work into the real queues in order, switches to the regular route,
  then completes `OnRelocationReadyCompleted` and opens dispatch. No participant's application
  work runs before that switch.
- A Message Follow route is removed after `MessageFollowDuration` independently of
  command 44 application. An Instance Spot isn't secretly re-created.
- Entry Spot and `PerActor` User Spot move only Actors independently and don't call a
  Spot adapter or membership callback.
- After the Spot authority transition, `ToSpot`/Create/Join use the target, and
  `ToActor` uses each Actor's current owner.
- Spot and Actor relocation temporary queues are registered independently. The order of
  transferred existing work, temporary work, and direct work after the transition is
  preserved, and resending the same relocation request doesn't create the temporary queue
  and Restore twice.

**Interruption budget and pacing**

- For each Actor, Instance Spot, `SpotWide` User Spot, and `PerActor` Spot direct message,
  measure a source-local 1 second from when the source blocks new work through
  the one-way cutover submit's success or failure terminal.
- Don't create a target processing-start ACK, and don't treat exceeding this as a failure,
  rollback, or retry condition.
- After the host deadline, don't start a new unit, and process an already-started unit
  to a safe terminal state.
- When the in-flight payload budget is full, a new unit waits before the source
  admission seal, and the waiting Actor/Spot keeps processing messages meanwhile. The
  coordinator doesn't set a separate cap on concurrent unit count.
- Reconnection retransmission, partial-staging replacement, and copy cleanup follow
  [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover).

**Metrics and SafeToShutdown**

- Source stop time (S0→S1), target resume time (S2→S3), and route convergence time
  (S1→S4) are measured on the clock of the node where each point happens, and no metric
  directly subtracts timestamps of different nodes.
- `SafeToShutdown` isn't published before every unit reaches S4 and every unit's
  authority settlement and retransmission-copy cleanup end, and neither judgment uses another node's clock.
- `Shutdown` before publication is also allowed, and its result matches §14's route and
  copy cleanup.

**Failure and cleanup**

- The target discards staged work after explicit abort before relay-ready or a winning
  source `Preserve` fence under [common relocation §4.4](04-relocation-flow.en.md#44-ordered-relay-and-one-way-cutover). The source resumes its retained work after that fence.
- A request's terminal result isn't duplicated across two runtimes.
- If the same target runtime fails after owner commit, it doesn't roll back to the
  source or automatically pick a different target.
- Returns the specific `Blocked` reason, completes the terminal result exactly once, and
  performs bounded teardown if descriptor rollback can't be confirmed. Automatic
  relocation resumption after process termination isn't a verification target.
- Lease keeps renewing until the barrier finishes, and an accepted request completes
  exactly once.
- When a handler returns late despite the cancellation request, `Shutdown` doesn't end at the deadline. After the
  handler returns, the runtime calls that Spot's closing callback and returns `ForceStopped/DeadlineExceeded`. Meanwhile,
  the closing callbacks of other Spots are called, a new Framework call made by that handler ends with `ShuttingDown`,
  the owner lease is kept, and all code that hasn't returned appears in one diagnostic record.
- When a connection has a peer that doesn't read, cleanup after all application code has returned ends without waiting
  for that peer.
- Callback failure is classified with a defined reason, and state, outcome, reason,
  event, and metric match the wire values.
- Topology cleanup doesn't change a different authority.

---

[Location·Relocation Topic Table Of Contents](README.en.md) · [Spec Table Of Contents](../README.en.md) · [Previous: 04. Complete Actor And Spot Relocation Flow](04-relocation-flow.en.md) · [Next: 06. Failure Handling And Failover Scope](06-failure-failover-policy.en.md)

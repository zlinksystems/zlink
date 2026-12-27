---
title: "Runtime Metrics and Aggregation Rules"
---

# Runtime Metrics and Aggregation Rules

[Observability topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 01. Runtime Status Query And Operational Diagnostics](01-runtime-monitoring.en.md) · [Next: 03. Message Flow Tracing](03-message-flow-tracing.en.md)

> Defines the name, kind, unit, and label of the metrics that aggregate
> throughput, wait, failure, and current counts over time. The ownership
> boundary with other documents in this topic follows the
> [Observability responsibility map](README.en.md).

## 1. Metric Contract Overview

Defines the name, kind, unit, and label of the metrics that aggregate the
framework's throughput, wait, failure, and current counts. Since every
language records values under the same contract, a single dashboard and
alert rule set can be shared.

The full current state of the runtime and topology is owned by
[Runtime Status Query And Operational Diagnostics](01-runtime-monitoring.en.md);
the progress record of one message is owned by
[Message Flow Tracing](03-message-flow-tracing.en.md); individual host
operation results are owned by
[Host Relocation And Shutdown](../05-location-relocation/05-host-relocation-flow.en.md). See the
[topic README](README.en.md) for the complete ownership map.

| Party | Responsibility |
|---|---|
| Application | Configures the standard metric provider and builds dashboards and alerts from collected values. |
| Framework | Records values under this document's name/kind/unit/label and doesn't change message processing order. |
| Provider | Decides collection interval, histogram bucket, aggregation, exporter, and backend. |

The value space of a label must not grow in proportion to application
object or message count. Exporter, registry, storage, histogram bucket,
and backend aren't part of the framework's public contract.

## 2. Naming and Aggregation Rules

In the metric tables, `counter` monotonically increases occurrence count or
a cumulative amount, `updown` records the delta when a current count goes
up or down, `observable` reads the current value at the moment the
provider collects, and `histogram` records a per-operation measured value
as a distribution.

- **Instrument names use the format `zlink.<surface>.<name>`, lowercase
  dotted ASCII.** Name, label key, and allowed label value are
  byte-identical across every language — so a single dashboard/alert rule
  set can be reused regardless of language.
- Time histograms use seconds (`s`); byte sizes use `By`; everything else
  uses a count unit wrapped in braces.
- **Provider failure doesn't change application callback, reply, new-work
  acceptance, or host lifecycle results.**

### 2.1 When Metrics Are Recorded

When the application turns on collection for an instrument through a standard metric provider or
listener, the framework records to that instrument every time an event defined by this document
happens. Instruments that represent a current value supply that value when the provider reads them.

- **Recording does not require raising the log level.** The logger's level and the message-flow
  diagnostics level and sampling settings cannot turn metric recording off. Metrics and logs are
  separate observation axes, and turning logs on changes the behavior and performance of the thing
  being measured. The relationship with message-flow diagnostics is owned by
  [Message Flow Tracing §4](03-message-flow-tracing.en.md#4-how-the-application-sets-the-recording-scope--level-and-sampling).
- **No separate status query or change subscription is needed.** If seeing one instrument required
  turning on another observation path, that instrument could not be collected on its own.

"Turning on collection" here means **the provider is configured to collect that instrument**. It has
nothing to do with how many subscribers a status stream has, how many users are querying a backend,
or whether a log sink is attached.

How an implementation detects that collection is on is left to the language's standard meter,
registry, or provider. When no API exposes it, the implementation may record to the standard
instrument and let the provider collect or discard the measurement. The common framework API does not
count subscribers or add a metric-only on/off switch. How often values are read, and how they are
aggregated and exported, belong to the provider under §1 and §11.

**Records produced by closing happen before close completes.** Instrument records that a runtime, host, or
connection close or shutdown produces (for example `zlink.stream.connections.closed`, `zlink.host.shutdown.*`,
and the `shutdown` outcome of requests ended by the shutdown) are handed to the instrument before that close or
shutdown completes (the completion signal the caller waits on). A caller that has received completion does not
wait again for that close's records, and records of an earlier runtime do not mix into observations of another
runtime started afterwards in the same process. This is the same rule as the diagnostic-record order of host
stop ([Host relocation and shutdown](../05-location-relocation/05-host-relocation-flow.en.md)).

### 2.2 Which Instruments Must Exist

**Each language provides every instrument whose conditions in this document apply.** While collection
is on, a defined event is recorded when it happens, and an instrument representing a current value
supplies that value when read.

- **Registering an instrument is not enough.** A registered name that records nothing when the event
  happens leaves operators with the same view as if the event never occurred.
- **If an event cannot structurally happen in a language**, that difference and its reason belong in
  that language's interface document. **Not having implemented it yet is not this exception.** Writing
  an implementation status as a contract difference makes the next reader treat it as permitted.

Which events are counted and what is excluded belongs to each metric's own section.

### 2.3 What May Be Skipped While Collection Is Off

Calculations and recording needed only by an instrument that is off may be skipped.

- **There is no obligation to recover counter increments or histogram samples from the interval while
  it was off.** If the start time a histogram needs was not recorded, that interval need not be
  measured afterward.
- **How long already-collected values are retained, and how much a new reader receives**, follows the
  way the provider aggregates and keeps them.

**This skipping does not touch values the runtime maintains for another contract.** The current-epoch
counters and cumulative values defined in §3, and the current value each instrument represents, stay
as they are regardless of whether collection is on. Turning collection on or off is not a Reset of the
measurement epoch.

- **The same increment is never counted twice.** An implementation may send counter increments or let
  a maintained cumulative value be read, matching the standard provider's representation — but it must
  not mix the two so that one event is counted twice.
- **A current value or an epoch cumulative value is not discarded as "an ordinary event from an
  interval while collection was off."**

The cost of a disabled path, reading bounded aggregates, recording order, and provider failure belong
to §11. **Turning metrics on does not change message processing, routing, or completion conditions.**

## 3. Host Core HWM and Application Job Queue

The following instance-aggregate instruments read the Core runtime snapshot
and [application job queue](../00-foundation/02-glossary.en.md#application-job-queue)
accounting. The application job queue is the shared permit resource a
framework host instance holds until an application callback starts. They
don't walk queues or handlers to collect metrics.

| Instrument | Kind | Unit | Label | Meaning |
|---|---|---|---|---|
| `zlink.host.core_hwm.effective_budget` | observable | `By` | none | Effective budget Core fixed at startup. |
| `zlink.host.core_hwm.applied` | observable | `By` | none | Sum of ordinary directional queue HWMs, excluding completion. |
| `zlink.host.core_hwm.accounted` | observable | `By` | `state` | Core current or epoch-peak accounted bytes, including DEALER-ROUTER reply bytes. |
| `zlink.host.core_hwm.completion_accounted` | observable | `By` | `state` | Current or epoch-peak accounted bytes on the ROUTER-ROUTER [Completion connection](../00-foundation/02-glossary.en.md#completion-connection). Excludes DEALER-ROUTER reply bytes. |
| `zlink.host.core_hwm.blocked_ratio` | observable | `{ppm}` | none | Blocked ratio from the Core snapshot. |
| `zlink.host.application_job_queue.limit` | observable | `{job}` | none | Effective maximum fixed at startup. The `PAUSED` and `RUNNING` boundaries are calculated from it; `queued` and `in_use` can exceed it. |
| `zlink.host.application_job_queue.jobs` | observable | `{job}` | `state` | Aggregate by `reserved|queued|in_use|peak`. `queued` is all jobs that wait for a handler to start. `reserved` is the permits that STREAM, PUB/SUB, and Classic fanout secured in advance. The permits of RouteMesh, ClientServer, and jobs created on the same host are not limited by number, so they are not counted. `in_use` is the sum of `queued` and `reserved`, and `peak` is the highest `in_use`. `in_use` equals the [combined number](../01-execution/04-application-job-queue-and-backpressure.en.md#job-memory) used to stop receiving plus the number of waiting jobs from other sources. `queued` decides the pressure state. |
| `zlink.host.application_job_queue.capacity_waiters` | observable | `{waiter}` | none | Waiters that currently wait for a permit because of the [limit on job memory or on the combined number](../01-execution/04-application-job-queue-and-backpressure.en.md#job-memory). |
| `zlink.host.application_job_queue.capacity_waits` | counter | `{wait}` | none | Capacity waits in the current epoch. |
| `zlink.host.application_job_queue.capacity_wait_duration` | counter | `s` | none | Cumulative capacity-wait duration in the current epoch. |
| `zlink.host.application_job_queue.pressure_state` | observable | `{state}` | `state` | Observes exactly one current `running` or `paused` series with value `1`. |
| `zlink.host.application_job_queue.pressure_transitions` | counter | `{transition}` | `state` | Transitions into the labeled `running` or `paused` state in the current epoch. |
| `zlink.host.application_job_queue.pause_duration` | observable | `s` | `state` | Pause time selected by `current` or `cumulative`. |
| `zlink.host.application_job_queue.flow_state_config_failures` | counter | `{failure}` | none | Failures to apply an absolute Core flow state in the current epoch. |
| `zlink.host.authentication_admission.in_flight` | observable | `{request}` | none | Authentication requests accepted by [authentication admission](../04-session/03-authentication-admission.en.md) and still in flight. |
| `zlink.host.authentication_admission.rejections` | counter | `{request}` | none | Requests rejected by authentication admission in the current epoch. |

**Reset preserves current gauges, including pressure state and current
pause duration, rebases peak to current, and clears epoch counters and
cumulative values, including transitions, cumulative pause duration, and
configuration failures.** If the queue is already `paused` at reset time,
cumulative pause duration starts accumulating again from that point, which
becomes the start of the new epoch. The Host status capacity fields in
[Runtime Monitoring §4](01-runtime-monitoring.en.md#4-the-capacity-fields-of-host-status)
observe this measurement-epoch concept as-is at query time, and this
document owns the meaning of epoch and Reset.

**Always-on metrics don't timestamp every job or create a per-job
queue-wait histogram.** The following aren't used as labels: the name
identifying a physical connection group,
[`MeshName`](../00-foundation/02-glossary.en.md#meshname); the name identifying a
Channel, [`ChannelName`](../00-foundation/02-glossary.en.md#channelname); Actor ID; the
global logical address of a [Spot](../00-foundation/02-glossary.en.md#spot),
[Spot ID](../00-foundation/02-glossary.en.md#spot-id); session ID; RID; endpoint; packet
name; and owner.

## 4. Peer and Channel

The runtime unit that provides peer connections and Channel messaging
within one process is called a [MeshNode](../00-foundation/02-glossary.en.md#meshnode).
The logical runtime where multiple MeshNodes share the same messaging
rules is called a [RouteMesh](../00-foundation/02-glossary.en.md#routemesh).
RouteMesh registers under a MeshName, and Channel registers under a
ChannelName, both at startup. The framework's selection of one member that
satisfies the condition is called
[select-one](../00-foundation/02-glossary.en.md#select-one).

Only a peer or member in the [Ready state](../00-foundation/02-glossary.en.md#ready) —
satisfying every per-feature serving condition — is included in a ready
instrument. The
[MeshNode descriptor](../00-foundation/02-glossary.en.md#meshnode-descriptor) a remote
MeshNode publishes to announce its identity, endpoint, Channel
participation info, and state is the basis for configured-peer
aggregation.

| Instrument | Kind | Unit | Label | Meaning |
|---|---|---|---|---|
| `zlink.mesh_node.peers.configured` | observable | `{peer}` | `mesh_name`, `source` | Provides the number of peers currently present in the descriptor. |
| `zlink.mesh_node.peers.connected` | observable | `{peer}` | `mesh_name`, `source` | Provides the number of peers currently transport-connected. |
| `zlink.mesh_node.peers.ready` | observable | `{peer}` | `mesh_name`, `source` | Provides the number of peers that passed the new-work-acceptance condition and handler readiness. |
| `zlink.mesh_node.channels.ready_members` | observable | `{member}` | `mesh_name`, `channel_name` | Provides the number of members usable for select-one. |
| `zlink.mesh_node.channel.selection_failures` | counter | `{failure}` | `mesh_name`, `channel_name`, `reason` | Accumulates the count of times an operation couldn't start because no member was available for select-one. |
| `zlink.mesh_node.requests.inflight` | updown | `{request}` | `mesh_name`, `surface` | Provides the number of requests currently waiting for a reply. |
| `zlink.mesh_node.request.duration` | histogram | `s` | `mesh_name`, `surface`, `outcome` | Records the request time from submit to terminal completion. |
| `zlink.mesh_node.request.timeouts` | counter | `{request}` | `mesh_name`, `surface` | Accumulates the count of request timeouts. |

| Label | Value |
|---|---|
| `source` | `manual`, `location_store`, `manual_and_location_store` |
| Selection failure `reason` | `no_member`, `not_ready`, `draining` |
| `surface` | `node`, `channel`, `spot`, `instance_spot`, `actor` |
| Request `outcome` | `completed`, `timed_out`, `cancelled`, `shutdown`, `failed` |

Request `outcome` records the single terminal result of a request. A request that receives a success
reply is `completed`, one whose deadline passes is `timed_out`, one the caller cancels is `cancelled`,
one ended by runtime shutdown is `shutdown`, and every other terminal failure (error reply, missing
target, transport failure, and so on) is `failed`. `zlink.mesh_node.request.timeouts` counts only the
requests that end with `outcome=timed_out`.

## 5. One-Way Message Drop

A call that doesn't build a reply and separates send completion from
remote handler completion is called
[one-way](../00-foundation/02-glossary.en.md#submitted). **This section only records a
count when the framework can confirm the cause of failing to deliver to
the remote handler.** `message_kind` is an allowed value of
[message kind](../00-foundation/02-glossary.en.md#message-kind), distinguishing call
kinds like send/request/publish within the handler namespace.

| Instrument | Kind | Unit | Label | Meaning |
|---|---|---|---|---|
| `zlink.mesh_node.messages.dropped` | counter | `{message}` | `mesh_name`, `surface`, `message_kind`, `reason` | Accumulates the count of one-way drops whose cause the framework confirmed. |

Message drop `reason` is
`no_handler|decode_error|backpressure|stale_target|shutdown`. Here
`backpressure` means the [state](../00-foundation/02-glossary.en.md#backpressured) in which
the send path or queue's capacity is temporarily insufficient.

[Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast), which fixes a
Spot member list and sends to every target, and
[classic fanout](../00-foundation/02-glossary.en.md#classic-fanout) publish, which sends
events via a separate PUB/SUB connection, are excluded. No per-target
metric is created either.

## 6. Object Count, Capacity, and Relocation Instruments

This section aggregates the current count and capacity of Spots and the
Actors processing application messages within them, plus relocation and
STREAM connection instruments. The connection unit in which one client and
server share a byte stream is a
[STREAM session](../00-foundation/02-glossary.en.md#stream-session).

The method used to continue running an Actor or Spot on a different node by
re-creating application state or storing and restoring it is called a
[relocation policy](../00-foundation/02-glossary.en.md#relocation-policy). The MeshNode
that actually runs an Actor/Spot and manages its application queue is
called the [owner](../00-foundation/02-glossary.en.md#owner). Capacity aggregation uses
the confirmed value from the
[Location Store](../00-foundation/02-glossary.en.md#location-store), which holds the
reference record used to determine the current owner and location.

**`zlink.spot.count` and `zlink.actor.count` count the Spots and Actors this
MeshNode is currently running, while `zlink.object.capacity.*` and
`zlink.spot.type.capacity.*` read the population the Location Store
confirmed.** These two instruments have different aggregation boundaries
and don't substitute for each other — their values can differ.

**The capacity instruments read, for each local MeshNode, the one capacity record value last
confirmed in the Location Store.** Active and reserved are the active and pending counts of that
MeshNode's capacity record ([Location runtime §6.1](../05-location-relocation/01-location-runtime.en.md#61-read-and-cas)),
and limit is the limit of the descriptor registered for that MeshNode. The value changes when a Store
request that reads or changes the capacity record succeeds, and when the descriptor polling of
[Location runtime §4](../05-location-relocation/01-location-runtime.en.md#4-finding-running-nodes-and-their-capabilities)
reads the local capacity record once per cycle. Observable collection and application requests do not
read the Store for these instruments. The instruments are not observed before the first confirmation,
and a failed read keeps the last confirmed value.

[Spot kind](../00-foundation/02-glossary.en.md#spot-kind), representing the Spot's kind,
and [stable type](../00-foundation/02-glossary.en.md#stable-type), the type identity
that doesn't change after startup registration, are only used in labels
as registered values. A Spot the framework can create on the first call
using its ID is called an
[Instance Spot](../00-foundation/02-glossary.en.md#entry-user-instance-spot).

| Instrument | Kind | Unit | Label | Meaning |
|---|---|---|---|---|
| `zlink.spot.count` | updown | `{spot}` | `mesh_name`, `spot_kind` | Provides the current Spot count. |
| `zlink.actor.count` | updown | `{actor}` | `mesh_name` | Provides the current Actor count. |
| `zlink.object.capacity.active` | observable | `{object}` | `mesh_name`, `capacity_scope` | Provides the active population count the Location Store confirmed. |
| `zlink.object.capacity.reserved` | observable | `{object}` | `mesh_name`, `capacity_scope` | Provides the population count a Location Store reservation secured. |
| `zlink.object.capacity.limit` | observable | `{object}` | `mesh_name`, `capacity_scope` | Provides the overall Actor or overall Spot limit; `0` means no limit. |
| `zlink.spot.type.capacity.active` | observable | `{spot}` | `mesh_name`, `spot_kind`, `stable_type` | Provides the active count of the registered Spot type. |
| `zlink.spot.type.capacity.reserved` | observable | `{spot}` | `mesh_name`, `spot_kind`, `stable_type` | Provides the reserved count of the registered Spot type. |
| `zlink.spot.type.capacity.limit` | observable | `{spot}` | `mesh_name`, `spot_kind`, `stable_type` | Provides the registered Spot type's limit; `0` means no separate limit. |
| `zlink.object.activation.active` | observable | `{activation}` | `mesh_name` | Provides the count currently running factory and initialization. |
| `zlink.object.activation.limit` | observable | `{activation}` | `mesh_name` | Provides the activation concurrency limit applied separately from population capacity. |
| `zlink.relocation.started` | counter | `{relocation}` | `mesh_name`, `object_kind`, `policy` | Accumulates the count of Actor/Instance Spot relocations started. |
| `zlink.relocation.completed` | counter | `{relocation}` | `mesh_name`, `object_kind`, `policy`, `outcome` | Accumulates relocation terminal results. |
| `zlink.relocation.duration` | histogram | `s` | `mesh_name`, `object_kind`, `policy`, `outcome` | Records the time from prepare to the terminal phase. |
| `zlink.relocation.bytes` | histogram | `By` | `mesh_name`, `object_kind`, `policy` | Records the size of the unchangeable relocation envelope. |
| `zlink.stream.connections.active` | updown | `{connection}` | `transport` | Provides the current STREAM session count. |
| `zlink.stream.connections.opened` | counter | `{connection}` | `transport` | Accumulates the count of STREAM sessions opened. |
| `zlink.stream.connections.closed` | counter | `{connection}` | `transport`, `close_reason` | Accumulates the count of STREAM sessions closed. |
| `zlink.stream.unreliable.dropped` | counter | `{packet}` | `reason` | Accumulates unreliable packets received over UDP and dropped before a handler. `reason` is `stale_binding` (the Actor slot generation differs from the current one or the slot is missing) or `invalid_kind` (not a Send, or a reserved name such as authentication or admission). Packets replaced before sending are not counted. |
| `zlink.stream.connect_token.validations` | counter | `{validation}` | `result` | Accumulates connect token verification results. `result` is `accepted`, `invalid_or_expired`, `wrong_client`, `wrong_server`, or `spent`. |

| Label | Value and limit |
|---|---|
| `spot_kind` | `entry|user|instance` for regular Spot; `user|instance` for type capacity. |
| `capacity_scope` | `actor|spot`. An Actor inside an Entry Spot is included in `actor`. |
| `stable_type` | Only the stable type of a User/Instance Spot registered at startup with a limited count is used. |
| `object_kind` | `actor|user_spot|instance_spot` |
| `policy` | `recreate|snapshot` |
| Relocation `outcome` | `completed|aborted|failed|shutdown`. It's the result the source observed from the existing authority settlement ([Location runtime §10](../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received)), and the four values don't overlap. `completed` means the source confirmed the target commit; `aborted` means the source confirmed `Preserve` and resumed the original object's retained work. A cleanup error or source shutdown after either confirmation doesn't change these two values. `shutdown` means the relocation ended by source shutdown before either result was confirmed; `failed` is any other terminal cleanup, including reading the authority as `Missing`. |
| `transport` | One of the allowed values fixed at startup registration. |
| `close_reason` | `client_close|idle_timeout|heartbeat_timeout|server_shutdown|protocol_error|transport_error` |

## 7. Instance Spot Activation Instruments

Instance Spot adds the following instruments. Only a type registered at
startup with a limited count is used for `instance_spot_type`. The message
and byte counts in front of the
[activation barrier](../00-foundation/02-glossary.en.md#activation-barrier), which
blocks handler execution until Spot initialization and storage of the first
message are complete, are also aggregated. The reference information used
to determine an Actor's or Spot's current location, owner, and generation is
called [authority](../00-foundation/02-glossary.en.md#authority). A claim conflict is
recorded when this reference information doesn't match the request's Spot
kind or stable type.

| Instrument | Kind | Unit | Label | Meaning |
|---|---|---|---|---|
| `zlink.instance_spot.activations` | counter | `{activation}` | `mesh_name`, `instance_spot_type`, `outcome` | Accumulates the result from owner claim through Ready or terminal failure. |
| `zlink.instance_spot.activation.duration` | histogram | `s` | `mesh_name`, `instance_spot_type`, `outcome` | Records the time from the first address resolve to the Ready state able to process messages, or terminal failure. |
| `zlink.instance_spot.pending.messages` | observable | `{message}` | `mesh_name`, `instance_spot_type` | Provides the number of messages waiting in front of the activation barrier. |
| `zlink.instance_spot.pending.bytes` | observable | `By` | `mesh_name`, `instance_spot_type` | Provides the payload bytes reserved in front of the activation barrier, holding the first message until the creation result is decided. |
| `zlink.instance_spot.claim.conflicts` | counter | `{claim}` | `mesh_name`, `instance_spot_type`, `reason` | Accumulates the count of conflicts between the currently valid authority, Spot kind, or stable type, and the request. |
| `zlink.instance_spot.takeovers` | counter | `{takeover}` | `mesh_name`, `instance_spot_type`, `outcome` | Accumulates the result of a caller claim replacing an expired owner row. |

Activation `outcome` only allows
`ready|rejected|conflict|timed_out|shutdown|store_failure|fenced`; claim
`reason` only allows `authority|spot_kind|spot_type|closing`; takeover
`outcome` only allows `claimed|lost|failed`.

## 8. Host Relocation and Shutdown

The procedure in which a host stops accepting new work and cleans up
already-accepted work and resources is called
[drain](../00-foundation/02-glossary.en.md#drain). Host
[`Shutdown`](../00-foundation/02-glossary.en.md#shutdown) finishes this
cleanup and terminates the runtime and infrastructure. The act of forwarding
a message that arrives late at the previous owner node to the new owner
after relocation commits is called
[Message Follow](../00-foundation/02-glossary.en.md#message-follow).

| Instrument | Kind | Unit | Label | Meaning |
|---|---|---|---|---|
| `zlink.host.state` | observable | `{runtime}` | `state` | Records value 1 for the single current framework runtime state. |
| `zlink.host.relocation.duration` | histogram | `s` | `mode`, `outcome` | Records the time from host `Relocate` start to a `Relocated` or `Blocked` result. |
| `zlink.host.relocation.blocked` | counter | `{operation}` | `mode`, `reason` | Accumulates the count of host `Relocate`s that ended `Blocked`. |
| `zlink.relocation.interruption` | histogram | `s` | `unit_kind`, optional `execution_mode` | Records the source-local time from one Actor/Instance Spot/User Spot unit's admission seal to the one-way cutover submit's success or failure terminal. `unit_kind` is `actor`, `instance_spot`, `user_spot`. Exceeding 1 second isn't turned into a relocation failure. |
| `zlink.relocation.target_resume` | histogram | `s` | `unit_kind` | Records the target-local time from the point the target confirmed one unit's Location Store CAS to the point it opened that unit's application dispatch. |
| `zlink.relocation.route_convergence` | histogram | `s` | `unit_kind` | Records the source-local time from one unit's cutover submit terminal to the point that unit's Message Follow route can be removed (based on follow-duration expiry). It's the basis for how long the source must keep the Message Follow route. |
| `zlink.relocation.cutover_timeout` | counter | `{warning}` | `unit_kind` | Counts `cutover_timeout` Warnings emitted when the `RelocationCutoverWaitTimeout` threshold is crossed. |
| `zlink.relocation.publication_clear_failed` | counter | `{failure}` | `mesh_name` | Counts Warnings recorded because cleanup of the markers and records of a committed relocation ([Location runtime §8.3](../05-location-relocation/01-location-runtime.en.md#83-storage-format-of-aggregate-records-and-the-participant-inventory)) did not finish within the allowed time. |
| `zlink.host.shutdown.duration` | histogram | `s` | `outcome` | Records the time from host `Shutdown` start to terminal result. |
| `zlink.host.shutdown.forced` | counter | `{operation}` | `reason` | Accumulates the count of host `Shutdown`s that forcibly ended remaining work to finish cleanup within the time limit. |

`state` has the 7 values defined by
[Runtime Monitoring §3](01-runtime-monitoring.en.md#3-host-state--values-read-at-once):
`preparing|serving|relocating|relocated|draining|stopped|error`.
Relocation `outcome` is `relocated|blocked`. Shutdown `outcome` is
`stopped|force_stopped`. Reason uses the identifiers from
[Host Relocation And Shutdown](../05-location-relocation/05-host-relocation-flow.en.md).

**The relocation interval instruments record three separate intervals, and
each interval is measured with exactly one node's local clock.** No metric
directly subtracts clocks of different nodes — a full interval crossing
nodes, such as from source seal to target dispatch opening, is observed
via correlation within the same flow in
[Message Flow Tracing](03-message-flow-tracing.en.md). The relationship
between the three intervals is as follows.

```mermaid
sequenceDiagram
    participant Source as Source node
    participant Target as Target node

    Note over Source: admission seal (source-local time)
    Source->>Source: one-way cutover submit
    Note over Source: cutover submit terminal (success or failure)
    Note over Source: zlink.relocation.interruption — admission seal ~ cutover submit terminal (source-local)

    Target->>Target: confirm Location Store CAS (target-local time)
    Target->>Target: open application dispatch (target-local time)
    Note over Target: zlink.relocation.target_resume — CAS confirmed ~ dispatch opened (target-local)

    Note over Source: point Message Follow route can be removed (follow-duration expiry, source-local time)
    Note over Source: zlink.relocation.route_convergence — cutover submit terminal ~ point route can be removed (source-local)
```

- **The source-stopped interval** is from admission seal to cutover submit
  terminal, and it's the same interval `zlink.relocation.interruption`
  records. No separate instrument is added for it.
- **The target-resume interval** (`zlink.relocation.target_resume`) is
  measured by the target with its own clock and published as its own
  instrument.
- **The route-convergence interval** (`zlink.relocation.route_convergence`)
  is measured by the source with its own clock and published as its own
  instrument.

The [§10](#10-label-cardinality) rule of not distinguishing individual
relocations by label also applies to these instruments. A non-zero `zlink.relocation.cutover_timeout` means cutover crossed the Warning
threshold. An operator may review the cutover wait setting
(`RelocationCutoverWaitTimeout` in [Framework API](../00-foundation/06-framework-api.en.md)).

## 9. Location and Telemetry

A framework host proves its right to keep using the current lifecycle's
registration information and object ownership with an
[owner lease](../00-foundation/02-glossary.en.md#owner-lease), renewed on a fixed schedule.

| Instrument | Kind | Unit | Label | Meaning |
|---|---|---|---|---|
| `zlink.location.store.errors` | counter | `{error}` | `operation` | Accumulates Location Store read/write/lease failure counts. |
| `zlink.location.owner_lease.renew.failures` | counter | `{failure}` | `scope_kind`, `scope_name` | Accumulates owner lease renew failure counts. |
| `zlink.location.owner_lease.renew.lateness` | histogram | `s` | `scope_kind`, `scope_name` | Records how late an owner lease renew was relative to the scheduled time. |
| `zlink.observability.events.overflow` | counter | `{event}` | `source` | Accumulates overflow counts of the internal telemetry queue delivering runtime status and trace. |

`scope_kind` is `mesh|channel`. `scope_name` holds the corresponding
MeshName or ChannelName. `operation` is limited to the following 4 values —
`read|compare_exchange|lease_renew|release`.
Logical Multicast and classic fanout publish aren't aggregated.

## 10. Label Cardinality

Labels use only startup registration values or values an enum allows.

The string distinguishing the kind of event a classic fanout subscriber
receives is called a [topic](../00-foundation/02-glossary.en.md#topic). Individual
object/connection/operation identities — including Spot ID — aren't used as
labels.

| Allowed | Forbidden |
|---|---|
| `mesh_name`, `channel_name`, `scope_kind`, `scope_name`, static `source`, `surface`, `message_kind`, `operation`, `outcome`, `reason`, `mode`, `object_kind`, `unit_kind`, `execution_mode`, `policy`, `spot_kind`, `capacity_scope`, registered `stable_type`, registered `instance_spot_type`, `transport`, `close_reason`, `state` | topic, Actor ID, Spot ID, RID, endpoint, session ID, relocation ID, user ID, correlation ID, flow ID, application metadata value, application state format/version |

`MeshName`, `ChannelName`, and `scope_name` are used only when their values
are limited to host registration values. A label isn't built from payload.
Individual Actor/Spot/message flows are checked via
[Message Flow Tracing](03-message-flow-tracing.en.md), not a metric.

## 11. Collection Boundary

Metric provider names and message-flow collection methods vary by language.

| Language | Metric collection name | Trace source / message-flow log |
|---|---|---|
| .NET | `System.Diagnostics.Metrics.Meter` named `zlink.framework` | `System.Diagnostics.ActivitySource` named `Zlink.Framework` |
| C++ | OpenTelemetry `MeterProvider` meter named `zlink.framework` | No OpenTelemetry `Tracer`; structured records go to the Framework logger category `zlink.framework.dispatch`. |
| Java / Kotlin | The Spring Boot starter registers each `zlink.*` instrument in Micrometer `MeterRegistry`; there is no shared Meter name. | No OpenTelemetry `Tracer`; records go through the SLF4J logger category `systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer`. |
| Node.js | OpenTelemetry meter named `zlink.framework` | OpenTelemetry `Tracer` named `@zlink-systems/framework` |

The public API doesn't configure exporter, reader, storage, or histogram
bucket.

- **A path with metrics turned off doesn't copy payload or build a
  per-message label dictionary.**
- **A counter or updown update doesn't change dispatch ordering.**
- **An observable only reads a bounded aggregate value the runtime already
  maintains.** It doesn't walk every Actor/Spot, mailbox, or Location
  Store record to build a value.
- A counter, timestamp, or histogram isn't recorded per mailbox
  enqueue/dequeue or turn.
- The provider decides histogram bucket and aggregation.
- **A provider callback failure doesn't cause the last successful collection
  result to be applied retroactively to a processing stage that has already
  passed.**

## 12. Verification Requirements

The following are verified using only the public surface — instrument
name/kind/unit/label, and allowed label values. Each item leads to one
implementation or contract test.

**Name and unit**

- Instrument name, kind, unit, and allowed label value are the same across
  every language.
- No mailbox/Spot/Actor-queue or per-turn metric exists.
- A controlled DEALER-ROUTER reply byte delta appears in
  `zlink.host.core_hwm.accounted` and not in
  `zlink.host.core_hwm.completion_accounted`. ROUTER-ROUTER reply bytes appear
  in the Completion metric, and metric names and labels don't change by
  topology.

**Label**

- Topic, Actor ID, Spot ID, RID, endpoint, correlation ID, and flow ID
  don't appear in any metric label.

**Relocation and host lifecycle**

- Telemetry queue overflow and provider failure don't change dispatch or
  host lifecycle results.
- Host instruments and labels match the results in
  [Host Relocation And Shutdown](../05-location-relocation/05-host-relocation-flow.en.md).
- Relocation interval instruments are measured with each node's own local
  clock, and no metric directly subtracts clocks of different nodes.
  `zlink.relocation.cutover_timeout` matches the count of cutover-wait Warnings.
- Instance activation is observed per registered type, excluding Spot
  ID/owner ID/generation from labels.
- An Instance one-way activation failure is a `surface=instance_spot`
  drop, and doesn't create a reply or replay.

**Public surface scope**

- Exporter, reader, storage, bucket, and metric event DTO don't appear in
  the public framework interface.

---

[Observability topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 01. Runtime Status Query And Operational Diagnostics](01-runtime-monitoring.en.md) · [Next: 03. Message Flow Tracing](03-message-flow-tracing.en.md)

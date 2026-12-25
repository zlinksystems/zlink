---
title: "Message Flow Tracing"
---

# Message Flow Tracing

[Observability topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 02. Runtime Metrics](02-runtime-metrics.en.md) · [Next: 04. Request Correlation](04-flow-correlation.en.md)

> Defines the per-message progress record (trace), its attributes, and its
> recording level. The ownership split among this topic's four documents
> follows
> [the topic table of contents "2. Documents In This Topic"](README.en.md#2-documents-in-this-topic).

## 1. What Can Be Confirmed

This document defines the contract for checking, via trace and structured
log, which processing stage one message reached in the framework and where
it failed. Node, Channel, [Spot](../00-foundation/02-glossary.en.md#spot) —
a logical target that receives messages — Actor, and STREAM use the same
stage names, processing result, and attribute names. This record doesn't change
existing message delivery and completion guarantees.

The application configures the record level, the ratio for sampling a
normal flow, and whether to record message byte size. The framework builds
a record at each processing boundary and delivers it to the standard
tracing and structured logging paths. A standard telemetry provider
exports records externally, but must not delay message processing or
change the result. The framework public interface doesn't expose an
exporter, storage, observer, or event DTO.

The creation/propagation/lifetime of
[reply correlation](../00-foundation/02-glossary.en.md#reply-correlation) — the
identifying information linking a request and reply to the same work — and
`flow_id` — indicating several messages continue from the same cause — are
defined by [04. Request Correlation](04-flow-correlation.en.md). This
document only defines the condition for including the two identifiers in
a record.

## 2. Which Processing Stages Are Recorded

The framework records a regular processing stage as `zlink.message_flow`.
If payload interpretation, handler, reply delivery path, or protocol
dispatch fails, it uses `zlink.dispatch_error`. Both `event_id` strings
are the same in every language.

### 2.1 Message Flow Stages

| `phase` | Processing boundary represented by this record |
|---|---|
| `received` | The message arrived at the framework's receive/dispatch boundary. |
| `admitted` | The target application queue accepted the message. |
| `dispatched` | The typed application handler started running. |
| `completed` | A one-way handler with no reply ended in a terminal state. |
| `replied` | A request handler built a response or error reply. |
| `sent` | The source's local transport accepted the outbound submission. |
| `reply_received` | The outbound request received a terminal reply. |
| `backpressured` | A [backpressure](../00-foundation/02-glossary.en.md#backpressured) state — insufficient send-path or queue capacity — occurred, or capacity wasn't secured by the time limit. |
| `dropped` | The message was excluded from delivery per policy. |

```mermaid
sequenceDiagram
    participant Source
    participant Transport
    participant Queue
    participant Handler
    Source->>Transport: accepts the send (sent)
    Transport->>Queue: receives and the queue accepts it (received, admitted)
    Queue->>Handler: starts handler execution (dispatched)
    Handler-->>Source: builds and receives the reply (replied, reply_received)
```

`sent` doesn't mean the remote handler received the message. `admitted`
also doesn't mean the handler finished running. A request only reaches
`reply_received` once the caller received the terminal reply.

[Logical Multicast](../00-foundation/02-glossary.en.md#logical-multicast), which
delivers a message to several Spots using
[ChannelName](../00-foundation/02-glossary.en.md#channelname) — identifying the logical
Channel scope — and [topic](../00-foundation/02-glossary.en.md#topic) — selecting a
receiving target within it — and
[Classic fanout](../00-foundation/02-glossary.en.md#classic-fanout), which delivers
events over a separate PUB/SUB path, don't confirm a per-subscriber
result. So neither method builds a message-flow trace.

### 2.2 The Public Behavior Recorded

The framework applies §2.1's stages at the following boundaries.

- Submit, receive, handler dispatch, and reply for
  [Node direct](../00-foundation/02-glossary.en.md#node-direct), which specifies one
  node by MeshName and target RID, and for
  [RouteMesh](../00-foundation/02-glossary.en.md#routemesh)/ClientServer Channel — RouteMesh
  being the scope in which multiple MeshNodes exchange node and Channel messages
- Application queue acceptance and handler completion for
  [Spot direct](../00-foundation/02-glossary.en.md#spot-direct), which sends a message
  by global Spot ID
- An Instance Spot's source lookup, creation-message submit, the target
  securing creation authority, the wait before opening application
  processing, application queue acceptance, and one-way drop
- Actor queue acceptance, handler completion, and relocation terminal
  result
- A [STREAM session](../00-foundation/02-glossary.en.md#stream-session)'s receive,
  Actor handler dispatch, reply, and send connected to the current
  session
- Request timeout, cancellation, runtime termination, and handler
  dispatch error

A wrapper and a transport don't submit duplicate terminal traces. For
each request surface, one terminal record is submitted exactly once to the
delivery boundary in [§6](#6-completion-failure-and-lifetime). Actor payload isn't
recorded as a Spot's handler dispatch stage.

## 3. Common Attributes

Every record uses the following closed values and inclusion conditions.
So records built in different languages can be searched and compared
under the same criteria.

### 3.1 Closed Values Shared by Every Language

The value indicating which processing method a message uses — send,
request, response, error, or control — is called
[message kind](../00-foundation/02-glossary.en.md#message-kind). The following values
must match, including case, in every language.

| Attribute | Allowed values |
|---|---|
| `surface` | `node`, `channel`, `spot`, `instance_spot`, `actor`, `stream`, `actor_relocation`, `classic_fanout` |
| `message_kind` | `send`, `request`, `response`, `error`, `control` |
| `outcome` | `succeeded`, `failed`, `backpressured`, `dropped`, `cancelled`, `shutdown` |
| `channel_route_kind` | `route_mesh`, `client_server` |
| `activation_state` | `activating`, `ready`, `closing` |

`shutdown` means the [state](../00-foundation/02-glossary.en.md#shutdown) where the
runtime is terminating and doesn't accept new operations.

When `zlink.message_flow` records the cause of a failure, backpressure,
or drop, `reason` is one of the following values.

`backpressure`, `stale_target`, `target_closed`, `shutdown`,
`location_unavailable`, `activation_rejected`, `activation_timeout`,
`session_creation_failed`.

`session_creation_failed` means the session object of a STREAM connection couldn't be built, so that packet wasn't delivered ([STREAM session §7](../04-session/01-stream-session.en.md#7-error-boundary)). The three values before it respectively mean that an Instance Spot's location
couldn't be found, new Spot creation was declined, or creation wasn't
finished within the time limit. Instance Spot close and lease fencing are
recorded as `target_closed`.

`zlink.dispatch_error` always uses `outcome=failed`. `reason` is one of
the following values.

`no_handler`, `decode_error`, `handler_exception`, `invalid_frame`,
`reply_path_missing`, `unexpected_reply`, `backpressure`, `stale_target`,
`shutdown`, `session_creation_failed`, `encode_error`.

`encode_error` means the sender could not encode an application message into wire bytes and so did
not send it — for example, a field not declared nullable is null, or a value exceeds the wire format's
range ([Message model](../00-foundation/05-message-model.en.md)). The failure happens before the `sent`
boundary in §2.1, so no `zlink.message_flow` stage record is written; instead one `zlink.dispatch_error`
is recorded with the packet and flow that were about to be sent. It carries no `phase`, and its
`action` is `fail_caller` — the send or request caller ends with the same failure. The record carries
the message type name and the error message carries the field path. When the send happened inside a
handler and that failure makes the handler fail, the handler's own record (`handler_exception`) is
written separately.

Use `no_handler` only when the existing admission and Message Follow rules have established the local
dispatch target and only its packet-handler lookup fails. Use `stale_target` when those rules terminate
delivery because the target Actor, Spot, or node, or a valid target route, is absent. Target presence is
determined for the packet's dispatch target by the identity and fence rules of that path, and a missing
target is not finalized as a terminal failure while Follow is still in progress. This distinction applies
to `zlink.dispatch_error` and to the [runtime metrics message drop](02-runtime-metrics.en.md#5-one-way-message-drop).
A `zlink.message_flow` reason follows its closed list above.

| `action` | The result of the framework handling the failure |
|---|---|
| `reply_error` | Sent an error reply to a request that had a reply delivery path. |
| `fail_caller` | Ended the local call as a terminal failure. |
| `drop` | Stopped processing a one-way operation with no reply, or discarded a [ClientServer reply waiting for room to send](../02-channel-transport/03-client-server-channel.en.md#reply-wait). |

### 3.2 Attribute Inclusion Conditions

| Attribute | Inclusion condition and meaning |
|---|---|
| `event_id` | Included in every record. The value is `zlink.message_flow` or `zlink.dispatch_error`. |
| `timestamp` | Included in every record. The time the framework observed that boundary. |
| `phase` | Included in `zlink.message_flow`. |
| `surface`, `message_kind`, `outcome` | Included in every message-flow record. |
| `reason` | Included when there's a failure, backpressure, or drop cause. |
| `action` | Included in `zlink.dispatch_error`. |
| `error_type`, `error_message` | Both included together when a dispatch failure has an exception or error value. `error_type` is that value's runtime type name and `error_message` is its diagnostic message. `error_message` is limited to an implementation-defined maximum length and includes neither a secret nor a stack trace. |
| `channel_name` | Included when a logical Channel address exists. |
| `channel_route_kind` | Included only when `surface=channel`; not included for `classic_fanout`. |
| `mesh_name` | Included when there's a Node direct or RouteMesh scope. |
| `server_rid` | A ClientServer Server includes its own RID in records made after it receives the message. The Client's records don't have it, because Core picks the Server and doesn't report which one. |
| `source_rid`, `target_rid` | Included when a routed hop has that identity. |
| `packet_name` | Included when there's a [packet name](../00-foundation/02-glossary.en.md#packet-name) used to find a typed handler. |
| `topic`, `spot_id`, `actor_id` | Included when that surface uses a logical target. |
| `stream_session_id` | Included for a STREAM session's receive, dispatch started by that receive, and replies and pushes to that session. The value is the server's existing routing ID for that session rendered as lowercase hexadecimal, and the same value is used in local and remote records for that session. It correlates server records only and isn't sent to the client. |
| `instance_spot_type`, `activation_state` | Included when Instance Spot processing has that value. |
| `correlation_id` | Included when linking a request and terminal reply. |
| `flow_id`, `flow_origin` | Both included together when recording a message flow continuing from the same cause. |
| `message_size_bytes` | Only included if message size recording is on at `Detailed` level. |
| `duration_seconds` | Included when a terminal record for an operation or handler provides elapsed time. |

`channel_route_kind`, `mesh_name`, and `server_rid` aren't inputs for
finding a handler or selecting a target. A trace doesn't include payload,
application [metadata values](../00-foundation/02-glossary.en.md#metadata-snapshot),
native handle, raw frame, or an exception object.

#### Structured Log Substitute Notation

An implementation providing a structured log as a substitute uses the
`zlink flow:` prefix and the following keys as-is.

`event`, `phase`, `surface`, `kind`, `mesh`, `channel`, `channel_route`,
`source_rid`, `target_rid`, `server_rid`, `packet`, `topic`, `spot`,
`instance_type`, `activation_state`, `actor`, `session`, `corr`, `flow`, `origin`,
`outcome`, `reason`, `error_type`, `error_message`, `size`.

Normal publish and subscriber delivery for Logical Multicast and Classic
fanout don't build a `zlink.message_flow` record. If local dispatch at a
Classic fanout subscriber has no handler, the subscriber process records
`zlink.dispatch_error` with `surface=classic_fanout`, `message_kind=send`,
`outcome=failed`, `reason=no_handler`, and `action=drop` through its
logger provider. That record has no `channel_route_kind` and isn't
returned as a per-publisher delivery result. When the routed submission to
one remote target of a Logical Multicast fails, the publisher process
records, in the same way, `zlink.dispatch_error` with `surface=spot`,
`message_kind=send`, `outcome=failed` and `action=drop`, together with
`target_rid` and `topic` — `reason` is `stale_target` when the target
route is missing, not ready or closed, and otherwise `backpressure` or
`shutdown`. That record isn't returned as the publish terminal or a
per-publisher delivery result either.

## 4. How the Application Sets the Recording Scope — Level and Sampling

The application sets the diagnostics level to one of four values.

| Level | Scope the framework records |
|---|---|
| `Off` | Doesn't record message flow or dispatch error. |
| `Errors` | Only records dispatch error, backpressure, and drop. Message-flow tracing is off, so no `flow_id` is built or propagated ([04 "4"](04-flow-correlation.en.md#4-when-a-flow-is-created)). |
| `Normal` | Records errors and §2.1's main stages. |
| `Detailed` | Can add message byte size and terminal elapsed time to `Normal` records. |

The default is `Errors`. The message size setting only adds byte size,
not payload content, and is off by default. Diagnostics level doesn't turn off metric recording.

Sampling rate is the ratio of normal flows to record, in the range
`0.0..1.0`. A value outside the range is treated as a startup or public
argument error. The framework selects normal flows using a hash of
`flow_id`, so every hop of the same flow is either all recorded or all
excluded. `zlink.dispatch_error`, `backpressured`, and `dropped` aren't
sampled. With no `flow_id`, whether to record is decided by the
generation and local sequence of the source
[MeshNode](../00-foundation/02-glossary.en.md#meshnode) — the runtime
node that participates in RouteMesh to send or receive messages.

The following C# is a non-normative excerpt explaining the common
behavior. It doesn't require the same signature in other languages, and
the precise .NET declaration is defined by
[.NET Topology Monitoring](../languages/dotnet/interfaces/10-topology-monitoring.en.md).

```csharp
public interface IZLinkDiagnosticsOptions
{
    IZLinkDiagnosticsOptions SetLevel(ZLinkDiagnosticsLevel level);
    IZLinkDiagnosticsOptions SetSampleRate(double rate);
    IZLinkDiagnosticsOptions IncludeMessageSizes(bool include);
}
```

```csharp
options.ConfigureDispatch().Diagnostics
    .SetLevel(ZLinkDiagnosticsLevel.Normal) // records errors and the main processing boundaries.
    .SetSampleRate(0.1)                     // selects each normal flow as a whole and records only 10%.
    .IncludeMessageSizes(false);            // records neither payload content nor byte size.
```

Public configuration only provides level, sampling rate, and whether to
include message size. Exporter, logger provider, and storage backend are
owned by standard telemetry configuration.

## 5. Changing the Record Level at Runtime and the Cost Rule

The application can change diagnostics level without restarting the
process. The level specified at startup is the initial value, and a
runtime change applies to all Node, Channel, Spot, Actor, and STREAM
processing in the process. A separate toggle per surface isn't
provided. Each language's public interface must provide runtime
control to read and change the process's current level.

The change must be an atomic state change that doesn't make message
processing wait. Each processing point checks the current level once
before building trace data. Processing points that observe the changed
level apply the new setting starting from there. A record already in the
telemetry queue before the change can be delivered or discarded. Turning
the level back on doesn't later build records for a previous processing
stage.

**At `Off`, the per-message hot path eliminates even the cost of building
a log message.** Beyond reading and branching on the current level, no
trace-only work happens.

- Doesn't build an event object or attribute collection.
- Doesn't assemble a string or collect timestamp and elapsed time.
- Doesn't copy payload and metadata or compute their size.
- Doesn't compute a sampling hash or trace-only `flow_id`.
- Doesn't build or format a structured log message.
- Doesn't build a telemetry queue item or internal delivery message, or
  put one on a queue.
- Doesn't call a logger, observer, exporter, or telemetry provider.

So an implementation that only blocks output at the log provider doesn't
satisfy the `Off` contract. It must exit at the first trace branch on the
message hot path, not right before the provider call.

**The per-message tracing hot path is wrapped in `if (enabled(outcome))`,
so it builds neither an event nor a lambda.** A rare transition, such as
failure or abort, only builds an event via a lazy form
(`trace(outcome, build)` / `traceLazy`), after the check passes. The lazy
form removes the `if` at the call site but still allocates one lambda
(C++ inlines it, so there's no allocation), so on the hot path even the
lazy form is wrapped in one more `if` to block even lambda creation. No
call site assembles a string before the gate.

**Language-specific discretion** — how the gate is expressed differs by
language. C++ uses a template lambda, .NET uses an interpolated-string
handler and `Func<>`, Java uses `Supplier<>`, Node uses a thunk. As long
as the observed result is the same — that at diagnostics level `Off`, no string,
event, or lambda is built, so the cost is zero — the method is
discretionary. The criterion for this discretion is confirmation in the
call-site code that, after adding a new trace, the path builds no string,
event, or lambda at level `Off`.

## 6. Completion, Failure, and Lifetime

A trace's `sent`, `admitted`, handler completion, and reply receipt are
different completion boundaries. Whether the trace record itself
succeeded isn't part of a message operation's completion condition.
Timeout, cancellation, and shutdown decide the result per the original
message operation's contract — tracing doesn't add retry or route
re-selection. Tracing doesn't change routing, handler dispatch, or
lifecycle decisions.

**Message processing doesn't wait for a telemetry provider.** Each process
has one telemetry delivery boundary. The processing point that builds a
trace is done once it hands an immutable snapshot of one record to this
boundary. Calls to a logger, span, observer, exporter, and telemetry
provider, and provider-failure handling, run only on this boundary's
execution resource. That execution resource isn't an application worker,
completion processing, the deadline scheduler, or the resource that
delivers runtime status. The telemetry delivery boundary alone determines
whether a provider is present. Without a provider, no allocation is made just
for the trace.

| Situation | Rule |
|---|---|
| Retention | Apart from the one record in progress, at most 8192 records not yet delivered to a provider are kept. A record handed to the execution resource but not yet received by a provider counts toward this limit. The limit isn't a public setting. While records are already waiting for delivery, the processing point that hands over a record doesn't wake the execution resource again. |
| Saturation | When the limit is reached, the new record is dropped without distinguishing normal, error, and drop records, and the dropped count is added to `zlink.observability.events.overflow` (`source=message_flow`). The processing point that hands over the record doesn't wait, retry, or call a provider. |
| Provider failure | It isn't a message operation failure. During the boundary's lifetime, only the first failure of each role (logger, trace, fallback) is recorded, using the application's fallback logger or process stderr rather than the failed provider (each record is one line: every line break (CRLF, CR or LF) in the failure message is written as the two characters `\n`); later failures only add to the count. A failed fallback isn't called again. Failure of the fallback record also doesn't change the message operation result, dispatch, or lifecycle. |
| Host shutdown | When the host releases its telemetry lease, record submission for that host closes. Records submitted after that are dropped; records accepted before it are delivered in queue order ([Observability §1](README.en.md#1-what-can-be-observed), [Host relocation §14](../05-location-relocation/05-host-relocation-flow.en.md#14-the-race-between-shutdown-and-relocate)). Records dropped at shutdown aren't counted as overflow. A provider call in progress isn't awaited or forcibly ended. That call references only the immutable snapshot and the provider, not the host runtime. |

In this document, recording a trace or dispatch error exactly once means
submitting one record that satisfies this document's record-creation conditions
to this boundary exactly once. That record can still be dropped under the
saturation and host-shutdown rules.

In Node, this boundary's execution resource is a worker thread, and the boundary may hand several records to the worker at once. When
creating this worker, the Framework preserves the inherited preload
settings (`--require` and `--import`) for the standard telemetry bootstrap
and delivers records only to the provider installed in that worker. This
boundary uses the provider presence published after the worker completes its
bootstrap. Before that result is published, trace records are neither created
nor submitted, and records not created during this interval do not count as
overflow. Record submission, message processing, and host lifecycle do not wait
for this result.

The C++
application logging async setting (capacity and the overflow policy,
including `block`) doesn't apply to this boundary.

A trace attribute only includes the identifier needed for diagnosis, and
doesn't reference a caller buffer or runtime object after message
processing ends. The ownership and lifetime of `correlation_id`,
`flow_id`, and `flow_origin` follow
[04. Request Correlation](04-flow-correlation.en.md), and the three
values aren't used as a metric label.

An Instance Spot's one-way creation failure is recorded exactly once as
`surface=instance_spot`, `phase=dropped`, without building a hidden
request or replay.

If a one-way session Actor relay accepted by the relocation seal holding store can't be delivered
([Session–Actor Binding §8.1](../04-session/02-session-actor-binding.en.md#81-seal-held-messages-and-route-switchover)),
it is recorded exactly once as `surface=stream`, `phase=dropped`, `outcome=dropped`. The `reason` uses only
§3.1's values: `backpressure` if transport capacity prevents submission, `target_closed` if the seal timeout closed the Session, `stale_target` if after route application
or abort the target route isn't current or the target is absent, and `shutdown` if the runtime is stopping.
A relay request isn't recorded here; its request terminal trace records the result.

## 7. Verification Requirements

The following is verified using only the public surface —
`event_id`, `phase`, `surface`/`message_kind`/`outcome`/`reason`/`action`,
attribute keys, and the diagnostics level/sampling rate configuration
interface. Each item corresponds to one contract test.

**Closed values and attributes**

- Every language uses the same `event_id`, phase, surface, message kind,
  outcome, reason, action, and attribute keys.
- With configuration omitted, the diagnostics level is `Errors` and
  message-size recording is off. Setting only the level to `Detailed`
  still does not include `message_size_bytes`.
- Payload and application metadata values don't appear in trace or
  structured log.
- Logical Multicast and Classic fanout don't build a message-flow trace.
- A missing subscriber-local Classic fanout handler builds a dispatch
  error with `surface=classic_fanout`, `reason=no_handler`, and
  `action=drop`, without `channel_route_kind`.
- A dispatch error from a handler exception leaves `error_type` and
  `error_message` together in both the trace and the structured log, and
  `error_message` neither exceeds the implementation limit nor contains a
  secret or stack trace.
- A routed submission failure for each remote Logical Multicast target
  builds a dispatch error in the publisher process with `surface=spot`,
  `message_kind=send`, `outcome=failed`, `action=drop`, the corresponding
  `target_rid` and `topic`, and the classified `reason`, without changing
  the publish terminal or producing a delivery result.
- Each request surface records the terminal trace exactly once.
- An Instance Spot's one-way creation failure is recorded exactly once as
  `surface=instance_spot`, `phase=dropped`, without building a hidden
  request or replay.
- A delivery failure of a one-way session Actor relay accepted by the seal holding store is recorded exactly once as `surface=stream`, `phase=dropped`.
- RouteMesh and ClientServer paths using the same ChannelName are
  distinguished by `channel_route_kind`, without requiring an application
  handler to provide this value.

**Level changes and the `Off` cost**

- Changing the level between `Off` and a different value at runtime
  applies the new level starting from processing points after the
  change.
- After turning tracing off at runtime, a new processing point doesn't
  add existing flow information to the context or outbound envelope, and
  turning it back on doesn't retroactively apply it to a processing stage
  that already passed.
- On a path that doesn't record because of the level or sampling, no
  payload or metadata appears in a trace or log. The allocation, queue and
  call-site cost conditions of the `Off` path are owned as internal check
  conditions by the rule paragraphs of §5.

**Provider and public interface**

- Telemetry provider failure doesn't change handler dispatch, reply, or
  lifecycle results.
- Exporter, storage, observer callback, runtime error sink, and raw event
  DTO don't appear in the public interface.

---

[Observability topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 02. Runtime Metrics](02-runtime-metrics.en.md) · [Next: 04. Request Correlation](04-flow-correlation.en.md)

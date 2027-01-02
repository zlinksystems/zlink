---
title: "Transport Liveness"
---

# Transport Liveness

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 04. Network Listener Identity](04-network-listener-identity.en.md) · [Next: 06. Service Wire Protocol](06-wire-protocol.en.md)

> This document defines how the framework continuously checks whether a remote service
> connection is usable, and how it reconnects if the connection drops. It covers both the
> contract visible to the application and the judgment structure every language runtime must
> follow. Topics beyond liveness judgment — runtime startup order and status publication,
> status-subscriber backpressure, and instrumentation cost — aren't covered here; they remain
> in [49. Liveness and Status Publication](05-transport-liveness.en.md).

## 1. The Result Visible to the Application

The process by which the framework continuously checks whether a remote service connection is
usable is called service liveness checking.

A connection group where several runtime nodes exchange messages is called a
[RouteMesh](../00-foundation/02-glossary.en.md#routemesh). The registration name identifying the same
Channel is [ChannelName](../00-foundation/02-glossary.en.md#channelname). A connection where the Client
picks one Server among the same ChannelName is a
[ClientServer Channel](../00-foundation/02-glossary.en.md#clientserver-channel). A feature delivering
events over a separate PUB/SUB socket is
[Classic fanout](../00-foundation/02-glossary.en.md#classic-fanout).

The framework applies the same time criteria to all three connection methods. But each
checks connection status differently.

On a RouteMesh, if both MeshNodes are Object Client and neither has a RouteMesh Channel Server
membership, the peer connection isn't used (the judgment of
[Channel topology §13](01-channel-topology.en.md#13-verification-requirements)). Automatic discovery
checks the descriptor and doesn't create a connection intent. A manual connection checks the same
condition during the handshake and closes before ready. Since there's no
connection, a liveness probe and deadline aren't applied to this pair.

| Connection method | How the framework checks connection status |
|---|---|
| RouteMesh | Sends a check request to the peer and waits for a response with the same ID. |
| ClientServer | Sends no check message. Uses the disconnects Core reports and TCP keepalive ([§3.1](#31-clientserver-uses-cores-connection-management)). |
| Classic fanout | The publisher sends a one-directional check record, and the subscriber checks the last receive time. |

The connection-check command, raw transport monitor, and timer aren't a public application
API, and an application message handler doesn't receive this signal either.

The owner expiry recorded in the Store, the heartbeat of a
[STREAM session](../00-foundation/02-glossary.en.md#stream-session) exchanging request/reply and push on
the same connection, and request timeout each serve a different purpose. The framework
doesn't use one as a substitute signal for another.
[Shutdown](../00-foundation/02-glossary.en.md#shutdown), which cleans up runtime resources, is also a
separate operation from a service liveness failure.

## 2. Fixed Timing and the Public API Boundary

The framework computes how long a connection can be kept after the last normal check. The
final time an operation must finish is called a [deadline](../00-foundation/02-glossary.en.md#deadline).

| Setting | Fixed value | Scope of application |
|---|---:|---|
| Connection check interval | 5 seconds | Every RouteMesh and Classic fanout connection in the framework service runtime. On ClientServer, TCP keepalive checks at the same interval |
| Peer deadline | 15 seconds | Time one connection can be kept without a normal check |

- **One structure owns mesh-peer liveness judgment across the entire runtime.** If this
  judgment is scattered across subsystems that use different periods, one subsystem can
  treat a peer as available while another treats it as unavailable during the resulting
  interval.
- **The framework builder doesn't expose these two values, and different values can't be
  specified per channel, handler, or peer.** Making the value adjustable at all is itself a
  violation of the contract that all three connection methods use the same standard.
- **[§3](#3-routemesh-and-clientserver) owns what counts as evidence that a connection is alive
  and the scope of break detection.**
- **Elapsed time, deadlines, and retention are measured with the language runtime's
  single monotonic clock.** The wall clock is used only to render timestamps. Every judgment
  that asks "how much time has passed" — the connection check interval, the peer deadline,
  operation deadlines, terminal-record retention, readiness wait caps — is covered. Host
  wall-clock adjustments or jumps don't change these judgments. Internal check condition:
  no place in the runtime code computes elapsed time as a difference of wall-clock values
  (static check).

Each language's service runtime only uses the binding's public raw socket API and the
framework service protocol. It doesn't use private binding members, direct native symbol
calls, or a language-specific hidden application option.

## 3. RouteMesh and ClientServer

The state in which transport connection, service handshake, and identity verification all pass,
making it usable as a message target, is called [ready](../00-foundation/02-glossary.en.md#ready).
This document owns the definition of service ready and its observable items (§10); the topology,
ClientServer, wire and MeshNode documents don't define ready and refer to this definition.
RouteMesh applies the 15-second deadline starting from the moment it becomes ready.
[§3.1](#31-clientserver-uses-cores-connection-management) defines connection management and disconnect for ClientServer,
[§5](#5-ready-and-failure-determination) defines its ready condition, and the rest of this section applies to RouteMesh.

On a Manual RouteMesh, a pair where both sides are Object Client with no RouteMesh Channel
Server membership ends with a `NotRequired` terminal at handshake admission. This isn't a
liveness failure or a reconnect-waiting state. The framework doesn't repeat connect for the
same endpoint and configuration generation. If endpoint, expected RID, or configuration
generation changes, it can be re-checked with a new intent. Public monitoring marks this peer
as `not_required`. It's distinguished from `not_connected`, where a connection is needed but
there's no ready connection — `not_required` is excluded from probe/deadline and
liveness/health failure aggregation.

The framework checks the connection every 5 seconds on both admitted peers, even with no
application message, in the following order. Regardless of which peer dialed, each peer starts
probing the other at admission and returns an ACK for a received probe.

RouteMesh uses ROUTER-ROUTER Application and [Completion connections](../00-foundation/02-glossary.en.md#completion-connection).
Liveness probes and ACKs are application records; they aren't converted into
separate completion control.

1. If there's no ID still awaiting a response, the framework builds a new non-zero ID within
   the connection.
2. Sends that ID in a `livenessProbe`.
3. If the next cycle arrives while waiting for a response, resends the same ID instead of
   building a new one.
4. The peer returns the received ID as-is in a `livenessAck`. If the peer uses a Location Store, the
   ACK also carries the greatest Store time among the responses the peer received directly from the
   Store, and that Store ID. If the peer has received no response, it leaves both values empty.
5. The first ACK matching the ID the current connection is waiting for removes that ID.

In this section, the current admitted connection means the Application/Completion pair
admitted on Core's current selected route. Each such unit keeps one awaited probe ID and one peer deadline,
with at most one ID still awaiting a response. Probes are still sent every 5 seconds while
application traffic flows.

**A host whose process paused and resumed replaces the awaited ID with a new ID.** When rule 4 of
[Location runtime §5.1](../05-location-relocation/01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)
requires confirmation, the host discards the awaited ID, if there is one, and immediately sends a
probe with a new ID. This is because the ACK of a probe sent before the pause doesn't tell the host
about the state after it resumed. The probes of the following cycles continue with this new ID.

**The Store time in an ACK isn't used to judge the connection.** The value in an ACK for an ID that
isn't awaited is also passed to the Location runtime, and Location runtime §5.1 defines how that value
is used. The framework doesn't make a new Store read to fill in the Store time.

**Every record received on the current admitted connection resets the deadline to 15
seconds.** A record is a probe or ACK, a request, reply, or error reply, or a regular
application message, and a record received on either lane of the pair counts.
The framework resets the deadline when it actually receives the record; a record left unread
doesn't reset it.

<a id="receive-wait-deadline"></a>
**The deadline stops while this host can't get a permit and doesn't read.** When
[job memory or the combined number reaches its limit](../01-execution/04-application-job-queue-and-backpressure.en.md#job-memory),
the host itself stops reading, and probes and ACKs pile up on the same connection too. That silence says
nothing about the peer.

- Each target stops separately. A RouteMesh peer stops only when the Application lane of its pair can't be read, and a
  Classic fanout publisher only when its SUB socket can't be read. The Completion lane is always read without a permit,
  so it doesn't decide the stop. When a permit is granted at once, nothing stopped.
- If the deadline has already passed when the stop would begin, it doesn't stop and is handled as expired.
- The stop ends **when the host first gets to read that target** after it resumes: the Application lane of that pair for
  RouteMesh, and the SUB socket of that publisher for fanout. Reading another target, or reaching the cap of a
  receive rotation, is not that target's turn. If the host receives a record on that turn, it resets the deadline to
  15 seconds. If there is nothing, it continues with the time that was left. Repeated stops add no time, so a peer
  that doesn't respond is closed in the end.
- A record received on the Completion lane while stopped sets the time left back to 15 seconds. The stop goes on, and
  those 15 seconds are measured from the end of the stop.
- It keeps sending its own probes every 5 seconds while stopped. The peer measures its own deadline by applying
  the same rule to its own receiving.
- A disconnect event and a change of the selected route are handled at once even while stopped.

The 15-second receive deadlines for RouteMesh peers and Classic fanout publishers in this document are all measured
by this rule. It doesn't apply to the TCP values of Core ([§3.1](#31-clientserver-uses-cores-connection-management)).


| Input received | Effect on the current connection |
|---|---|
| The first ACK matching the awaited ID | Removes that ID and resets the deadline to 15 seconds. |
| A duplicate receipt of the same ACK, or an ACK for a previous probe ID | Leaves the awaited ID unchanged and resets the deadline to 15 seconds. |
| A record from another admitted pair, or from a previous connection lifetime | Not used as evidence for the current connection. |
| A request, reply, error reply, or regular application message | Resets the deadline to 15 seconds. |

If no record is received on the current admitted connection for 15 seconds, that connection
is switched to not-ready and closed. The detection scope is as follows.

- If one direction fails and its receiving side receives no record through any other path
  of the same admitted connection, that side closes the connection 15 seconds after its last
  actual receipt. The peer changes state through the existing disconnect handling after Core
  actually observes the transport termination, and that observation isn't guaranteed to
  complete within the same 15 seconds.
- In RouteMesh, a record received on either lane of the pair refreshes the deadline, so a
  silent failure of one physical lane isn't guaranteed to be detected within 15 seconds while
  records keep arriving on the other lane. A lane disconnect that Core detects follows the
  pair termination rule in [ZMP §4.1](../../../../../../../core/doc/spec/core/protocol/01-zmp.en.md#41-request-reply-lane).

Probe and ACK are internal signals the framework uses only to check connection status. They
don't include business payload or metadata. They aren't put on the application queue or run
a handler.

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B (peer)

    Note over A,B: Every 5 seconds, a new ID is built only when no ID is pending
    A->>B: livenessProbe(id)
    alt A record from B within 15 seconds (ACK, reply, or message)
        B-->>A: livenessAck(id) or another record
        A->>A: [local] reset deadline to 15 seconds
    else No record from B within 15 seconds
        A->>A: [local] switch to not-ready, close connection
    end
```

### 3.1 ClientServer Uses Core's Connection Management

A ClientServer client connects to several Servers with one `DEALER` per channel and never addresses a
message to a particular Server. So it exchanges no check message with each Server, and **leaves
connecting, disconnecting, and reconnecting entirely to Core.**

| What happened | How it becomes known | Result |
|---|---|---|
| The Server process ended or the connection was reset | Core knows of the disconnect at once. | The Server leaves the selection candidates, and only requests waiting on that connection end with `Unavailable`. Core reconnects. |
| The disconnect isn't delivered, as with a power loss or a network cut | TCP keepalive and the TCP retransmission limit | The operating system drops the connection in about 15 seconds, and the rest is as above. |
| The Server paused receiving or its queue is full | Core's receive-flow state and HWM | The connection is kept, and another Server with room receives the message. The exception below the table applies. |
| The process is hung but its operating system still answers | Not checked separately. The exception below the table applies. | A request already sent ends by its own timeout. Once the queue is full, Core skips the Server. In automatic discovery, [ClientServer channel §7](03-client-server-channel.en.md#descriptor-removed) defines whether the connection is closed when the owner lease expires and the descriptor disappears. |

**Linux can drop the connection of a peer that is alive but does not read.** When the peer cannot take in what was sent for 15
seconds, Linux drops the connection even though the peer's operating system answers. This happens when the process is hung, does
not read, or reads very slowly. Windows does not drop it in that case. It is the same whichever of the Client and the Server does
not read, and what follows is as in the first row of the table. When replies still wait on a connection that
was not dropped before, the [60-second rule](03-client-server-channel.en.md#reply-wait-stall) applies on both operating systems.

The framework sets the following [Core options](../../../../../../../core/doc/spec/core/socket/README.en.md) on both the
Client and the Server socket of ClientServer. The values match the 5 and 15 seconds of §2, and the application can't
change them.

| Core option | Value | Meaning |
|---|---:|---|
| `ZLINK_OPT_TCP_KEEPALIVE` | `1` | Turns the connection check on. |
| `ZLINK_OPT_TCP_KEEPALIVE_IDLE` | `5` | Starts checking after 5 seconds with no traffic. |
| `ZLINK_OPT_TCP_KEEPALIVE_INTVL` | `5` | Checks again every 5 seconds. |
| `ZLINK_OPT_TCP_KEEPALIVE_CNT` | `2` | Drops the connection after two checks with no answer. |
| `ZLINK_OPT_TCP_MAXRT` | `15000` | Drops the connection when sent data stays unacknowledged for 15 seconds. On Linux, also when the peer has no room to receive for 15 seconds. |

An option the operating system doesn't support follows that system's default behavior. Windows doesn't allow the number of
checks to be changed (10), so it takes about a minute to notice the loss of a connection with no traffic. When data has been
sent, it is 15 seconds on Windows too. The options don't apply to IPC or
inproc. A connection where neither side has anything to send can stay open indefinitely, and the framework doesn't close
a connection because nothing was received.

## 4. Classic Fanout

Classic fanout's PUB socket only sends and the SUB socket only receives. Since a subscriber
can't send an ACK on the same physical connection, `livenessProbe` and `livenessAck` aren't
used. A subscriber judges connection status by receiving a one-directional check record the
publisher sends.

A subscriber follows these rules so it can distinguish publisher connections from each other.

- In automatic discovery, one SUB socket and receive loop is built per publisher descriptor.
- In manual mode, one SUB socket and receive loop is built per endpoint.
- Multiple publishers aren't connected together to one SUB socket.

This separation is needed so one publisher's timeout doesn't cause a different publisher to
become not-ready.

A publisher sends a one-directional check record to the same PUB endpoint every 5 seconds,
regardless of whether it's sending application events. This record is called a
[liveness beacon](../00-foundation/02-glossary.en.md#liveness-beacon). The beacon uses the
following reserved value on a local
[Spot](../00-foundation/02-glossary.en.md#spot) — a logical instance with an address and state
that stays reachable by the same global ID even if its running node changes — as its
[Topic](../00-foundation/02-glossary.en.md#topic), the value that picks which local Spot
subscription receives a message within the same ChannelName.

| Frame | Precise value |
|---|---|
| Topic frame | `01 5A 4C 46 31` |
| Payload frame | `5A 46 01 01` |
| Frame count | Exactly 2 |

The restriction on application topics starting with this topic and the subscriber's topic
registration rules are defined by
[Channel messaging](02-channel-messaging.en.md#7-the-boundary-with-classic-fanout-reserved-liveness-beacon-topic).

A subscriber marks a publisher ready once it first receives, on that publisher's socket, one
of the following.

- A well-formed application fanout record
- An exactly-formatted liveness beacon

Afterward, it updates the last-receive time whenever it receives either. If nothing is
received for 15 seconds, only that publisher is switched to not-ready and its dedicated
socket is closed. It reconnects with a new socket per the current connection configuration.
These 15 seconds also stop while the host can't get a permit and doesn't read ([§3](#receive-wait-deadline)),
because a new socket would lose the records that had already arrived at the old one.

Since the beacon uses the same PUB socket as application records, it also follows that
socket's Classic fanout loss rule
([Channel messaging](02-channel-messaging.en.md)). By default, a beacon published while a
subscriber's receive queue is full is dropped and doesn't arrive again later. When the host
receives a record that was left in the queue while it had stopped reading, 15 seconds are measured anew from
that moment. When no record was left, the remaining time continues.

On a socket where the publisher has enabled `NoDrop`, if even one pipe matching the beacon
topic isn't ready during a beacon cycle, that beacon isn't delivered to any subscriber. A
subscriber that receives neither a beacon nor an application record for a 15-second period
that includes that beacon marks the publisher not-ready.

Conversely, it's a false positive if one peer monopolizes the receive stage so a different
peer's check signal is delayed.

- **The framework caps the amount it receives consecutively on one connection.** This is so one
  peer's traffic volume doesn't change a different peer's ready determination. Once the cap
  is reached, remaining receive work is deferred to the next opportunity and processing moves on
  to other connections and check signals. This cap isn't only for Classic fanout — the same
  rule applies to every path handling multiple connections in one receive stage (RouteMesh,
  ClientServer, service connection, STREAM). A check signal can arrive on a connection of any
  topology, and the same false positive occurs on any path if one connection monopolizes the
  receive stage.
- **The framework applies count, byte, and elapsed-time caps together, whichever is reached
  first.** With
  only one axis, a different axis could be used to monopolize. The next rotation starts from
  the connection immediately after the one where processing stopped. Always iterating from the
  start would keep pushing back later connections even with a cap in place.
- **Where one socket represents several peers, accounting is done per peer, not per
  socket.** Counting per socket would let one peer behind that socket use up a different
  peer's share.

**The count cap is fixed at 64 per rotation.** The byte cap and elapsed-time cap are
**Per-language discretion.** Even with different values, the rotation always restarts from
right after the connection that stopped, and no connection monopolizes the receive stage
indefinitely, so the observable outcome — that other peers get a chance to process check
signals — is the same. The check criterion is whether a slow consumer on one connection
stops check-signal processing on other connections.

A beacon isn't an application event. A subscriber doesn't do the following.

- Doesn't send a response to the publisher.
- Doesn't deliver it to an application queue or fanout handler.
- Doesn't build an application message trace.
- Doesn't increment a fanout application receive metric.

If the topic is the reserved value but the payload differs or the frame count isn't 2, it's a
protocol error. The subscriber doesn't deliver that record to the application or recognize it
as a normal receipt. Only that publisher is immediately switched to not-ready, and only that
publisher's socket is closed.

## 5. Ready and Failure Determination

Information published to the Store so a remote endpoint and identity can be found is called a
[descriptor](../00-foundation/02-glossary.en.md#descriptor). Neither the existence of a descriptor nor
acceptance of a connect request is enough to make a connection ready.

| Connection method | Condition to become ready |
|---|---|
| RouteMesh | Completes the transport connection, service handshake, identity/generation verification, and handler preparation. A RouteMesh service handshake finishes when the peer's ADMIT is received on the current Core selected route and that route and the expected identity and generation match; receiving HELLO, local registration, or sending ADMIT alone doesn't finish it. A RouteMesh Object Client pair with no Server membership is excluded from ready targets. |
| ClientServer | Core has completed the connection to that endpoint. Weight doesn't change ready; it only decides whether the Server is a candidate for a new call. |
| Classic fanout | The per-publisher SUB socket is connected, the descriptor or manual endpoint relationship is valid, and the first normal application record or beacon is received. |

A connection is immediately removed from the ready target list when any of the following is
confirmed.

- The peer sent an orderly close.
- A ClientServer or Fanout connection received a transport error or disconnect event. A RouteMesh
  disconnect event is a trigger to query the snapshot again, and the decision uses the selected-route
  condition below.
- The RouteMesh peer deadline was exceeded.
- No record was received from a fanout publisher for 15 seconds.
- Identity, [lifecycle generation](../00-foundation/02-glossary.en.md#lifecycle-generation) (which
  distinguishes different process runs using the same RID), or security verification failed.
- Core's selected route disappeared or changed to a new route generation. The new route goes
  through handshake admission again.
- The host became `Draining`, `Stopped`, or `Error` and no longer allows new target
  selection.

Connection replacement uses the node RID, security identity, and lifecycle generation
supplied by the current descriptor as the admission fence. Once these descriptor expectations
form a complete set, an endpoint-only manual intent with generation 0 cannot weaken this check. The `connection_id` of a monitor event is used only for diagnostics and correlation,
never as a physical-pair fence, send/reply target, or reconnect condition. Core owns physical
pipe selection and replacement ([Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.en.md#101-observing-the-selected-route)). The framework observes the selected route
per RID through the snapshot and `ZLINK_POLLROUTE` of [Core ROUTER §10.1](../../../../../../../core/doc/spec/core/socket/07-router.en.md#101-observing-the-selected-route), and decides the
logical admission of that route from the descriptor's RID, security identity, and lifecycle
generation. It does not reconstruct the selected route from the order of monitor events.

Orderly close and transport disconnect don't wait 15 seconds. A late ACK or frame from a previous physical connection cannot change the new connection state. The framework processes Spot, Actor, and Channel messages as Core returns them without a second generation decision.

<a id="ended-admitted-generation"></a>
When a selected route ends, the framework keeps the admission it confirmed on that route as the RID's
**ended admitted generation**. When Core returns an application record it already received on the ended
route, the framework delivers it if the record's route generation is the current admitted route or that
RID's ended admitted generation. An ended admitted generation is never used for the handshake or for a
new route's admission — a new route goes through HELLO and ADMIT again, and application records received
before that are rejected.

The framework clears the ended admitted generation at the following time.

| What happened | When it is cleared |
|---|---|
| Another route on the same RID completes admission, the lifecycle generation changes, or expiry cleanup | At once |
| The descriptor is withdrawn or the connection intent is removed | When a receive started after that finds no record for Core to return |

Core can already hold records that the peer sent before it withdrew its descriptor. So on a withdrawal or
the removal of a connection intent, the framework delivers those records first and then clears the ended
admitted generation. The connection intent of a peer that has no descriptor is removed after this
generation is cleared; [MeshNode §7.1](../03-spot-actor/03-mesh-node.en.md#71-peer-connection) defines the
cases that remove an intent at once without waiting for delivery. When the framework holds back a
receive and doesn't read from Core, that doesn't count as having no record to return.
[Location runtime §4.1](../05-location-relocation/01-location-runtime.en.md#41-validating-a-target-descriptors-owner-lease)
defines how the source of these records is checked after a peer that shut down normally released its owner lease.

Even if the physical disconnect of an expired peer fails, the runtime completes that peer's
local admission and pending-operation cleanup and notifications, then processes the remaining
expired peers in the same tick. `NOT_FOUND` is accepted as an already completed termination.
Other errors are passed to the existing runtime error reporting path after independent cleanup
finishes, preserving their original causes.

One peer's failure doesn't turn the whole host `Error`. Other ready peers and the local
[Owner](../00-foundation/02-glossary.en.md#owner) — the MeshNode that actually runs the Actor or
Spot on this host and manages its application queue — keep processing. Without a ready peer, the result of a Channel call follows [the Framework API channel selection result](../00-foundation/06-framework-api.en.md#channel-selection-result).
The framework doesn't hide a failure by extending the timeout.

## 6. Connection Loss and Reconnect

The identifying information linking a request and reply to the same call is called
[reply correlation](../00-foundation/02-glossary.en.md#reply-correlation). The framework uses this value to
complete a request's final result exactly once.

| When the connection was lost | Request handling |
|---|---|
| Before a binding operation starts | Follows the connection readiness rule in [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification). |
| Whether transport accepted it is unknown | Follows the resubmission boundary in [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification). |
| Already accepted | Ends exactly once, via one of a reply, request timeout, cancellation, `Shutdown`, or route failure. |

The resubmission boundary for a request or one-way message after connection loss is defined by
[Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).

[Core socket `zlink_connect`](../../../../../../../core/doc/spec/core/socket/README.en.md#zlink_connect)
owns transport reconnection to the same endpoint. The framework retains existing configuration
or current discovery descriptor intent, and each connection method recovers as follows.

- RouteMesh redoes the service handshake and identity verification once Core's selected route is ready.
- ClientServer is ready again once Core has reconnected. The framework does nothing more.
- A RouteMesh Object Client pair's `NotRequired` admission with no Server membership doesn't
  reconnect within the same manual configuration generation.
- A previous connection ID, reply route, session binding, and ready state aren't reused.
- Classic fanout creates a new SUB socket for that publisher.
- A fanout connection isn't ready before receiving the first normal record.
- Even with the same RID, if the lifecycle generation differs from the current discovery
  descriptor, it's treated as a new process run. Generation values' numeric magnitude isn't
  compared.

## 7. Location Store and Host Termination

The period during which a host keeps current owner eligibility is called an
[owner lease](../00-foundation/02-glossary.en.md#owner-lease). Owner lease and descriptor are the basis for
discovery and object placement, but don't prove a transport connection is ready.

Even if Store polling fails, transport status checking for already-connected peers continues.
Conversely, receiving a probe, ACK, or beacon doesn't re-validate an expired owner lease or
object owner.

The owner lease renewal interval and transport connection check interval aren't the same
value. The two values aren't merged into the same public option.

Even after a runtime's `Relocate`, which moves stateful workload, or `Shutdown` blocks new
application work, a connection needed for already-accepted reply/relocation/STREAM processing
can be kept up to the deadline. This connection isn't included in new target selection.

When terminating, the liveness timer, transport monitor subscription, and
pending callback are finished before the connection is closed.

<a id="mesh-close-linger"></a>
**Messages sent before the close.** When a normal `Shutdown` closes a RouteMesh `ROUTER` socket, it gives
the peers time to receive the replies and notifications that Core accepted before the close. The framework
leaves this wait to Core by setting the linger of the socket to the following value. It doesn't wait or
resend on its own.

| When | Linger of the RouteMesh `ROUTER` socket |
|---|---|
| From socket creation, while the host runs | 0 |
| Just before a normal `Shutdown` closes the socket | The shorter of 1 second and the remaining [deadline](../00-foundation/02-glossary.en.md#drain-deadline) |
| The deadline has passed, the stop is forced, or startup failed | 0 |

- A normal `Shutdown` doesn't disconnect the peers one by one. It cleans up the logical state of the peers
  and then closes the socket. The connection registrations go away with the socket, so the disconnect for an
  intent removed while the host runs ([MeshNode §7.1](../03-spot-actor/03-mesh-node.en.md#71-peer-connection)) isn't called here.
- It computes the time left until the same host deadline again for each socket, just before it closes that
  socket. Less than 1 ms counts as 0.
- This time doesn't guarantee delivery. If a peer doesn't receive within it, the remaining messages can be
  discarded.
- The limit is 1 second so that a peer that doesn't respond can't hold the stop of the host for long.
- The socket of a ClientServer Server follows [ClientServer channel §6](03-client-server-channel.en.md#6-drain),
  and the STREAM socket follows [STREAM session §4.1](../04-session/01-stream-session.en.md#close-linger).

## 8. A Liveness Determination Does Not Change Authority

The public behavior is defined by
[Failure Handling And Failover Scope 「4.4 Distinguishing Instance Spot Cold Activation From
Owner Failure」](../05-location-relocation/06-failure-failover-policy.en.md#44-distinguishing-instance-spot-cold-activation-from-owner-failure).
This section only assigns the responsibilities that produce that result.

- **The liveness subsystem publishes peer and owner-lease availability evidence only.** The
  location resolver reads the evidence together with authority and produces a closed lookup
  result.
- **Only the lifecycle component releases authority, through an explicit `Close`,
  `IdleEvicted` cleanup, or another formal lifecycle operation.** A liveness determination by
  itself doesn't change authority.
- **The activation coordinator doesn't consume a liveness event directly; it receives only a
  resolver `Missing` result.** This keeps connection-failure detection from leaking directly
  into object creation, relocation, or owner-takeover policy.

## 9. Observability Information

The result of copying runtime state at a specific point in time into a read-only value is
called a [snapshot](../00-foundation/02-glossary.en.md#snapshot). A runtime snapshot distinguishes the
following states.

- Configured intent
- Connecting
- Admitted
- Ready
- Reconnecting
- Last failure

Orderly disconnect and exceeding the peer deadline are recorded with different reasons.
Metric labels don't include endpoint, RID, or connection ID. Individual identity is only
provided via a count-limited snapshot and trace.

### Application Job Pressure and Route State

When a host's Application Job Queue pressure is `paused`, that alone doesn't change route
readiness, host readiness, or transport liveness. Existing per-topology progress evidence and
deadlines determine liveness. Receive flow applies to RouteMesh ROUTER-ROUTER
two-lane sockets and ClientServer DEALER-ROUTER single-lane sockets; it excludes
PUB/SUB and STREAM.
The runtime applies the current absolute pressure state to a new eligible socket before
publishing its route; this ordering is the same for `running` and `paused`.

## 10. Verification Requirements

Only using the public surface (`livenessProbe`/`livenessAck`/liveness beacon wire format, the
value reaching an application message handler, the state a connection/runtime snapshot shows,
and the error a Channel call returns), the following is confirmed. Each item ties to one
contract test. Values that the public surface doesn't show are listed separately at the end, under
"Verified inside the runtime".

**Bidirectional check**

- RouteMesh sends a probe every 5 seconds. One
  pending ID per connection — only the same ID is resent before an ACK.
- Only the first ACK matching the current connection's current ID removes the awaited ID.
  Every record received on the current connection refreshes the deadline; a record from a
  different connection doesn't. Probes are sent every 5 seconds even while application
  traffic flows.
- When every receive path of the current admitted connection is blocked, the connection
  becomes not-ready and closes 15 seconds after the last receipt. Orderly close and transport
  error take effect immediately.
- A duplicate or previous-ID ACK on the current connection refreshes the deadline and leaves
  the awaited ID unchanged. A record from another peer or pair, or from a previous lifetime,
  doesn't refresh the target deadline.
- Probe and ACK aren't delivered to an application handler.
- An ACK carries the greatest Store time that the sending host received directly from the Store, and
  the Store ID. It doesn't carry a time heard from another host. An ACK from a host that has never
  received a Store response, or that doesn't use a Location Store, has neither value.
- A host that was paused until more than `renew interval + renew timeout` (8 seconds by default) passed
  since the start of its last renewal attempt sends a probe with a new ID instead of the awaited ID
  when it resumes.
- In RouteMesh, even while one node's Application connection is `PAUSED`, both nodes keep
  the connection as long as that node receives replies on the pair's Completion connection,
  the peer receives that node's requests, and each receive interval stays under 15 seconds.
- When handlers are held so that job memory stays at its limit for 20 seconds and are then released, the
  RouteMesh connection isn't closed meanwhile and every waiting record is processed once. If the peer
  process ends while the limit holds, the peer is removed at once by the disconnect event. A peer that stopped
  responding is closed once the time during which it could be read adds up to 15 seconds, even if the limit is
  reached and released every 10 seconds.

**ClientServer**

- The connection stays open with no business message in either direction, and no message made by the framework
  passes over it meanwhile.
- When the Server's network is cut, that Server leaves the candidates in about 15 seconds, and only requests
  waiting on that connection end with `Unavailable`. On Windows it is about a minute for a connection with no
  traffic (§3.1).
- When the Server comes back, it becomes a candidate again with no further action by the framework.
- The framework doesn't close the connection of a `PAUSED` Server.

**Fanout**

- When the combined number is held at its limit for 20 seconds and then released, no new SUB socket is made
  meanwhile and every record that had arrived is received.
- Uses a dedicated SUB socket per publisher. Only becomes ready after the first normal
  application record or beacon.
- The beacon uses the precise topic/payload/2-frame format, and doesn't build ACK, application
  dispatch, trace, or application metric.
- A format error on the reserved topic immediately turns only that publisher not-ready and
  isn't delivered to the application.
- While one peer keeps flooding messages, the other peers' messages and liveness keep
  progressing, and the next rotation after the cap is reached starts from right after the
  connection that stopped this time. The count cap of 64 is the common rule and the byte and
  elapsed-time caps are language discretion, so the values themselves aren't judged (§4).

**Failure isolation and authority**

- One publisher's 15-second timeout and one peer's failure don't turn a different connection
  or the host state `Error`.
- Transport checking continues even during a Store polling failure. Transport ready doesn't
  re-validate an expired owner lease.
- A liveness determination alone doesn't release an owner lease or object authority — release
  is only observed through an explicit cleanup by the lifecycle component, or a call that
  goes through a formal lifecycle operation.

**Reconnect and termination**

- A RouteMesh reconnect redoes service handshake and identity verification, and doesn't reuse a previous
  connection's completion/binding/ready state.
- Automatic discovery excludes, at the descriptor stage, a pair where both sides are Object Client with
  no RouteMesh Channel Server membership. Manual closes a pair meeting the same conditions as
  `NotRequired` before ready, doesn't retry the same configuration generation, and doesn't
  build probe/deadline.
- Even if reply, timeout, cancellation, disconnect, and shutdown race, the request result
  completes exactly once. Verify resubmission against
  [Submit and completion §5](../01-execution/01-submit-and-completion.en.md#5-backpressure-and-error-classification).
- No liveness timer, subscription, or callback remains after `Relocate`/`Shutdown`.
- Between two nodes with no other traffic, where the peer keeps its connection and keeps reading and at least
  1 second is left until the deadline, the small messages that a normal `Shutdown` sent just before it closed
  the socket reach the peer. The peer's request that waited for the reply succeeds, and the Session disconnect
  notification of the current binding runs the callback of the peer's Actor once.
- A normal `Shutdown` ends with `Stopped/None` within the deadline even when messages remain for a peer that
  doesn't respond.
- C++/.NET/JVM/Node.js provide the same fixed times and observed results.

**Verified inside the runtime**

- The linger of the RouteMesh `ROUTER` socket matches the table in [§7](#mesh-close-linger) while the host runs,
  in a normal `Shutdown` with more than 1 second left, in a normal `Shutdown` with less than 1 second left, after
  the deadline has passed, in a forced stop, and after a failed startup.
- A normal `Shutdown` doesn't call disconnect for each peer before it closes the socket.

---

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 04. Network Listener Identity](04-network-listener-identity.en.md) · [Next: 06. Service Wire Protocol](06-wire-protocol.en.md)

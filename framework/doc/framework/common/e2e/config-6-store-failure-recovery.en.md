<!-- framework-adapter-nav:start -->
[E2E Index](README.en.md) | [Previous: Resilience](config-5-resilience-lifecycle.en.md) | [Next: Monitoring](config-7-monitoring.en.md)
<!-- framework-adapter-nav:end -->

# Config 6 — Location Store Failure

The Location Store keeps the current location of services and stateful objects, and the completion
result of a request that finished after relocation. An Actor/Spot state-handoff payload and an
Instance Spot's first message are not stored; they are sent directly between nodes. If the Store stops
responding briefly, an already-ready transport connection is not immediately dropped. Actors and
Spots that are already running do not stop just because the Store stops either. An owner stops running
them when it confirms that it has lost the execution right, or when it has been cut off on its own.

This config builds Store outages, delays, recovery, and provider crashes as real processes, and
confirms public status, operation results, and application handler evidence. The E2E client does not
directly read or interpret descriptors, owner leases, authority rows, or relocation chunks.

## 1. Verification Scope

- Normal baseline and polling-based automatic discovery
- Retaining existing connections during a Store outage and holding off new topology changes
- Excluding a stale provider and replacing it after the owner lease expires
- Continued execution of running Actors and Spots during a Store outage, and recovery
- Isolation of application processing that has nothing to do with a slow Store response
- The relocation result during a Store outage, long-running relocation, and owner replacement
- Public operational query pagination and capacity results

## 2. Deployment Configuration

| Role | Count | Purpose and reason for separation |
|---|---:|---|
| Location Store | 1 | Provides automatic topology, object location, and owner leases. It is one Location server container, and the harness can stop or delay only this container. |
| Provider | 2 | Provides Channel handlers, Actor/User Spot/Instance Spot factories, and the relocation adapter. |
| Consumer | 1 | Is the Object Client and Channel caller. Provides the public RouteMesh/Host status and object operation endpoints. |
| E2E client | 1 | Calls only the role servers' public application endpoints. |

The owner lease renew interval, TTL, owner isolation timeout, polling interval, and Store failure grace
are specified in the runner configuration. Time boundaries are computed from these values plus tolerance, with no
arbitrary settle sleep added. The runner stops and restarts the Store process and provider process
from the outside.

## 3. Common Run And Judgment Method

Each scenario uses a fresh Store namespace and object IDs. Store failure is confirmed by public
status and operation result, and after recovery, both status-ready and actual request success are
confirmed. The status observer is not assumed to deliver every intermediate state — the final
`GetStatus` is cross-checked instead.

To restart the Store, start the stopped container again as it is. Replacing it with a new container
makes a different Store without records, and every running host then discards all of its objects
([Deciding The Execution Right And Rejoining](../spec/server/05-location-relocation/01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)).

When confirming that an application handler processes a request unrelated to the Store, the Store
proxy's response gate is controlled by an application signal. Small differences in latency
percentiles are not compared against a flaky threshold.

## 4. Scenarios

### Track A — Verify The Normal State And Polling

#### SF-A1 Store Normal-State Baseline

Priority: `P0`

To judge Store-failure scenarios, the same topology must first be confirmed ready and processing
requests in the normal state.

**Verification question:** Do the two providers appear as ready targets, with Channel requests
processed by either?

- Starting condition: The Location Store, providers A and B, and the consumer are running normally.
- Procedure: The consumer's public RouteMesh status is read, and 20 distinct requests are sent.
- Verification: Status reports a ready-target count of 2, and each of the 20 requests receives one
  reply. The combined handler count is 20.
- Detailed behavior: verifies [Normal Processing Order](../spec/server/05-location-relocation/01-location-runtime.en.md)
  and [Read And CAS](../spec/server/05-location-relocation/01-location-runtime.en.md#61-read-and-cas).

#### SF-A2 Reflect Provider Changes Through Polling Without A Watch

Priority: `P1`

Even a Location Store with no provider-specific watch must be able to refresh topology through
bounded snapshot polling.

**Verification question:** Are provider additions and removals reflected in public status and
request targets within the configured polling interval?

- Starting condition: A Store extension that provides only polling, and provider A, are ready.
- Procedure: Provider B is started, and the increase in ready targets is awaited. B shuts down
  normally, and the decrease in targets is awaited.
- Verification: After B is added, both providers can process requests; after removal, only A does.
  All waits are computed from the polling interval plus common tolerance.
- Detailed behavior: verifies [Location Runtime §3](../spec/server/05-location-relocation/01-location-runtime.en.md#4-finding-running-nodes-and-their-capabilities).

### Track B — Verify The Fail-Static Boundary During A Location Store Outage

#### SF-B1 Keep An Existing Connection During A Store Outage

Priority: `P0`

A Store polling failure alone does not drop a transport that is already ready. As long as peer
liveness is normal, messages can keep being processed over the existing connection.

**Verification question:** Do requests to the existing provider still succeed while the Location
Store is down?

- Starting condition: The SF-A1 baseline has passed, and both peers are ready.
- Procedure: While continuous requests are being sent, the runner stops the Location Store. Request
  results and status are read within a verification window shorter than the owner lease TTL.
- Verification: Requests over the existing connection keep receiving replies. Status may provide a
  formal degraded reason, but it does not immediately remove a ready transport for a Store error
  alone.
- Detailed behavior: verifies the fail-static boundary in [Location Runtime §4](../spec/server/05-location-relocation/01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage).

#### SF-B2 Distinguish Existing Connections From New Discovery Past The Failure Grace

Priority: `P1`

Once the failure grace has passed, a new provider that cannot be verified against the Store is not
added as a connection target. An already-ready transport can be kept as long as its own liveness is
normal.

**Verification question:** During a long Store outage, do existing requests keep succeeding while a
new provider is not added to targets?

- Starting condition: Only provider A is ready, and a failure grace is specified.
- Procedure: The Store is stopped for longer than the grace, and provider B is started. Requests keep
  going to A.
- Verification: A's requests succeed, and B is not added as a ready target in public status. B enters
  the current target set only after the Store recovers.
- Detailed behavior: verifies [Location Runtime §4](../spec/server/05-location-relocation/01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage).

#### SF-B3 A Store Outage Alone Does Not Stop Running Objects

Priority: `P0`

When the Store stops, no one can change an owner, so running Actors and Spots keep processing with no
time limit until the Store comes back. Only work that needs the Store fails, such as creating something
new, looking up a location for the first time, or starting a new relocation.

**Verification question:** During a Store outage longer than both the owner lease TTL and the owner
isolation timeout, do the requests and timer of a running Instance Spot continue, while only the
creation of a new object ends in `Unavailable`?

- Starting condition: The consumer-provider connection is ready, and the provider has an active
  Instance Spot and a periodic timer. `RouteCacheMaxAge` is the default, and before the Store is
  stopped the consumer has already sent a request to this Instance Spot and succeeded. The consumer is
  also a RouteMesh peer that uses the same Location Store. Before the outage it has been connected to the
  provider long enough (10 seconds or more by default) for the two to exchange ACKs that carry Store time,
  and this connection stays up until the test ends. When the Store is stopped, Store time stops too.
- Procedure: The Store is stopped, and the runner waits longer than the owner isolation timeout. A
  request is sent to the same Instance Spot, and the timer's application evidence is read. Creation of
  a new Actor is requested with an ID used for the first time. After the Store is restarted, the same
  creation is requested again.
- Verification: While the Store is stopped, the request still succeeds on the same instance, and the
  timer callback evidence keeps increasing. The new Actor creation ends in `Unavailable`, and succeeds
  after recovery. The Instance Spot is still the same instance after recovery.
- Detailed behavior: verifies [Object Routing And Creation Recovery](../spec/server/05-location-relocation/06-failure-failover-policy.en.md#4-object-routing-and-creation-recovery)
  and [Execution Right During A Store Outage](../spec/server/05-location-relocation/01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage).

### Track C — Distinguish A Stale Provider From Its Lifecycle

#### SF-C1 Exclude A Crashed Provider After Its Lease Expires

Priority: `P0`

Even if a provider terminates without clearing its descriptor, once the owner lease expires it can no
longer be used as a current ready target.

**Verification question:** After provider B crashes, is B dropped from ready targets and are
follow-up requests handled only by A?

- Starting condition: A and B are ready and have each processed a baseline request.
- Procedure: The runner force-terminates B and waits for the configured owner lease to expire and
  public status to converge on the current target set. 20 follow-up requests are sent.
- Verification: B does not appear in status's ready peers/targets, and A processes all 20. Repeated
  timeouts against B's endpoint are not treated as success.
- Detailed behavior: verifies [Finding Running Nodes And Their Capabilities](../spec/server/05-location-relocation/01-location-runtime.en.md#4-finding-running-nodes-and-their-capabilities).

#### SF-C2 An Orderly Shutdown Does Not Wait For Lease Expiry

Priority: `P1`

An orderly shutdown blocks new selection first and clears owner information, so unlike a crash it does
not need to wait for TTL expiry.

**Verification question:** Is B excluded from status immediately after its `Stopped/None`, with A
continuing to serve?

- Starting condition: A and B are ready.
- Procedure: Public Shutdown is called on B, and the Host terminal is awaited. Consumer status is
  polled immediately, and follow-up requests are sent.
- Verification: B drops out of new targets and only finishes already-accepted work within a bounded
  time. After the shutdown terminal, A processes every follow-up request.
- Detailed behavior: verifies [Host Maintenance §10](../spec/server/05-location-relocation/05-host-relocation-flow.en.md#13-relocate-completion-and-failure).

#### SF-C3 A Previous Owner's Lifecycle Cannot Change The Replacement

Priority: `P0`

Even if the same role restarts quickly, a late lease action or message from the previous process must
not remove the new lifecycle from being current.

**Verification question:** Does the replacement keep its ready state and request handling even after
the paused old process resumes?

- Starting condition: Provider A is process-paused so its lease expires, and replacement A2 is
  started and made ready.
- Procedure: A2 processes a marker request, then old A resumes. Requests with different markers keep
  being sent.
- Verification: Public status keeps A2 as the current ready peer, and requests are each processed
  once by A2. Old A's handler evidence does not increase.
- Detailed behavior: verifies [Failover Policy §3](../spec/server/05-location-relocation/06-failure-failover-policy.en.md#3-channel-target-and-connection-failure).

#### SF-C4 Resolve A Host With Multiple Service Roles Under One Lifecycle

Priority: `P0`

Even if one process provides multiple MeshNodes, ClientServer Servers, and a fanout publisher, after a
host crash/restart, every role must converge on the same current lifecycle.

**Verification question:** After a multi-role host replacement, do all roles become ready on the new
process, with the old roles not selected?

- Starting condition: One host provides two RouteMesh Channels, a ClientServer Channel, and a fanout
  publisher, all ready.
- Procedure: The host is force-terminated, and a replacement is started. Once each public status is
  ready, one marker per role is sent.
- Verification: The replacement handler processes every marker exactly once, and old-process evidence
  does not increase.
- Detailed behavior: verifies [Transport Liveness §6](../spec/server/02-channel-transport/05-transport-liveness.en.md#6-connection-loss-and-reconnect).

#### SF-C5 Read A Public Operational Query In Bounded Pages

Priority: `P0`

Returning a namespace with many objects all at once makes response size and memory use unbounded.
Public operational queries must use a page size and a continuation token.

**Verification question:** Reading 1,001 objects with page sizes 1/100/1000 yields all of them with
no duplicates or gaps?

- Starting condition: 1,001 ready objects are created through public manager operations.
- Procedure: For each page-size variant, the public query is repeated from the first page until
  continuation ends.
- Verification: Each page's item count never exceeds the requested cap, and the total logical IDs are
  exactly 1,001. The continuation token is not interpreted or modified by the client.
- Detailed behavior: verifies [Location Runtime — Querying The Current Location From Operational Tools](../spec/server/05-location-relocation/01-location-runtime.en.md#74-querying-the-current-location-from-operational-tools).

#### SF-C5A Distinguish Object States In ID And Page Queries

Priority: `P0`

For public object queries, a missing exact lookup is empty and no page item is returned. Only existing
objects return `Creating`, `Ready`, or `Unavailable` entries. A Store query failure must not return a
partial page as normal.

**Verification question:** Is Missing empty/absent while the three object states agree as entries,
with Store failure returning a whole-page error?

- Starting condition: Prepare a missing ID, an object held at a creation gate, a Ready object, and an
  Unavailable object after owner loss.
- Procedure: Query every ID and a bounded page containing the same objects. On a fresh fixture, fail
  the Store request and repeat the page query.
- Verification: The missing exact lookup is empty and no page item exists for its ID. `Creating`,
  `Ready`, and `Unavailable` objects return matching state entries in ID and page queries. The
  Store-failure variant is a whole-page error with no items or continuation token.
- Detailed behavior: verifies [Location Runtime — Querying The Current Location From Operational Tools](../spec/server/05-location-relocation/01-location-runtime.en.md#74-querying-the-current-location-from-operational-tools).

### Track D — Converge On Current Topology After Store Recovery

#### SF-D1 A Short Outage Does Not Unnecessarily Change Existing Connections

Priority: `P0`

If the Store recovers within the failure grace, the last stable target set and current connections
can be kept while reconciling against the fresh snapshot.

**Verification question:** Do the same providers keep processing requests across a short Store
outage?

- Starting condition: A and B are ready, and a continuous request workload is running.
- Procedure: The Store is stopped for less than the owner lease TTL, then restarted. The workload is
  kept running until status recovers to ready.
- Verification: Every request receives one terminal result each, and the current provider set stays
  A and B. There is no unnecessary re-registration call in application evidence.
- Detailed behavior: verifies [Execution Right And New Work During A Store Outage](../spec/server/05-location-relocation/01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage).

#### SF-D2 Keep Only The Live Provider After A Long Outage

Priority: `P0`

While the Store is stopped, Store time also stops, so leases do not expire. After recovery, a live
provider renews the same lease and continues as it is. The lease of a provider that crashed during the
outage must expire, and that provider must leave the target set.

**Verification question:** After a long-outage recovery, does the still-running A stay while only the
crashed B is excluded?

- Starting condition: A and B are ready. The consumer is also a RouteMesh peer that uses the same Location
  Store, and before the outage it has been connected to A long enough (10 seconds or more by default) for the
  two to exchange ACKs that carry Store time. The connection between A and the consumer stays up after B is
  terminated too. When the Store is stopped, Store time stops too.
- Procedure: The Store is stopped for longer than the TTL, and B is force-terminated during that
  time. The Store is restarted, and A's requests are sent until consumer status converges.
- Verification: Requests to A keep succeeding while the Store is stopped too, and after recovery there
  is one ready target, A. B is not auto-created as a replacement or sent to along the old route.
- Detailed behavior: verifies [Deciding The Execution Right And Rejoining](../spec/server/05-location-relocation/01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)
  and [Normal Processing Order](../spec/server/05-location-relocation/01-location-runtime.en.md).

#### SF-D3 Public Status Converges As Ready → Degraded → Ready

Priority: `P1`

The Application must be able to confirm Store failure and recovery from public topology status.

**Verification question:** Does one outage cycle's latest status reflect the normal, degraded, and
normal states in order?

- Starting condition: The consumer observer has received the initial Ready status.
- Procedure: The Store is stopped, and a degraded status is awaited; it is started again, and a Ready
  status is awaited.
- Verification: The sequence observed from the same source increases, and each stage's final
  `GetStatus` matches the actual Store/target state. The presence of every intermediate event is not
  required.
- Detailed behavior: verifies [Runtime Monitoring §3](../spec/server/06-observability/01-runtime-monitoring.en.md).

### Track E — Isolate A Slow Store Response From Application Dispatch

#### SF-E1 Unrelated Requests Are Processed While A Store Response Is Pending

Priority: `P1`

Slow Store I/O must not stall the entire event loop or application execution lane of the same
process.

**Verification question:** Does a Channel request unrelated to the Store complete while a Store query
is waiting on the response gate?

- Starting condition: The Store proxy can hold a specific query's response on an application signal,
  and the normal Channel handler does not use the Store.
- Procedure: A Store query is started through a public operation, confirming it is proxy-held. In
  that state, 100 Channel requests are sent and all complete, after which the Store response is
  released.
- Verification: The Channel requests each receive a reply before the Store gate is released. The
  Store operation also returns a formal terminal once released.
- Detailed behavior: verifies I/O-wait isolation in [Worker Offload](../spec/server/01-execution/02-handler-turn-and-execution-gate.en.md).

### Track F — Verify Public Results Of Relocation And Owner Recovery

SF-F3 is a retired number. It is not used again for another scenario.

#### SF-F1 Interpret Cross-Language Object Location And State

Priority: `P0`

An Actor/Instance Spot created by one language's runtime must be usable by a caller in another
language and a replacement runtime, with the same global identity and state.

**Verification question:** Across directional language combinations, is the same application state
obtained after create/request/relocation?

- Starting condition: The source and target languages provide the same stable type and public packet
  contract.
- Procedure: An object is created and its state changed in the source language. A caller in a
  different language sends a request, the object is relocated to the target language, and it is
  requested again.
- Verification: The public ID and ObjectGeneration are preserved, and the payload/reply and state
  values match in every direction.
- Detailed behavior: verifies interop in [Public Contract Governance](../spec/server/00-foundation/01-public-contract-governance.en.md).

#### SF-F2 A Long-Running Relocation Completes Within The Operation Deadline, And A New Call Is Allowed After A Failure

Priority: `P0`

Even if capture/restore takes a long time, it must be able to finish within the current relocation
operation's absolute deadline. A mid-way-failed operation is not auto-resumed — it is retried with a
new call the Application starts.

**Verification question:** Does a long-running relocation succeed, and does only a new relocation
succeed after a failed variant?

- Starting condition: Adapter capture can be held for a long time on an application signal.
- Procedure: The first relocation is kept running past several owner-lease renew intervals, but for
  less than the operation deadline, then released. A fresh object's second relocation is made to fail
  through an explicit target failure before the relay-ready reply, and a new call is started.
- Verification: The first operation succeeds, preserving state. The failed operation keeps its source
  location and state, and only the new operation ID's call completes at the target.
- Detailed behavior: verifies [The Complete Actor And Spot Relocation Flow](../spec/server/05-location-relocation/04-relocation-flow.en.md).

#### SF-F4 Distinguish ObjectGeneration And Owner Replacement Through The Public Ref

Priority: `P0`

Relocation keeps the same logical incarnation, and an explicit close followed by re-create makes a new
incarnation.

**Verification question:** Does relocation keep the ObjectGeneration, while close/recreate returns a
new, higher value?

- Starting condition: The initial public refs of an Actor and Instance Spot are saved.
- Procedure: Each object is relocated to a different node, and the ref is re-queried. It is then
  publicly closed/destroyed and recreated with the same ID: the Actor with `GetOrCreate`, the Instance Spot
  with a new message that carries Instance intent.
- Verification: After relocation, generation is the same as the initial one, with only the location
  changed to target. The recreate ref has a different, nonzero generation, and the previous exact
  ref's lifecycle call does not change the current object.
- Detailed behavior: verifies [Failover Policy §4.1](../spec/server/05-location-relocation/06-failure-failover-policy.en.md#41-logical-id-messaging-and-objectgeneration).

#### SF-F5 The Next Request Starts A New Activation After The Creating Owner Crashes

Priority: `P0`

An Instance Spot's first message lives only in the target's memory. If the owner crashes during cold
activation, that creation does not continue; the next request starts a new creation after the
remaining reservation is released.

**Verification question:** After the creating owner crashes, does the pending request end in one
failure, and is the follow-up request processed in a new activation?

- Starting condition: Instance factory initialization is held on an application gate.
- Procedure: A cold request is confirmed factory-held, and the owner process is force-terminated.
  Pending terminals are collected, and a new request is sent once the terminated owner's reservation
  can be released.
- Verification: The pending request ends in one formal failure, and its handler does not run. The
  follow-up request is processed once in a new activation. Old-owner evidence does not increase.
- Detailed behavior: verifies [First-Creating An Instance Spot On The Node That Received The Message](../spec/server/05-location-relocation/01-location-runtime.en.md#71-first-creating-an-instance-spot-on-the-node-that-received-the-message)
  and [Failure And Failover §4.4](../spec/server/05-location-relocation/06-failure-failover-policy.en.md#44-distinguishing-instance-spot-cold-activation-from-owner-failure).

#### SF-F6 Reflect Concurrent Changes During An Operational Query On The Next Page Cycle

Priority: `P0`

Even if objects are added/removed during a paged query, a single scan must not return duplicate IDs or
end with a continuation interpretation error.

**Verification question:** During concurrent create/delete, does each completed scan return bounded
pages and unique IDs?

- Starting condition: 1,001 ready objects and a page-size-100 query are prepared.
- Procedure: After receiving the first page, some objects are created/deleted, and continuation is
  read to the end. A new scan is then started.
- Verification: IDs within a single scan have no duplicates and respect the page cap. The second scan
  reflects the mutations completed by that point. The client does not modify the continuation token.
- Detailed behavior: verifies [Location Runtime — Querying The Current Location From Operational Tools](../spec/server/05-location-relocation/01-location-runtime.en.md#74-querying-the-current-location-from-operational-tools).

#### SF-F7 Large-State Relocation Restores Across The Chunk Boundary

Priority: `P0`

The Framework does not impose a relocation-adapter-specific size cap. It splits participant state
into chunks no larger than `RelocationPayloadChunkLimit`, transfers them directly from source to
target, and restores after checksum verification. A payload larger than
`RelocationInFlightPayloadBudget` still starts and completes as chunks flow in order.

**Verification question:** Are the chunk boundary, a state one byte larger, and a state larger than
the in-flight budget all preserved and restored?

- Starting condition: Separate fixtures contain deterministic participant state exactly matching the
  configured chunk limit, one byte over, and larger than the in-flight payload budget, built through
  the public application API.
- Procedure: Each object is relocated to a target node, and its state checksum/length is queried
  through a public request.
- Verification: Every state has the same checksum/logical length at the target and processes
  requests. The one-byte-larger state and the larger-than-budget state do not end in
  `Blocked/StateIncompatible` because of a size cap.
- Detailed behavior: verifies the chunk split and in-flight budget boundary in
  [The Complete Actor And Spot Relocation Flow](../spec/server/05-location-relocation/04-relocation-flow.en.md).

#### SF-F8 The Source Is Kept If The Target Owner's Lease Expires

Priority: `P0`

If the target owner stops being current during target preparation, a stale completion must not be
committed.

**Verification question:** If a target process pause makes the lease expire, does Relocate fail while
the source handler keeps running?

- Starting condition: Target adapter restore is waiting on an application gate.
- Procedure: After confirming restore-held, the target process is paused past the owner lease
  deadline. The process is resumed, and the gate is released.
- Verification: Relocate ends in a target-unavailable result, and the public current location is the
  source. The source's follow-up request succeeds, and the target handler receives no new workload.
- Detailed behavior: verifies [Failover Policy §5](../spec/server/05-location-relocation/06-failure-failover-policy.en.md#5-host-relocation-failure).

#### SF-F9 Old-Lifecycle Cleanup Does Not Remove Replacement Service Roles

Priority: `P0`

On a fast restart, a late cleanup by the old process removing the replacement service descriptor would
make a stateless service unavailable again. This scenario is kept separate from the policy of not
automatically replacing a stateful Actor/Spot owner.

**Verification question:** Does the replacement Channel keep being selected even after the old process
resumes?

- Starting condition: An old Channel provider is paused so its lease expires, and a same-role
  replacement provider is made ready.
- Procedure: A replacement Channel request is confirmed, then the old provider resumes, and the same
  request is repeated.
- Verification: Public status keeps the replacement provider as the current ready target, and every
  follow-up marker is processed exactly once by the replacement. This scenario does not judge Actor/
  Spot object location.
- Detailed behavior: verifies [Failover Policy §3](../spec/server/05-location-relocation/06-failure-failover-policy.en.md#3-channel-target-and-connection-failure).

#### SF-F10 Handle Many Accepted Requests Together With Relocation Completion

Priority: `P0`

Even if an object with many accepted requests moves, each request's reply and the relocation terminal
must not be duplicated or lost.

**Verification question:** During in-flight requests and large replies with a relocation, does each
operation get exactly one terminal?

- Starting condition: A stateful object's handler holds each request's reply on a per-request
  application signal.
- Procedure: Many requests with distinct IDs are accepted, then Relocate is started, and the signals
  are released. The signals of some requests are released only after the caller has received the successful
  Relocate terminal. After those requests end too, a follow-up request is sent.
- Verification: Each accepted request ends exactly once, in reply, timeout, or relocation failure. The same
  holds for a request that completes after Relocate ended.
  The Relocate terminal is also single, and the follow-up is processed once at the current target.
- Detailed behavior: verifies [Host Maintenance §7](../spec/server/05-location-relocation/05-host-relocation-flow.en.md).

#### SF-F11 Preserve Payload Values After Waiter Termination And Transfer Failure

Priority: `P0`

Even if the direct transfer fails explicitly before the relay-ready reply or a supported language
cancels its relocation waiter, a mutable application payload must not be reused for another
operation. The cancellation variant runs only where the exact interface supports it.

**Verification question:** After a common transfer failure and supported-language cancellation, does
a new relocation restore only its own payload checksum at the target?

- Starting condition: Two fresh objects with distinct deterministic payloads A and B are prepared.
- Procedure: The common variant makes A's direct transfer fail explicitly before the relay-ready
  reply; supported languages additionally cancel a pending waiter. B's relocation is then run.
- Verification: A's awaitable keeps its transfer-failure or supported cancellation result, and A is
  restored from source memory. B's target-state checksum exactly matches B, with no mixing of A's
  bytes. Each operation has exactly one terminal.
- Detailed behavior: verifies the payload identity binding and failure rules in
  [The Complete Actor And Spot Relocation Flow](../spec/server/05-location-relocation/04-relocation-flow.en.md).

#### SF-F12 No New Relocation Starts During A Store Outage, And The Source Keeps Processing

Priority: `P1`

The state-handoff payload is transferred directly from source to target, but changing the owner
requires a write to the Location Store. While the Store cannot be reached, the Framework does not
start a new relocation, and the object that was to be moved keeps running on the source. The reply of
a request that finishes after relocation is sent only after its result is recorded in the Location
Store.

**Verification question:** Does Relocate during a Store outage end in `Blocked/StoreUnavailable` while
the source keeps processing, and does a new Relocate after recovery move the same state?

- Starting condition: A stateful object is ready on the source, and the consumer has already sent a
  request to this object successfully. Only the Store is stopped and the hosts keep reaching each other,
  so that the source keeps its execution right until the follow-up request ends. In a separate variant, an application gate can hold the handler
  of a request that entered the queue before relocation and runs on the target.
- Procedure: The Location Store is stopped, and public Relocate is called. After the terminal, a source
  request is sent. The Store is started again, a new Relocate is called, and a target request is sent.
  In the separate variant, relocation finishes while the request is held, the Store is stopped, and the
  gate is released. The Store is then started again.
- Verification: Relocate during the outage ends once in `Blocked/StoreUnavailable`, and the source
  request succeeds. Recovery alone does not resume the earlier relocation, and the target request after
  the new Relocate succeeds with the same state. The separate variant's caller receives no reply while
  the Store is stopped, and receives exactly one terminal across the whole run.
- Detailed behavior: verifies [Host Relocation Flow](../spec/server/05-location-relocation/05-host-relocation-flow.en.md),
  [The Execution Right During A Store Outage](../spec/server/05-location-relocation/01-location-runtime.en.md#5-execution-right-and-new-work-during-a-store-outage),
  and [A Request That Finished After The Source Changed](../spec/server/05-location-relocation/01-location-runtime.en.md#93-handling-a-request-that-finished-after-the-source-changed).

### Track G — Verify Capacity Results Through Public Create/Relocation

#### SF-G1 Apply Actor/Spot/Stable-Type Limits Atomically

Priority: `P0`

If one creation uses several capacity limits together, it must not fail after consuming only some of
them.

**Verification question:** Does the number of successful concurrent creates respect every public
limit, and does capacity recover after a failed create?

- Starting condition: The Actor total, Spot total, and stable-type limits are set to small distinct
  positive numbers.
- Procedure: Multiple callers concurrently start more creates than the remaining slots, and some
  factories return an application error. A new create is attempted after the failure.
- Verification: The successful active counts never exceed any limit. Calls with no capacity are
  `CapacityExceeded`, and factory-failed calls do not remain in the active count. After cleanup, a new
  create can use the available slot.
- Detailed behavior: verifies [MeshNode §5](../spec/server/03-spot-actor/03-mesh-node.en.md#5-object-placement-capability).

#### SF-G2 Distinguish Unlimited Population From Activation Concurrency

Priority: `P0`

A population limit of 0 is unlimited, and activation concurrency limits only how many factories run at
the same time.

**Verification question:** Do active objects hold under unlimited population, while only factory
concurrency respects the configured limit?

- Starting condition: The population limits are 0, and activation concurrency is a small positive
  number. The factory records the active count on an application gate.
- Procedure: Many creates are started concurrently, and the factory gate is released in sequence.
- Verification: The factory's active count never exceeds the concurrency limit, but every valid
  create eventually succeeds. The Entry Spot is not counted in Spot population, and member Actors are
  counted in the Actor count.
- Detailed behavior: verifies [MeshNode §5](../spec/server/03-spot-actor/03-mesh-node.en.md#5-object-placement-capability).

## 5. Completion Criteria

- Every judgment uses public status, operation terminal, object lookup, and application
  handler/callback evidence.
- Descriptors, lease tokens, authority rows, Store versions, relocation manifests/chunks, and provider
  buffers are not E2E assertions.
- Store failure and recovery are confirmed together with the latest public status and an actual
  follow-up request.
- Time boundaries are computed from the configured lease/grace/poll interval, with no arbitrary settle
  sleep.
- Store response delay is controlled by an application signal, and pass/fail is not decided by a small
  latency ratio.

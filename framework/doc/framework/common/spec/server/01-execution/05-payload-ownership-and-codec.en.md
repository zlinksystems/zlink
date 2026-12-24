---
title: "Payload Ownership and Codec"
---

# Payload Ownership and Codec

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 04. Application Job Queue And Backpressure](04-application-job-queue-and-backpressure.en.md)

> This document defines **how many times bytes are copied** while one message travels from
> the socket to the handler. Copy count directly affects throughput — copying the whole
> buffer at every ownership handoff repeats payload-size memory work on the message path.
> Payload-size accounting is owned by [the Framework API](../00-foundation/06-framework-api.en.md), and the
> transfer format by [Channel Messaging](../02-channel-transport/02-channel-messaging.en.md); this document defines
> the ownership-transfer and copy structure that satisfies that contract.

## 1. Distinguishing Two Kinds of Copies

Copies fall into two distinct categories.

| Kind | Example | Can it be eliminated |
|---|---|---|
| **A copy the binding forces** | A copy that moves data into managed memory because that language can't safely keep a native buffer alive | Can't be eliminated |
| **A copy framework creates** | A copy made to pass a queue, to change format, or built ahead of time just in case it's needed later | Can be eliminated |

A binding may not offer a borrowed view when the native queue's lifetime can't be tied
safely to that language object's reachability. The first copy is forced for that language
mapping.

**The target is zero additional copies introduced by framework.** A copy the binding forces
is accepted as a per-language fact, and the implementation is evaluated by how many more
copies framework adds on top of it.

## 2. Copies That Can Be Eliminated

Framework internals do not create the following copies. Their internal confirmation conditions
measure full-buffer copies and simultaneously retained representations. Views, slices, and object
construction are accounted for separately under §5.

| Type | What it does | Why it can be eliminated |
|---|---|---|
| **Boundary round trip** | Converts `message → byte array → message` | Coming back to the same representation makes the middle step a pure waste |
| **Accessor copy** | An accessor returning a list builds a copy every time it's called | A read-only access needs no copy, and copy count otherwise grows with read count |
| **A copy to pass the queue** | Copies to secure ownership before enqueuing onto the execution queue | Ownership can be moved rather than copied |
| **Dual retention** | Holds the same payload in two different representations at once | Keep one owned representation |
| **A pre-built move record** | Covered in §3 | Can be built when the move actually starts |

## 3. Move Records Are Not Created on the Hot Path

Pre-building a relocation-preparation record for every accepted route message adds this cost
regardless of whether relocation occurs. A path that also retains the original and
intermediate representations can keep four copies of the same payload resident at once.

**The move record is built after sealing starts.** A move is a rare event, and by sealing
time, the remaining work in that owner's queue is already fixed, so it can be built then.
The internal confirmation condition checks that the normal message path creates no move record before sealing.

If it must be pre-built, the reason must be that the original is already released before
sealing. In that case, the problem to fix first is the release time of the original, not an
advance copy.

## 4. The Owner While an Item Sits in the Queue

**The payload of a message that entered the execution queue is owned by framework.** While
pending, neither the transport layer nor the application touches that buffer.

**Release happens after the handler finishes.** Releasing the payload while the handler is
running invalidates the view the handler is using.

What gets released depends on how the binding represents ownership. A runtime that keeps the
native buffer releases that buffer; one that moved it into managed memory releases the copy.
In either case, release happens after handler completion.

Ownership moves in one direction only. If the payload must outlive the binding receive
callback, the boundary copies it once or transfers ownership. After it enters the [execution
queue](../00-foundation/02-glossary.en.md#object-execution-queue), the Framework owns the encoded payload,
and the decoded value the handler receives carries neither ownership of native storage nor
responsibility for releasing it.

The following diagram shows the owner at each stage and where copies happen along the full
path a message takes from the socket to the handler.

```mermaid
flowchart TD
    A["socket receive<br/>owner: binding storage"] --> B["read only the header<br/>owner: binding storage (held)"]
    B --> C{"does the target owner<br/>admit it?"}
    C -- "no — object/channel<br/>admission rejects" --> D["release without deserializing<br/>owner: none"]
    C -- "yes" --> E["copy once at the boundary or<br/>transfer ownership<br/>owner: framework storage (encoded)"]
    E --> F["waits in the execution queue<br/>owner: framework storage (unchanged)"]
    F --> G["acquires execution authority"]
    G --> H["deserialize payload (at most once)<br/>owner: handler value (decoded, native storage)"]
    H --> I["handler runs"]
    I --> J["handler ends → release<br/>owner: none"]

    F -.->|"admission reject · timeout ·<br/>cancellation · shutdown"| D
```

Every terminal path converges on the same release point. Handler exceptions, timeout,
cancellation, shutdown, and relocation cleanup neither skip release nor perform it twice. In
C++ and .NET this transition is visible as `close`/`Dispose`. A mapping such as a JVM managed
object or Node `Buffer`, where garbage collection performs the physical release, still keeps
the same logical release point at which the queue and handler stop retaining the storage.

## 5. What Is Handed to the Handler

**The handler is handed a deserialized owned object. It is not handed native storage or
release responsibility.**

When a handler registration declares the received message type as a class, the Framework hands over an instance of that class. If the application passes that value unchanged to another typed messaging API, the packet type information is kept. The Framework owns class materialization and codec selection and doesn't require the application to convert the value or register a per-message codec. Each language interface defines how the type is declared.

Because of this rule, one deserialization copy is unavoidable. As long as a typed handler is
offered, the wire representation must be turned into that language's object.

So §1's "zero framework-created copies" is a value excluding deserialization. The target is
`binding-forced copy + one deserialization`, and everything in between is the target for
reduction.

**Copy accounting counts three kinds separately.** Merging them into one distorts comparison.

```text
full buffer copy    // building a whole new byte array. Cost proportional to size — reducing it is a direct win
view/slice          // building a reference pointing at the same buffer. Nearly no cost — counting it as a copy invents a problem that doesn't exist
object construction // the string/array/object graph deserialization builds. Not one buffer copy — depends on codec and payload shape
```

"One deserialization" is a value on the buffer-copy axis. Counting the objects produced by
deserialization on the same scale as buffer copies makes it impossible to
distinguish the gain from switching codec from the gain of eliminating a copy.

An immutable payload type can easily copy the array once at construction and again every time
the accessor is called. If every accessor call copies, a handler simply reading the payload
twice adds two copies. Keep public-API immutability while providing a separate no-copy
path for internal runtime ownership transfer.

An API dealing with raw bytes is used only for transport inspection and codec extension
implementation. Letting a business handler receive raw payload as an argument is a contract
violation.

## 6. When Deserialization Happens

**The header of an incoming application message is read first, and payload deserialization happens only right before the handler, after execution authority is acquired.** See §4's diagram for the owner transition across the full path.

A requester may decode a reply on the completion execution resource. Each codec owner interprets the reply only once. The final consumer's structure and lifetime follow [Submit and Completion §9](01-submit-and-completion.en.md#9-request-completion--the-completion-race-and-timeout-budget).

Reading the header first isn't a choice — it's needed to decide which owner to send it to. The
payload, on the other hand, is seen by no one until the handler runs.

**A message not admitted to the execution queue is not deserialized.** A message rejected by
an object/channel admission rule or because it doesn't match the current owner never reaches
the handler. Deserializing it first performs expensive work for a message that will be
rejected, at the time when load is highest.

[Application Job Queue](../00-foundation/02-glossary.en.md#application-job-queue) saturation is not that
rejection. Ordinary ingress waits cancellably for its host-wide permit before receive or
claim, without reject or drop. Once a permit exists, the separate object/channel admission
contract still decides whether the encoded message enters the execution queue.

A message arriving after a relocation seal is not rejected. The Framework holds its encoded
payload and reply information and splits the handling by timing.

| Timing | Handling |
|---|---|
| An explicit abort before the relay-ready reply is accepted | It resumes the message at source |
| Afterward | Regardless of cutover-submit result, it hands the message to target handoff or Message Follow |

This message, too, is not deserialized before it acquires
execution authority.

Holding the message during relocation preserves it while postponing deserialization until
the handler actually runs.

Deserializing before acquiring execution authority spends that cost on a message rejected
within the authority. Copying before the object/channel admission decision likewise leaves
copy cost on a rejection that contract permits.

**The entire payload is not parsed twice to determine its format.** Test-parsing the payload
once and then parsing it again for actual processing duplicates both cost and failure points.
The header identifies the format; it is not discovered by test-parsing the body.

**An admitted message's typed payload is deserialized at most once.** The message stores the
value or failure produced by its first typed access. A later access with either the same or a
different type doesn't call the codec again. If the stored value can't be used as the
requested type, the access ends in the language's type-mismatch result; if the first access
failed, it returns that same failure. Obtaining a read-only raw view or an explicit byte copy
doesn't produce this typed outcome.

## 7. Codec Selection — The Boundary Between Contract and Implementation

### Contract — There Is a Choice, and Send Differs from Receive

Codec selection assumes that multiple serializers can be registered at once, so which one to
use must be decided per message. The precise contract for this selection is owned by
[Framework API 「9. Codec」](../00-foundation/06-framework-api.en.md#12-codec). This document covers only
the implementation-side choices that contract leaves open.

The API shape expressing this selection differs per language. One language's API shape does
not define the common structure. However, every language runtime treats send and receive as
different boundaries.

| Direction | Chosen by | If not found |
|---|---|---|
| Send | The message type declared at the call site | Uses the JSON codec |
| Receive | The normalized content-type carried in the envelope | Ends in `ProtocolError` without re-parsing as JSON |

The send selector receives the message type declared at the call site, not the instance's
concrete type. If multiple selectors match, the later registration takes priority. On
receive, the wire's normalized content-type is compared exactly with the registry key. An
unregistered value, or one that doesn't conform to the normalization rule, completes with
`ProtocolError`.

### Implementation Responsibilities

The internal registry, the codec selection cache, and the dispatch implementation are not
[Framework API 「9. Codec」](../00-foundation/06-framework-api.en.md#12-codec)'s contract. The fact that
selection happens is the contract, and its cost is decided by the implementation — the
implementation must follow the rules below.

- **Codec lookup does not construct new strings, arrays, or call objects per message.**
  Allocations made to prepare a lookup also scale with throughput. The internal confirmation
  condition measures per-message allocations for the repeated work below.

| Repeated work | What it creates per message |
|---|---|
| Looks up by type as key and builds a call object | 2 lookups + 2 objects |
| Pulls content-type from the frame, turns it into a string, trims and normalizes it, and compares | Several strings |
| Builds the candidate list as an array and scans it | 2 arrays |
| Compares against the default format as a string | 1–2 comparisons |

The cost of the last comparison is small. The rest creates temporary objects and strings in
proportion to throughput.

**Since the registry doesn't change after startup, the selection result is cached.** However,
the cache key differs between send and receive.

| Direction | Cache key | When it's filled |
|---|---|---|
| Receive | The wire's normalized content-type | Since content-type kinds are finite, all results can be precomputed at startup |
| Send | The message type declared at the call site | Types can't be enumerated in advance. Compute once on first encounter and cache |

The send cache can't be fully fixed at startup — the Channel API takes an arbitrary type per
call, and the selector predicate also evaluates a declared-type descriptor first encountered
at runtime. Because the registry itself is immutable, the result for a type that enters the
cache is computed once and doesn't change afterward.

The send cache stores selection results for only up to 1,024 declared types. Reaching the
limit doesn't evict existing entries. After that, each type first seen is evaluated against
the registration list on every send, and its result isn't cached. This keeps lookup cost low
for frequently used types already in the cache while bounding cache size. The internal confirmation
condition checks the 1,024-type bound, retention of existing entries, and re-evaluation of uncached
types after the bound against this paragraph.

If it's immutable after startup, compute it ahead of time and read it without a lock. Writing
lookup results at runtime into a dictionary that can't handle concurrent access adds a race.
Precomputing removes the runtime write and the race that comes with it. The internal confirmation
condition is startup fixation and lock-free reads of the receive codec table, distinct from the
send cache populated at runtime.

**Content-type comparison does not create a new string.** If trimming/normalizing is needed, do
it at registration time, and compare already-normalized values against each other on the
message path.

**A new list or temporary object is not built to pick a candidate.** Even in a situation with
only one registered codec, building one every time attaches that allocation to every message.

**When the receive content-type isn't found, it ends in `ProtocolError` rather than falling
back to JSON.** The contract already specifies this behavior. Falling back would try to parse a
different format's bytes as JSON and produce a bogus error.

The receive content-type is not pass-through metadata; it is the input that selects the codec.
Not using it for selection prevents the runtime from distinguishing a non-JSON payload, and it
also suppresses the `ProtocolError` for an unregistered content-type.

<a id="retained-record-children"></a>
## 8. Payload Storage and 1:N Child Ownership

- **A record retained by the Framework after receipt has one shared owner for payload storage.**
  This ownership keeps payload available to child and reply processing.
  The [Core socket HWM contract](../../../../../../../core/doc/spec/core/socket/README.en.md#transportbuffer)
  owns the Core byte-credit return boundary, separate from Framework payload-storage and child-permit lifetime.

The application shared permit is returned at each individual target's
child callback's actual first instruction, and a pre-start terminal child returns its permit exactly
once.

After enqueueing the first child, the permit of each remaining child is acquired
[without waiting](04-application-job-queue-and-backpressure.en.md#job-memory) as that child is enqueued, without copying unacquired child
payloads into a separate unbounded queue.

- **The shared payload owner releases storage exactly once after all children and any required
  record-level reply attempt are terminal.** This boundary prevents releasing storage before its
  last user finishes; it is not a boundary for holding Core credit.

If cancellation, decode failure, owner
close, or shutdown occurs during partial child acquire/enqueue, permits not yet enqueued are
returned immediately; enqueued children clean up at their own pre-start or handler-start
boundary.

For a one-way record requiring no reply attempt, the record becomes terminal when all
children are terminal.

## 9. Verification Requirements

The following is confirmed using only the public surface — the typed value handed to the
handler and its access results, codec-related errors including `ProtocolError`, and the
`close`/`Dispose` calls or corresponding release callback that expose payload lifetime. Each
item leads to one test. Internal allocation, copying, and cache structure are checked in their
own rule paragraphs in §2, §3, and §7.

**Ownership and Release**

- The payload's `close`/`Dispose` or release callback is observed after handler completion.
- Every terminal path — success, rejection, exception, timeout, cancellation, and shutdown —
  executes payload release exactly once.
- The handler does not receive native storage or release responsibility.

**Deserialization Timing and Count**

- The codec deserialization callback isn't called for a message waiting for room in a queue, or rejected for owner mismatch.
- The codec deserialization callback isn't called for a message held during a move until commit replay or abort resumption.
- While an earlier handler retains the same execution authority, the next message's codec deserialization callback isn't called.
- Repeated typed access to the same message preserves the first value or error, with at most one codec deserialization callback invocation.

**Codec Selection**

- If no codec matches the receive content-type, it ends in `ProtocolError` instead of falling
  back to JSON.
- If the declared message type matches more than one codec at send time, the later-registered
  codec is selected.


---

[Execution topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 04. Application Job Queue And Backpressure](04-application-job-queue-and-backpressure.en.md)

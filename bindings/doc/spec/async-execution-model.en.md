# Async Execution Model and Completion Surface Terminology

> This document defines the meanings of synchronous and asynchronous, blocking and non-blocking,
> execution environments, awaitables, and completion progress throughout the binding specifications.
> Each binding specification and the [async completion surface policy](async-coroutine-policy.en.md)
> own the public signatures for that language.

## 1. Completion and execution-environment axes

When an API returns its result and the environment in which the API runs are separate decisions.

| Axis | Question | Values |
|---|---|---|
| Completion time | When does the call return its final result? | Synchronous or asynchronous |
| Waiting behavior | Does the calling thread stop when the operation cannot progress? | Blocking or non-blocking |
| Execution environment | What handles waits and continuations? | OS thread, virtual thread/goroutine, coroutine, or event loop |

A synchronous terminal has determined the final result when the call returns. An asynchronous terminal
returns an awaitable first and determines the result later. A blocking call makes the calling thread wait
until it can progress; a non-blocking call does not wait.

High-level send/request awaitable terminals use native `DONTWAIT` submission and completion drain.
Blocking send/request terminals use native `NONE`. Go exposes only one public
`Submit(context.Context)` terminal but internally waits for a completion after native `DONTWAIT`
submission. A publish operation's `DONTWAIT` choice is part of its lossy/NODROP contract and is separate
from the send/request completion model.

## 2. Execution environments

The execution environment does not change the completion semantics of a public terminal. Different
languages can consume the same kind of awaitable in different execution environments.

| Execution environment | How it handles a wait | Representative bindings |
|---|---|---|
| OS thread | The kernel makes the thread wait. | C, C++ blocking terminal, Java platform thread |
| Virtual thread/goroutine | The language runtime waits a lightweight execution unit. | Java virtual thread, Go |
| Coroutine | The function suspends and resumes through a continuation. | C++, Kotlin, Python, Rust |
| Event loop | Runs Promise or coroutine continuations from a queue. | Node, Python asyncio |

Calling a blocking API from a virtual thread or goroutine does not make the API asynchronous. Conversely,
waiting for an awaitable from an OS thread does not make the public terminal synchronous. Use
`coroutine` only for an actual coroutine facility, not as an umbrella term for every asynchronous
execution method.

## 3. Awaitables and synchronous results

A method that finishes an operation and returns either its result or a completion handle is called a
terminal. Awaitable is the documentation term for the language-specific values that carry asynchronous
completion.

| Binding | Awaitable or completion-wait form |
|---|---|
| C++ | `async_result_t<T>` |
| .NET | `Task` |
| Java/Kotlin | `CompletionStage<T>`; Kotlin uses the Java contract. |
| Node | `Promise<T>` |
| Python | `Awaitable[T]` |
| Rust | `Future<Output = T>` |
| Go | `Submit(context.Context)` returns a result object immediately; the goroutine executing `Admitted(ctx)`/`Reply(ctx)` waits for an internal completion. |

A synchronous terminal's return value is not an awaitable. It conveys the result determined within the
call as `void`, a collection, `Result`, `error`, or a language-specific exception.

## 4. Pollers and completion drain

The [Core completion pull and ownership contract](../../../core/doc/spec/core/socket/README.en.md#completion-pull-and-ownership)
owns raw C readiness, `zlink_completion_recv()`, and record lifetime.

- **A high-level binding has one completion owner per socket: the driver of `wait()` on
  a public poller registered for `PollCompletion`.** Registration makes the driving of that poller's `wait()` the owner. The owner is not tied to
  one thread: after the current `wait()` and drain return, another execution resource may drive the
  next `wait()` on the same poller, never concurrently with the previous one. Registration and the
  socket lifetime do not end when the execution resource changes.
  The binding creates no runtime/background owner or automatic completion drain thread; only
  caller-driven poller `wait()` or a blocking terminal's inline drain advances completions.
- **An async completion-backed terminal (`admitted` or REQUEST `reply`) advances only while the
  socket has a `PollCompletion` owner whose `wait()` runs.** Without an owner, the binding rejects
  submission immediately with typed `InvalidState`.
- **A blocking terminal, such as a synchronous request, drains its own completion inline on the
  calling thread.** It creates no separate drain thread or persistent owner. With a public poller
  owner, it must not be called serially with `wait()` on the same execution thread.
- **Binding context close calls `zlink_ctx_shutdown` and then `zlink_ctx_term`.** The effects of the
  two calls are defined by [Core Context §3](../../../core/doc/spec/core/01-context.en.md#3-lifecycle-and-shutdown).
- **If native destroy returns `ZLINK_CLOSE_BUSY`/`EBUSY` during an explicit Poller close, the binding
  reports public typed `Busy` and keeps the poller valid.** This result is the
  [Core Polling §7](../../../core/doc/spec/core/05-polling.en.md#7-functions) decision for a destroy while `wait()`
  runs. The caller may close it after `wait()` ends.

**The completion path holds no mutual-exclusion lock.** Submit, completion drain, joining a
first result with an early record, WRITABLE resubmission, caller wait cancellation, and socket
close are this path. Only one consumer, whichever is running the drain at that moment, changes a
socket's completion state (lookup registrations, resubmission list, results to hand to an
executor). Other threads (submitters, cancellers, closers) take no lock: they publish a result
through an atomic per-request state transition, and hand over only what needs ordering through a
lock-free multi-producer single-consumer queue. Passing the consumer role is also an atomic state
change. The path uses no lock another thread must wait on while it is held, such as a mutex, a
monitor (`synchronized`, `lock`), `ReentrantLock`, or a condition variable, and no standard
concurrent data structure that takes such a lock internally. Lock contention creates a context
switch per request and keeps the binding from following Core throughput (user decision
2026-12-16, #25). This rule does not change the execution contract above: who advances
completions, the blocking terminal's inline drain, and where user continuations run stay the
same. A caller that actually stops to wait for its result (a blocking terminal's wait, an
awaitable's wait) is not a lock, and no signal is sent when no waiter is present.

High-level `PollCompletion` is a completion progress event returned after the binding takes at least one
record from the native queue and either completes a live waiter or cleans up detached state. The queue
can already be empty when it returns, and it does not guarantee a new public-awaitable state change. It
does not consume application DATA even when `POLLIN` is ready at the same time.

While a public poller is the owner, completion-backed terminals depend on drain by that poller's
`wait()`. Using a blocking request or Go `Submit(context.Context)` at the same time requires another
thread or goroutine to keep executing the `wait()` loop. Do not invoke `wait()` and a blocking terminal
serially on the same execution thread. The binding neither takes ownership for a blocking terminal nor
creates a separate drain thread.

## 5. Joining submit results and completions

- **The binding keeps the context passed to Core valid, completes the language terminal exactly once even when submit results race with completions, and releases any remaining native payload exactly once.**
  A completion can be read before submit returns, so return order must not cause a lost result,
  duplicate completion, or duplicate release. Native context lifetime belongs to
  [Core whole-message send](../../../core/doc/spec/core/socket/README.en.md#whole-message-send-and-pending-admission) and
  the [request contract](../../../core/doc/spec/core/socket/README.en.md#request-and-reply).
  The internal check is that each native payload has exactly one release or transfer to language ownership.

The [common result projection](README.en.md#submit-result-projection) defines how submit results and
wait tokens connect to language results. An early completion does not finish a terminal before it
joins the corresponding submit result. A `wait()` that processes an early completion also does not
return `PollCompletion` progress before that join and settlement or cleanup finish.
Blocking send and reply have no completion to join.

**A binding whose language result object runs registered follow-up code on the completing thread
(Java `CompletableFuture`) also follows the settlement rule above**: when `wait()` returns
`PollCompletion` progress, the terminal result of that completion is decided
(`toCompletableFuture().isDone()` is true and the result or error is observable at once). Such a
binding instead separates deciding the result from running registered follow-up code, so that one user
follow-up does not block the progress of other sockets on the same poller (#25). Models that progress
by polling on one thread (PERF_POLICY.md single) must behave with the same meaning as in the other
languages (user decision 2026-12-17).

- Registered dependent stages (`thenApply`, `allOf`, and so on) are notified on a per-socket completion
  strand. The poller's `wait()` thread neither runs user follow-up code nor waits for it to finish.
- Terminals of one socket are decided in the order they were dequeued, each exactly once, and the strand
  processes the notifications it receives in that order. Strands of different sockets may run
  concurrently. The binding chooses what runs a strand.
- A terminal whose result is decided is not a live waiter. A later socket close or context termination
  does not change that result into a lifecycle error (§7). Close may return before the strand processes
  the remaining notifications; when the thread that calls close is that strand's runner, it processes
  them before returning.
- When the in-line drain of a blocking terminal (§4) dequeues another terminal's completion, the calling
  thread decides that result, and the follow-up notification keeps that socket's strand order.

The result object returned by async terminals exposes this join as two stages. `result` is a snapshot
taken at terminal return (`OK`|`BACKPRESSURED`) and does not change; any later resubmission result is
observed only through `admitted`. `admitted` completes at admission (already complete at return when `OK`;
after WRITABLE resubmission is admitted when `BACKPRESSURED`), and a REQUEST's `reply` can succeed only
after `admitted` succeeds. When `admitted` fails or is [withdrawn by cancellation](#6-caller-wait-cancellation), `reply` ends with the same cause. Each stage completes
exactly once — never reporting the same failure twice and never leaving one side unfinished — so the
exactly-once and lifetime guarantees above still hold after the stages are split.

**Language discretion** — Each implementation chooses registration timing and data structures.
Registration before submit returns, serialization of drain with registration, and retention of early
records are equivalent only when they preserve the completion and lifetime results above.
Check equivalence through the terminal results, errors, completion counts, and post-cancellation
observations in the [verification requirements](#7-implementation-and-contract-test-verification-requirements).

## 6. Caller wait cancellation

High-level cancellation cancels the caller's wait on a language terminal, not the Core operation.

- If cancellation is decided before the native call, the binding neither calls Core nor leaves
  operation state.
- If cancellation races with submit failure during the native call, the binding records only the
  cancellation claim until native returns. An exact submit error takes precedence when submit fails.
- If cancellation or Future drop is decided first after successful submit, the binding completes only
  the live waiter once as canceled or detached. Operation state remains until a late completion or
  socket/context lifecycle cleanup.
- **Cancelling a SEND or REQUEST that waits for resubmission as `BACKPRESSURED` also withdraws its transmission.** For a REQUEST it makes
  no difference whether the wait on `admitted` or on `reply` is cancelled. The binding document of each language defines which action is a
  cancellation. Go has no such action.
  - Once the cancellation is decided, no new resubmission starts. If no resubmission is in progress, the operation is withdrawn at once:
    the staging is released, and `admitted` of a SEND, or `admitted` and `reply` of a REQUEST, end as cancelled.
  - If a resubmission is in progress, the result of that one attempt decides. If it was admitted, the message is sent and `admitted`
    succeeds, and only `reply` of a REQUEST ends as cancelled. If it is `BACKPRESSURED` again, the operation is withdrawn as above. If the
    submit failed, the operation ends with that error.
  - If the language's cancellation already ended a public result object as cancelled, that object stays as it is, and the result above
    applies only to the stages that have not ended. Otherwise the caller gets the result after the staging is released and the stages are
    decided. The staging and each stage end only once.
  - If a wait token has not been taken out when the operation is withdrawn, the WRITABLE that comes later is taken out and discarded.
    Core's [completion reservation](../../../core/doc/spec/core/socket/README.en.md#whole-message-send-and-pending-admission) returns
    then. When the socket or context closes, Core cleans up the token, so nothing waits for it.
- A late completion releases the native payload and state but does not complete the public waiter again.
  A successful ID `0` send whose cancellation was decided first is also not completed again as success.
- If socket close or context termination makes completion unavailable, the binding completes only the
  live waiter with the shutdown or terminated error and removes all operation state.

- **Transfer only a successful REQUEST reply into a language message collection; on conversion failure, release both wrappers already created and remaining native parts.**
  Partial conversion must not leave a payload without an owner or with two owners.
  Native-array cleanup follows [Core completion ownership](../../../core/doc/spec/core/socket/README.en.md#completion-pull-and-ownership).

For a non-OK request completion, the high-level binding exposes only a typed request error. It does not
move the error-reply payload into a language message collection or error property, and closes the native
completion exactly once before completing the user-visible error. In Go, a typed request error is
`(nil, error)`; when Context cancellation is decided first, it is `(nil, ctx.Err())`.

## 7. Implementation and contract-test verification requirements

Verify the following using only public terminals, public poller events, and language-specific
cancellation results. Each item maps to one contract test.

**Completion and drain**

Raw C completion observations follow the
[Core verification requirements](../../../core/doc/spec/core/socket/README.en.md#8-implementation-and-contract-test-verification-requirements).

- Observing high-level `PollCompletion` does not require a new public-awaitable state change;
  DATA ready at the same time remains available to the subsequent application receive.
- On a socket registered for completion with a public poller, blocking requests and Go
  `Submit(context.Context)` can receive completion while another thread or goroutine executes `wait()`.
- Submitting an async completion-backed terminal without a `PollCompletion` owner fails immediately with typed `InvalidState`; the same submit advances after an owner is registered.
- A blocking terminal drains inline without a poller owner or separate thread.

**Lock-free completion path**

- Running submitters, cancellers, closers, and the drain consumer concurrently acquires no
  mutual-exclusion lock on the completion path (a per-language static check and race tests).
  Regardless of the interleaving, each terminal completes exactly once and each native record is
  closed exactly once.

**Submit and completion races**

- Submitting through a high-level terminal with the same input as a native submission that fails
  without a wait token yields that submit error once.
- An immediately admitted send's terminal succeeds once without waiting for a completion record.
- When several requests receive immediate replies, each terminal returns its corresponding reply's
  part order and bytes exactly once.

**Cancellation and lifecycle**

- A send/request canceled before invocation returns cancellation to the caller terminal and sends
  no corresponding message to the peer.
- When a SEND or REQUEST that waits as `BACKPRESSURED` is cancelled before its resubmission starts, the peer does not receive that message
  after room appears, and a message submitted later is sent. `admitted` of a SEND, or `admitted` and `reply` of a REQUEST, each end once as
  cancelled. For a REQUEST the result is the same whichever wait is cancelled.
- When the cancellation comes while a resubmission is in progress, an admitted message is sent, `admitted` succeeds, and only `reply` of a
  REQUEST ends as cancelled. An operation that was blocked again is not sent at the next WRITABLE either, and one whose submit failed ends
  with that error. A public result object that already ended as cancelled does not change.
- The two items above do not apply to Go, which has no action that withdraws a transmission. In Go, the peer still receives the message
  when there is room after `ctx` ended the wait, and `Admitted(ctx)` and `Reply(ctx)` return its result when they are called again.
- If caller wait cancellation wins after successful submit, a later reply neither changes the caller's
  cancellation result to success nor completes the terminal again.
- Socket close finishes live waiters with the corresponding lifecycle error and cleans up Core tokens.
- Context termination also finishes live waiters with the corresponding lifecycle error and cleans up Core tokens.
- A non-OK request result is observed as a typed request error without the error-reply payload as a
  success value or error property. The Go result is `(nil, error)`.

---
title: "I/O thread"
---

[한국어](03-io-thread.ko.md) | English

<!-- zlink-nav:start -->
[Systems Index](README.en.md) | [Previous: Threading Model](02-threading-model.en.md) | [Next: Thread Safety](04-thread-safety.en.md)
<!-- zlink-nav:end -->

# I/O thread

> **What this chapter defines** — What an I/O thread does, how it is created, how work is
> distributed, and its internal implementation.

## 1. I/O thread overview

An [I/O thread](../glossary.en.md#io-thread) is a background thread created and managed by a
[Context](../glossary.en.md#context) that performs the actual network send and receive operations.
I/O threads are central to zlink networking: all actual network send and receive operations,
protocol encoding and decoding, and connection management occur on I/O threads.

Each I/O thread runs a dedicated **asynchronous event loop** that performs the following tasks:

1. Runs the completion handlers of asynchronous reads and writes submitted to the transports of registered [sockets](../glossary.en.md#socket)
2. Processes commands received through a mailbox (an inter-thread command delivery channel)
3. Executes the timers used for engine deadlines

This document describes the observable behavior of I/O thread creation and lifetime, as well as
the internal implementation of the event loop, command processing, and thread assignment. The
high-level threading model (application threads, the reaper thread, and inter-thread
communication) is covered by the [Core threading model](02-threading-model.en.md).

The following documents own the related contracts:

| Related contract | Defining document |
|---|---|
| The `ZLINK_IO_THREADS` option and its default value | [Context](../01-context.en.md#4-options) |
| High-level thread kinds and inter-thread communication | [Core threading model](02-threading-model.en.md) |
| Short definitions of each term | [Core glossary](../glossary.en.md) |

## 2. Creation and lifetime

I/O threads are created lazily: `zlink_ctx_new()` allocates the context, but does not start the
threads until the first socket is created.

```c
void *ctx = zlink_ctx_new();
zlink_ctx_set(ctx, ZLINK_IO_THREADS, 4);  /* Must be set before the first socket is created */

void *socket = zlink_socket(ctx, ZLINK_SOCKET_DEALER);  /* This call starts the threads */
```

Thread names follow the pattern `IO/0`, `IO/1`, ... `IO/N-1`. The [Context](../01-context.en.md#4-options)
document owns the contract for the `ZLINK_IO_THREADS` option that determines the thread count and
its default value.

Internally, `ctx_runtime_resources.cpp:start_io_threads_locked()` creates `io_thread_count`
instances of `io_thread_t`. Each thread receives a unique slot ID, and its mailbox is registered in
the context's slot registry for command routing.

## 3. Internal structure

> **Contract ownership for this section** — This section describes the implementation. If the
> implementation changes, update this document to match the code. [Context](../01-context.en.md#4-options)
> owns the thread-count option contract, and the [Core threading model](02-threading-model.en.md)
> owns the high-level description of thread kinds and inter-thread communication.

### 3.1 Event loop

Each I/O thread owns a Boost.Asio-based poller (`asio_poller.cpp`).
`asio_poller_t::loop()` repeats the following cycle.

1. If the mailbox has pending commands (`try_consume_io_pending()`), drain them directly on the
   I/O thread. Then, if the earliest Core poller timer is due, remove it from the timer store and
   execute it.
2. Use `io_context.poll_one()` to run at most one ready Asio handler. Immediately after
   `poll_one()`, check `try_consume_io_pending()` again; if commands arrived while the I/O thread
   was awake, drain them directly without posting an Asio handler and start the next iteration.
3. If no handler is ready, check the first entry in the timer store again. If a timer is due,
   start the next iteration without waiting. Otherwise, mark sleep entry with `begin_io_sleep()`
   (paired with `mailbox_t::send()` via a Dekker `seq_cst` fence). If a command is already pending,
   cancel sleep and drain immediately; otherwise wait with `io_context.run_one_for()` until the
   earlier of the next timer deadline or 100 ms from now (up to 100 ms if the timer store is
   empty), returning after one handler runs, and then call `end_io_sleep()`.
4. Reclaim retired poll entries with no pending callbacks and return to step 1.

If a Core timer or Asio handler stops the poller, the current iteration ends. The poller calls
`io_context.restart()`, `io_context.poll()`, and a final `try_consume_io_pending()` drain to run
the remaining Asio handlers and mailbox commands.

### 3.2 Socket I/O handling

Network I/O uses the Proactor model: instead of directly polling read/write readiness, it submits
asynchronous I/O requests to the OS and processes only their completion results. When the engine
(`asio_engine_t`) calls `async_read_some()`, `async_write_some()` or the buffer-sequence
`async_writev()` on the transport, the I/O
thread's `io_context` waits for the OS asynchronous I/O operation to complete and then invokes the
completion callback. The engine does not directly poll read/write readiness; it processes only
completion results.

```mermaid
sequenceDiagram
    participant E as engine (asio_engine_t)
    participant IO as io_context (I/O thread)
    participant OS as OS
    E->>IO: Request async_read_some()
    IO->>OS: Register asynchronous read
    OS-->>IO: Read completes
    IO-->>E: Invoke completion callback
    Note over E: Decode the read bytes and deliver them to the receive pipe
    E->>IO: Request async_read_some() again
```

- **Read completion** → Pass the read bytes to the protocol decoder to decode frames, deliver the
  message to the receive pipe, and issue `async_read_some()` again.
- **Write completion** → Encode and send the message pulled from the send pipe, then issue the next
  asynchronous write operation (`async_write_some()` or `async_writev()`) if data remains.

Network data is handled by the asynchronous read and write completions above. Production code does not
use the `asio_poller` fd registration (`add_fd`) and `async_wait` readiness path today; mailbox commands are
also handled by §3.3's direct I/O-loop drain (when awake) and sleep-wakeup posted handler (when sleeping),
not by that path.

### 3.3 Command processing

Each I/O thread has a **mailbox**: a command pipe (`ypipe_t<command_t>`, with the sender side
protected by a mutex) paired with a signaler for wake-up notifications.

```cpp
// io_thread.cpp — process_mailbox()
do {
    command_t cmd;
    int rc = _mailbox.recv(&cmd, 0);
    while (rc == 0 || errno == EINTR) {      // Retry on EINTR
        if (rc == 0)
            cmd.destination->process_command(cmd);
        rc = _mailbox.recv(&cmd, 0);
    }
} while (_mailbox.reschedule_if_needed());    // Reschedule if commands remain
```

Commands arrive from application threads through `ctx_t::send_command()` and include the
following kinds:

| Command | Purpose |
|---------|---------|
| `plug` | Attach a new session/engine to this I/O thread |
| `attach` | Attach an engine to a session |
| `bind` | Establish a pipe between a session and socket |
| `activate_read` | Resume reading from a pipe |
| `activate_write` | Resume writing to a pipe |
| `stop` | Shut down the I/O thread |

The I/O thread's mailbox is permanently bound to the event loop and `io_context` via
`attach_io_loop()`. Sending a command marks `_io_pending`; while the event loop is awake, no ASIO
handler is posted and the loop drains the mailbox directly on the next iteration via
`try_consume_io_pending()`. Only when the event loop enters blocking wait (`run_one_for()`) after
`begin_io_sleep()` (coordinated via a Dekker `seq_cst` pair) does `send()` post an ASIO handler to
wake the loop.

### 3.4 Thread assignment

When a socket creates a new connection, it selects an I/O thread according to the following
criteria:

1. **Affinity mask** — Restricts the candidate set when configured.
2. **Load distribution** — Objects placed once per socket, such as a listener or the socket's
   asynchronous command owner, select the candidate thread with the fewest registered handles
   (least load). Transport connections (connected and accepted sessions) select candidates in
   round-robin order. STREAM sessions are round-robin by default as well; if the
   `ZLINK_ASIO_STREAM_SESSION_SCHED=minload` environment variable is set, STREAM sessions alone
   select the least-loaded thread.

This distributes network connections across I/O threads. The assignment unit is a **connection**,
not a socket: when one socket has multiple connections, those connections may span multiple I/O
threads.

## 4. Tuning guidelines

| Scenario | Recommended `ZLINK_IO_THREADS` |
|----------|--------------------------------|
| One socket, few connections | 1 |
| Many sockets or many connections | 2–4 (default: 4) |
| High-performance server (100+ connections) | Match the number of available CPU cores |

Setting more I/O threads than the number of CPU cores provides no benefit and only increases
context-switch overhead. Profile with the [performance benchmarks](../../../../../bindings/c/perf)
before increasing the value beyond 4.

## 5. Key source files

| File | Role |
|------|------|
| `core/src/runtime/core/io_thread.hpp/.cpp` | I/O thread class and mailbox processing |
| `core/src/runtime/core/ctx_runtime_resources.cpp` | Thread creation in `start_io_threads_locked()` |
| `core/src/runtime/engine/asio/asio_poller.hpp/.cpp` | Boost ASIO event loop and socket monitoring |
| `core/src/runtime/core/poller_base.hpp` | Worker thread base class |
| `core/src/runtime/core/mailbox.hpp` | Command queue whose multi-producer insertion is serialized by a mutex, plus the signaler |

## 6. Implementation and contract-test verification requirements

This document is implementation narrative, so it carries no contract-test items of the public
contract. The contract verified through the public surface is the set/get and error behavior of the
`ZLINK_IO_THREADS` option, owned by
[Context](../01-context.en.md#6-implementation-and-contract-test-verification).

Whether the narrative in §2 and §3 still matches the code is checked with the following internal
check conditions (observed through the process thread list and internal placement, not the public
API).

- With only `zlink_ctx_new()` called there is no I/O thread; creating the first socket starts them.
- If `ZLINK_IO_THREADS` is set to N before the first socket is created, the thread names are
  `IO/0` … `IO/N-1`.
- The assignment unit is a connection — several connections of one socket may span several I/O
  threads.

<!-- zlink-nav:start -->
[Systems Index](README.en.md) | [Previous: Threading Model](02-threading-model.en.md) | [Next: Thread Safety](04-thread-safety.en.md)
<!-- zlink-nav:end -->

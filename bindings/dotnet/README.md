# Zlink

Zlink is the .NET binding package for zlink.

The package exposes the public API under the `Systems.Zlink` namespace and
ships the native zlink runtime files needed by supported platforms.

Routed receive results expose `Received.Send(...)` for sending a normal routed
message back over the original receive context. Request messages also keep
`Received.Reply(...)`; `Send` does not use request-reply state.

Create caller-owned receive buffers with `Received.Create()` and reuse the
same instance across `Recv(...)` calls when draining hot paths.

## Send and request back-pressure

A normal SEND admission returns completion ID 0 and produces no completion.
When a DONTWAIT SEND is back-pressured, Core reports `EAGAIN` and retains the
nonzero wait token, user context, and target routing id, but not the payload.
The awaitable send helper keeps the exact packet, waits for `POLLOUT`, drains
the completion queue, and retries that packet only after the matching
`WRITABLE` token, context, and routing id arrive. `POLLCOMPLETION` remains the
request-completion signal; it is not a successful-SEND notification.

Send terminals are `Send().Message(...).Submit()`, which blocks until Core
admits the record locally, and `Async()`, the awaitable form described above.
There is no synchronous try-send; the only `bool` terminal is
`TryPublish(topic).Message(...).Submit()`, which returns `false` on immediate publish
backpressure.

An external poll loop driving awaitable SEND retries registers both `POLLOUT`
and `POLLCOMPLETION`: the former reports credit and the latter transfers sole
completion-queue drain ownership to that poller. `POLLCOMPLETION` is reported
whenever that drain takes at least one record, including a WRITABLE record
that only resumes a send; the queue may already be empty when it returns.

Awaitable REQUEST uses the same pre-admission token flow. Immediate admission
returns a nonzero REQUEST completion ID and starts the reply timeout. On
`BACKPRESSURED`/`EAGAIN`, Core retains only a nonzero wait token, context, and
target. The binding snapshots the request at that refusal point, waits for its
matching `WRITABLE`, and resubmits the same request. Only admission changes the
operation to the normal reply/timeout completion phase. Terminal WRITABLE
records surface as typed `ZlinkSubmitException` failures.

`PENDING_MAX_MSGS` and `PENDING_MAX_BYTES` retain their native numeric values
and value storage for ABI compatibility. Core ignores both options; neither
SEND nor REQUEST has a Core-owned pre-admission pending payload pool.

## Native library loading

The binding first honors `ZLINK_LIBRARY_PATH`, then searches packaged native
runtime locations, and finally falls back to well-known library names for the
current platform. `ZLINK_LIBRARY_PATH` is intended for development, diagnostics,
and trusted deployments where the process environment is controlled by the
operator.

Do not allow untrusted users to set `ZLINK_LIBRARY_PATH` for a privileged
service process. Services with a strict loading policy should deploy the native
library in a fixed application directory and control that directory's ownership
and write permissions.

## CancellationToken policy

`CancellationToken` is part of an API only when the operation can actually
wait and the binding can observe cancellation while it waits. Awaitable send
and request operations keep optional tokens because they can wait for writable
retry notifications, request completions, replies, timeouts, or queue progress.

Synchronous builders, immediate configuration calls, and callback-style submit
methods do not take a token. A token must not be added only to call
`ThrowIfCancellationRequested()` before a non-cancelable operation.

Project repository: https://github.com/zlinksystems/zlink

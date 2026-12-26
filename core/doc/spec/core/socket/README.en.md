---
title: "Socket — Common Specification"
---

[한국어](README.ko.md) | English

<!-- zlink-nav:start -->
[Core Spec Index](../README.en.md) | [Previous: Runtime Boundary](../08-runtime-boundary.en.md) | [Next: PAIR](01-pair.en.md)
<!-- zlink-nav:end -->

# Socket — Common Specification

> **What this chapter defines** — the public contract for the common
> foundations (options and API forms) that apply to every socket type.
> Each socket specification defines its type-specific details.

## 1. Socket overview

A zlink [socket](../glossary.en.md#socket) is an endpoint that sends and
receives messages, and it always belongs to a
[Context](../glossary.en.md#context). This document covers the common
foundations shared by every socket type: creation, connection, termination,
common options, the form of send and receive APIs, and thread safety.
Separate files define each type's type-specific options, data-plane APIs, and
behavioral details.

| Socket Type | Spec |
|-------------|------|
| 01. PAIR | [pair.md](01-pair.en.md) |
| 02. PUB | [pub.md](02-pub.en.md) |
| 03. SUB | [sub.md](03-sub.en.md) |
| 04. XPUB | [xpub.md](04-xpub.en.md) |
| 05. XSUB | [xsub.md](05-xsub.en.md) |
| 06. DEALER | [dealer.md](06-dealer.en.md) |
| 07. ROUTER | [router.md](07-router.en.md) |
| 08. STREAM | [stream.md](08-stream.en.md) |

The following documents own the related contracts.

| Related contract | Owning document |
|---|---|
| Type-specific options, data plane, and behavioral details | Each socket specification in the table above |
| Context lifetime and context options | [Context](../01-context.en.md) |
| Message lifecycle and ownership | [Message](../02-message.en.md) |
| Auto HWM budget calculation and admission | [Auto HWM](../systems/06-auto-hwm.en.md) |
| Complete result enums and error tables | [Errors](../03-errors.en.md) |

## 2. Thread safety

Public socket handle APIs are thread-safe by default. Not every API has the
same cost model, though.

- `send` is a hot-path API and can be called concurrently from multiple threads. On PAIR,
  DEALER, and ROUTER each thread may submit its own independent multipart record to the same
  socket concurrently. A record is submitted in a **single call** as one `parts` array, so no
  incomplete (partial) record state exists, and Core admits each record atomically so that no
  other record's part interleaves with it. Receive is likewise atomic: one call consumes one
  record (all its parts).
- `bind/connect/disconnect`, subscribe/unsubscribe, option/query, and monitor
  operations are valid runtime control-path calls. Correctness is preserved,
  but execution order may follow internal serialization.
- `close` uses a fail-fast lifecycle gate. If another thread is running an
  admitted API on the same handle, close fails with `EBUSY`. Once close is
  accepted, new API entry fails with `ESHUTDOWN`.
- Only a small set of exceptions remain outside the default allowance:
  init-only configuration and concurrent sharing of the same `zlink_msg_t`
  instance.

## 3. Pull receive and completion model

Core exposes work to the application through poller readiness and pull receive. Core does not invoke
application notification callbacks.

| Content | Readiness | Function that removes it |
|---|---|---|
| Ordinary DATA | `ZLINK_POLLIN` | Socket-specific whole-message receive function |
| STREAM packet | `ZLINK_POLLIN` | `zlink_stream_recv_packet()` |
| REQUEST completion and SEND/REQUEST WRITABLE wait token | `ZLINK_POLLCOMPLETION` (an unread WRITABLE record also holds `ZLINK_POLLOUT` level-true) | `zlink_completion_recv()` |
| Socket monitor event | `ZLINK_POLLIN` | `zlink_socket_monitor_recv()` |
| Timer fire count | Timer readiness | `zlink_timer_recv()` |

There is one ordinary DATA receive function per socket kind, and each takes an entire record (all
parts) in a **single call** into a caller-provided `zlink_msg_t` array.

| Function | Socket and record |
|---|---|
| `zlink_recv()` | Entire PAIR or DEALER DATA record; a RAW-mode STREAM byte record (one part) |
| `zlink_router_recv()` | Entire ROUTER DATA or REQUEST record (including source RID and reply token) |
| `zlink_subscribe()` | Entire SUB or XSUB topic-and-payload record |
| `zlink_xpub_recv()` | XPUB subscribe/unsubscribe event (no payload array) |

Whole-message receive consumes a record **atomically in one call** (it leaves no mid-part cursor
state). `parts_out_` is a caller-provided `zlink_msg_t` array; on success the leading
`*part_count_out_` slots become caller-owned parts (see [Message §4](../02-message.en.md#4-multipart);
close with [`zlink_multipart_close`](../02-message.en.md#zlink_multipart_close)). Slots need not be
initialized before the call (Core fills them). When `parts_capacity_` is smaller than the record's
part count, the record is not consumed, the needed count is written to `*part_count_out_`, and
`ZLINK_RECV_BUFFER_TOO_SMALL` (`errno == ENOBUFS`) is returned; retrying with a large enough array
receives the same record exactly once (on a ROUTER, a record of a pipe that left the selection is the
exception in [ROUTER §10.1](07-router.en.md#101-observing-the-selected-route)). This section defines the receive-consumer rule.
Record atomicity follows [§2](#2-thread-safety), and borrowed-RID lifetime follows the function sections
below. Data receive on a socket proceeds one call at a time. A call that enters while another
data-receive call is in progress isn't admitted; it changes no state and returns `ZLINK_RECV_BUSY`
(`errno == EBUSY`). The consumer is the in-progress call and is not tied to a particular thread.
Sequential calls may come from any thread. Retrying a record preserved after insufficient buffer
capacity follows the function-specific contracts below.

`ZLINK_POLLCOMPLETION` is not payload. Poller wait does not remove completions or add operation
payload to `zlink_poller_event_t`. For each ready socket, the caller invokes
`zlink_completion_recv(..., ZLINK_RECV_FLAGS_DONTWAIT)` until `ZLINK_RECV_NO_DATA` drains the queue.
`zlink_free_fn` releases zero-copy memory, and `zlink_thread_fn` is a user-thread entry type rather
than an application notification.

## 4. Types and constants

### Socket Types

```c
typedef enum zlink_socket_type_t
{
    ZLINK_SOCKET_ANY    = 0,       // Reserved wildcard value; not for creation and consumed by no API
    ZLINK_SOCKET_PAIR   = 0x1001,
    ZLINK_SOCKET_PUB    = 0x1002,
    ZLINK_SOCKET_SUB    = 0x1003,
    ZLINK_SOCKET_DEALER = 0x1004,
    ZLINK_SOCKET_ROUTER = 0x1005,
    ZLINK_SOCKET_XPUB   = 0x1006,
    ZLINK_SOCKET_XSUB   = 0x1007,
    ZLINK_SOCKET_STREAM = 0x1008
} zlink_socket_type_t;
```

`ZLINK_SOCKET_ANY` is a reserved wildcard value. It is not used to create a
socket, and no API consumes it. Use the normalized `ZLINK_SOCKET_*` constants
shown above to create an actual socket.

### Send Flags

```c
typedef enum zlink_send_flags_t
{
    ZLINK_SEND_FLAGS_NONE     = 0,       // No flags; blocking send behavior
    ZLINK_SEND_FLAGS_DONTWAIT = 0x0001u  // Non-blocking; return ZLINK_SUBMIT_BACKPRESSURED if it would block
} zlink_send_flags_t;

#define ZLINK_DONTWAIT ZLINK_SEND_FLAGS_DONTWAIT  // Short public name
```

### Recv Flags

```c
typedef enum zlink_recv_flags_t
{
    ZLINK_RECV_FLAGS_NONE     = 0,       // No flags; blocking receive behavior
    ZLINK_RECV_FLAGS_DONTWAIT = 0x0001u  // Non-blocking receive; return ZLINK_RECV_NO_DATA immediately when no message is available
} zlink_recv_flags_t;
```

Used by the whole-message receive functions `zlink_recv`, `zlink_router_recv`, `zlink_subscribe`,
and `zlink_xpub_recv`, and the monitor `zlink_*_monitor_recv` functions.

### Routing ID duplicate policy

```c
typedef enum zlink_rid_duplicate_policy_t
{
    ZLINK_RID_DUPLICATE_REJECT = 0,   // Keep the existing pipe and do not register the new duplicate pipe (default)
    ZLINK_RID_DUPLICATE_HANDOVER = 1  // A reconnecting pipe in the same direction takes over the existing pipe
} zlink_rid_duplicate_policy_t;
```

`ZLINK_OPT_RID_DUPLICATE_POLICY` controls what happens when a local socket
observes the same peer routing id arriving in the **same direction** (both
connected by this side, or both connected by the peer). The option value is an
`int`; the default is `ZLINK_RID_DUPLICATE_REJECT`. When pipes in opposite
directions collide with the same routing id (both sides connect to each other),
the single direction-selection rule below applies regardless of the policy.

`ZLINK_RID_DUPLICATE_REJECT` keeps the existing pipe and does not register the
new duplicate pipe; the unregistered duplicate pipe is closed immediately. The
connector therefore observes that pipe's termination through its monitor and
reconnects per its connect intent, and an attempt made after the existing pipe
has terminated is admitted. The wire carries no rejection reason; the connector
only observes the termination of its own pair. A request already admitted on
the rejected pipe follows the pair-termination rule in
[Request and reply](#request-and-reply). Flows that reconnect often should use
`ZLINK_RID_DUPLICATE_HANDOVER`. The
READY event a connector observes means the transport connection was established,
not that the peer ROUTER admitted the routing id. Under `ZLINK_RID_DUPLICATE_HANDOVER`, a reconnecting pipe
in the same direction takes over the existing pipe.

If pipes in opposite directions collide (regardless of the policy), both peers
compare their routing IDs and choose the same single direction, and the pipe of
the losing direction is kept as standby rather than closed
([ROUTER §5](07-router.en.md)). A request already admitted on the direction that loses that
choice does not carry over to the chosen direction. Replies remain scoped to
the transport pair that carried the REQUEST and cannot complete through the new direction.
Request completion when that pair leaves the selection follows
[Request and reply](#request-and-reply). Which pipe is selected for each RID is observed through the snapshot in
[ROUTER §10.1](07-router.en.md#101-observing-the-selected-route).

This option is meaningful only for sockets that can observe a peer-advertised
routing id. STREAM assigns its own 4-byte connection routing ids, so this
option does not affect STREAM.

### Submit retry mode

```c
typedef enum zlink_submit_retry_mode_t
{
    ZLINK_SUBMIT_RETRY_OFF = 0,           // Do not retry automatically
    ZLINK_SUBMIT_RETRY_LOCAL_FAILURE = 1  // Retry only local failures before handoff to the peer queue
} zlink_submit_retry_mode_t;
```

`ZLINK_SUBMIT_RETRY_OFF` disables automatic retry.
`ZLINK_SUBMIT_RETRY_LOCAL_FAILURE` permits retry only for a local failure that
occurs before the send is handed to a peer queue. This mode does not guarantee
peer delivery or processing. [Send retry in §5 Options](#send-retry) describes
retry eligibility and results.

### Receive flow state

```c
typedef enum zlink_receive_flow_state_t
{
    ZLINK_RECEIVE_FLOW_RUNNING = 0,  // Tell peers to keep sending
    ZLINK_RECEIVE_FLOW_PAUSED = 1    // Tell peers not to send new messages to this socket
} zlink_receive_flow_state_t;
```

This is the receive-flow state a DEALER or ROUTER socket publishes to peers that send to it.
Count `1` DEALER-DEALER and DEALER-ROUTER use the Core control path of the single Application
connection, while count `2` ROUTER-ROUTER uses the
[completion progress lane](../glossary.en.md#completion-progress-lane).
`ZLINK_RECEIVE_FLOW_RUNNING`
asks those peers to keep sending; `ZLINK_RECEIVE_FLOW_PAUSED` asks them to stop
sending new messages to this socket. The value is an absolute socket-wide
state, not a counter, so setting the state a socket already holds changes
nothing and succeeds. Receive flow is supported only by DEALER and ROUTER;
[DEALER](06-dealer.en.md) and [ROUTER](07-router.en.md) own the resulting
behavior.

### Send result

```c
typedef enum zlink_submit_result_t
{
    /* Submit succeeded. */
    ZLINK_SUBMIT_OK = 0,                 // The message was sent successfully

    /* Normal control-flow result. */
    ZLINK_SUBMIT_BACKPRESSURED = 1,      // Socket queue or reservation capacity is unavailable
    ZLINK_SUBMIT_NOT_CONNECTED = 2,      // The target path or peer is not connected yet
    ZLINK_SUBMIT_NOT_FOUND = 3,          // The target peer or routed destination was not found
    ZLINK_SUBMIT_NOT_ADMITTED = 13,      // The target route was identified, but admission policy rejected the submit

    /* Runtime / lifecycle failure. */
    ZLINK_SUBMIT_TERMINATED = 4,         // The context was terminated

    /* Caller contract violation. */
    ZLINK_SUBMIT_INVALID_HANDLE = 5,     // The handle is NULL or invalid
    ZLINK_SUBMIT_INVALID_ARGUMENT = 6,   // An argument violates the API contract
    ZLINK_SUBMIT_NOT_SUPPORTED = 7,      // The operation or flags are not supported
    ZLINK_SUBMIT_INVALID_STATE = 8,      // The handle is in an invalid state
    ZLINK_SUBMIT_THREAD_VIOLATION = 9,   // The allowed thread model was violated

    /* Internal failure. */
    ZLINK_SUBMIT_OUT_OF_MEMORY = 10,     // Memory allocation failed while preparing the submit
    ZLINK_SUBMIT_SEQ_EXHAUSTED = 11,     // Request sequence space was exhausted
    ZLINK_SUBMIT_INTERNAL_ERROR = 12     // Internal send/request/reply submit error
} zlink_submit_result_t;
```

Used as the canonical normalized submit outcome for send, request submit,
and reply submit APIs. Exported C APIs return this enum directly. Internal
implementation paths still use detailed `errno`, and exported API
boundaries normalize those values into this public contract.

### Completion result and record

```c
typedef enum zlink_request_result_t
{
    /* Reply completed successfully. */
    ZLINK_REQUEST_OK = 0,                  // Reply payload was received successfully

    /* Completion failure visible to the requester. */
    ZLINK_REQUEST_TIMED_OUT       = 101,   // No reply arrived within the configured time
    ZLINK_REQUEST_NOT_FOUND       = 102,   // The target was absent and the request completed with an error reply
    ZLINK_REQUEST_TERMINATED      = 103,   // Context or socket ended before a terminal reply (ETERM or ESHUTDOWN)
    ZLINK_REQUEST_PROTOCOL_ERROR  = 104,   // The reply metadata or error-reply payload was malformed
    ZLINK_REQUEST_INTERNAL_ERROR  = 105,   // Completion failed without a more specific public bucket
    ZLINK_REQUEST_REJECTED        = 106,   // The target explicitly rejected the request
    ZLINK_REQUEST_CONFLICT        = 107,   // The request conflicts with current routing or operation state
    ZLINK_REQUEST_BUSY            = 108,   // The target is busy and cannot accept the request now
    ZLINK_REQUEST_NOT_CONNECTED   = 109,   // There is no active connection to the target
    ZLINK_REQUEST_INVALID_ARGUMENT = 110,  // The request contains an invalid argument
    ZLINK_REQUEST_INVALID_STATE   = 111,   // The target is in a state that rejects this request
    ZLINK_REQUEST_NOT_SUPPORTED   = 112,   // The target does not support the operation
    ZLINK_REQUEST_BACKPRESSURED   = 113    // Non-blocking outbound admission lacked capacity
} zlink_request_result_t;
```

Used as the canonical normalized result for REQUEST completion.

```c
typedef uint64_t zlink_completion_id_t;
typedef uint64_t zlink_reply_token_t;  // DATA is 0; REQUEST is nonzero

typedef enum zlink_completion_kind_t {
  ZLINK_COMPLETION_SEND = 1,     // ABI-retained only; Core never publishes this kind
  ZLINK_COMPLETION_REQUEST = 2,  // Reply, timeout, or terminal result of a request
  ZLINK_COMPLETION_WRITABLE = 3  // Result of a DONTWAIT SEND/REQUEST wait token
} zlink_completion_kind_t;

typedef enum zlink_send_complete_result_t {
  ZLINK_SEND_ADMITTED = 0,         // WRITABLE: the same target accepts a resubmit
  ZLINK_SEND_NOT_FOUND = 801,      // WRITABLE: the target was explicitly removed (ENOENT)
  ZLINK_SEND_NOT_CONNECTED = 802,  // WRITABLE: the STREAM physical connection ended and its RID is gone (ENOTCONN)
  ZLINK_SEND_TIMED_OUT = 803       // ABI preservation only; Core never produces this result
} zlink_send_complete_result_t;

typedef struct zlink_completion_t {
  uint32_t struct_size;                     // sizeof(zlink_completion_t)
  zlink_completion_kind_t kind;             // REQUEST or WRITABLE
  zlink_completion_id_t completion_id;      // Socket-local and always nonzero; for WRITABLE the wait token returned by submit
  void *user_context;                       // Returned unchanged from submit
  zlink_routing_id_t peer_rid;              // Submitted RID for ROUTER/STREAM WRITABLE and ROUTER REQUEST; otherwise empty
  zlink_send_complete_result_t send_result; // Used only for WRITABLE; ADMITTED allows resubmit, any other value ends the wait and names the cause
  int send_terminal_errno;                  // Cause errno when send_result is not ADMITTED; otherwise 0
  zlink_request_result_t request_result;    // Used only for REQUEST
  zlink_msg_t *reply_parts;                  // REQUEST payload; NULL when absent
  size_t reply_part_count;                   // Number of REQUEST payload parts
} zlink_completion_t;
```

REQUEST completions and SEND/REQUEST wait tokens share the socket-local completion ID. Zero means
either that a SEND was already admitted or that Core did not accept the operation, so no later
completion exists. A nonzero REQUEST ID returned with `ZLINK_SUBMIT_OK` identifies an admitted
request and is followed by one REQUEST completion. A nonzero ID that a SEND or REQUEST
`DONTWAIT` call returns together with `ZLINK_SUBMIT_BACKPRESSURED` is a wait token; exactly one
`ZLINK_COMPLETION_WRITABLE` record with the same ID follows. A nonzero ID is
not reused before socket close and is not a cancellation handle. If Core cannot produce the next
nonzero ID, submit fails with `ZLINK_SUBMIT_SEQ_EXHAUSTED`, `errno == EOVERFLOW`, and ID `0`.

### Security Mechanisms

```c
#define ZLINK_NULL 0   // No security mechanism (default)
#define ZLINK_PLAIN 1  // PLAIN username/password authentication
```

## 5. Options

Socket options use type-specific enums and functions. Common options use
`zlink_set_option()` / `zlink_get_option()`, while socket-type-specific
options use dedicated functions such as
`zlink_set_router_option()`, `zlink_set_dealer_option()`,
`zlink_set_pub_option()`, `zlink_set_sub_option()`, and
`zlink_set_stream_option()`. ROUTING_ID uses the dedicated
`zlink_set_routing_id()` / `zlink_get_routing_id()` functions. Standard TLS
server/client role configuration uses `zlink_set_tls_server()` /
`zlink_set_tls_client()`, while `ZLINK_OPT_TLS_*` configures or queries
individual TLS values only on supported raw network sockets.
SUBSCRIBE/UNSUBSCRIBE uses `zlink_set_subscription()` /
`zlink_unset_subscription()`.

### Common options (`zlink_option_t`)

```c
typedef enum zlink_option_t {
  ZLINK_OPT_AFFINITY                  = 0x3001,  // I/O thread affinity bitmask (uint64_t; default 0)
  ZLINK_OPT_RATE                      = 0x3003,  // Multicast data rate (kbps, int; default 100)
  ZLINK_OPT_RECOVERY_IVL              = 0x3004,  // Multicast recovery interval (ms, int; default 10000)
  ZLINK_OPT_SNDBUF                    = 0x3005,  // Kernel send-buffer size (int; -1=keep OS default, >=0=request size from OS)
  ZLINK_OPT_RCVBUF                    = 0x3006,  // Kernel receive-buffer size (int; -1=keep OS default, >=0=request size from OS)
  ZLINK_OPT_FD                        = 0x3007,  // File descriptor (zlink_fd_t, read-only)
  ZLINK_OPT_EVENTS                    = 0x3008,  // Event-state bitmask (int, read-only; bits per 05-polling §3)
  ZLINK_OPT_TYPE                      = 0x3009,  // Socket type (`zlink_socket_type_t` value as int, read-only)
  ZLINK_OPT_LINGER                    = 0x300A,  // Shutdown wait (ms, int; -1=infinite, 0=immediate; default -1)
  ZLINK_OPT_RECONNECT_IVL             = 0x300B,  // Initial reconnect interval (ms, int; default 100)
  ZLINK_OPT_BACKLOG                   = 0x300C,  // Listener backlog (int; default 100)
  ZLINK_OPT_RECONNECT_IVL_MAX         = 0x300D,  // Maximum reconnect interval (ms, int; 0=use IVL only; default 0)
  ZLINK_OPT_MAXMSGSIZE                = 0x300E,  // Maximum inbound message size (int64_t; positive=limit, nonpositive=unlimited, default -1)
  ZLINK_OPT_SNDHWM                    = 0x300F,  // Accounted-byte HWM for a directional send pipe (uint64_t; default 4,096,000, 0=unlimited)
  ZLINK_OPT_RCVHWM                    = 0x3010,  // Accounted-byte HWM for a directional receive pipe (uint64_t; default 4,096,000, 0=unlimited)
  ZLINK_OPT_MULTICAST_HOPS            = 0x3011,  // Multicast TTL (int; default 1)
  ZLINK_OPT_RCVTIMEO                  = 0x3012,  // Receive timeout (ms, int; default 1000; explicitly setting -1 means infinite)
  ZLINK_OPT_SNDTIMEO                  = 0x3013,  // Send timeout (ms, int; default 1000; explicitly setting -1 means infinite)
  ZLINK_OPT_LAST_ENDPOINT             = 0x3014,  // Bound endpoint (string, read-only)
  ZLINK_OPT_TCP_KEEPALIVE             = 0x3015,  // SO_KEEPALIVE (int; -1=OS, 0=off, 1=on)
  ZLINK_OPT_TCP_KEEPALIVE_CNT         = 0x3016,  // TCP_KEEPCNT (int; -1=OS default)
  ZLINK_OPT_TCP_KEEPALIVE_IDLE        = 0x3017,  // TCP_KEEPIDLE (seconds, int; -1=OS default)
  ZLINK_OPT_TCP_KEEPALIVE_INTVL       = 0x3018,  // TCP_KEEPINTVL (seconds, int; -1=OS default)
  ZLINK_OPT_IMMEDIATE                 = 0x3019,  // Queue messages only to completed connections (int; default 0)
  ZLINK_OPT_IPV6                      = 0x301A,  // Enable IPv6 on the socket (int; only 0 or 1 accepted, other values EINVAL; default 0)
  ZLINK_OPT_CONFLATE                  = 0x301B,  // PUB/SUB keep only the latest message per topic (int; only 0 or 1 accepted; DEALER cannot enable it; default 0)
  ZLINK_OPT_TOS                       = 0x301C,  // IP Type-of-Service value (int; default 0)
  ZLINK_OPT_HANDSHAKE_IVL             = 0x301D,  // ZMTP handshake timeout (ms, int; default 30000)
  ZLINK_OPT_INVERT_MATCHING           = 0x3020,  // Invert topic matching (int)
  ZLINK_OPT_CONNECT_TIMEOUT           = 0x3024,  // Connection timeout (ms, int; default 0=OS default)
  ZLINK_OPT_TCP_MAXRT                 = 0x3025,  // Maximum TCP retransmission timeout (ms, int; default 0=OS default)
  ZLINK_OPT_MULTICAST_MAXTPDU         = 0x3026,  // Maximum multicast TPDU size (int; default 1500)
  ZLINK_OPT_BINDTODEVICE              = 0x3027,  // Network-interface binding (string)
  ZLINK_OPT_TLS_CERT                   = 0x3028,  // Path to a PEM-encoded TLS certificate (string)
  ZLINK_OPT_TLS_KEY                    = 0x3029,  // Path to a PEM-encoded TLS private key (string)
  ZLINK_OPT_TLS_CA                     = 0x302A,  // Path to a PEM-encoded CA certificate bundle (string)
  ZLINK_OPT_TLS_VERIFY                 = 0x302B,  // Enable TLS peer verification (int; only 0 or 1 accepted, other values EINVAL; default 1)
  ZLINK_OPT_TLS_REQUIRE_CLIENT_CERT    = 0x302C,  // Require a client certificate (int; only 0 or 1 accepted; default 0)
  ZLINK_OPT_TLS_HOSTNAME               = 0x302D,  // Hostname for SNI and certificate verification (string)
  ZLINK_OPT_TLS_TRUST_SYSTEM           = 0x302E,  // Trust the system CA certificate store (int; only 0 or 1 accepted; default 1)
  ZLINK_OPT_TLS_PASSWORD               = 0x302F,  // Private-key password (string)
  ZLINK_OPT_ZMP_METADATA               = 0x3030,  // Enable or disable attached ZMP metadata (int; only 0 or 1 accepted, other values EINVAL; default 0)
  ZLINK_OPT_TCP_NODELAY                = 0x3031,  // TCP_NODELAY (int; -1=OS default, 0=off, 1=on; default 1)
  ZLINK_OPT_RID_DUPLICATE_POLICY       = 0x3033,  // Peer routing-ID duplicate policy (int; default REJECT; see §4)
  ZLINK_OPT_SUBMIT_RETRY_MODE          = 0x3037,  // Local submit-failure retry mode (int; ZLINK_SUBMIT_RETRY_OFF or ZLINK_SUBMIT_RETRY_LOCAL_FAILURE; raw socket default off)
  ZLINK_OPT_SUBMIT_RETRY_TIMEOUT       = 0x3038,  // Local submit-failure retry budget (ms, int; raw socket default 0, 0 disables retry)
  ZLINK_OPT_SUBMIT_RETRY_ATTEMPTS      = 0x3039,  // Additional retry attempts after the first submit (int; raw socket default 0, current maximum 16)
  ZLINK_OPT_PENDING_MAX_MSGS           = 0x303A,  // ABI-retained only (uint64_t, default 0; stored and returned, otherwise ignored)
  ZLINK_OPT_PENDING_MAX_BYTES          = 0x303B   // ABI-retained only (uint64_t, default 0; stored and returned, otherwise ignored)
} zlink_option_t;
```

These options are used with `zlink_set_option()` / `zlink_get_option()` and
apply to raw sockets.

`ZLINK_OPT_PENDING_MAX_MSGS` and `ZLINK_OPT_PENDING_MAX_BYTES` store the set
value and return it from get for ABI compatibility only; they do not affect
Core behavior. Core retains neither a SEND nor a REQUEST payload before
admission, so there is no pending record for either option to limit. The
default is `0`.

Only PAIR, DEALER, ROUTER, and STREAM support getting and setting these two
options, and all four types keep the option storage for ABI compatibility.
Getting or setting either option on another socket fails with
`ZLINK_CONFIG_NOT_SUPPORTED` and `errno == ENOTSUP` without changing existing
option state.

#### Conflation

PUB/SUB retain the topic and payload as one complete record. Only unread records of the same
topic are replaced by the latest record; once reception starts, the complete record is preserved.
A replacement retains the replaced record's position in receive order. Records for different
topics are retained independently.

`ZLINK_OPT_CONFLATE` remains enabled and queryable as `1` on PUB and SUB. On DEALER, setting it to
`1` returns `ZLINK_CONFIG_NOT_SUPPORTED` with `ENOTSUP`, setting it to `0` succeeds as a no-op, and
the getter returns `0`.

DEALER carries Application records and internal protocol controls on the same Application pipe.
Frame-level conflation cannot preserve both classes: replacing one frame can lose either the latest
Application record or a required control. DEALER therefore does not provide partial conflation.

#### Transport/Buffer

The two [HWM](../glossary.en.md#hwm) `uint64_t` options
(`ZLINK_OPT_SNDHWM`, `ZLINK_OPT_RCVHWM`) require exactly
`sizeof(uint64_t)` bytes in
`zlink_set_option()` and `zlink_get_option()`. A four-byte value is rejected
with `ZLINK_CONFIG_INVALID_ARGUMENT`. An option value that is not in the enum
above is unknown and fails with `ZLINK_CONFIG_INVALID_ARGUMENT` and `EINVAL`.
Pipe admission accounts the actual retained bytes.

HWM is applied to each HWM-controlled application directional pipe. On DEALER-ROUTER, DATA,
REQUEST, REPLY, and error reply use the same HWM and peer PAUSED state on the single Application
physical pipe. Only the ROUTER-ROUTER completion progress lane carries terminal replies and error
replies without automatic HWM, manual `SNDHWM` or `RCVHWM`, LWM, or Core budget reservation. Once
the accounted bytes reach the
limit, further writes wait until the receiver returns enough byte credit. This
limiting behavior is [backpressure](../glossary.en.md#backpressure). An
empty pipe may admit one message whose accounted size is larger than its HWM,
so a finite HWM does not reject every legal large message. The message must
still satisfy `ZLINK_OPT_MAXMSGSIZE`. This exception admits at most one such
message before further writes wait. Even when `ZLINK_OPT_MAXMSGSIZE` is
unlimited, the exception applies only to one complete message whose total
accounted size is known at admission: a single-part or total-known message. An
multipart record arrives in one call, so no public assembly buffer can grow as the caller submits
separate parts. When the whole record fits the byte HWM, Core can admit it to the pipe at once;
otherwise it applies the HWM one frame at a time
([Auto HWM](../systems/06-auto-hwm.en.md#message-processing-sequence)). A record admitted one
frame at a time gets this exception at its final frame, once every earlier message has left the pipe
and only that record remains. When the frames before the final one already exceed the receiver's
HWM in total, the receiver never receives the record even though the sender reported success. Send it as
one part or raise the receiver's HWM. Either way frames cannot accumulate without a bound. Core adds neither known-total metadata nor a
whole-transaction reservation for this exception.

On PAIR, DEALER, ROUTER, and STREAM, when there is no room for a message's accounted size, later
messages to the same peer are not admitted either until that room is there, even when they are small
enough for the room that is left. For a message larger than the HWM, that room is there once every
earlier message has left the pipe. Until then a later `NONE` submission waits as well, and a
`DONTWAIT` submission ends with `ZLINK_SUBMIT_BACKPRESSURED`. Messages to other peers are not
affected. DEALER skips a peer that is blocked this way and picks another candidate. Only when no
candidate can admit the message does `NONE` wait and `DONTWAIT` end with
`ZLINK_SUBMIT_BACKPRESSURED`.

When a waiting `NONE` submission ends without success, for example because its time limit passed or
its target was removed, the block it caused ends too. Unless another message blocks the same peer,
later messages are judged by their own size.

A message refused with `DONTWAIT` is different: even if it is not sent again, later messages are not
admitted until there is room for its size. The block ends when that room is there. WRITABLE can
arrive before there is that much room. A `NONE` submission with `ZLINK_OPT_SNDTIMEO` 0 that is
refused for lack of room leaves the same block, but creates no wait token.

Which of the submissions of several threads is admitted first once there is room is not specified.
For a multipart record judged one frame at a time, this applies each time there is room for its
leading frames.

Admission charges one frame at a time. An ordinary frame is charged its
payload byte count plus `sizeof(zlink_msg_t)`, so an empty frame is not free
and a pipe holding many small frames reaches its HWM before its payload sum
does. A delimiter, join, or leave frame carries no application payload and is
charged the `sizeof(zlink_msg_t)` metadata cost only. The same charge is
returned when the frame leaves the pipe.

The low water mark is the byte level at which a pipe returns read credit to a
blocked writer. Its default is `ceil(hwm_bytes / 2)` for the applied HWM of
that direction. A pipe may also carry a low-water-mark hint. A hint is used
only when it is below that default; a hint at or above the default leaves the
default in place. A hint greater than or equal to the HWM is clamped to
`hwm_bytes - 1`, and a clamped value below `1` becomes `1`, so the resulting
mark is always inside `1 .. hwm_bytes - 1`. A hint of `0` means no hint. An
unlimited HWM has no low water mark.

Core normally batches credit at that low water mark. If a sender actually
reaches its HWM, it first checks the monotonic bytes already read by its peer.
If the receiver later drains all currently visible input, it may return one
credit update before the LWM and wake the blocked writer then. This recovery
applies only to an HWM-blocked sender and therefore does not create a
cross-thread command for every normal low-depth message. A receiver that
drains a pipe no writer is waiting on sends no wakeup. This pipe threshold is
independent of a Framework receive-resume threshold.

#### Network interface binding

`ZLINK_OPT_BINDTODEVICE` binds the OS socket of a TCP-family transport (`tcp`, `tls`, `ws`, `wss`)
to the named network interface. The default has no interface binding; passing `optval_ == NULL`
and `optvallen_ == 0` to `zlink_set_option()` restores that state. It does not apply to IPC or
inproc.

- **When it applies:** a listener applies it before bind, and a connecter applies it before
  connect. An accepted socket inherits the listener's binding.
- **Unsupported platform:** if the platform does not support interface binding,
  `zlink_set_option()` rejects a non-empty value with `ZLINK_CONFIG_NOT_SUPPORTED` and
  `errno == ENOTSUP` and leaves the previous value unchanged.
- **OS refusal:** if the OS refuses to apply it (unknown interface, missing permission, and so on),
  the listener's `zlink_bind()` fails with the OS errno preserved, and the bind result follows the
  errno mapping in [Errors §6](../03-errors.en.md#6-bind-and-connect-result). A connecter treats the
  attempt as a connection failure and retries after the reconnect interval when that interval is
  positive.

#### Send retry

Submit retry only retries local submit failures classified as `ENOTCONN`,
`EHOSTUNREACH`, or `ECONNREFUSED`. A blocking submit to a locally initiated
paired endpoint treats these connectivity errors as retryable until the pair
validates. When the wait budget or attempt count is exhausted, the last
attempt's connectivity errno is preserved and normalized into the public
result. `ENOTCONN` and `EHOSTUNREACH` return
`ZLINK_SUBMIT_NOT_CONNECTED`; `ECONNREFUSED` returns
`ZLINK_SUBMIT_NOT_ADMITTED`. `ZLINK_DONTWAIT` calls, backpressure (`EAGAIN`),
admission rejection, argument errors, and reply timeout after successful
request submit are not retried.

### Dedicated functions (not option enums)

- **Routing ID**: `zlink_set_routing_id()` / `zlink_get_routing_id()`
- **TLS**: `zlink_set_tls_server()` / `zlink_set_tls_client()`
- **Subscribe/Unsubscribe**: `zlink_set_subscription()` / `zlink_unset_subscription()`

## 6. Functions

### zlink_socket

Create a socket.

```c
ZLINK_EXPORT void *zlink_socket (void *context_, zlink_socket_type_t type_);
```

Creates a new socket within the given context. The `type_` parameter selects
the messaging pattern. Raw sockets use the pull functions in
[Section 3](#3-pull-receive-and-completion-model). STREAM is bind-only and
explicitly selects RAW or PACKET receive mode before its first successful bind. The
socket must be closed with `zlink_close()` before the context is terminated.

**Returns:** Socket handle on success, `NULL` on failure (errno is set).

**Errors:** `EINVAL` if the socket type is invalid. `EMFILE` if the maximum
number of sockets has been reached. `ETERM` if the context was terminated.

**Thread safety:** Thread-safe with respect to the context.

**See also:** `zlink_close`, `zlink_ctx_new`

---

### zlink_subscribe and zlink_xpub_recv

SUB and XSUB topic DATA records and XPUB subscription events are received by dedicated pull
functions. `zlink_subscribe` receives the topic and the whole payload record in one call;
`zlink_xpub_recv` is a subscription-event reader with no `zlink_msg_t` array.

```c
ZLINK_EXPORT zlink_recv_result_t zlink_subscribe (
  void *sub_,
  const zlink_routing_id_t **source_rid_out_,
  char *topic_id_buf_, size_t topic_id_capacity_, size_t *topic_id_len_out_,
  zlink_msg_t *parts_out_, size_t parts_capacity_, size_t *part_count_out_,
  zlink_recv_flags_t flags_);

ZLINK_EXPORT zlink_recv_result_t zlink_xpub_recv (
  void *xpub_,
  const zlink_routing_id_t **source_rid_out_,
  int *subscribed_out_,
  char *topic_id_buf_, size_t topic_id_capacity_, size_t *topic_id_len_out_,
  zlink_recv_flags_t flags_);
```

| Function | Required outputs | Optional output | Value on success |
|---|---|---|---|
| `zlink_subscribe` | `topic_id_len_out_`, `parts_out_`, `part_count_out_` | `source_rid_out_` | `NULL` source for SUB and XSUB; topic bytes copied without NUL; the whole payload record filled into the array |
| `zlink_xpub_recv` | `subscribed_out_`, `topic_id_len_out_` | `source_rid_out_` | `1` for subscribe or `0` for unsubscribe, peer RID, and topic bytes |

A NULL required handle or output returns `ZLINK_RECV_INVALID_HANDLE` with `EFAULT`, and an unknown
flag bit returns `ZLINK_RECV_INVALID_STATE` with `EINVAL`. `NONE` timeouts and termination, DONTWAIT
behavior, parts-array ownership and capacity overflow (`ZLINK_RECV_BUFFER_TOO_SMALL`), unchanged
outputs on failure, and borrowed RID lifetime follow the common rules of
[`zlink_recv` and `zlink_router_recv`](#zlink_recv-and-zlink_router_recv).

For the topic buffer, if `topic_id_capacity_` is less than the required length, only
`*topic_id_len_out_` is changed and the function returns `ZLINK_RECV_BUFFER_TOO_SMALL` with
`ENOBUFS`; the queued record and all other outputs remain unchanged, so retrying with a sufficient
buffer receives the same record exactly once. A zero-length topic succeeds with capacity 0 and a NULL
buffer. A positive capacity with a NULL buffer returns `ZLINK_RECV_INVALID_HANDLE` with `EFAULT` and
does not consume the record.

A reply to a REQUEST sent by the requester appears only as a REQUEST completion, never in a data
receive function. DEALER neither receives typed REQUEST records nor replies to them.

---

### zlink_recv and zlink_router_recv

Receive every part of one record in a single call into a caller-provided array.

```c
ZLINK_EXPORT zlink_recv_result_t zlink_recv (
  void *s_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *parts_out_,
  size_t parts_capacity_,
  size_t *part_count_out_,
  zlink_recv_flags_t flags_);

ZLINK_EXPORT zlink_recv_result_t zlink_router_recv (
  void *router_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_reply_token_t *reply_token_out_,
  zlink_msg_t *parts_out_,
  size_t parts_capacity_,
  size_t *part_count_out_,
  zlink_recv_flags_t flags_);
```

`zlink_recv` supports raw `PAIR` and `DEALER`; `zlink_router_recv` supports `ROUTER`. Other socket
types return `ZLINK_RECV_NOT_SUPPORTED` (`errno == ENOTSUP`). `parts_out_` and `part_count_out_` are
required, and `zlink_router_recv` also requires `source_rid_out_` and `reply_token_out_`. For
`zlink_recv`, `source_rid_out_` is optional and PAIR/DEALER fill it with `NULL`.

| Function | Value on success |
|---|---|
| `zlink_recv` | `*part_count_out_` = record's part count, each slot a caller-owned part. PAIR/DEALER source RID is `NULL` |
| `zlink_router_recv` | As above, and DATA returns the source logical RID with token `0`, REQUEST the same source RID with a Core-generated nonzero opaque reply token |

One success consumes one record (all parts) **atomically**. On success the leading
`*part_count_out_` slots of `parts_out_` each become a caller-owned `zlink_msg_t`, which the caller
closes exactly once with [`zlink_multipart_close`](../02-message.en.md#zlink_multipart_close) (or
per-slot [`zlink_msg_close`](../02-message.en.md#zlink_msg_close)). Slots need not be initialized
before the call.

When `parts_capacity_` is smaller than the record's part count, the record is **not consumed**, the
needed part count is written to `*part_count_out_`, and `ZLINK_RECV_BUFFER_TOO_SMALL`
(`errno == ENOBUFS`) is returned. The `parts_out_` slots and other outputs are unchanged, so
retrying with a large enough array receives the same record exactly once (on a ROUTER, the case
where the source pipe left the selection in the meantime is the exception defined in
[ROUTER §10.1](07-router.en.md#101-observing-the-selected-route)). Because of record
atomicity, no partial-record state (a half-filled sequence) exists.

`flags_` accepts only `NONE` or `DONTWAIT`; an unknown bit returns `ZLINK_RECV_INVALID_STATE`
(`errno == EINVAL`). Under `DONTWAIT`, absence of a record returns `ZLINK_RECV_NO_DATA`
(`errno == EAGAIN`) immediately; once a record is present the whole record is returned (never a half
record). `NONE` snapshots `ZLINK_OPT_RCVTIMEO` on entry (default 1,000 ms, `0` immediate, `-1`
infinite); a timeout returns `ZLINK_RECV_NO_DATA` (`errno == EAGAIN`). Context termination returns
`ZLINK_RECV_TERMINATED` (`errno == ETERM`) and socket shutdown returns `ZLINK_RECV_INVALID_STATE`
(`errno == ESHUTDOWN`). Every failure leaves outputs and message contents unchanged.

The receive-consumer rule follows [§3](#3-pull-receive-and-completion-model). A returned source-RID view remains valid until the next
data-receive call admitted on the same socket, or until socket close — receive on another socket, poller wait, completion
recv, and monitor recv do not invalidate it; copy it to owned storage right after receive to retain
it longer. The `reply_token_out_` token is not a wire sequence; the application does not interpret,
generate, or modify it.

---

### zlink_close

Close a socket and release its resources.

```c
ZLINK_EXPORT zlink_close_result_t zlink_close (void *s_);
```

Closes the socket and releases all associated resources. Any outstanding
messages in the send queue are discarded or sent depending on the
`ZLINK_OPT_LINGER` setting.

Once a connection has sent everything it had to send, Core ends its sending side
first, discards what still arrives until the peer closes, and then closes the
connection. It waits for the rest of the `ZLINK_OPT_LINGER` period or one second,
whichever is shorter; for one second with `-1`, and not at all with `0`. Messages
that the peer does not receive within that time may not be delivered. A connection
whose required transport or protocol handshake is not complete is closed at once.
The waits of several connections run at the same time and do not add up. The
`zlink_close` call itself does not wait for this.

A connection between two `ROUTER` sockets uses two physical connections. A peer that sees the end of the Completion connection first still receives the messages left on the Application connection. [ZMP §4.1](../protocol/01-zmp.en.md#41-request-reply-lane) defines the full rule.

Public handles follow a tiered contract: hot-path
send operations can be called concurrently from multiple threads,
low-frequency control paths serialize for correctness, and close/destroy uses
a stricter lifecycle gate. If another thread has an in-flight API call on the
same handle, close fails with `errno=EBUSY`. After close is accepted, new API
entry fails with `errno=ESHUTDOWN`. Close internally releases pending
operations and completion or packet records that the application has not yet
pulled. A caller that needs a result or payload drains the queue before close.
Endpoints the socket had bound are released before close returns, under the same rule as
`zlink_unbind`, so the same address can be bound again immediately.

**Returns:** `ZLINK_CLOSE_OK` on success; otherwise a `zlink_close_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**Errors:** `EFAULT` if the pointer is invalid, or `ESTALE` if the opaque
value is stale. `EBUSY` if another operation is in flight. `ESHUTDOWN` if a
close has already been accepted on the same handle (including a second close).

**See also:** `zlink_socket`

---

### zlink_set_option

Set a common socket option.

```c
ZLINK_EXPORT zlink_config_result_t zlink_set_option (void *handle_,
                      zlink_option_t option_,
                      const void *optval_,
                      size_t optvallen_);
```

Configures a common option. `handle_` is a supported raw socket (discovery configuration is owned by a layer outside Core — [runtime boundary](../08-runtime-boundary.en.md)). The
`option_` parameter is a value from the `zlink_option_t` enum. The `optval_`
pointer supplies the value and `optvallen_` specifies its size in bytes.
`ZLINK_OPT_SNDHWM` and `ZLINK_OPT_RCVHWM` require an exact `uint64_t` value.

Configuration timing follows each option contract.

**Returns:** `ZLINK_CONFIG_OK` on success; otherwise a `zlink_config_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**Errors:** `EINVAL` if the option is unknown, its value is out of range, or a
byte-count option does not use the exact required size.
`ETERM` if the context was terminated.

**See also:** `zlink_get_option`

---

### zlink_get_option

Get a common socket option.

```c
ZLINK_EXPORT zlink_config_result_t zlink_get_option (void *handle_,
                      zlink_option_t option_,
                      void *optval_,
                      size_t *optvallen_);
```

Retrieves the current value of a common option. `handle_` may be a raw socket or
discovery. The two HWM byte-count options require a `uint64_t` output buffer
and an exact `*optvallen_` of `sizeof(uint64_t)` on input. Any other size,
including a larger scratch buffer or a legacy 4-byte one, fails with
`ZLINK_CONFIG_INVALID_ARGUMENT` and `errno == EINVAL` instead of truncating or
partially filling the value. On success `*optvallen_` stays `sizeof(uint64_t)`.

**Returns:** `ZLINK_CONFIG_OK` on success; otherwise a `zlink_config_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**See also:** `zlink_set_option`

---

### zlink_socket_set_receive_flow_state

Set this socket's receive-flow state and synchronize it over the Core control path selected by peer
type.

```c
ZLINK_EXPORT zlink_config_result_t zlink_socket_set_receive_flow_state (
  void *handle_, zlink_receive_flow_state_t state_);
```

Stores `state_` as the socket-wide receive-flow state and sends it to every ready DEALER or ROUTER
peer. Core uses the single Application connection's Core control path for count `1`
DEALER-DEALER and DEALER-ROUTER, and the Completion connection for count `2` ROUTER-ROUTER. The call
completes when the socket-owning runtime thread has stored the local state; it
does not wait for any peer to observe it. Repeating the current state succeeds
and sends nothing new.

**Returns:** `ZLINK_CONFIG_OK` on success, including a repeat of the current
state. A socket type other than DEALER or ROUTER returns
`ZLINK_CONFIG_NOT_SUPPORTED` and keeps its byte HWM and transport backpressure
unchanged. [Errors](../03-errors.en.md) owns the full result table.

**See also:** `zlink_monitor_status`

---

### zlink_set_routing_id

Set the routing identity on a socket.

```c
ZLINK_EXPORT zlink_config_result_t zlink_set_routing_id (void *handle_,
                           const void *data_,
                           size_t size_);
```

Sets the routing ID of a raw socket. Its length is 1..255 bytes and the value is
binary-safe. Set it before bind or connect. Other handle kinds return
`ZLINK_CONFIG_NOT_SUPPORTED` with `errno == ENOTSUP`.
Raw `STREAM` is an exception: Core assigns a 4-byte routing ID per connection,
so setting it through this function is rejected with
`ZLINK_CONFIG_INVALID_ARGUMENT` and `errno == EINVAL`.
If the caller does not set a routing ID, Core assigns a 16-byte binary routing
ID with the RFC 4122 UUID v4 bit layout when it creates the socket. The default
value is raw UUID bytes, not a UUID string.

**Returns:** `ZLINK_CONFIG_OK` on success; otherwise a `zlink_config_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**See also:** `zlink_get_routing_id`

---

### zlink_get_routing_id

Get the routing identity of a socket.

```c
ZLINK_EXPORT zlink_config_result_t zlink_get_routing_id (void *handle_,
                           zlink_routing_id_t *out_);
```

Copies the caller-configured or Core-generated routing ID of a raw socket into
a caller-owned `zlink_routing_id_t`.

**Returns:** `ZLINK_CONFIG_OK` on success; otherwise a `zlink_config_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**See also:** `zlink_set_routing_id`

---

### zlink_set_tls_server

Configure TLS for a server socket.

```c
ZLINK_EXPORT zlink_config_result_t zlink_set_tls_server (void *handle_,
                           const char *cert_,
                           const char *key_,
                           int require_client_cert_);
```

Configures a TLS certificate and private key on a server socket and selects
whether to require a client certificate.

This function applies to any raw socket handle regardless of socket type — the values are used when
that socket binds a `tls://` or `wss://` endpoint. A NULL `cert_` or `key_` returns
`ZLINK_CONFIG_INVALID_HANDLE` with `errno == EFAULT`, and `require_client_cert_` accepts only `0` or
`1` (any other value returns `ZLINK_CONFIG_INVALID_ARGUMENT` with `EINVAL`). A handle that is not a
raw socket fails with the handle errors of [§2 Thread safety](#2-thread-safety).

**Returns:** `ZLINK_CONFIG_OK` on success; otherwise a `zlink_config_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**See also:** `zlink_set_tls_client`, `zlink_bind`

---

### zlink_set_tls_client

Configure TLS for a client socket.

```c
ZLINK_EXPORT zlink_config_result_t zlink_set_tls_client (void *handle_,
                           const char *ca_cert_,
                           const char *hostname_,
                           int trust_system_);
```

Configures a CA certificate, a hostname for SNI and certificate verification,
and whether to trust the system CA certificate store on a client socket.

This function applies to any raw socket handle regardless of socket type — the values are used when
that socket connects to a `tls://` or `wss://` endpoint. A NULL `ca_cert_` or `hostname_` returns
`ZLINK_CONFIG_INVALID_HANDLE` with `errno == EFAULT`, and `trust_system_` accepts only `0` or `1`
(any other value returns `ZLINK_CONFIG_INVALID_ARGUMENT` with `EINVAL`). A handle that is not a raw
socket fails with the handle errors of [§2 Thread safety](#2-thread-safety).

**Returns:** `ZLINK_CONFIG_OK` on success; otherwise a `zlink_config_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**See also:** `zlink_set_tls_server`, `zlink_connect`

---

### zlink_bind

Bind a socket to an address.

```c
ZLINK_EXPORT zlink_bind_result_t zlink_bind (void *s_, const char *addr_);
```

Binds the socket to a local endpoint. The endpoint string uses the format
`transport://address`. The supported `transport` values are:

- `tcp://interface:port` or `tcp://*:port`
- `inproc://name` (in-process)
- `ipc://pathname` (inter-process; only in `ZLINK_HAVE_IPC` builds, not on Windows)
- `ws://interface:port` (WebSocket)
- `wss://interface:port` (WebSocket over TLS; only in `ZLINK_HAVE_WSS` builds)
- `tls://interface:port` (TLS-encrypted TCP; only in `ZLINK_HAVE_TLS` builds)
- `udp://interface:port` (connect-token UDP; STREAM PACKET-mode bind only, only in `ZLINK_HAVE_UDP` builds, [STREAM §4.1](08-stream.en.md#41-udp-endpoint-and-unreliable-send))

First parse the address portion of an IP-based bind address as a numeric IP
address. If it parses, use that address without looking up a NIC address or
performing a DNS lookup. Otherwise, look it up as a NIC name; if no matching
NIC exists, perform the permitted address-name resolution. The wildcard `*`
and bracketed IPv6 addresses remain supported.

A socket can be bound to multiple endpoints. For TCP, if port 0 is specified
the system assigns an ephemeral port; use `ZLINK_OPT_LAST_ENDPOINT` to retrieve
the actual endpoint.

**Returns:** `ZLINK_BIND_OK` on success; otherwise a `zlink_bind_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**Errors:** `EADDRINUSE` if the address is already in use. `EADDRNOTAVAIL` if
the interface does not exist. `EPROTONOSUPPORT` if the transport is not
supported.

**See also:** `zlink_connect`, `zlink_unbind`

---

### zlink_connect

Connect a socket to a remote address.

```c
ZLINK_EXPORT zlink_connect_result_t zlink_connect (void *s_, const char *addr_);
```

Connects the socket to a remote endpoint. STREAM is bind-only, and
[STREAM Section 2](08-stream.en.md#2-creation-bind-and-options) sets its result. The endpoint format is the same as
for `zlink_bind()`. A socket can connect to multiple endpoints, and the
library handles reconnection automatically if the peer becomes unavailable.

**Returns:** `ZLINK_CONNECT_OK` on success; otherwise a `zlink_connect_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**See also:** `zlink_bind`, `zlink_disconnect`, `zlink_socket_connection_attempts_snapshot`

---

### zlink_socket_connection_attempts_snapshot

Reads the current connection state and the latest failure result for each connection registered with connect.

```c
typedef enum zlink_connection_attempt_state_t {
  ZLINK_CONNECTION_CONNECTING     = 0, /* no success or failure result yet */
  ZLINK_CONNECTION_CONNECTED      = 1, /* this registration's Core connection is ready */
  ZLINK_CONNECTION_ATTEMPT_FAILED = 2  /* no ready connection; the latest attempt failed */
} zlink_connection_attempt_state_t;

typedef enum zlink_connection_failure_kind_t {
  ZLINK_CONNECTION_FAILURE_NONE             = 0,
  ZLINK_CONNECTION_FAILURE_REFUSED          = 1, /* the peer refused the connection (ECONNREFUSED etc.) */
  ZLINK_CONNECTION_FAILURE_ENDPOINT_MISSING = 2, /* the IPC path doesn't exist (ENOENT) */
  ZLINK_CONNECTION_FAILURE_TIMED_OUT        = 3, /* a Core connect or handshake deadline passed */
  ZLINK_CONNECTION_FAILURE_UNREACHABLE      = 4, /* the network or host can't be reached */
  ZLINK_CONNECTION_FAILURE_NAME_RESOLUTION  = 5, /* address resolution failed */
  ZLINK_CONNECTION_FAILURE_AUTH_FAILED      = 6, /* TLS authentication failed */
  ZLINK_CONNECTION_FAILURE_PROTOCOL_FAILED  = 7, /* the Core protocol, TLS, or WS handshake failed */
  ZLINK_CONNECTION_FAILURE_CONNECTION_LOST  = 8, /* a ready connection ended */
  ZLINK_CONNECTION_FAILURE_OTHER            = 9
} zlink_connection_failure_kind_t;

typedef enum zlink_connection_failure_stage_t {
  ZLINK_CONNECTION_STAGE_NONE           = 0,
  ZLINK_CONNECTION_STAGE_RESOLVE        = 1,
  ZLINK_CONNECTION_STAGE_TRANSPORT      = 2,
  ZLINK_CONNECTION_STAGE_TLS            = 3,
  ZLINK_CONNECTION_STAGE_WEBSOCKET      = 4,
  ZLINK_CONNECTION_STAGE_CORE_HANDSHAKE = 5,
  ZLINK_CONNECTION_STAGE_ESTABLISHED    = 6
} zlink_connection_failure_stage_t;

typedef struct zlink_connection_failure_t {
  uint32_t kind;              /* zlink_connection_failure_kind_t */
  uint32_t stage;             /* zlink_connection_failure_stage_t */
  int32_t normalized_errno;   /* diagnostic; 0 means none */
  uint32_t disconnect_reason; /* Monitoring's disconnect reason for CONNECTION_LOST */
} zlink_connection_failure_t;

typedef struct zlink_connection_attempt_t {
  size_t endpoint_offset;    /* start position inside endpoint_bytes_out_ */
  size_t endpoint_length;    /* UTF-8 byte count excluding NUL */
  uint64_t intent_id;        /* nonzero opaque value; compared for equality only */
  uint64_t revision;         /* nonzero opaque value; compared for equality only */
  uint64_t last_failure_id;  /* 0 if no failure; compared for equality only */
  uint32_t state;            /* zlink_connection_attempt_state_t */
  zlink_connection_failure_t last_failure;
} zlink_connection_attempt_t;

ZLINK_EXPORT zlink_config_result_t zlink_socket_connection_attempts_snapshot (
  void *s_,
  zlink_connection_attempt_t *attempts_out_,
  size_t capacity_,
  size_t *attempt_count_out_,
  char *endpoint_bytes_out_,
  size_t endpoint_bytes_capacity_,
  size_t *endpoint_bytes_required_out_);
```

**Core keeps the connection state and the latest failure result for each successful `zlink_connect()`
registration (intent), and this function is the authoritative source of that fact.** One row is one
successful `zlink_connect()` call (intent). Connecting to the same endpoint more than once gives more than
one row, told apart by `intent_id`. Each intent has its own physical connection regardless of
transport. Connecting again to the same endpoint string doesn't share the existing connection. When the
connected peers have the same routing id, `ZLINK_OPT_RID_DUPLICATE_POLICY` decides what happens. Address resolution results and physical pipes or lanes don't split rows. Automatic reconnection of the same intent
belongs to the same row's lifetime.

- **State.** The row appears as `CONNECTING` before `zlink_connect()` returns success. When address
  resolution, the transport connection, TLS or WebSocket, the Core protocol handshake, and the required lane
  setup have all finished and the Core connection is ready, it's `CONNECTED`. The transport
  `ZLINK_EVENT_CONNECTED` isn't this readiness. When an attempt fails or a ready connection ends and no usable
  connection remains, it's `ATTEMPT_FAILED`, and the cause is kept in `last_failure`. A failure isn't
  published while another address candidate or a required lane of the same attempt is still in progress.
  While a usable connection remains, the failure of a single replacement attempt doesn't change the state
  to `ATTEMPT_FAILED`.
- **A failure stays until a new success.** `ATTEMPT_FAILED` doesn't say whether a physical attempt is in
  progress; it says no connection is usable now and the latest result was a failure. Core keeps
  reconnecting as the intent and settings allow, and scheduling or starting a reconnect doesn't move the
  state back to `CONNECTING`. When the next connection setup succeeds, it becomes `CONNECTED`. A failure
  doesn't mean the intent was removed, a lease expired, or the peer process is gone for good.
- **Identifiers.** `intent_id` is a new value for each intent lifetime. An intent connected to the same
  endpoint again after an explicit `zlink_disconnect()` gets a new `intent_id`. `revision` takes a new value
  whenever the row's observable content changes. `last_failure_id` takes a new value each time a failure is
  confirmed and isn't cleared on success, so a caller doesn't miss a failure even if a success followed it
  between two snapshots. The three values aren't reused within one socket lifetime, and a caller doesn't
  interpret their size or order.
- **Cause.** `kind` and `stage` are closed values that Core normalizes from platform errors. A TLS
  authentication failure is `AUTH_FAILED`/`TLS`, an expired Core handshake deadline is
  `TIMED_OUT`/`CORE_HANDSHAKE`, and the end of a ready connection is `CONNECTION_LOST`/`ESTABLISHED`.
  `normalized_errno` and `disconnect_reason` are diagnostic, and bindings and upper layers don't reclassify
  the cause. IPC's `ENDPOINT_MISSING` differs from `ZLINK_CONNECT_NOT_FOUND`, which means there's no intent.
- **Removal.** A successful [`zlink_disconnect()`](#zlink_disconnect) and a socket close remove the row. Removal isn't turned into a
  failure, and a late attempt result for a removed intent doesn't change a new intent's row. If
  `zlink_connect()` itself fails, no row is left.
- **Query.** A snapshot returns every row as one consistent point-in-time value, independent of monitor
  creation, event consumption, and monitor queue loss. Endpoints are written one after another into
  `endpoint_bytes_out_` as NUL-terminated strings, and each row's `endpoint_offset` and `endpoint_length` point
  to one. The failure of an asynchronous attempt isn't a failure of the query, so the query returns
  `ZLINK_CONFIG_OK` and the row carries the failure.
- **Change notification.** When a row is added or removed or its content changes, `ZLINK_POLLCONNECT` becomes
  ready ([Polling §3](../05-polling.en.md#3-source-types-and-readiness)). It's a level readiness, cleared when
  a snapshot that reflects that change succeeds. A later change that races the snapshot leaves the readiness
  set. Each socket has a single observer for this snapshot and `ZLINK_POLLCONNECT`.
- If `capacity_` or `endpoint_bytes_capacity_` is too small, the required row count and byte count (including
  NULs) are written to `*attempt_count_out_` and `*endpoint_bytes_required_out_`, `ZLINK_CONFIG_BUFFER_TOO_SMALL`
  is returned, and the readiness isn't cleared. There's no partial success. On success, the row count and the
  bytes written are stored; with no rows it succeeds with 0. The two count output pointers are required. Each
  output buffer may be NULL when its capacity is 0, and a NULL/0 size query follows the insufficient-capacity rule
  above. A NULL required pointer or a NULL buffer with a positive capacity is `ZLINK_CONFIG_INVALID_HANDLE`, and a
  socket that doesn't support connect (including the bind-only STREAM) is `ZLINK_CONFIG_NOT_SUPPORTED`. If close
  took the socket first, it's `ZLINK_CONFIG_INVALID_STATE` (`ESHUTDOWN`); an already invalid handle is
  `ZLINK_CONFIG_INVALID_HANDLE`; context termination follows the existing config lifecycle classification.

**See also:** `zlink_connect`, `zlink_disconnect`, [ROUTER §10.1](07-router.en.md#101-observing-the-selected-route)

---

### zlink_unbind

Unbind a socket from an address.

```c
ZLINK_EXPORT zlink_connect_result_t zlink_unbind (void *s_, const char *addr_);
```

Removes a previously established binding. Regardless of transport, the endpoint release
completes before the call returns, so the same address can be bound again immediately. A
rebind never appears to succeed while the previous listener still exists.

**Returns:** `ZLINK_CONNECT_OK` on success; otherwise a `zlink_connect_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**See also:** `zlink_bind`

---

### zlink_disconnect

Disconnect a socket from a remote address.

```c
ZLINK_EXPORT zlink_connect_result_t zlink_disconnect (void *s_, const char *addr_);
```

Removes a previously established connection.

A successful `zlink_disconnect(endpoint)` removes every local connection registration and automatic
reconnect intent registered with that endpoint string, closes all of their connections, and removes those
intents' [connection state rows](#zlink_socket_connection_attempts_snapshot). A later new submit never selects the removed connection for admission again. The
asynchronous teardown of the removed connection's physical resources may overlap with the new attempt
started by a following `zlink_connect(endpoint)`, and the new attempt's progress does not depend on monitor
event consumption or on observing the previous connection's terminal edge (05-polling §3 command
progress). A same-RID registration still present on the remote ROUTER is handled by the §4 RID duplicate
policy (REJECT/HANDOVER). For a REQUEST admitted on the removed connection, the
section 6 completion table defines the explicit endpoint or logical RID removal
result. Other termination or deselection of the submit-time pair follows
[Request and reply](#request-and-reply).

**Returns:** `ZLINK_CONNECT_OK` on success; otherwise a `zlink_connect_result_t` value. `zlink_errno()` retains the detailed internal errno for diagnostics.

**See also:** `zlink_connect`

---

### zlink_disconnect_rid

Disconnect a connected peer by routing id.

```c
ZLINK_EXPORT zlink_connect_result_t zlink_disconnect_rid (
  void *s_,
  const zlink_routing_id_t *peer_rid_);
```

`peer_rid_` must not be empty. On success, the matched peer pipe enters the
asynchronous termination flow. A successful return does not mean the remote
peer has already processed the termination event.

ROUTER and STREAM use their routing maps for lookup. For STREAM,
`peer_rid_` must be the 4-byte connection routing id. Other socket types scan
the current connected-pipe source routing id snapshot. If more than one pipe
has the same routing id, the target is ambiguous and the call fails.

This function ends only the connection that exists now. The connection
registration made by `zlink_connect()`, its automatic reconnect intent, and its
[connection state row](#zlink_socket_connection_attempts_snapshot) stay. When
automatic reconnect is enabled, Core connects to the same address again. To remove the registration as well, call
`zlink_disconnect(endpoint)`. A connection accepted through `zlink_bind()` has no
local connection registration; the peer's registration decides whether it
comes back.

When the connection actually ends depends on the transport. Over TCP it ends
after the output already accepted is handed to the transport, so a peer that
does not read delays it. Over inproc termination starts without waiting for
queued records to drain, and records still queued when the peer processes the
termination are discarded.

**Returns:** `ZLINK_CONNECT_OK` on success. Missing target maps to
`ZLINK_CONNECT_NOT_FOUND`, duplicate routing id maps to
`ZLINK_CONNECT_CONFLICT`, and lifecycle ownership conflict maps to
`ZLINK_CONNECT_BUSY`. `zlink_errno()` keeps the detailed internal errno for
diagnostics.

**See also:** `zlink_disconnect`, `ZLINK_OPT_RID_DUPLICATE_POLICY`

---

### Whole-message send and pending admission

Sockets for which Core selects the logical target, such as PAIR and DEALER,
use `zlink_send()`. Sockets for which the caller supplies a routing ID,
such as ROUTER and STREAM, use `zlink_send_rid()`. A physical connection
ID, or the [generation](../glossary.en.md#generation) that distinguishes a
recreated queue from its predecessor, is not a public target.
`zlink_publish()` on PUB and XPUB
does not produce completions.

```c
ZLINK_EXPORT zlink_submit_result_t zlink_send (
  void *s_, zlink_msg_t *parts_, size_t part_count_,
  zlink_send_flags_t flags_, void *user_context_,
  zlink_completion_id_t *completion_id_out_);

ZLINK_EXPORT zlink_submit_result_t zlink_send_rid (
  void *s_, const zlink_routing_id_t *target_rid_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  void *user_context_, zlink_completion_id_t *completion_id_out_);
```

A single call submits the `parts_` array (length `part_count_`) as **one record, atomically**. Every
input slot's message is consumed on both success and failure, leaving each slot empty and
initialized. There is no partial-submit state; a failure means the whole record was not admitted, so
a retry resubmits the complete retained record (whole-record retry). `part_count_` must be positive;
`0` returns `ZLINK_SUBMIT_INVALID_ARGUMENT` with `errno == EINVAL`, and a required NULL argument
returns `errno == EFAULT`. STREAM accepts only `part_count_ == 1`; anything else returns
`ZLINK_SUBMIT_NOT_SUPPORTED` with `errno == ENOTSUP`, and a zero-length part to a valid RID
disconnects that peer ([STREAM send contract](08-stream.en.md#4-routed-send)). Core admits each
record atomically so that no other record's part interleaves with it, and multiple threads may submit
independent records to the same socket concurrently (there is no per-thread sequence rule because no
incomplete-record state exists).

`flags_` accepts only `NONE` or `DONTWAIT`; an unknown bit returns `ZLINK_SUBMIT_INVALID_ARGUMENT`
with `errno == EINVAL`. `completion_id_out_` is optional; when non-NULL it is set to `0` before any
other validation. `user_context_` may be non-NULL only under `DONTWAIT`; a non-NULL context under
`NONE` returns `ZLINK_SUBMIT_INVALID_ARGUMENT` with `errno == EINVAL`. Core neither reads nor
frees the context pointer. The caller keeps its pointee alive until it receives
and closes the completion or discards the socket. If a `DONTWAIT` SEND submission fails and both
`user_context_` and `completion_id_out_` are NULL, Core registers no wait token: the call still returns
`ZLINK_SUBMIT_BACKPRESSURED` with `errno == EAGAIN`, makes no completion reservation, and produces
no WRITABLE record. A REQUEST keeps its wait token and WRITABLE record in the same situation.

| Call result | Submit return | Completion ID | Later completion |
|---|---|---:|---|
| `NONE` local send-queue admission | `ZLINK_SUBMIT_OK` | 0 | none |
| Immediate `DONTWAIT` admission | `ZLINK_SUBMIT_OK` | 0 | none |
| `DONTWAIT` backpressured or target not ready yet | `ZLINK_SUBMIT_BACKPRESSURED`, `EAGAIN` | nonzero wait token | one WRITABLE record |
| STREAM RID with no route | `ZLINK_SUBMIT_NOT_CONNECTED`, `EHOSTUNREACH` | 0 | none |
| STREAM physical connection ends during a `NONE` wait | `ZLINK_SUBMIT_NOT_CONNECTED`, `ENOTCONN` | 0 | none |
| ROUTER directed send with no route | [ROUTER options §5](07-router.en.md#5-router-options) | §5 | §5 |
| Completion reservation limit exceeded | `ZLINK_SUBMIT_BACKPRESSURED`, `EAGAIN` | 0 | none |
| Validation or target failure | applicable submit result | 0 | none |

`NONE` snapshots `ZLINK_OPT_SNDTIMEO` on entry and waits for local
send-queue admission. The default is 1,000 ms, `0` is immediate, and `-1`
waits indefinitely. Expiration returns `ZLINK_SUBMIT_BACKPRESSURED` with
`errno == EAGAIN`, ID `0`, and no completion. A DEALER `NONE` submit when every known peer has weight `0` returns
`ZLINK_SUBMIT_NOT_ADMITTED` with `errno == ECONNREFUSED`, ID `0`.
`DONTWAIT` does not wait: it makes exactly one admission attempt. Immediate admission returns ID `0` and
no completion. Backpressure from HWM, byte credit, or flow pause, or a target
that exists but is not ready yet (transport pair not ready, peer weight 0, a
DEALER with zero peers right after connect), returns
`ZLINK_SUBMIT_BACKPRESSURED` with `errno == EAGAIN` and a nonzero wait token in
`completion_id_out_`. Core keeps only the token, the target, and
`user_context_`; it does not retain the payload. Every input slot is consumed
as on every other result, so the caller resubmits the complete record from its own copy.
A STREAM RID with no connection returns `ZLINK_SUBMIT_NOT_CONNECTED` with
`errno == EHOSTUNREACH`, ID `0`, and no token. A route-less ROUTER directed send
follows [ROUTER options §5](07-router.en.md#5-router-options).

REQUEST completions and wait tokens share 65,536 unified completion
reservations per socket. SEND reserves a slot only when a DONTWAIT call
returns a wait token; a REQUEST reserves one when it is admitted with a
nonzero REQUEST ID and when it returns a wait token. A `DONTWAIT` SEND whose `user_context_` and
`completion_id_out_` are both NULL never reserves a slot. A slot remains reserved from
reservation until `zlink_completion_recv()` removes its record from the queue.
Socket close also releases slots for unread records. At the limit, Core does
not accept the operation and consumes every input slot: both a SEND
`DONTWAIT` call and a REQUEST return `ZLINK_SUBMIT_BACKPRESSURED` with
`errno == EAGAIN` and ID `0`. No wait token exists, so the caller receives
completions to release reservations and then resubmits.

A wait token wakes **when the resource that refused its submit recovers** — the
target's write credit for SEND and for a REQUEST refused by physical
backpressure, and the pair's reservation return for a REQUEST refused by the
correlation work/count limit ([Request and reply](#request-and-reply)). The
recovery of another resource or socket-level readiness doesn't substitute for
that condition. Core then enqueues one `ZLINK_COMPLETION_WRITABLE` record on
the completion queue. Its
`completion_id` is the token, `user_context` is the submitted value,
`send_result` is `ZLINK_SEND_ADMITTED`, `send_terminal_errno` is `0`, and
`peer_rid` is the submitted RID for ROUTER and STREAM and empty for PAIR and
DEALER. While that record is unread, both `ZLINK_POLLOUT` and
`ZLINK_POLLCOMPLETION` are level-true for the socket. The application drains
the queue with `zlink_completion_recv()` until `NO_DATA`, then resubmits the
same record with `DONTWAIT`. One token produces exactly one WRITABLE record. A
resubmit again makes one admission attempt and returns a new token if it is
backpressured again. `ZLINK_POLLOUT` is the socket-wide aggregate hint that a
submit retry is worth trying; the precise per-target signal is the WRITABLE
record itself with its token, context, and RID.

Target granularity is PAIR's single logical route, DEALER's candidate peer set, and the exact
submitted RID for ROUTER and STREAM. A replacement PAIR physical pipe retains the same token target. For DEALER, any
candidate opening publishes one WRITABLE, the resubmit selects an open peer
again, and no endpoint is fixed by an earlier call. For ROUTER and STREAM, credit on
another RID does not publish the token. The wake edges that publish WRITABLE
are a peer drain below LWM or a credit refill, a pipe attach (connect
completes), a peer weight change from 0 to positive, ROUTER route adoption or
standby promotion, and flow RESUME. Core never retains a SEND or REQUEST
payload before admission and has no Core-owned retry FIFO. A transient transport shutdown is not terminal for a PAIR, DEALER, or ROUTER wait token
or an in-progress NONE wait. A STREAM physical disconnect ends its RID; its
[STREAM routed-send contract](08-stream.en.md#4-routed-send) returns `ZLINK_SEND_NOT_CONNECTED` with `ENOTCONN`. NONE creates no
token; it waits for reconnect and admission to the same target within the
snapshotted `SNDTIMEO`. On STREAM, NONE waits for admission only: with no connection, or when it
ends during the wait, the send ends at once with the [STREAM routed-send](08-stream.en.md#4-routed-send) result.

A wait token has no deadline. `SNDTIMEO` applies only to a `NONE` wait and does not end a wait token.
An application that abandons the wait receives the later WRITABLE record with `zlink_completion_recv()`
to release the reservation. The completion reservation limit above bounds the number of wait tokens
that have not ended.

Besides the resource-recovery WRITABLE record above, a PAIR, DEALER, or
ROUTER wait token ends in two ways: (a) explicit removal of the target (for ROUTER, `zlink_disconnect_rid` or endpoint termination
for that RID; for DEALER, the rule below), which produces a WRITABLE record with
`send_result == ZLINK_SEND_NOT_FOUND` and `send_terminal_errno == ENOENT`; (b)
socket close or context termination, where Core releases the token internally and
delivers no record. A peer
weight dropping to 0 does not end a wait token. A NONE wait that has not
returned completes synchronously: target removal returns
`ZLINK_SUBMIT_NOT_FOUND` with `ENOENT`, peer-type rejection returns
`ZLINK_SUBMIT_NOT_ADMITTED` with `EPROTOTYPE`, context termination returns
`ZLINK_SUBMIT_TERMINATED` with `ETERM`, and socket shutdown returns
`ZLINK_SUBMIT_TERMINATED` with `ESHUTDOWN`. Allocation failure before admission
returns `ZLINK_SUBMIT_OUT_OF_MEMORY` with `ENOMEM`; another runtime failure
returns `ZLINK_SUBMIT_INTERNAL_ERROR` with `EIO`. All carry ID `0`, produce no
completion, and consume every input slot.

The target of a DEALER is its whole set of candidate peers. A connected peer
and an address registered with `zlink_connect()` are candidates, including an
address that is reconnecting. An address therefore stays a candidate after
`zlink_disconnect_rid()` ends the connection of a peer that has a connection
registration. While at least one candidate is left after an explicit removal,
neither a wait token nor a `NONE` wait ends. When an explicit removal leaves no
candidate, both end at once with the target-removal results above.

After admission with ID `0`, the payload follows the existing
transport-delivery contract. Core creates no separate application-record copy,
delivery ACK, or deduplication sequence, and does not replay the application
record on a new connection after a later disconnect. `ZLINK_SEND_ADMITTED` in
a WRITABLE record means that the target accepts a resubmit; it is neither
payload admission nor confirmation of peer receipt.

### Request and reply

DEALER requests over a ROUTER logical route selected by Core. ROUTER requests
the specified ROUTER RID. A responding ROUTER replies with the source RID and
opaque reply token returned by receive.

```c
ZLINK_EXPORT zlink_submit_result_t zlink_request (
  void *s_, const zlink_routing_id_t *target_router_rid_or_null_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  uint32_t timeout_ms_, void *user_context_,
  zlink_completion_id_t *completion_id_out_);

ZLINK_EXPORT zlink_submit_result_t zlink_reply (
  void *router_, const zlink_routing_id_t *source_rid_,
  zlink_reply_token_t reply_token_, zlink_msg_t *parts_, size_t part_count_);
```

The DEALER target is always `NULL`; the ROUTER target is always non-NULL. Other
socket types return `ZLINK_SUBMIT_NOT_SUPPORTED` with `errno == ENOTSUP`. A
ROUTER typed request to a DEALER RID returns `ZLINK_SUBMIT_NOT_ADMITTED` with
`errno == EPROTOTYPE`; ordinary DATA send to that RID remains valid. For a RID absent from the routing map, regardless of mandatory, NONE returns
`ZLINK_SUBMIT_NOT_FOUND` with `errno == ENOENT`; DONTWAIT returns
`ZLINK_SUBMIT_NOT_CONNECTED` with `errno == EHOSTUNREACH` and no token.
[ROUTER options](07-router.en.md#5-router-options) separately define route-less directed send.

`part_count_` must be positive; `0` returns `ZLINK_SUBMIT_INVALID_ARGUMENT` with `errno == EINVAL`.
An optional ID output is set to `0` before other validation and remains `0` for a submit
failure without a wait token. An admitted request (`ZLINK_SUBMIT_OK`) creates a
nonzero REQUEST ID and queues exactly one REQUEST completion whether or not the
caller requests the ID output. A request accepts a context with both
NONE and DONTWAIT and returns it unchanged in that completion. Core neither
reads nor frees the pointer; the caller keeps its pointee alive until it
receives and closes the completion or discards the socket. A submit that
returns a wait token echoes the same context in the WRITABLE record; any other
failed submit does not echo the context, so the caller can release its own
context state immediately after return.

Core reserves the completion ID and shared slot before exposing the request on
the wire. Slot exhaustion immediately returns `ZLINK_SUBMIT_BACKPRESSURED`
with `errno == EAGAIN`, ID `0`, and no completion, regardless of flags. A NONE
call temporarily reserves the slot and ID, then waits within `SNDTIMEO` for
outbound local admission. A pre-admission failure releases the reservation and
returns the synchronous result and errno from
[whole-message send](#whole-message-send-and-pending-admission), ID `0`, and no completion.

A DONTWAIT call makes exactly one admission attempt; there is no state in
which Core owns the request record before admission. Immediate admission
returns `ZLINK_SUBMIT_OK` with a nonzero REQUEST ID. Backpressure from HWM,
byte credit, or flow pause, or a target that exists but is not ready yet (the
transport pair is not ready, the peer weight is 0, or a DEALER has 0 peers
right after connect), returns `ZLINK_SUBMIT_BACKPRESSURED` with
`errno == EAGAIN` and a nonzero wait token in `completion_id_out_` instead of
a REQUEST ID. This token is the same payload-free token as a SEND wait token.
Core keeps only the token, the target, and `user_context_`; it retains no
request payload and does not start the reply timeout. The parts are consumed
and discarded, so the caller resubmits the same request from its own copy.
When the target has write credit again, exactly one `ZLINK_COMPLETION_WRITABLE`
record (`send_result == ZLINK_SEND_ADMITTED`) with the same token and context,
and the submitted RID on ROUTER, follows; the caller drains the queue to
`NO_DATA` and resubmits the same request with `DONTWAIT`. The resubmit also
makes one admission attempt and receives a new token if refused again. When the refusal is due to the pair's
correlation work/count limit (systems/06-auto-hwm, work budget), that token, while outstanding, emits the resource-recovery `ZLINK_SEND_ADMITTED` WRITABLE **only when
the pair's correlation reservation is returned** (terminal reply, timeout, disconnect), not when physical
write credit alone recovers — the recovery of the refusing resource is the sole wake condition (one rule). Target
granularity, wake edges, the level-held `ZLINK_POLLOUT` and
`ZLINK_POLLCOMPLETION`, and the token end conditions are
the same as for a SEND wait token in
[whole-message send](#whole-message-send-and-pending-admission). The first paragraph of this section defines the result of a request to a ROUTER RID without a route.

`timeout_ms_ == 0` snapshots the requester socket's request timeout, whose
default is 5,000 ms. The reply timeout begins monotonically when the request
record enters the outbound local send queue, that is, when `ZLINK_SUBMIT_OK` is
returned; it does not run while a wait token is outstanding. A disconnect after
admission does not replay the request payload. When processing termination or
deselection of the submit-time transport pair, the same resolver first processes
complete replies already reachable at the head of its inbound FIFO. It does not
bypass preceding DATA or REQUEST records, or a public-receive delivery hold. It
then completes only the requests still pending for that pair, exactly once,
with `ZLINK_REQUEST_NOT_CONNECTED` (`EHOSTUNREACH`). Only the reply, timeout, or
pair-termination path that first removes the pending correlation produces a
completion; late results are discarded.

On a DEALER-ROUTER single connection, DATA sent first by the ROUTER and a later REPLY or error reply
use the same FIFO. If DEALER does not dequeue the preceding DATA or keeps local PAUSED in effect, the
REPLY cannot overtake it and the request timeout can create the terminal completion first.

`zlink_reply()` is a synchronous admission function without flags, timeout, context, or completion
ID. A single call submits the whole reply record (`parts_` array) and consumes every input slot.
A reply goes only to [the transport pair that carried its REQUEST](#routing-id-duplicate-policy): that
pair's Application pipe for a DEALER peer, or its Completion pipe for a ROUTER peer. A pair that has
left the selection is still used until it ends. The call validates the RID, token, and completed
REQUEST state, then snapshots `SNDTIMEO` and waits while that pipe is blocked by HWM or PAUSED. It does
not wait for a reconnect or another pair of the same RID. A successful submission consumes the token;
it does not confirm receipt or acceptance by the requester application. A reply submit creates neither a completion ID nor a completion record.

Reply-wait expiration returns `ZLINK_SUBMIT_BACKPRESSURED` with `EAGAIN`;
allocation failure returns `ZLINK_SUBMIT_OUT_OF_MEMORY` with `ENOMEM`; another
runtime failure returns `ZLINK_SUBMIT_INTERNAL_ERROR` with `EIO`; context
termination returns `ZLINK_SUBMIT_TERMINATED` with `ETERM`; and socket shutdown
returns `ZLINK_SUBMIT_TERMINATED` with `ESHUTDOWN`. RID removal and a token that is missing,
consumed, RID-mismatched, or ended with its pair return `ZLINK_SUBMIT_NOT_FOUND` with `ENOENT`.
A reply before the REQUEST is complete returns `ZLINK_SUBMIT_INVALID_STATE` with
`EBUSY`. A submission made while the pair is ending, or whose pair ends while it waits, returns
`ZLINK_SUBMIT_NOT_CONNECTED` with `ENOTCONN` and consumes the token. When the
end of the pair causes either `NOT_FOUND` or `NOT_CONNECTED`, the reply has nowhere to go and
resubmitting cannot succeed. A failed submission consumes
its input slots. While the token has not ended, the caller can resubmit from the beginning with the
complete reply it retained (whole-record retry).

A reply token is an opaque nonzero capability that belongs to the transport pair that carried its
REQUEST and ends with that pair. Applications do not interpret, create, or modify it. When the same
requester socket reconnects by itself, that is a new pair, so earlier tokens have ended. Leaving the
selection does not end a pair, and a requester timeout does not end a token. A successful reply
submission, the end of the pair, logical RID removal, responding socket close, or context termination
ends it. There is no public abandon
or cancel API. A responder closes each received REQUEST with a successful reply
submission; if it has no payload, it sends a record of one valid zero-length part. Discarding a
token without replying retains its slot until the end of the pair, logical RID removal, or responding
socket close. If a disconnected pair still holds records that have not been received, the pair is
still ending; the pair and its tokens end once those records are received or discarded.

The live-token registry of a responding ROUTER holds 65,536 entries per
socket. At capacity, Core does not dequeue a new REQUEST to the application;
it stops reads and credit on that source pipe. DATA on other pipes and already
admitted records can proceed, but DATA behind the REQUEST on the same pipe does
not overtake it. When a slot is released, paused pipes resume round-robin. Core
neither evicts a token because the registry is full nor drops the REQUEST.

### Completion pull and ownership

REQUEST completions and SEND/REQUEST WRITABLE records share one socket-local completion queue.

This public completion queue is distinct from the transport Completion connection. A
DEALER-ROUTER reply moves to this queue after it reaches the physical head of the single Application
connection; a ROUTER-ROUTER reply moves to this queue from the separate Completion connection.

```c
ZLINK_EXPORT zlink_recv_result_t zlink_completion_recv(
  void *s_, zlink_completion_t *completion_out_, zlink_recv_flags_t flags_);

ZLINK_EXPORT void zlink_completion_close(zlink_completion_t *completion_);
```

The caller zero-initializes the output and sets
`struct_size = sizeof(zlink_completion_t)`. An empty output has every public
member other than `struct_size` set to its field-specific zero, empty, or NULL
value; padding bytes are not compared. An incorrect `struct_size` or non-empty
output returns `ZLINK_RECV_INVALID_STATE` with `errno == EINVAL`, without
removing a record or changing existing contents. A NULL socket or output
returns `ZLINK_RECV_INVALID_HANDLE` with `errno == EFAULT`. `NO_DATA` and every
other failure preserve an output that was empty on entry.

One successful receive returns exactly one kind, REQUEST or WRITABLE, and
leaves fields unused by that kind zero, empty, or NULL. `peer_rid` is a
snapshot of the logical peer at reservation. It is empty for PAIR and DEALER
WRITABLE and DEALER REQUEST; it is the submitted RID for ROUTER and STREAM
WRITABLE and ROUTER REQUEST.
It does not change to a physical connection identity after reconnect and is
not a capability for a later send target.

| Cause | WRITABLE completion (SEND/REQUEST wait token) | REQUEST completion |
|---|---|---|
| Target write credit restored or valid reply | `ZLINK_SEND_ADMITTED`, errno 0 | `ZLINK_REQUEST_OK` or wire error-reply mapping |
| Request reply timeout | not applicable | `ZLINK_REQUEST_TIMED_OUT` |
| Explicit endpoint or logical RID removal | `ZLINK_SEND_NOT_FOUND`, `ENOENT`. For DEALER, only when no candidate is left | `ZLINK_REQUEST_NOT_FOUND` |
| Permanent peer-type rejection | not applicable; the wait token follows the common termination rules | `ZLINK_REQUEST_REJECTED` |
| Malformed protocol | not applicable; the wait token follows the common termination rules | `ZLINK_REQUEST_PROTOCOL_ERROR` |
| Allocation or runtime failure after acceptance | not applicable; Core retains no payload | `ZLINK_REQUEST_INTERNAL_ERROR` |
| Termination of the submit-time transport pair or its removal from the selection (transient disconnect, HANDOVER supersession, standby transition, REJECT close — whatever the cause) | PAIR, DEALER, and ROUTER: the transport termination itself is not a terminal; reconnect of the same target publishes WRITABLE. STREAM: `ZLINK_SEND_NOT_CONNECTED`, `ENOTCONN` per [STREAM routed send](08-stream.en.md#4-routed-send) | See the pair-termination rule in [Request and reply](#request-and-reply) |
| Context termination or socket close | no record; wait tokens and unread records are discarded internally | internally discard in-progress requests and unread records; no new completion is guaranteed |

Core stores a REQUEST reply in a contiguous `zlink_msg_t[]` allocated before
enqueue. For a wire error reply, Core closes the errno part and normalizes only
the application payload into a new Core allocation beginning at index 0. With
no payload, the pointer is `NULL` and the count is `0`. If allocation fails,
Core closes the original payload and creates a payload-free
`ZLINK_REQUEST_INTERNAL_ERROR` completion. A successful receive transfers the
array and ownership of each message to the caller; receive itself allocates
nothing. The caller does not free the array directly and instead calls
`zlink_completion_close()` to release remaining messages and the allocator
base.

`zlink_completion_close()` is safe and idempotent for NULL, WRITABLE, and empty
records. It resets every field to zero while preserving `struct_size`. If
`struct_size` is `0` or differs from the exact structure size, it does not free
a pointer and is a no-op. Every successfully received record, including
WRITABLE, is closed.

Native completion readiness, poller registration, and the single drain owner follow [Completion polling](../05-polling.en.md#4-completion-polling). Blocking `zlink_completion_recv(NONE)` and `DONTWAIT` receive also follow [Completion polling](../05-polling.en.md#4-completion-polling). REQUEST and WRITABLE results are returned in
the linearization order in which resolvers append them to the socket-local
ready queue. This is neither submit order nor per-target wire order, so callers
distinguish results by ID or context.

Only PAIR, DEALER, ROUTER, and STREAM support `zlink_completion_recv()`; other
sockets return `ZLINK_RECV_NOT_SUPPORTED` with `ENOTSUP`. `flags_` accepts only
`NONE` or `DONTWAIT`; unknown bits return `ZLINK_RECV_INVALID_STATE` with
`EINVAL`. An empty queue under DONTWAIT and a NONE timeout return
`ZLINK_RECV_NO_DATA` with `EAGAIN`. NONE snapshots `RCVTIMEO` on entry: the
default is 1,000 ms, `0` is immediate, and `-1` waits indefinitely. Context
termination during a blocking wait returns `ZLINK_RECV_TERMINATED` with
`ETERM`; socket shutdown returns `ZLINK_RECV_INVALID_STATE` with `ESHUTDOWN`.
The output remains empty.

### zlink_multipart_close

Close all parts in a multipart message array.

```c
ZLINK_EXPORT void zlink_multipart_close (zlink_msg_t *parts, size_t part_count);
```

Convenience function that calls `zlink_msg_close()` on each element.

**See also:** `zlink_msg_close`

---

### zlink_socket_monitor_open

Open a socket monitor handle for pull receive.

```c
ZLINK_EXPORT void *zlink_socket_monitor_open (void *s_,
                                 const zlink_socket_monitor_open_options_t *options_);
```

Creates a monitor for socket `s_` and returns a handle. The `options_->events`
bitmask selects which events to observe. If `options_->monitor_hwm_bytes` is
`0`, the monitor queue uses Core's default byte budget; a positive value uses
that value as the monitor queue's byte HWM. [Monitoring](../06-monitoring.en.md)
owns the budget rules. Events are pulled with
`zlink_socket_monitor_recv()`. The monitor handle must be closed with
`zlink_monitor_close()` when no longer needed.

**Returns:** Monitor handle on success, `NULL` on failure (errno is set).

**See also:** `zlink_socket_monitor_recv`, `zlink_monitor_status`,
`zlink_monitor_close`

## 7. Internals

> **The document that owns this chapter's contract** — the public contract
> for each option is covered by the contract part of this document and the
> [socket options guide](../../../guide/12-socket-options.en.md). This section
> explains internal defaults and storage layout.

`options_t` stores common raw-socket and transport defaults. Typed socket
implementations validate pattern-specific options before applying them.

### Queue planning

`sndhwm` and `rcvhwm` are 64-bit accounted-byte limits. Their manual default is
`4,096,000` bytes, and `0` means unlimited. There is no message-count HWM
compatibility state. A runtime shrink keeps already queued messages and defers
the effective reduction until retained bytes fall below the new limit, then
applies the deferred shrink immediately.

Automatic HWM uses the context Core memory budget, profile role bounds, and a
registry of [directional queues](../glossary.en.md#directional-queue) — physical
queues for one application direction, counted once even when two endpoints
observe the same direction. The registry records one inproc ypipe once rather
than once per endpoint and identifies it with a stable queue ID and generation. After manual reservations, bounded
[water-filling](../glossary.en.md#water-filling) starts each physical queue at
its role minimum and raises unsaturated queues to
their role maximum. Division remainders are granted one byte at a time in
stable queue-ID order.

Core does not add the values of two inproc endpoints. One finite-manual endpoint
sets the cap; two finite-manual endpoints use the smaller cap; an
unlimited-manual endpoint paired with an automatic endpoint uses the automatic
plan. Two unlimited endpoints remain unlimited for admission while reserving
the role maximum once for planning.

Completion-lane and DEALER-ROUTER reply HWM and accounting follow [Auto HWM §2 completion-lane and reply HWM accounting](../systems/06-auto-hwm.en.md#2-auto-hwm-budget-calculation).
Disabling automatic HWM preserves the last
applied HWM on live pipes and excludes them from subsequent automatic planning.

The Core pipe low watermark is `ceil(hwm_bytes / 2)`. This value controls byte
credit updates and is not configurable through a Framework receive-resume
profile.

### Application-visible state

`zlink_monitor_status()` ABI version 4 exposes planned, applied, and deferred
64-bit HWM byte values; pending-message counts and pending bytes; bytes in
flight; the minimum message charge; and oversize single-message admission
counters, and adds a receive-flow-state detail flag plus five flow-metric
fields. The context budget snapshot distinguishes physical-queue capacity,
provisional and committed queue bytes, and completion and monitor queues. Its
ABI-compatibility retained-credit fields are always zero. These fields are diagnostic snapshots. Applications
configure policy inputs through public options rather than mutating internal
values.

### Transport defaults

Reconnect, TCP keepalive, kernel buffers, TOS, handshake intervals, and TLS
fields are applied by the relevant transport. Unsupported combinations fail
through the typed configuration result.

## 8. Implementation and contract-test verification requirements

Verify the following using only the public surface: socket creation,
connection, options, send/receive/completion functions, return values, and
`errno`. Each item maps to one unit test.

**Creation and lifetime**
- On success, `zlink_socket` returns a non-NULL handle. An invalid type produces
  `EINVAL`, reaching the maximum socket count produces `EMFILE`, and a
  terminated Context produces `ETERM`.
- On success, `zlink_close` returns `ZLINK_CLOSE_OK`. An invalid pointer
  produces `EFAULT`, and a stale opaque value produces `ESTALE`.
- When another thread is executing an admitted API on the same handle,
  `zlink_close` fails with `EBUSY`; after close is accepted, new API entry fails
  with `ESHUTDOWN`.
- On success, `zlink_socket_monitor_open` returns a pull monitor handle. On
  failure, it returns `NULL` with `errno` set.

**Options**
- `ZLINK_OPT_SNDHWM` and `ZLINK_OPT_RCVHWM` accept exactly
  `sizeof(uint64_t)` for both set and get. Any other size, including four
  bytes, fails with `ZLINK_CONFIG_INVALID_ARGUMENT` and `EINVAL` without
  truncating or partially filling the value. After a successful get,
  `*optvallen_` remains `sizeof(uint64_t)`.
- The unsupported socket option value `0x3034` fails with
  `ZLINK_CONFIG_INVALID_ARGUMENT` and `EINVAL`.
- On DEALER, `ZLINK_OPT_CONFLATE=1` produces `ZLINK_CONFIG_NOT_SUPPORTED` / `ENOTSUP`, setting `0`
  succeeds, and the getter remains `0`. PUB and SUB accept `1` and return `1` from the getter.
- An unknown option, out-of-range value, or invalid byte-count size produces
  `EINVAL`; a terminated Context produces `ETERM`.
- `ZLINK_OPT_PENDING_MAX_MSGS/BYTES` are 0x303A/0x303B, default to 0, and are
  stored and returned for ABI compatibility only; they affect neither SEND nor
  REQUEST behavior. PAIR, DEALER, ROUTER, and STREAM keep the option storage
  for ABI compatibility; getting or setting either option elsewhere produces
  `ZLINK_CONFIG_NOT_SUPPORTED` with `ENOTSUP`.

**HWM admission** ([Transport/Buffer](#transportbuffer))
- Queue-byte accounting and oversize admission verification refer to [Auto HWM message processing sequence](../systems/06-auto-hwm.en.md#message-processing-sequence); completion-lane HWM and accounting verification refer to [Auto HWM §2 completion-lane HWM and accounting](../systems/06-auto-hwm.en.md#2-auto-hwm-budget-calculation).
- While a message larger than the HWM waits for room, a later small message to the same peer ends with `ZLINK_SUBMIT_BACKPRESSURED` under `DONTWAIT`, and a ROUTER still admits messages to other peers. Once every earlier message has been read and no other submission competes, the waiting large message is admitted.
- When a waiting `NONE` submission ends without success, later messages that fit the remaining room are admitted.
- When a large message was refused with `DONTWAIT` and is not sent again, later messages are admitted once every earlier message has been read.

**Receive**
- `zlink_recv` succeeds only on raw `PAIR`, `DEALER`, and `STREAM`. On raw
  `PUB`, `XPUB`, `SUB`, `XSUB`, and `ROUTER`, it produces
  `ZLINK_RECV_NOT_SUPPORTED` and `ENOTSUP`.
- When no record is available under `ZLINK_RECV_FLAGS_DONTWAIT`, the result is
  `ZLINK_RECV_NO_DATA` with `EAGAIN`.
- A successful receive transfers ownership of the leading `*part_count_out_` slots to the caller,
  which releases them with `zlink_multipart_close()`; a failed receive does not transfer ownership.
  `source_rid_out_` is a Core-owned view on `STREAM` and is `NULL` on `PAIR`
  and `DEALER`.
- The lifetime and invalidation conditions of the borrowed RID view follow the
  [borrowed-RID rule](#zlink_recv-and-zlink_router_recv).
- A NONE receive snapshots `RCVTIMEO` 0/positive/-1 on entry. Timeout returns
  `ZLINK_RECV_NO_DATA` with `EAGAIN`, context termination returns
  `ZLINK_RECV_TERMINATED` with `ETERM`, and socket shutdown returns
  `ZLINK_RECV_INVALID_STATE` with `ESHUTDOWN`; outputs remain unchanged.
- If the parts array is too small, receive changes only `*part_count_out_`, returns
  `ZLINK_RECV_BUFFER_TOO_SMALL` with `ENOBUFS`, and preserves the record for retry.
- A zero or undersized buffer for a nonempty SUB or XPUB topic changes only the
  required length and returns `ZLINK_RECV_BUFFER_TOO_SMALL` with `ENOBUFS`
  while preserving the record. Retrying with enough space receives that same
  record once, followed by `NO_DATA`.
- An empty topic succeeds and is consumed with capacity 0 and a NULL buffer. A
  positive capacity with a NULL buffer returns `ZLINK_RECV_INVALID_HANDLE`
  with `EFAULT` without consuming the record, regardless of topic length.

**Routing ID and connection termination**
- If no routing ID is set, socket creation assigns a 16-byte binary routing ID
  with the RFC 4122 UUID v4 bit layout, which `zlink_get_routing_id` returns.
- `zlink_set_routing_id` accepts a binary-safe value of 1..255 bytes. A
  non-raw-socket handle produces `ZLINK_CONFIG_NOT_SUPPORTED` and `ENOTSUP`.
- TLS setters succeed only on raw sockets that support TLS. Unsupported types
  and other handles produce `ZLINK_CONFIG_NOT_SUPPORTED` and `ENOTSUP`.
- `zlink_bind` produces `EADDRINUSE` for an address in use,
  `EADDRNOTAVAIL` for a nonexistent interface, and `EPROTONOSUPPORT` for an
  unsupported transport. After binding TCP port 0, the actual endpoint is
  available through `ZLINK_OPT_LAST_ENDPOINT`.
- `zlink_disconnect_rid` produces `ZLINK_CONNECT_NOT_FOUND` for no target,
  `ZLINK_CONNECT_CONFLICT` for a duplicate routing ID, and
  `ZLINK_CONNECT_BUSY` for a lifecycle ownership conflict.
- When a DEALER connected with `zlink_connect()` ends its peer with
  `zlink_disconnect_rid()`, the connection state row stays, and a new send
  arrives after the reconnect.
- On a DEALER with one registered address, `zlink_disconnect_rid()` produces no
  `NOT_FOUND` result for a wait token or a `NONE` wait. Ending with
  `ZLINK_SEND_ADMITTED` or `ZLINK_SUBMIT_OK` after the reconnect is correct.
- On a DEALER with one registered address, a peer that does not read, no send
  capacity left, and `SNDTIMEO` set to `-1`, `zlink_disconnect()` produces one
  WRITABLE record with `ZLINK_SEND_NOT_FOUND` and `ENOENT` for a wait token and
  ends a `NONE` wait with `ZLINK_SUBMIT_NOT_FOUND` and `ENOENT`. SEND and
  REQUEST behave the same.
- On a DEALER with two registered addresses, when `zlink_disconnect()` removes
  one, neither a wait token nor a `NONE` wait gets a `NOT_FOUND` result, even
  while the remaining address is reconnecting.

- Calling `zlink_bind` on the same address right after `zlink_unbind` (or `zlink_close` of
  the bound socket) returns succeeds on every supported transport, and a connect arriving
  afterwards reaches only the new listener.

**Whole-message send and completion**
- SEND results, wait tokens, WRITABLE resubmission, and replay verification refer to [whole-message send](#whole-message-send-and-pending-admission).
- After the 65,536 shared reservations are filled, verify that a SEND `DONTWAIT` call and a REQUEST each end
  with `BACKPRESSURED` and `EAGAIN`, ID `0`, and no completion, and that they can be resubmitted after
  receiving completions releases reservations.
- Verify the termination results of SEND and REQUEST wait tokens (resource recovery, explicit removal,
  STREAM physical disconnect, no deadline regardless of `SNDTIMEO`, and no record after close or
  termination), one WRITABLE record, and reservation
  release on receive, against [whole-message send](#whole-message-send-and-pending-admission).
- For SEND and REQUEST each, with `SNDTIMEO` set to `0`, a positive value, and `-1`, verify that a wait
  token does not end and produces no WRITABLE record after that time passes. Verify that after an
  application abandons the wait, receiving the WRITABLE that arrives on resource recovery or target
  removal returns the reservation so that a later wait token can use it.
- REQUEST admission, timeout, completion, and reply-token verification refer to [Request and reply](#request-and-reply).
- HWM and pending-request admission verification refer to [Auto HWM admission](../systems/06-auto-hwm.en.md#message-processing-sequence) and [pending-request admission](../systems/06-auto-hwm.en.md#pending-request-admission).

**Completion receive and ownership**
- While a completion exists, `ZLINK_POLLCOMPLETION` is level-triggered and
  poller wait alone does not shrink the queue. An unread WRITABLE record also
  holds `ZLINK_POLLOUT` level-true. DONTWAIT receive of the final
  record clears readiness.
- An incorrect `struct_size` or non-empty output neither dequeues nor overwrites
  a record. `zlink_completion_close(NULL)` and close of WRITABLE or empty
  records are safe and idempotent and preserve `struct_size`.
- REQUEST success and valid error-reply payloads transfer from base index 0 of
  a contiguous array, and `zlink_completion_close()` releases remaining
  messages and the array. A malformed errno part produces payload-free
  `ZLINK_REQUEST_PROTOCOL_ERROR`; normalization allocation failure produces
  payload-free `ZLINK_REQUEST_INTERNAL_ERROR`.
- Socket close and context termination retire live SEND and REQUEST wait
  tokens without a record,
  internally release in-progress requests and unread records, and do not
  guarantee delivery of a new terminal completion.
- Completion receive with NONE snapshots `RCVTIMEO` 0/positive/-1 on entry.
  Timeout, unknown flags, NULL input, and context or socket termination during
  a blocking wait preserve the queue and empty output with the specified
  result and errno.
- When WRITABLE and REQUEST completions are interleaved, every nonzero ID and
  context is returned once in socket-local append linearization order, without
  loss or coalescing due to event-array size.
- Completion `peer_rid` is empty for PAIR and DEALER WRITABLE and DEALER
  REQUEST; for ROUTER and STREAM WRITABLE and ROUTER REQUEST it is the
  submitted RID snapshot and does not change to a physical identity after
  reconnect.

**Pull-only surface**
- Socket DATA, STREAM packets, REQUEST and WRITABLE completions, and monitor events
  are consumed through their designated pull functions. A
  `zlink_poller_event_t` contains only readiness bits, not operation payload.

**Receive-flow state**
- Setting the current state again with `zlink_socket_set_receive_flow_state`
  succeeds and sends nothing new.
- Physical-lane placement and reconnect transmission of receive-flow state refer to [ZMP request-reply lanes](../protocol/01-zmp.en.md#41-request-reply-lane).
- A socket type other than DEALER or ROUTER returns
  `ZLINK_CONFIG_NOT_SUPPORTED` and preserves its existing byte HWM and
  transport backpressure.

<!-- zlink-nav:start -->
[Core Spec Index](../README.en.md) | [Previous: Runtime Boundary](../08-runtime-boundary.en.md) | [Next: PAIR](01-pair.en.md)
<!-- zlink-nav:end -->

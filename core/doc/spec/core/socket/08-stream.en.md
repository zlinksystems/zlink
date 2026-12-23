---
title: "Socket — STREAM"
---

[한국어](08-stream.ko.md) | English

<!-- zlink-nav:start -->
[Socket Index](README.en.md) | [Previous: ROUTER](07-router.en.md) | [Next: Protocol Overview](../protocol/README.en.md)
<!-- zlink-nav:end -->

# Socket — STREAM

> **What this chapter defines** — the public contract for exposing raw TCP
> connections through a STREAM socket and for [result/errno](../03-errors.en.md#result-and-errno-mapping).

## 1. STREAM overview

STREAM is a [socket](../glossary.en.md#socket) that exchanges raw bytes with
external peers without zlink framing. It assigns a 4-byte routing ID—a byte
sequence that identifies one connection—to each connection. STREAM is a bind-only
socket. Before bind, the application selects a receive mode; it selects a peer by routing
ID when sending and reads the source routing ID from receive results.

STREAM does not interpret application payloads or higher-level protocol
semantics. This document defines the generic raw STREAM public contract in
ZLink Core for C API and binding developers who send and receive byte records
or fixed-framing packets over routed TCP or WS connections.

The following documents own the related contracts.

| Related contract | Defining document |
|---|---|
| Socket creation and close, common options, send wait tokens and completion, and thread safety | [Socket Common](README.en.md) |
| Wire format for bytes carried without ZMP framing | [RAW (STREAM) Protocol Details](../protocol/02-raw.en.md) |
| Result values and errno mapping | [Errors](../03-errors.en.md#result-and-errno-mapping) |

## 2. Creation, bind, and options

```c
ZLINK_EXPORT void *zlink_socket (void *context_, zlink_socket_type_t type_);
ZLINK_EXPORT zlink_bind_result_t zlink_bind (void *s_, const char *addr_);
ZLINK_EXPORT zlink_close_result_t zlink_close (void *s_);

typedef enum zlink_stream_option_t
{
    ZLINK_STREAM_OPT_NOTIFY    = 0x3501, // RAW-mode connect/disconnect notification records (int 0|1)
    ZLINK_STREAM_OPT_RECV_MODE = 0x3502, // zlink_stream_recv_mode_t, set before first bind
    ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY  = 0x3506, // read-only uint32_t, §4.1
    ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS      = 0x3508  // concurrent connection limit of one udp:// listener (int, default 10000), set before the first bind
    // 0x3503-0x3505, 0x3507: 0.36.0 udp:// connect token options, removed in 0.37.0. The values are never reused.
} zlink_stream_option_t;

typedef enum zlink_stream_recv_mode_t {
  ZLINK_STREAM_RECV_MODE_UNSPECIFIED = 0, // Initial value; bind is not allowed
  ZLINK_STREAM_RECV_MODE_RAW = 1,         // Use zlink_recv()
  ZLINK_STREAM_RECV_MODE_PACKET = 2       // Use zlink_stream_recv_packet()
} zlink_stream_recv_mode_t;

ZLINK_EXPORT zlink_config_result_t zlink_set_stream_option (
  void *handle_, zlink_stream_option_t option_,
  const void *optval_, size_t optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_get_stream_option (
  void *handle_, zlink_stream_option_t option_,
  void *optval_, size_t *optvallen_);
```

Create a STREAM socket with `zlink_socket(context_, ZLINK_SOCKET_STREAM)`. The receive mode defaults
to `UNSPECIFIED`. The setter accepts only the exact enum size and `RAW` or `PACKET`.
`UNSPECIFIED`, unknown values, and size mismatches return `ZLINK_CONFIG_INVALID_ARGUMENT` with
`EINVAL`. The getter returns the initial `UNSPECIFIED` value.

`ZLINK_STREAM_OPT_NOTIFY` value 1 exposes client connect and disconnect notifications as
zero-length data records, whose source routing IDs identify the affected
clients. The default is 0, and it is used only in RAW mode.

Calling `zlink_connect()` on STREAM fails without side effects, whatever the mode, with
`ZLINK_CONNECT_NOT_SUPPORTED` and `ENOTSUP`. Bind without selecting a mode fails with
`ZLINK_BIND_INVALID_ARGUMENT` and `EINVAL` without endpoint side effects. A failed bind does not
freeze the mode. After the first successful bind, the
mode setter and NOTIFY setter fail with `ZLINK_CONFIG_INVALID_STATE` and `EBUSY`, even when setting
the existing value.

PACKET and `NOTIFY=1` cannot be combined. Whichever setter would create that combination fails with
`ZLINK_CONFIG_NOT_SUPPORTED` and `ENOTSUP`, preserving the prior state. Setting and getting
`NOTIFY=0` is allowed in PACKET mode.

Common [HWM](../glossary.en.md#hwm), timeout, linger, TLS, and buffer options
use `zlink_set_option()` and `zlink_get_option()`. [Socket Common](README.en.md)
owns the contract for each option.

## 3. Receive modes

One STREAM handle explicitly selects one of the following modes before bind.

| When to use it | Receive mode | Activation | Delivery form |
|---|---|---|---|
| The application handles a framing-free raw byte stream directly | RAW | Set `ZLINK_STREAM_RECV_MODE_RAW` | Receive raw byte records with `zlink_recv()` |
| An application protocol with `header + body` framing needs packet-sized delivery | PACKET | Set `ZLINK_STREAM_RECV_MODE_PACKET` | Receive header/body packets with `zlink_stream_recv_packet()` |

RAW permits only `zlink_recv()`, and PACKET permits only
`zlink_stream_recv_packet()`. The other receive family returns
`ZLINK_RECV_NOT_SUPPORTED` with `ENOTSUP`. Receive mode does not change
`ZLINK_POLLOUT` or the send contract.

## 4. Routed send

```c
ZLINK_EXPORT zlink_submit_result_t zlink_send_rid (
  void *s_, const zlink_routing_id_t *target_rid_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  void *user_context_, zlink_completion_id_t *completion_id_out_);
```

`target_rid_` is a valid four-byte logical routing ID assigned by STREAM to a connection.
A STREAM send permits only `part_count_ == 1`. Any other count returns
`ZLINK_SUBMIT_NOT_SUPPORTED`, `errno == ENOTSUP`, and completion ID `0`; it consumes every input
slot without transmitting it. Every call leaves every input slot empty and initialized on both
success and failure.

A send-call boundary does not guarantee a matching receive boundary at the peer. Application
message boundaries come from wire framing. The header and body returned by PACKET receive form
one packet under [§6](#6-packet-receive-and-framing).

A STREAM SEND wait token targets the specified RID. Physical disconnect ends that RID’s token with a WRITABLE record carrying `ZLINK_SEND_NOT_CONNECTED` and `ENOTCONN`; reconnection uses a new RID. Other SEND results, WRITABLE resubmission, and replay prohibition follow [Socket Common whole-message send](README.en.md#whole-message-send-and-pending-admission).

With multiple clients connected to a STREAM socket, `ZLINK_POLLOUT` is
aggregate readiness for the socket; it neither reserves credit for a specific
`target_rid_` nor identifies that routing ID in the event. The original target
can therefore return `EAGAIN` again even after another writable client raised
the event. The precise per-target signal is the `ZLINK_COMPLETION_WRITABLE`
record identified by `peer_rid`; while an unread WRITABLE record exists,
`ZLINK_POLLOUT` and `ZLINK_POLLCOMPLETION` are level-held. That record is
received through `zlink_completion_recv()`.

Routed sending of one zero-length part to a valid `target_rid_` requests
termination of that peer connection instead of sending a byte record. Success
also consumes this input slot.

If the connection cannot be found, the function returns
`ZLINK_SUBMIT_NOT_CONNECTED`. See the [errno map](../03-errors.en.md#result-and-errno-mapping)
for the complete result mapping.

### 4.1 UDP endpoint and unreliable send

> **QUIC transport from 0.37.0.** It replaces the 0.36.0 yojimbo/netcode experimental implementation (not supported, 2026-12-09). A 0.36.0 client and a 0.37.0 server do not connect to each other (different wire, no compatibility layer).

STREAM also binds `udp://host:port`. The wire is QUIC v1 (RFC 9000) with the DATAGRAM extension (RFC 9221). One QUIC connection is one STREAM connection with one routing ID.
UDP is used only in the PACKET receive mode. Binding `udp://` in RAW mode fails with `ZLINK_BIND_NOT_SUPPORTED`+`ENOTSUP`
without endpoint side effects. The Framework's [Connect Token Verification](../../../../../framework/doc/framework/common/spec/server/04-session/04-connect-token.en.md) defines the connect token's format, verification and consumption. Core never opens the token.

- **Setup before bind:** a `udp://` bind uses the same socket's `ZLINK_OPT_TLS_CERT` and `ZLINK_OPT_TLS_KEY` ([socket common options](README.en.md)) for QUIC TLS 1.3.
  Without a certificate and key, a `udp://` bind fails with `ZLINK_BIND_INVALID_ARGUMENT`+`EINVAL`. ALPN is the fixed string `zlink-stream/1` and is not configurable. 0-RTT and resumption are not used.
- **Connection limit:** one listener accepts concurrent connections up to `ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS` (default 10000). Once the limit is reached, a new connection attempt is refused before the QUIC handshake completes;
  that attempt creates no connection, routing ID or event. Existing connections are not affected. The time limit for completing the handshake is `ZLINK_OPT_HANDSHAKE_IVL` ([socket common options](README.en.md)).
- **Reliable path:** one bidirectional stream opened by the client carries the [§6.1](#61-wire-framing) PACKET frames byte for byte, back to back. The server allows exactly one client bidirectional stream
  and no unidirectional streams. Stream read boundaries are unrelated to frame boundaries. The receive, send, completion and connection-termination contracts, and SNDHWM, RCVHWM and WRITABLE, are the same as for a TCP connection
  (`zlink_send_rid`, `zlink_stream_recv_packet`). SNDHWM, however, counts the send bytes the QUIC layer holds until the peer acknowledges them
  (returned at send completion) in addition to the Core queue, so a connection's send memory stays within SNDHWM, and a next send of the same size
  that a TCP connection accepts can fail with `EAGAIN` on `udp://`.
- **Events:** when the QUIC handshake (TLS 1.3, ALPN, peer DATAGRAM support check) completes, `ZLINK_EVENT_ACCEPTED` and `ZLINK_EVENT_CONNECTION_READY` are raised (at the same point as for a TLS connection);
  a closed connection raises `ZLINK_EVENT_DISCONNECTED`. If the peer does not advertise DATAGRAM (`max_datagram_frame_size`), the handshake fails
  with `ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL` (errno `EPROTO`) without a routing ID. A connection attempt with a different ALPN is
  refused by the QUIC layer before a connection exists, so the server raises no Core event; the peer sees a handshake failure. With client certificate verification enabled, a verification failure is `ZLINK_EVENT_HANDSHAKE_FAILED_AUTH` (`EACCES`), as for TLS.
  A rejected connect token is not a Core event. The Framework does not close the connection when verification fails (as for TLS and WSS).
- **Close:** once a connection is closed and its route is reclaimed, a new reliable send (`zlink_send_rid`) to its routing ID fails with
  `ZLINK_SUBMIT_NOT_CONNECTED`+`EHOSTUNREACH`, as for TCP (the "STREAM RID has no route" row of the [socket README](README.en.md)). A new unreliable
  send fails with `ENOTCONN` per the table below, and pending unreliable messages are dropped. Reliable sends already accepted follow `ZLINK_OPT_LINGER`.
  `zlink_close` returns at once as it does today, and `zlink_ctx_term` returns after the QUIC shutdown of every `udp://` connection completes. With a finite LINGER, connections still open when it expires are closed silently.
  An infinite LINGER (-1) still ends: if the peer stops responding, a connection whose sent packets go unacknowledged for 16 seconds ends as disconnected (QUIC disconnect timeout),
  and the closing side completes shutdown three PTOs after CONNECTION_CLOSE (the closing period, RFC 9000 §10.2). A routing ID is not reused before its shutdown completes.

```c
ZLINK_EXPORT zlink_submit_result_t zlink_stream_send_unreliable (
  void *stream_, const zlink_routing_id_t *target_rid_, uint8_t channel_,
  uint16_t binding_generation_, uint16_t header_length_,
  const void *body_, size_t body_size_);
```

`body_` is the `header | payload` of a PACKET frame, split at `header_length_`. On success the call copies it.
On a `udp://` connection one QUIC DATAGRAM carries one message as big-endian `version:u8=1 | channel:u8 | seq:u32 | binding_generation:u16 | header_len:u16 | header | payload`
(never split). Each connection keeps only the latest unsent message per `channel_`; a new call replaces the older one.
On a `tcp`, `tls`, `ws`, `wss`, `ipc` or `inproc` connection the message goes into the same per-connection queue but without the unreliable prefix;
`body_` is written as an ordinary length-prefixed message (no core wire change). An `inproc` connection has no engine but keeps the same
queue, the same alternating take and the empty-queue start in that connection's send order. The Framework header (`Unreliable` kind) carries the channel
and binding generation, so core doesn't use `binding_generation_` there. Right before a write, the engine takes one message at a time
alternately from the reliable and unreliable queues. The unreliable queue doesn't count toward SNDHWM or writability, and a new connection
starts with an empty queue (what was left on a dropped connection isn't resent).
On a `udp://` connection the message taken out is handed to the QUIC send path; if congestion control or pacing keeps it from leaving at once, the QUIC layer drops it (it is never sent late or retried).
`channel_` may be any value 0-255 and there is no per-connection channel count limit; the pending memory is at most 256 × (890 + 10) bytes per connection.
`seq` starts at 0 per channel on each connection, increases by 1, and wraps from `2^32` to 0. The receiving core accepts the first packet of a channel as is; after that it accepts a packet as newer only when `(seq - last accepted seq) mod 2^32` is at least 1 and less than `2^31` (serial number arithmetic). Equal or older packets are dropped. An accepted packet is restored to a PACKET frame and handed to the normal receive path.
There is no ordering between the reliable and unreliable channels.

`ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY` returns the public maximum `body_size_`, 890 (owned by `zlink::unreliable::MaxUnreliableBodyBytes` in `core/src/runtime/sockets/stream/unreliable_channel_queue.hpp`).
On a `udp://` connection the size that connection can actually carry may be smaller: connection limit = min(890, the DATAGRAM size the peer and path allow − 10), or 0 if that is negative.
A submit above the connection limit fails with `EMSGSIZE` in the table below. If the path shrinks after a message is queued so that it no longer fits, it is dropped.
The limit checked at submit is computed from the path limit known to core. If the peer advertised a smaller DATAGRAM size, a message above it is accepted at submit and dropped when sent.
Other paths (`tcp`, `tls`, `ws`, `wss`, `ipc`) keep the 890 limit, and every path is checked in one place.

| Case | Result | errno |
|---|---|---|
| Queued (including replacing an older unsent message on the same channel) | `ZLINK_SUBMIT_OK` | — |
| `stream_` is not a STREAM handle or is closed | `ZLINK_SUBMIT_INVALID_HANDLE` | `EFAULT` |
| `body_size_` > that connection's limit (paragraph above; 890 outside `udp://`) | `ZLINK_SUBMIT_INVALID_ARGUMENT` | `EMSGSIZE` |
| `body_` is NULL, `body_size_ == 0`, `header_length_ == 0`, or `header_length_ > body_size_` | `ZLINK_SUBMIT_INVALID_ARGUMENT` | `EINVAL` |
| No connection for `target_rid_`, or it is closing | `ZLINK_SUBMIT_NOT_CONNECTED` | `ENOTCONN` |
| Context terminated | `ZLINK_SUBMIT_TERMINATED` | `ETERM` |

On a core built without the QUIC server (a client build), a `udp://` bind fails like any unsupported transport with `ZLINK_BIND_NOT_SUPPORTED`+`EPROTONOSUPPORT` ([socket common bind](README.en.md)), and setting or getting a UDP stream option (`UDP_MAX_CONNECTIONS`, `UDP_MAX_UNRELIABLE_BODY`) fails with `ZLINK_CONFIG_NOT_SUPPORTED`+`ENOTSUP`.

Core owns the per-channel latest queue on every connection; the Framework owns the unreliable frame kind (`Unreliable`) and the
binding generation check ([stream-connector §5.1 and §5.6](../../../../../framework/doc/framework/common/spec/stream-connector/32-stream-connector.en.md#51-message-kind)).
There is no queue wait limit: only the latest message per channel remains, and on `udp://` the QUIC layer drops what it cannot send, so a limit would have nothing to drop.

## 5. Raw receive

```c
ZLINK_EXPORT zlink_recv_result_t zlink_recv (
  void *s_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *parts_out_,
  size_t parts_capacity_,
  size_t *part_count_out_,
  zlink_recv_flags_t flags_);
```

`parts_out_` and `part_count_out_` are required. `source_rid_out_` is optional. On success, it receives a
Core-owned borrowed view—a reference for temporarily reading memory owned by
Core—of the source client's routing ID. The view's lifetime and invalidation conditions follow
the [Socket Common borrowed-RID rule](README.en.md#zlink_recv-and-zlink_router_recv).

Each RAW receive record has one part. On success, `*part_count_out_ == 1` and ownership of the first
slot transfers to the caller, which releases it with `zlink_multipart_close()`. Failure does not
transfer ownership. If `parts_capacity_ < 1`, the call does not consume the record and returns the
needed count `1` with `ZLINK_RECV_BUFFER_TOO_SMALL` and `ENOBUFS`. A
`ZLINK_RECV_FLAGS_DONTWAIT` call with no data returns `ZLINK_RECV_NO_DATA` with `EAGAIN`.
Timeout and termination for `NONE`, and output invariance, follow the data-recv contract in
[Socket Common](README.en.md#zlink_recv-and-zlink_router_recv).

## 6. Packet receive and framing

PACKET mode serves application protocols that place `header + body` framing on the raw STREAM byte
pipe. STREAM completes packets from each peer byte stream into a bounded receive queue, and the
application pulls them.

```c
ZLINK_EXPORT zlink_recv_result_t zlink_stream_recv_packet(
  void *stream_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *header_out_,
  zlink_msg_t *body_out_,
  zlink_recv_flags_t flags_);
```

### 6.1 Wire framing

Packet mode assembles the following frame in order on each client byte stream.

```text
+----------------+----------------+----------------+---------------+
| header_size:u16| body_size:u32  | header bytes   | body bytes    |
+----------------+----------------+----------------+---------------+
| big endian     | big endian     | exact length   | exact length  |
+----------------+----------------+----------------+---------------+
```

- `header_size` is a 2-byte big-endian unsigned 16-bit length.
- `body_size` is a 4-byte big-endian unsigned 32-bit length.
- Both payload lengths may be `0`. A packet with
  `header_size == 0 && body_size == 0` is returned as two valid zero-length `zlink_msg_t` values.
- When the complete six-byte prefix has been read, Core snapshots `ZLINK_OPT_MAXMSGSIZE`. If it is
  positive, `header_size`, `body_size`, and their overflow-safe sum must each be within the limit.
  Zero and negative values are unlimited.

### 6.2 Output and ownership

`source_rid_out_` is optional. `header_out_` and `body_out_` are required, distinct pointers, and
both messages must be initialized and empty before the call. A NULL required output returns
`ZLINK_RECV_INVALID_HANDLE` with `EFAULT`; aliased or non-empty messages return
`ZLINK_RECV_INVALID_STATE` with `EINVAL`.

Successful receive transfers the source-RID borrowed view and ownership of header and body to the
caller, which closes each message exactly once or moves it to another owner. A `0 + 0` packet still
returns two valid zero-length messages. `NO_DATA` and every failure leave the source pointer and both
messages unchanged. The RID view's lifetime and invalidation conditions follow the
[Socket Common borrowed-RID rule](README.en.md#zlink_recv-and-zlink_router_recv).

`NONE` snapshots `RCVTIMEO` on entry. DONTWAIT and timeout return `ZLINK_RECV_NO_DATA` with `EAGAIN`.
A blocking PACKET receive observes context termination at the start of every receive turn:
whether waiting or draining a ready packet backlog, observing termination returns
`ZLINK_RECV_TERMINATED` with `ETERM`; socket shutdown returns `ZLINK_RECV_INVALID_STATE` with
`ESHUTDOWN`.

### 6.3 Queue and malformed framing

STREAM treats the following conditions as malformed and closes the affected
connection.

- `header_size`, `body_size`, or `header_size + body_size` exceeds a positive
  configured `maxmsgsize`.
- The length fields have started to arrive, but the peer closes or resets
  before the full packet arrives—that is, a mid-length or mid-payload close.

The STREAM monitor exposes this condition as a disconnect event for that
`source_rid`. An incomplete packet is not placed in the application queue, and the decoder state is
discarded with the connection. Other peers' decoders and queues are unaffected.

`ZLINK_POLLIN` is ready only while at least one complete packet exists. Packet order for one source
RID is preserved; packets from different sources are returned in Core receive-queue admission order.
The queue follows `RCVHWM`; when full, Core stops pipe reads and propagates backpressure. It neither
silently drops packets nor creates a separate unbounded queue.

### 6.4 Packet receive info: channel and binding generation of unreliable packets

```c
typedef struct zlink_stream_udp_message_info_t
{
    uint32_t size;               // the caller sets sizeof(zlink_stream_udp_message_info_t)
    uint32_t sequence;           // per-channel seq of an unreliable packet (§4.1)
    uint16_t binding_generation; // the binding generation the sender put in the prefix
    uint8_t channel;             // unreliable channel number
    uint8_t unreliable;          // 0: reliable path, 1: unreliable path
} zlink_stream_udp_message_info_t;

ZLINK_EXPORT zlink_config_result_t zlink_stream_get_udp_message_info (
  const zlink_msg_t *header_, zlink_stream_udp_message_info_t *info_);
```

Packets are received as today with `zlink_stream_recv_packet` (§6). Its signature, behavior, and ownership do not change, and unreliable packets come from the same function and the same queue.
A caller that needs the path information passes the received `header_out_` message to `zlink_stream_get_udp_message_info`. The core does not interpret the binding generation;
dropping and counting packets whose generation differs from the current one is done by the Framework, which owns the generation (Framework UDP transport spec §3.3).

| Case | Result | `info_` |
|---|---|---|
| Header from the unreliable path | `ZLINK_CONFIG_OK` | `unreliable = 1`; `channel`, `sequence`, `binding_generation` copied from the prefix |
| Header from the UDP reliable stream, and every header on a TCP, TLS, WS, WSS or IPC connection (including ones sent through the unreliable queue — the Framework header carries the channel) | `ZLINK_CONFIG_OK` | every field except `size` is 0 |
| Core built without the QUIC server | `ZLINK_CONFIG_OK` | always the reliable case (every field 0) |
| `header_` or `info_` is NULL | `ZLINK_CONFIG_INVALID_ARGUMENT` | unchanged, `errno == EINVAL` |
| `info_->size` smaller than this version (12 bytes) | `ZLINK_CONFIG_INVALID_ARGUMENT` | unchanged, `errno == EINVAL` |

- **Existing callers:** a caller that uses only `zlink_stream_recv_packet` sees no change; it receives unreliable packets as ordinary packets.
- **Structure size:** before the call the caller sets `info_->size` to `sizeof(zlink_stream_udp_message_info_t)` (12 bytes in this version). The core writes only within `size`.
  The caller zero-fills the whole structure before the call and sets `size`. The core writes only the fields it knows within `size` and leaves the remaining bytes untouched.
  New fields are added only at the end and `size` tells the versions apart, so a newer caller that passes a larger `size` to an older core reads 0 for the fields that core does not know.

## 7. Completion and thread safety

STREAM RID-specific wait-token termination follows
[§4 Routed send](#4-routed-send); common termination and completion lifetime follow
[Socket Common whole-message send](README.en.md#whole-message-send-and-pending-admission). Socket close ends the token internally and delivers no record, so a result that
is needed is received before close. Its `peer_rid` preserves the logical RID snapshot
specified at submit; it does not change to a physical connection identity after reconnect. [Socket Common](README.en.md#completion-pull-and-ownership)
owns completion draining, reservation bounds, and close.

Public socket-handle thread safety and close behavior follow
[Socket Common](README.en.md). The same `zlink_msg_t` cannot be used
concurrently from multiple threads.

## 8. Receive flow state

STREAM is not a socket type that supports receive flow. `zlink_socket_set_receive_flow_state()` returns
`ZLINK_CONFIG_NOT_SUPPORTED` with `errno == ENOTSUP` for a STREAM socket and
changes nothing. The byte HWM, low water mark, and transport backpressure
described above remain in effect. A STREAM socket monitor does not set
`ZLINK_MONITOR_STATUS_DETAIL_FLOW_STATE` and does not emit
`ZLINK_EVENT_SEND_FLOW_PAUSED`, `ZLINK_EVENT_SEND_FLOW_RESUMED`, or
`ZLINK_EVENT_FLOW_STATE_STALE`.

## 9. Peer routing ID and connection termination

The public routing ID for STREAM is the 4-byte connection ID that Core assigns
to each connection. Each connection accepted through `zlink_bind()` receives its ID
from the local socket. Passing this ID to `zlink_disconnect_rid()` requests
termination of that connection. A routing ID that is not 4 bytes fails as an
invalid argument. [Socket Common](README.en.md) owns the contract for
`zlink_disconnect_rid()` itself; [§10 Internals](#10-internals) explains how
the ID is found internally.

The disconnect request is placed after the send frames that connection has already accepted. Core writes those frames
before the disconnect and doesn't drop them because of the request. A successful return doesn't mean the peer has
received them.

## 10. Internals

> **Contract ownership for this section** — §1–§9 of this document own the
> public STREAM socket contract. This section explains the internal
> optimization structure of the WS/WSS path, the packet assembly
> implementation, and runtime defaults.

### WS/WSS path

The STREAM socket supports RAW communication with external clients such as web
browsers and game clients that connect without a ZMP (zlink Message Protocol)
handshake. It supports tcp, tls, ws, and wss transports, with a particular
focus on performance optimization of the WS/WSS path.

| Component | File | Role |
|---|---|---|
| stream_t | src/runtime/sockets/stream/stream.cpp | STREAM socket logic |
| raw_encoder_t | src/runtime/protocol/raw_encoder.cpp | passthrough encoding (no framing) |
| raw_decoder_t | src/runtime/protocol/raw_decoder.cpp | passthrough decoding (byte span -> msg_t) |
| asio_raw_engine_t | src/runtime/engine/asio/asio_raw_engine.cpp | RAW I/O engine |
| ws_transport_t | src/runtime/transports/ws/ | WebSocket transport |
| wss_transport_t | src/runtime/transports/tls/ | WebSocket + TLS transport |

```mermaid
sequenceDiagram
    participant App as Application
    participant SS as Stream Socket
    participant Eng as Engine
    participant Tr as Transport

    App->>SS: zlink_send_rid(rid, data)
    SS->>Eng: pipe_t::write()
    Eng->>Tr: raw_encode (passthrough bytes, no framing)
    Tr->>Tr: ws::write
```

WS/WSS has the following performance characteristics.

- **Read path** — Data is copied from the Beast read buffer (`message_buffer`)
  into the outgoing `msg_t` (one copy at delivery).
- **Write path** — The `msg_t` payload is passed directly to the Beast write
  buffer (no intermediate copy).
- **Beast write buffer** — The default is 64KB. A WS write sends one supplied
  buffer as a single binary frame (one `async_write`). STREAM is a raw protocol
  with no header to gather, so it does not use gather writes — whether a
  connection may gather is decided once, when the connection is created, by the
  fast-path policy from the protocol's and the transport's capabilities.
- **Frame fragmentation** — `auto_fragment(false)`. One logical message maps
  to one WebSocket frame.

The design trade-offs are as follows.

- Speculative write is not supported because WebSocket is frame-based.
- Gather write: the WS/WSS transports advertise the capability through
  `supports_gather_write()`, but STREAM's raw protocol has no header to gather,
  so STREAM connections do not gather. Gathering is enabled only for sockets on
  the ZMP protocol, together with the transport capability.
- TLS/WSS has encryption overhead.

### Packet assembly implementation

This is the per-connection accumulator that implements packet receive in
[§6](#6-packet-receive-and-framing). Incoming bytes pass through the packet
state of each connection (pipe), `pipe_t::_stream_packet_state`. The receive engine
accesses this state through `pipe_->stream_packet_state()`.

```text
  wire bytes (arbitrary fragmentation)
         |
         v
  +-------------------------+
  | pipe packet state       |
  |   stage: prefix_stage   |
  |          header_stage   |
  |          body_stage     |
  +-------------------------+
         |
         v
  bounded packet receive queue
```

The length fields are parsed first. Once both `header_size` and `body_size` are
known, subsequently arriving bytes accumulate in the header and body buffers
of that connection's packet state. When a packet completes, those accumulation
buffers are moved into freshly initialized `zlink_msg_t` header and body values
and placed in the receive queue. This zero-copy move transfers ownership without
copying the data. `zlink_stream_recv_packet()` transfers ownership of a queued
record to the caller outputs.

STREAM performs decoding internally instead of requiring each application to
do so for the following reasons.

- **One fewer copy.** The application does not need to touch an assembled
  contiguous buffer and then split it again. The accumulation buffers are
  moved into the header and body messages with zero-copy semantics.
- **Ordering guarantee.** The decoder and receive queue enforce per-`source_rid` serialization,
  so the caller does not need separate reordering logic on top of raw byte
  delivery.

### Current STREAM runtime defaults

STREAM uses a common default performance profile across transports. For common
socket defaults outside STREAM, see the [internals section of Socket Common](README.en.md#7-internals).

The following values are internal STREAM defaults.

- read drain: enabled
- speculative write: enabled by default on the STREAM/TCP path
- RX slab buffering: enabled
- speculative write byte budget: `2097152`
- read drain max loops: `64`
- read drain max bytes: `1048576`

Socket and listener defaults are as follows.

- backlog: `65536`
- `sndhwm` / `rcvhwm`: per-physical-queue applied HWM produced by
  [water-filling](../glossary.en.md#water-filling) the Core memory budget within
  the STREAM role lower and upper bounds
- `sndbuf` / `rcvbuf`: default `-1`, leaving OS buffer defaults and TCP
  autotuning in control
- accept concurrency (STREAM only): default `4`, maximum `128`
- session scheduler (STREAM): default `rr`

### Adaptive read/write targets and speculative reads

A STREAM connection keeps its own target — the number of bytes one kernel read or write should
move — and that value changes only on what the connection observed. The rules in this section are an internal
heuristic that applies inside the Core I/O thread and change no public contract such as part
ownership, queue bounds or ordering. The multiplier and the number of observations are a record of
the current implementation, not a contract, and may change as long as the public behaviour does
not.

**Initial value and maximum.** The initial target starts from the batch size or 4,096 bytes,
is capped by the internal initial limit, and is capped again by
`ZLINK_OPT_RCVBUF` for reads, `ZLINK_OPT_SNDBUF` for writes and by `ZLINK_OPT_MAXMSGSIZE` for both
when those are smaller; the floor is 1. The maximum starts at the initial value and rises to a
larger positive `RCVBUF` for reads or `SNDBUF` for writes, capped by `MAXMSGSIZE`. If that socket
buffer option is not larger than the initial value, the maximum stays at the initial value, so a
connection that set no buffer option keeps its initial target.

**Growth and shrink.** When the previous read filled everything it asked for, the target doubles
immediately, clamped to the maximum. One full read decides it; no consecutive observation is
required. A read that did not fill the request leaves the target unchanged, and the decoder has no
shrink rule. The encoder doubles the same way when a prepared batch fills the current target, and
on a transport with message boundaries it returns to the initial value when a batch fills less than
half of the current target. A decoder resize takes effect right after the read that caused it; an
encoder resize takes effect at the next output-preparation boundary so it never rewrites a buffer
that is already prepared.

**Speculative reads and the bounded drain.** Only when the previous read filled its request does
the engine issue the next read inline in the same callback. The repetition is bounded to 64 reads
per callback turn and to less than 1 MiB read in that turn, and it stops on a short read, `EAGAIN`,
an error, termination, or a read already outstanding. Where it stops, the asynchronous read is
re-armed if the conditions still hold. Only one asynchronous read exists per connection at a time;
that fact is held in state owned by the I/O thread so two are never armed together.

### Peer routing ID disconnect implementation

`zlink_disconnect_rid()` interprets the 4-byte routing ID as a `uint32_t`,
finds the pipe in the STREAM routing map, and requests termination. [§9](#9-peer-routing-id-and-connection-termination)
owns the public behavior.

## 11. Implementation and contract-test verification requirements

Verify the following through the public surface only: STREAM function calls,
completion pull, return results and errno values, and monitor events. Each
item maps to one test.

**Creation, bind, and receive mode**

- `zlink_connect()` fails without side effects, whatever the mode, with
  `ZLINK_CONNECT_NOT_SUPPORTED` and `ENOTSUP`.
- Bind in the default `UNSPECIFIED` state fails without side effects with
  `ZLINK_BIND_INVALID_ARGUMENT` and `EINVAL`.
- Selecting RAW before bind succeeds and permits only `zlink_recv()`; PACKET recv
  returns `ZLINK_RECV_NOT_SUPPORTED` with `ENOTSUP`.
- Selecting PACKET before bind succeeds and permits only `zlink_stream_recv_packet()`;
  raw recv returns `ZLINK_RECV_NOT_SUPPORTED` with `ENOTSUP`.
- A failed bind does not freeze the mode. After the first successful bind, the
  mode and NOTIFY setters return `ZLINK_CONFIG_INVALID_STATE` with `EBUSY`, even for the same value.
- Whichever setter would combine PACKET with `NOTIFY=1` returns `ZLINK_CONFIG_NOT_SUPPORTED` with
  `ENOTSUP` and preserves the previous state.
- With `NOTIFY=1` in RAW, connect and disconnect are returned as zero-length DATA records with source
  RIDs. PACKET observes connection state and RID through monitor pull.

**Routed send**
- STREAM per-RID send and physical-disconnect exception verification refer to [§4 Routed send](#4-routed-send); common result and resubmission verification refer to [Socket whole-message send](README.en.md#whole-message-send-and-pending-admission).

**Raw receive**

- On success, `*part_count_out_ == 1` and ownership of the first slot transfers to the caller, which
  releases it with `zlink_multipart_close()`. Failure does not transfer ownership.
- If `parts_capacity_ < 1`, the call returns the needed count `1` and
  `ZLINK_RECV_BUFFER_TOO_SMALL` with `ENOBUFS` without consuming the record.
- DONTWAIT or a `NONE` timeout with no data returns `ZLINK_RECV_NO_DATA` with `EAGAIN`.
- The lifetime and invalidation conditions of the borrowed view from `source_rid_out_` follow the
  [Socket Common borrowed-RID rule](README.en.md#zlink_recv-and-zlink_router_recv).

**Packet receive**

- A packet with `header_size == 0 && body_size == 0` succeeds with two initialized zero-length
  messages.
- Even when the six-byte prefix is split across raw reads, exactly one header/body pair is returned
  after the complete packet, and `ZLINK_POLLIN` is not ready before completion.
- A NULL required output returns `ZLINK_RECV_INVALID_HANDLE` with `EFAULT`; aliased or non-empty
  outputs return `ZLINK_RECV_INVALID_STATE` with `EINVAL`, preserving the queued packet and outputs.
- Packets from the same `source_rid` are returned in arrival order; packets from different sources
  are returned in Core receive-queue admission order.
- At `RCVHWM`, Core stops pipe reads and propagates backpressure without dropping packets.
- Size checks apply only when `maxmsgsize` is positive (the default `-1` is
  unbounded). From the snapshot taken when the complete prefix arrives, a size declaration in which
  `header_size`, `body_size`, or their overflow-safe sum exceeds the limit, as well as a mid-length or mid-payload close, is
  malformed: the connection closes and the monitor exposes a disconnect event
  for that `source_rid`. No incomplete packet enters the application queue.

**Completion**
- STREAM per-RID token results refer to [§4 Routed send](#4-routed-send); native completion readiness and drain verification refer to [Polling §4](../05-polling.en.md#4-completion-polling).

**Receive flow state and monitor**

- `zlink_socket_set_receive_flow_state()` fails with
  `ZLINK_CONFIG_NOT_SUPPORTED` and `errno == ENOTSUP` and changes nothing.
- A STREAM monitor does not set `ZLINK_MONITOR_STATUS_DETAIL_FLOW_STATE` and
  does not emit `ZLINK_EVENT_SEND_FLOW_PAUSED`,
  `ZLINK_EVENT_SEND_FLOW_RESUMED`, or `ZLINK_EVENT_FLOW_STATE_STALE`.

**Connection termination**

- Calling `zlink_disconnect_rid()` with a 4-byte routing ID requests
  termination of that connection; a routing ID that is not 4 bytes fails as an
  invalid argument.

<!-- zlink-nav:start -->
[Socket Index](README.en.md) | [Previous: ROUTER](07-router.en.md) | [Next: Protocol Overview](../protocol/README.en.md)
<!-- zlink-nav:end -->

# C++ STREAM Session Per-Language Interface

[C++ per-language interface table of contents](README.en.md) · [Session Actor Dispatch](../../../04-session/02-session-actor-binding.en.md)

## 1. Public Session Surface

The public session interface doesn't expose transport control record
and connection identity.

```cpp
enum class stream_codec_t : std::uint8_t {
    raw = 0,
    json = 1,
    message_pack = 2,
    protobuf = 3
};

enum class stream_session_error_t {
    internal = 0,
    transport_error = 1
};

enum class disconnect_reason_t : std::uint32_t {
    unknown = 0,
    handshake_failed = 3,
    transport_error = 4,
    context_terminated = 5
};

enum class stream_close_reason_t : std::uint8_t {
    client_close = 1,
    idle_timeout = 2,
    heartbeat_timeout = 3,
    server_drain = 4,
    protocol_error = 5,
    transport_error = 6
};

class stream_compression_codec_t {
public:
    virtual ~stream_compression_codec_t() = default;
    virtual zlink::framework::message_t compress(
      const zlink::framework::message_t &payload) const = 0;
    virtual zlink::framework::message_t decompress(
      const zlink::framework::message_t &payload,
      std::size_t max_decompressed_size) const = 0;
};

std::shared_ptr<const stream_compression_codec_t>
lz4_stream_compression_codec();

class stream_error_t {
public:
    stream_error_t() = default;
    stream_error_t(
      stream_session_error_t error,
      std::string message);

    stream_session_error_t error() const noexcept;
    std::string_view message() const noexcept;
    std::optional<disconnect_reason_t> disconnect_reason() const noexcept;
};

struct session_message_context_t {
    std::string packet_name;
    message_metadata_t metadata;
    bool can_reply;
    std::shared_ptr<session_actor_t> actor; // the current binding the packet's Actor slot points at; nullptr when there is none
};

struct connect_token_verification_options_t {
    bool enabled = false;
    std::vector<std::uint8_t> key;
    std::optional<std::vector<std::uint8_t>> previous_key;
    std::optional<std::uint64_t> protocol_id;
    std::string spot_address;
};

struct connect_token_claims_t {
    std::uint64_t client_id;
    std::string spot_address;
    std::chrono::system_clock::time_point issued_at;
    std::vector<std::uint8_t> application_data;
};

class connect_tokens_t {
public:
    std::optional<connect_token_claims_t> try_verify(
      std::span<const std::uint8_t> token,
      std::uint64_t client_id) const;
};

class stream_t {
public:
    stream_t();
    ~stream_t();
    stream_t(stream_t &&) noexcept;
    stream_t &operator=(stream_t &&) noexcept;
    stream_t(const stream_t &) = default;
    stream_t &operator=(const stream_t &) = default;

    std::string session_id() const;
    std::optional<zlink::routing_id_t> routing_id() const;
    std::optional<std::string> local_address() const;
    std::optional<std::string> remote_address() const;
    session_actor_manager_t &actors();
    connect_tokens_t connect_tokens() const;
    task_t<void> close();
    stream_send_call_t write_packet(
      const zlink::framework::message_t &payload);
    stream_write_call_t reply_packet(
      const zlink::framework::message_t &payload);
};

class packet_stream_session_t {
public:
    virtual ~packet_stream_session_t() = default;
    virtual task_t<void> on_connected(stream_t &stream) = 0;
    virtual task_t<void> on_disconnected(stream_t &stream) = 0;
    virtual task_t<void> on_actor_binding_replaced(
      stream_t &stream,
      std::string actor_id);
    virtual task_t<void> on_error(
      stream_t &stream,
      const stream_error_t &error) = 0;
    virtual task_t<void> on_packet(
      stream_t &stream,
      const session_message_context_t &context,
      const zlink::framework::message_t &payload);
};

class stream_builder_t {
public:
    stream_builder_t();
    ~stream_builder_t();
    stream_builder_t(stream_builder_t &&) noexcept;
    stream_builder_t &operator=(stream_builder_t &&) noexcept;
    stream_builder_t(const stream_builder_t &) = default;
    stream_builder_t &operator=(const stream_builder_t &) = default;

    stream_builder_t &bind(std::string endpoint);
    stream_builder_t &bind(std::uint16_t port = 0);
    stream_builder_t &set_bind_host(std::string host);
    stream_builder_t &set_advertise_host(std::string host);
    stream_builder_t &register_session(std::string session_name);
    stream_builder_t &set_authentication(detail::stream_authentication_options_t options);
    stream_snapshot_t snapshot() const;
};

namespace detail {
struct stream_authentication_options_t {
    std::optional<std::string> packet_name;
    std::optional<std::int64_t> max_concurrent;
    std::chrono::milliseconds retry_delay{500};
    bool queue_enabled = false;
    std::optional<std::string> queue_key;
    std::optional<std::string> queue_previous_key;
    std::optional<std::int64_t> global_limit;
    std::optional<std::string> queue_mesh_name;
};
}

struct stream_snapshot_t {
    std::string name;
    std::string bind_endpoint;
    std::string packet_session_name;
    std::string tls_certificate_file;
    std::string tls_private_key_file;
    bool tls_require_client_certificate;
    std::int64_t max_message_size = 64 * 1024;
    detail::stream_authentication_options_t authentication;
};

class stream_compression_options_builder_t {
public:
    stream_compression_options_builder_t &use_default();
    stream_compression_options_builder_t &use_lz4();
    stream_compression_options_builder_t &use(
      std::shared_ptr<const stream_compression_codec_t> codec);
    stream_compression_options_builder_t &disable();
};

struct stream_socket_config_t {
    std::int64_t max_message_size = 64 * 1024;
};

class stream_node_options_builder_t {
public:
    stream_node_options_builder_t &bind(std::string endpoint);
    stream_node_options_builder_t &bind(std::uint16_t port = 0);
    stream_node_options_builder_t &set_bind_host(std::string host);
    stream_node_options_builder_t &set_advertise_host(std::string host);
    stream_node_options_builder_t &set_tls_server(
      std::string certificate_file,
      std::string private_key_file,
      bool require_client_certificate = false);
    stream_socket_config_t &configure_socket() noexcept;
    stream_node_options_builder_t &enable_actor_dispatch();
    stream_node_options_builder_t &set_heartbeat(std::chrono::milliseconds interval,
                                                 std::chrono::milliseconds timeout);
    stream_node_options_builder_t &set_idle_timeout(std::chrono::milliseconds timeout);
    stream_node_options_builder_t &set_authentication_packet_name(std::string name);
    stream_node_options_builder_t &set_max_concurrent_authentications(std::int64_t value);
    stream_node_options_builder_t &set_authentication_retry_delay(std::chrono::milliseconds delay);
    stream_node_options_builder_t &set_connect_token_verification(
      connect_token_verification_options_t options);
    stream_node_options_builder_t &set_admission_queue_enabled(bool value);
    stream_node_options_builder_t &set_admission_queue_key(std::string value);
    stream_node_options_builder_t &set_admission_queue_previous_key(std::string value);
    stream_node_options_builder_t &set_admission_global_limit(std::int64_t value);
    stream_node_options_builder_t &set_admission_queue_mesh_name(std::string value);
    stream_node_options_builder_t &register_session(std::string session_name);

    template <typename TSession>
      requires std::derived_from<TSession, packet_stream_session_t>
    stream_node_options_builder_t &register_session();
};
```

`stream_t::connect_tokens()` and `connect_tokens_t::try_verify` are the C++ surface of the same contract as
[.NET `IZLinkConnectTokens.TryVerify`](../../dotnet/interfaces/07-stream-session.en.md). [Connect Token Verification](../../../04-session/04-connect-token.en.md) owns the verification rules, the five
results, and when a reservation is committed or released; this page does not repeat them. Only the C++ differences are defined here.
A successful verification returns a `std::optional` holding `connect_token_claims_t`, and a failure returns an empty `optional`
(there is no out parameter). Every condition under which the .NET document defines `false` maps to an empty `optional`.
`protocol_id` preserves the full uint64 range. When verification is enabled, `key` is required and 32 bytes, and `previous_key` is optional
and 32 bytes when specified (an `optional` without a value means omitted; a specified empty vector is a length error). A different length is a configuration error at startup. The values required when enabled (key, protocol ID, Spot address, authentication packet name) and the startup configuration errors are defined by the [.NET configuration interface](../../dotnet/interfaces/03-configuration-topology.en.md).

The task returned by `stream_t::close()` completes after that connection has finished closing, including the records
the close produces ([Runtime metrics §2.1](../../../06-observability/02-runtime-metrics.en.md)). When it is called
inside a callback turn of that connection (`on_connected`, `on_packet`, and so on), or inside asynchronous work started by
such a turn, the close finishes after that turn, so waiting would wait for its own turn. In that case it only starts the
close and completes the task immediately (it does not fail — closing one's own connection from a callback is a normal
use). The close records are written by the close work after that turn.

The defaults, validation, and idle closing rule of the heartbeat interval, heartbeat timeout, and idle timeout are owned by [STREAM session §7](../../../04-session/01-stream-session.en.md#7-error-boundary).

`configure_socket().max_message_size` is the StreamNode's Core STREAM
inbound ceiling. It defaults to `64 KiB`; a complete message is measured
as header bytes plus payload bytes, excluding the 6-byte prefix. The
ceiling applies only to messages received from client to server, not to
messages sent from server to client. `0` means that Framework adds no
separate ceiling, while a positive value is finite. A negative value is a
startup configuration error. When a client message exceeds the ceiling,
Core rejects it with `EMSGSIZE` and the server closes that connection. The
server callback receives no partial message. A raw client observes the
connection close and doesn't receive a wire error code.

`stream_error_t` exposes a provider-neutral error kind and description.
Only in the error of a session that ended with Core's `DISCONNECTED` does `disconnect_reason()` hold
Core's `zlink_disconnect_reason_t` value; otherwise it's `std::nullopt`
([STREAM session §7](../../../04-session/01-stream-session.en.md#7-error-boundary)). The native
transport error code (errno) is runtime-internal diagnostic information and isn't included in the
public contract.

`on_actor_binding_replaced(...)` is an optional callback run once on the previous session when
the same Actor is bound to a new session. The application may call `write_packet(...)` to notify
the client, but does not call `close()`. The framework closes the connection `100 ms` after the
callback reaches a successful or failed terminal; an empty outbound queue does not shorten this delay. The
new bind does not wait for this callback or close.

| Implementation difference | Current state |
|---|---|
| Session Actor binding replacement | None. The C++ runtime implements commands 36/38 codec conformance, the one-way command 51, this callback, and the non-blocking 100 ms close timer. |

After bind, relay/request relay and `notify_disconnected()` use a
per-Actor stored route and don't look up Location Store for every
message. On physical disconnect, the Framework performs an automatic
all-settled notification across every current binding and runs the
Spot callback at most once per binding identity.
`notify_disconnected()` is a logical notification while the connection
is kept, and waits until the callback terminal. `session_actor_t::ref() const noexcept` returns `const actor_ref_t &`.
[Session–Actor binding §8.2](../../../04-session/02-session-actor-binding.en.md#82-control-messages-42-43-44) owns relocation route updates for a bound Session.

The Actor-interworking member of `bound_session_t`,
`session_actor_t`, and `session_actor_manager_t` is owned by the
[Actor interface](05-actors.en.md). The metadata/compression/
`async()` member of `stream_send_call_t` and `stream_write_call_t`
keeps the same admission contract as the call family in
[Channel messaging](03-channel-messaging.en.md).
STREAM application callback, send/reply, and compression extension use
`zlink::framework::message_t`, not the binding message. Framework's
codec registry converts a typed payload and this message boundary.
After the Framework-internal recv loop reads a raw part and completes
queue admission, it runs the packet callback. The packet callback
receives `session_message_context_t`, which carries the packet name
and immutable metadata. Whether reply is possible is provided by that
Session specialization's `can_reply`. Connection close and operation
cancellation are handled through `stream_t` lifecycle and each call's
completion, and cancellation state isn't added to the universal
`message_context_t`. `stream_t`'s optional routing ID and local/remote
address are a session identity snapshot the handshake confirmed, kept
through packet dispatch.
The Session callback accesses that session's Actor binding manager
through the received `stream_t`'s `actors()`. Since Actor dispatch uses
global ActorId lookup and an `actor_ref_t` bind, a target
MeshName or local Actor overload isn't registered. Without Object role
`client`/`server` and Location Store, startup fails with
`not_configured`.
A handshake failure is only recorded to runtime monitoring before the
session is created, and isn't delivered to `on_error(...)`.

**The wire value is a contract.** `stream_close_reason_t`'s 1-6 are the
same values as the `session-closing` payload in
[Stream Connector §4.6](../../../../stream-connector/32-stream-connector.en.md).
**Don't cast the enum to an integer and use it as the wire value** —
the codec converts it explicitly.

Defaults and validation for authentication admission are defined by [authentication admission](../../../04-session/03-authentication-admission.en.md).

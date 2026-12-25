# C++ STREAM session 언어별 interface

[C++ 언어별 interface 목차](README.ko.md) · [Session Actor dispatch](../../../04-session/02-session-actor-binding.ko.md)

## 1. Public session surface

Transport control record와 connection identity는 public session interface에 노출하지 않는다.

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
    std::shared_ptr<session_actor_t> actor; // packet의 Actor slot이 가리키는 현재 binding. 없으면 nullptr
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

`stream_t::connect_tokens()`와 `connect_tokens_t::try_verify`는 [.NET `IZLinkConnectTokens.TryVerify`](../../dotnet/interfaces/07-stream-session.ko.md)와
같은 계약의 C++ 표면이다. 검증 규칙, 결과 5종, 예약의 확정·해제는 [접속 토큰 검증](../../../04-session/04-connect-token.ko.md)이 소유하고 여기서 되풀이하지 않는다.
C++ 관례에 맞춘 차이만 정한다. 검증이 성공하면 `connect_token_claims_t`를 담은 `std::optional`을 돌려주고 실패하면
빈 `optional`이다(out 인자를 쓰지 않는다). .NET 문서가 `false`로 정한 조건은 모두 빈 `optional`로 대응한다.
`protocol_id`는 uint64 전체 범위를 보존한다. `key`는 켜면 필수이며 32바이트이고, `previous_key`는 선택이며(값이 없는 `optional`이 생략) 지정하면 32바이트다. 지정한 빈 벡터는 길이 오류다.
길이가 다르면 시작할 때 설정 오류다. 켤 때의 필수 값(키·protocol ID·Spot 주소·인증 packet 이름)과 시작 시 설정 오류는 [.NET 설정 interface](../../dotnet/interfaces/03-configuration-topology.ko.md)가 정한다.

`stream_t::close()`의 task는 그 연결의 종료가 끝난 뒤(종료가 만드는 기록 포함,
[Runtime metric §2.1](../../../06-observability/02-runtime-metrics.ko.md#21-metric을-언제-기록하는가)) 완료된다.
단 그 연결의 callback turn(`on_connected`·`on_packet` 등) 안에서, 또는 그 turn이 시작한 비동기 작업 안에서 부르면
종료가 그 turn 뒤에 끝나므로 기다리면 자기 turn을 기다리게 된다. 그때는 종료를 시작만 하고 task를 바로 완료한다
(오류로 실패시키지 않는다 — callback 안에서 자기 연결을 닫는 것은 정상적인 쓰임이다). 종료 기록은 그 turn 뒤 종료 작업에서 남는다.

Heartbeat interval·timeout과 idle timeout의 기본값, 검증과 유휴 종료 규칙은 [STREAM session §7](../../../04-session/01-stream-session.ko.md#7-오류-경계)이 정한다.

`configure_socket().max_message_size`는 StreamNode의 Core STREAM inbound 상한이다. 기본값은
`64 KiB`이며 complete message 크기를 6-byte prefix를 제외한 header byte와 payload byte의 합으로
계산한다. 상한은 client에서 server로 수신하는 message에만 적용하고 server에서 client로 보내는
message에는 적용하지 않는다. `0`은 별도 Framework 상한을 사용하지 않는 값이고, 양수는 유한한
상한이다. 음수는 startup configuration error다. 상한을 넘는 client message는 Core가 `EMSGSIZE`로
거부하고 server가 해당 연결을 종료한다. Server callback에는 부분 message를 전달하지 않으며, raw
client는 wire error code를 받지 않고 연결 종료를 관측한다.

`stream_error_t`는 provider-neutral error 종류와 설명을 공개한다. Core `DISCONNECTED`로 끝난 session의
오류에서만 `disconnect_reason()`이 Core의 `zlink_disconnect_reason_t` 값을 담고, 그 밖에는 `std::nullopt`다
([STREAM session §7](../../../04-session/01-stream-session.ko.md#7-오류-경계)). Native transport error code(errno)는
runtime 내부 진단 정보이며 public contract에 포함하지 않는다.

`on_actor_binding_replaced(...)`는 같은 Actor가 새 session에 bind된 경우 이전 session에서 한 번 실행되는
선택 callback이다. Application은 이 callback에서 `write_packet(...)`으로 client 안내를 보낼 수 있지만
`close()`를 호출하지 않는다. Callback이 성공 또는 실패로 terminal이 되면 Framework가 `100 ms` 뒤
connection을 닫는다. Outbound queue가 먼저 비어도 이 시간을 줄이지 않는다. 새 bind는 이 callback이나
close를 기다리지 않는다.

| 구현 차이 | 현재 상태 |
|---|---|
| Session Actor binding 교체 | 없음. C++ runtime은 command 36/38 codec conformance, one-way command 51, 이 callback과 non-blocking 100 ms close timer를 구현한다. |

Bind 뒤 relay·request relay와 `notify_disconnected()`는 Actor별 저장 route를 사용하며 message마다 Location
Store를 조회하지 않는다. Physical disconnect는 Framework가 current binding 전체에 automatic all-settled
통지를 수행하고 binding identity마다 Spot callback을 최대 한 번 실행한다.
`notify_disconnected()`는 connection이 유지된 상태의 logical notification이며 callback terminal까지
기다린다. `session_actor_t::ref() const noexcept`는 `const actor_ref_t &`를 반환한다.
Bound Session의 relocation route 갱신은 [Session–Actor binding §8.2](../../../04-session/02-session-actor-binding.ko.md#82-control-message-424344)가 소유한다.

`bound_session_t`, `session_actor_t`와 `session_actor_manager_t`의 Actor 연동 member는
[Actor interface](05-actors.ko.md)가 소유한다. `stream_send_call_t`와 `stream_write_call_t`의
metadata·compression·`async()` member는 [Channel messaging](03-channel-messaging.ko.md)의 call family와
같은 admission 계약을 유지한다.
STREAM application callback, send·reply와 compression extension은 binding message가 아니라
`zlink::framework::message_t`를 사용한다. Framework codec registry가 typed payload와 이 message 경계를 변환한다.
Framework 내부 recv loop가 raw part를 읽고 queue admission을 완료한 뒤 packet callback을
실행한다. Packet callback은 packet name과 immutable metadata를 가진 `session_message_context_t`를 받는다. Reply 가능 여부는
이 Session specialization의 `can_reply`가 제공한다. Connection 종료와 operation cancellation은 `stream_t` lifecycle과
각 call의 completion으로 처리하며 universal `message_context_t`에 cancellation 상태를 추가하지 않는다.
`stream_t`의 optional routing ID와 local·remote address는 handshake가 확인한 session identity snapshot이며 packet
dispatch까지 보존한다.
Session callback은 받은 `stream_t`의 `actors()`로 해당 session의 Actor binding manager에 접근한다.
Actor dispatch는 global ActorId lookup과 `actor_ref_t` bind를 사용하므로 target MeshName 또는 local Actor
overload를 등록하지 않는다. Object role `client`·`server`와 Location Store가 없으면 startup이
`not_configured`로 실패한다.
Handshake failure는 session이 만들어지기 전 runtime monitoring에만 기록되며 `on_error(...)`에
전달하지 않는다.

**wire 값이 계약이다.** `stream_close_reason_t`의 1~6은
[Stream Connector §4.6](../../../../stream-connector/32-stream-connector.ko.md)의 `session-closing` payload와 같은 값이다.
**enum을 정수로 cast해 wire 값으로 사용하지 않는다** — codec이 명시적으로 변환한다.

인증 입장 설정의 기본값과 검증은 [인증 입장 제한](../../../04-session/03-authentication-admission.ko.md)이 정한다.

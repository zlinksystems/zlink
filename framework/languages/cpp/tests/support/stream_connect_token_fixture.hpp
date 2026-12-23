/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/streams/connect_token_verification.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include <zlink/stream_connector.hpp>

#include <array>

namespace zlink::framework::test::stream_connect_tokens
{

using namespace std::chrono_literals;

inline constexpr std::uint64_t protocol_id = 0xf123456789abcdef;
inline constexpr std::uint64_t client_id = 37;
inline constexpr char spot_address[] = "127.0.0.1:4321";
inline constexpr char other_spot[] = "127.0.0.1:4322";
inline constexpr char node_name[] = "connect-token";
inline constexpr char auth_packet[] = "Authenticate";
inline constexpr char other_packet[] = "Other";
inline constexpr char fallback_actor_id[] = "fallback-player";
using token_t = std::array<std::uint8_t, 2048>;

void require (bool condition, std::string_view description);
connect_token_verification_options_t options ();
token_t issue (std::uint8_t key = 1,
               const char *address = spot_address,
               std::chrono::seconds issued_offset = 0s,
               std::uint32_t lifetime = 30);

class session_t final : public packet_stream_session_t
{
  public:
    using handler_t = std::function<task_t<void> (
      stream_t &, const session_message_context_t &, const message_t &)>;
    handler_t handle;
    std::function<void ()> disconnected;

    task_t<void> on_connected (stream_t &) override { co_return; }
    task_t<void> on_disconnected (stream_t &) override
    {
        if (disconnected)
            disconnected ();
        co_return;
    }
    task_t<void> on_error (stream_t &, const stream_error_t &) override { co_return; }
    task_t<void> on_packet (stream_t &stream,
                            const session_message_context_t &context,
                            const message_t &payload) override
    {
        return handle (stream, context, payload);
    }
};

class fixture_t
{
  public:
    explicit fixture_t (bool enabled = true, std::optional<logger_t<>> logger = {});
    ~fixture_t ();

    // count_stale runs once for every unreliable message that the session drops.
    stream_t open (std::function<void ()> count_stale = {});
    actor_ref_t actor ();
    task_t<void> dispatch (stream_t &stream,
                           session_t &session,
                           bool authentication = true,
                           std::shared_ptr<void> admission_lease = {});
    // Sends one unreliable message from the session and tells whether it was written.
    bool unreliable_written (stream_t &stream);
    // Pushes reliably and unreliably from the Actor and tells whether both reached the stream.
    bool actor_pushes_written (stream_t &stream, const actor_ref_t &actor);

    detail::actor_gateway_runtime_t gateway;

  private:
    serializer_registry_t _serializers;
    detail::stream_runtime_t _runtime;
    std::shared_ptr<detail::connect_token_verification_t> _verification;
    std::vector<std::unique_ptr<session_actor_manager_t>> _managers;
    unsigned _actor_id = 0;
};

namespace connector = zlink::stream_connector;
inline constexpr char websocket_node_name[] = "connect-token-websocket";
inline constexpr char websocket_session_name[] = "token-session-websocket";

class host_fixture_t
{
  public:
    // With websocket_peer, a second node binds WSS alongside the first
    // node with the same verification settings.
    explicit host_fixture_t (connect_token_verification_options_t verification,
                             bool authentication_name = true,
                             bool tls = false,
                             std::string bind_endpoint = {},
                             std::string fallback_endpoint = {},
                             bool websocket_peer = false);

    void start () { host.start (_provider).result ().value (); }
    std::string endpoint (const char *node = node_name) const;
    std::string fallback_endpoint ();

  private:
    detail::stream_runtime_t make_runtime (connect_token_verification_options_t verification,
                                           bool authentication_name,
                                           bool tls,
                                           std::string bind_endpoint,
                                           std::string fallback_endpoint,
                                           bool websocket_peer);

    service_collection_t _services;
    service_provider_t _provider;
    serializer_registry_t _serializers;

  public:
    session_t session;
    session_t websocket_session;
    detail::stream_runtime_t runtime;
    std::shared_ptr<runtime::listener_status_registry_t> listeners =
      std::make_shared<runtime::listener_status_registry_t> ();
    runtime::stream_host_service_t host;
};

struct dispatch_executor_t
{
    dispatch_executor_t () { detail::configure_stream_dispatch_executor (); }
    ~dispatch_executor_t () { detail::shutdown_stream_dispatch_executor (); }
};

connector::connector_t connect (connector::connector_options_t options);
connector::connector_t connect (std::string endpoint, bool secure, const char *ca = nullptr);
connector::connector_t connect (host_fixture_t &fixture, const char *node, bool secure);
connector::result_t<std::string>
request_json (connector::connector_t &client, const char *name, std::string_view json);
connector::result_t<std::string>
authenticate (connector::connector_t &client, const char *name, const token_t &token);

task_t<void> authenticate_and_bind (stream_t &active,
                                    std::vector<std::uint8_t> token,
                                    const char *actor_id = fallback_actor_id);
void validation ();
void sealed_identity ();
void completion ();
void configuration ();
void wire (bool tls);
void unreliable_before_bind (bool verify);
void shared_record ();
void shared_record_committed (bool quic = false);
#ifdef ZLINK_FRAMEWORK_STREAM_QUIC_TESTS
void reliable_replay (std::string_view scheme, bool quic_wins);
void after_close (std::string_view scheme, bool quic_wins);
void tls_contract ();
void token_size ();
void quic_kind6 (bool datagram);
void quic_datagram_contract ();
#endif
void quic_login (const char *endpoint, const char *ca, const char *name, const char *json);

} // namespace zlink::framework::test::stream_connect_tokens

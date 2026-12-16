/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/streams/connect_token_verification.hpp"
#include "runtime/streams/stream_runtime.hpp"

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
    using handler_t = std::function<task_t<void> (stream_t &, const message_t &)>;
    handler_t handle;

    task_t<void> on_connected (stream_t &) override { co_return; }
    task_t<void> on_disconnected (stream_t &) override { co_return; }
    task_t<void> on_error (stream_t &, const stream_error_t &) override { co_return; }
    task_t<void> on_packet (stream_t &stream,
                            const session_message_context_t &,
                            const message_t &payload) override
    {
        return handle (stream, payload);
    }
};

class fixture_t
{
  public:
    explicit fixture_t (bool enabled = true, std::optional<logger_t<>> logger = {});
    ~fixture_t ();

    stream_t open ();
    actor_ref_t actor ();
    task_t<void> dispatch (stream_t &stream,
                           session_t &session,
                           bool authentication = true,
                           std::shared_ptr<void> admission_lease = {});

    detail::actor_gateway_runtime_t gateway;

  private:
    serializer_registry_t _serializers;
    detail::stream_runtime_t _runtime;
    std::shared_ptr<detail::connect_token_verification_t> _verification;
    std::vector<std::unique_ptr<session_actor_manager_t>> _managers;
    unsigned _actor_id = 0;
};

void validation ();
void sealed_identity ();
void completion ();
void configuration ();
void wire (bool tls);
void shared_record ();
void shared_record_committed (bool quic = false);
void quic_login (const char *endpoint, const char *ca, const char *name, const char *json);

} // namespace zlink::framework::test::stream_connect_tokens

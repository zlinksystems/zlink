/* SPDX-License-Identifier: Elastic-2.0 */
#include "stream_connect_token_fixture.hpp"

#include "runtime_failure_fixture.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include <zlink/framework.hpp>
#include <zlink_udp_issuer.h>

#define BOOST_DLL_USE_STD_FS
#include <boost/dll/shared_library.hpp>

#include <cstdlib>
#include <iostream>

namespace zlink::framework::test::stream_connect_tokens
{
namespace
{

detail::stream_runtime_t
make_runtime (serializer_registry_t &serializers, bool enabled, std::optional<logger_t<>> logger)
{
    service_collection_t services;
    handler_registry_t handlers;
    auto builder = runtime_failure_builder ();
    dispatch_options_t dispatch;
    detail::dispatch_options_access_t::set_logger (dispatch, std::move (logger));
    zlink_framework_options_t framework (services, handlers, serializers, builder);
    auto verification = options ();
    verification.enabled = enabled;
    framework.add_stream_node (node_name)
      .bind ("tcp://127.0.0.1:0")
      .set_authentication_packet_name (auth_packet)
      .set_connect_token_verification (std::move (verification))
      .register_session ("token-session");
    framework.apply ();
    detail::apply_dispatch_options (builder, dispatch);
    detail::bind_stream_serializers (builder, serializers);
    return detail::stream_runtime_t::from (builder);
}

const auto &native_issuer ()
{
    static const auto issuer = [] {
        const char *directory = std::getenv ("ZLINK_UDP_NATIVE_DIR");
        if (!directory || !*directory)
            throw std::runtime_error (
              "Set ZLINK_UDP_NATIVE_DIR to the native UDP issuer directory");
        return boost::dll::shared_library (std::filesystem::path (directory) / "zlink_udp_issuer",
                                           boost::dll::load_mode::append_decorations);
    }();
    return issuer.get<std::remove_pointer_t<decltype (&zlink_udp_issue_connect_token)>> (
      "zlink_udp_issue_connect_token");
}

} // namespace

void require (bool condition, std::string_view description)
{
    if (!condition)
        throw std::runtime_error (std::string (description));
    std::cout << description << '\n';
}

connect_token_verification_options_t options ()
{
    return {.enabled = true,
            .key = std::vector<std::uint8_t> (32, 1),
            .previous_key = std::vector<std::uint8_t> (32, 2),
            .protocol_id = protocol_id,
            .spot_address = spot_address};
}

token_t issue (std::uint8_t key,
               const char *address,
               std::chrono::seconds issued_offset,
               std::uint32_t lifetime)
{
    using namespace std::chrono;
    constexpr auto payload_size = 3u;
    std::array<std::uint8_t, 10 + payload_size> user_data{};
    const auto now = duration_cast<seconds> (system_clock::now ().time_since_epoch ());
    const auto issued_at = static_cast<std::uint64_t> ((now + issued_offset).count ());
    for (std::size_t index = 0; index < sizeof (issued_at); ++index)
        user_data[index] = static_cast<std::uint8_t> (issued_at >> (8 * index));
    user_data[8] = payload_size;
    user_data[10] = 0x12;
    user_data[11] = 0x34;
    user_data[12] = 0x56;
    std::array<std::uint8_t, 32> key_bytes;
    key_bytes.fill (key);
    token_t token;
    std::size_t size = 0;
    const auto result = native_issuer () (protocol_id, client_id, &address, 1, user_data.data (),
                                          user_data.size (), lifetime, key_bytes.data (),
                                          key_bytes.size (), token.data (), token.size (), &size);
    key_bytes.fill (0);
    if (result != ZLINK_UDP_ISSUE_OK || size != token.size ())
        throw std::runtime_error ("Native test issuer did not produce a token");
    return token;
}

fixture_t::fixture_t (bool enabled, std::optional<logger_t<>> logger) :
    _runtime (make_runtime (_serializers, enabled, std::move (logger))),
    _verification (detail::connect_token_verification_t::start (_runtime.snapshots ().front (),
                                                                _runtime.dispatch_options_ref (),
                                                                runtime_failure_monitoring ()))
{
    detail::configure_stream_dispatch_executor ();
    gateway.weak_state ().lock ()->serializers = &_serializers;
}

fixture_t::~fixture_t ()
{
    detail::shutdown_stream_dispatch_executor ();
}

stream_t fixture_t::open ()
{
    auto stream = _runtime.open_session (node_name, {}, _verification);
    auto manager = std::make_unique<session_actor_manager_t> (gateway.manager ());
    detail::session_actor_manager_access_t::attach (*manager, stream);
    _managers.push_back (std::move (manager));
    return stream;
}

actor_ref_t fixture_t::actor ()
{
    return detail::actor_ref_access_t::make (node_rid_t::from_string ("token-actor-owner"),
                                             "PlayerActor", "actor-" + std::to_string (++_actor_id),
                                             1);
}

task_t<void> fixture_t::dispatch (stream_t &stream,
                                  session_t &session,
                                  bool authentication,
                                  std::shared_ptr<void> admission_lease)
{
    const detail::stream_header_t request (detail::stream_message_kind_t::request,
                                           stream_codec_t::json,
                                           detail::stream_header_flags_t::has_request_seq, 1,
                                           authentication ? auth_packet : other_packet, {});
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    _runtime
      .dispatch_packet_async (
        session, stream, request, zlink::message_t::from ("{}"),
        [completion] (const result_t<void> &result) { completion->complete (result); }, {}, {},
        std::move (admission_lease), {}, {}, authentication)
      .value ();
    return completion->task ();
}

} // namespace zlink::framework::test::stream_connect_tokens

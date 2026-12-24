/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/stream_socket.hpp>
#include <zlink/stream_connector.hpp>
#include <zlink/stream_connector/codecs/auto_codec.hpp>
#include <zlink/stream_e2e_client.hpp>
#include <zlink/stream_e2e_client/codecs/auto_codec.hpp>
#include "runtime/connector_runtime.hpp"
#include "runtime/protocol/framing.hpp"
#include "runtime/protocol/framing/frame_codec.hpp"
#include "runtime/protocol/header_codec.hpp"
#include "runtime/protocol/metadata_codec.hpp"
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <zlink/json.hpp>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <vector>
#include "../support/stream_connector_cases.hpp"

#include "../support/refusing_loopback_port.hpp"
#include "../support/stream_connector_wire_frames.hpp"
#include "../support/stream_connector_typed_messages.hpp"
#include "../support/stream_connector_callback_sync.hpp"
#include "../support/stream_connector_failure.hpp"

using namespace stream_connector_fixture;


namespace stream_connector_tests
{
int verify_reconnect_and_endpoint_scheme (
  zlink::context_t &context,
  zlink::stream_connector::connector_t &connector,
  zlink::stream_connector::detail::connector_runtime_t &runtime,
  const std::string &websocket_endpoint)
{
    boost::asio::io_context reconnect_success_io;
    const zlink::framework::tests::refusing_loopback_port_t reconnect_success_port;
    std::optional<boost::asio::ip::tcp::acceptor> reconnect_success_acceptor;
    std::vector<zlink::stream_connector::connection_state_t> reconnect_success_states;
    zlink::stream_connector::connector_options_t reconnect_success_options;
    reconnect_success_options.endpoint = reconnect_success_port.endpoint ();
    // The Reconnecting callback runs inside connect (), before the second attempt.
    reconnect_success_options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    reconnect_success_options.reconnect.initial_delay = std::chrono::milliseconds (10);
    reconnect_success_options.reconnect.max_delay = std::chrono::milliseconds (10);
    reconnect_success_options.reconnect.max_attempts = 4;
    auto reconnect_success_connector =
      zlink::stream_connector::connector_factory_t::create (reconnect_success_options);
    auto reconnect_success_subscription = reconnect_success_connector.on_connection_state_changed (
      [&] (const zlink::stream_connector::connection_state_changed_t &state) {
          reconnect_success_states.push_back (state.current);
          if (state.current != zlink::stream_connector::connection_state_t::reconnecting
              || reconnect_success_acceptor) {
              return;
          }
          try {
              reconnect_success_acceptor.emplace (
                reconnect_success_port.listen (reconnect_success_io));
          }
          catch (const boost::system::system_error &error) {
              std::cerr << "reconnect listener failed: " << error.what () << '\n';
          }
      });
    const auto reconnect_success_result = reconnect_success_connector.connect ();
    if (!reconnect_success_result || !reconnect_success_acceptor
        || reconnect_success_states
             != std::vector{zlink::stream_connector::connection_state_t::connecting,
                            zlink::stream_connector::connection_state_t::reconnecting,
                            zlink::stream_connector::connection_state_t::connected}) {
        if (reconnect_success_result.error ()) {
            std::cerr << "reconnect failed: " << reconnect_success_result.error ()->message << '\n';
        }
        return fail (67);
    }
    reconnect_success_connector.send (login_request_t{}).submit ();
    auto reconnect_success_socket = reconnect_success_acceptor->accept ();
    std::array<char, 512> reconnect_success_buffer{};
    std::size_t reconnect_success_size = 0;
    reconnect_success_socket.async_read_some (
      boost::asio::buffer (reconnect_success_buffer),
      [&] (boost::system::error_code, std::size_t size) { reconnect_success_size = size; });
    reconnect_success_io.run_for (std::chrono::seconds (2));
    reconnect_success_connector.close ();
    std::string reconnect_success_text (reconnect_success_buffer.data (), reconnect_success_size);
    const auto reconnect_success_frame = try_read_server_frame (reconnect_success_text);
    if (!reconnect_success_frame
        || reconnect_success_frame->header.kind != zlink::stream_connector::message_kind_t::send
        || reconnect_success_frame->header.name != login_request_t::packet_name) {
        return fail (69);
    }

    boost::asio::io_context reconnect_failure_io;
    boost::asio::ip::tcp::acceptor reconnect_failure_acceptor (
      reconnect_failure_io, {boost::asio::ip::make_address ("127.0.0.1"), 0});
    // Drop both connections so each WebSocket handshake fails at once.
    for (int attempt = 0; attempt < 2; ++attempt) {
        reconnect_failure_acceptor.async_accept (
          [] (boost::system::error_code, boost::asio::ip::tcp::socket) {});
    }
    joining_thread_t reconnect_failure_server_thread (
      [&] { reconnect_failure_io.run_for (std::chrono::seconds (5)); });

    zlink::stream_connector::connector_options_t reconnect_options;
    reconnect_options.endpoint =
      "ws://127.0.0.1:" + std::to_string (reconnect_failure_acceptor.local_endpoint ().port ())
      + "/stream";
    reconnect_options.reconnect.initial_delay = std::chrono::milliseconds (1);
    reconnect_options.reconnect.max_delay = std::chrono::milliseconds (1);
    reconnect_options.reconnect.max_attempts = 2;
    auto reconnect_connector =
      zlink::stream_connector::connector_factory_t::create (reconnect_options);
    auto reconnect_states =
      std::make_shared<std::vector<zlink::stream_connector::connection_state_t>> ();
    auto reconnect_states_subscription = reconnect_connector.on_connection_state_changed (
      [reconnect_states] (const zlink::stream_connector::connection_state_changed_t &state) {
          reconnect_states->push_back (state.current);
      });
    auto reconnect_result = reconnect_connector.connect ();
    // §9: a dropped connection attempt is Disconnected; ConnectTimeout requires expiry.
    while (reconnect_connector.pending_dispatch_count () != 0) {
        (void) reconnect_connector.dispatch ();
    }
    if (reconnect_result
        || reconnect_result.error_code () != zlink::stream_connector::error_code_t::disconnected
        || !reconnect_connector.dispatch ()
        || std::find (reconnect_states->begin (), reconnect_states->end (),
                      zlink::stream_connector::connection_state_t::reconnecting)
             == reconnect_states->end ()) {
        return fail (39);
    }

    struct endpoint_mismatch_case_t
    {
        zlink::stream_connector::transport_t transport;
        const char *endpoint;
        const char *message_part;
    };

    /* stream-connector §3.1: a transport that disagrees with the endpoint
   * scheme is a configuration_error, whichever of the two the caller wrote. */
    const endpoint_mismatch_case_t endpoint_mismatch_cases[] = {
      {zlink::stream_connector::transport_t::tcp, "ws://127.0.0.1:1/stream",
       "does not match the endpoint scheme"},
      {zlink::stream_connector::transport_t::websocket, "tcp://127.0.0.1:1",
       "does not match the endpoint scheme"},
      {zlink::stream_connector::transport_t::tls, "tcp://127.0.0.1:1",
       "does not match the endpoint scheme"},
      {zlink::stream_connector::transport_t::websocket_secure, "tcp://127.0.0.1:1",
       "does not match the endpoint scheme"}};
    for (const auto &mismatch_case : endpoint_mismatch_cases) {
        zlink::stream_connector::connector_options_t invalid_transport_options;
        invalid_transport_options.endpoint = mismatch_case.endpoint;
        invalid_transport_options.transport = mismatch_case.transport;
        auto invalid_transport =
          zlink::stream_connector::connector_factory_t::create (invalid_transport_options);
        auto invalid_transport_result = invalid_transport.connect ();
        if (invalid_transport_result
            || invalid_transport_result.error_code ()
                 != zlink::stream_connector::error_code_t::configuration_error
            || !invalid_transport_result.error ()
            || invalid_transport_result.error ()->message.find (mismatch_case.message_part)
                 == std::string::npos
            || invalid_transport.is_connected ()) {
            return fail (42);
        }
    }

    /* stream-connector §3.1: with no transport option the endpoint scheme
   * decides, so a ws:// endpoint on its own is not a configuration error. */
    {
        zlink::stream_connector::connector_options_t inferred_options;
        inferred_options.endpoint = websocket_endpoint;
        if (!zlink::stream_connector::detail::transport_from_scheme (inferred_options.endpoint)
            || *zlink::stream_connector::detail::transport_from_scheme (inferred_options.endpoint)
                 != zlink::stream_connector::transport_t::websocket
            || inferred_options.transport.has_value ()) {
            return fail (210);
        }
        for (const auto *scheme_case : {"tcp://127.0.0.1:1", "tls://127.0.0.1:1",
                                        "ws://127.0.0.1:1/stream", "wss://127.0.0.1:1/stream"}) {
            zlink::stream_connector::connector_options_t scheme_options;
            scheme_options.endpoint = scheme_case;
            auto resolved = zlink::stream_connector::detail::resolve_transport (scheme_options);
            if (!resolved) {
                return fail (211);
            }
        }
        zlink::stream_connector::connector_options_t unknown_scheme_options;
        unknown_scheme_options.endpoint = "amqp://127.0.0.1:1";
        auto unknown_scheme =
          zlink::stream_connector::connector_factory_t::create (unknown_scheme_options).connect ();
        if (unknown_scheme
            || unknown_scheme.error_code ()
                 != zlink::stream_connector::error_code_t::configuration_error) {
            return fail (212);
        }
    }

    auto request_after_reconnect_failure = reconnect_connector.request (login_request_t{})
                                             .packet_name ("after.reconnect.failure")
                                             .submit<login_reply_t> ();
    if (request_after_reconnect_failure
        || request_after_reconnect_failure.error_code ()
             != zlink::stream_connector::error_code_t::disconnected) {
        return fail (43);
    }

    if (const int failure = verify_type_name_and_result (); failure != 0)
        return failure;
    if (const int failure = verify_connection_option_validation (context); failure != 0)
        return failure;
    if (const int failure = verify_arrival_count (); failure != 0)
        return failure;
    if (const int failure = verify_subscription_lifetime (connector); failure != 0)
        return failure;
    if (const int failure = verify_typed_injection (); failure != 0)
        return failure;
    if (const int failure = verify_unlocked_receive_predicate (runtime); failure != 0)
        return failure;
    if (const int failure = verify_actor_packet_dispatch (); failure != 0)
        return failure;
    if (const int failure = verify_reconnect_jitter (); failure != 0)
        return failure;
    return 0;
}

int verify_reconnect_jitter ()
{
    /* stream-connector §6: the wait between attempts lands between 50% and 100%
   * of the base delay. */
    {
        const auto base = std::chrono::milliseconds (400);
        bool below_base_seen = false;
        for (int index = 0; index < 200; ++index) {
            const auto delay = zlink::stream_connector::detail::jittered_delay (base);
            if (delay < base / 2 || delay > base) {
                return fail (248);
            }
            if (delay < base) {
                below_base_seen = true;
            }
        }
        if (!below_base_seen) {
            return fail (249);
        }
    }

    return 0;
}
} // namespace stream_connector_tests

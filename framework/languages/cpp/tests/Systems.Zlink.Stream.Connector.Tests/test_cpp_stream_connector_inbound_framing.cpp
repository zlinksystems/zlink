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
#ifdef ZLINK_STREAM_CONNECTOR_TEST_WITH_OPENSSL
#include <boost/asio/ssl.hpp>
#endif
#include <boost/asio/write.hpp>
#include <boost/beast/core/buffers_to_string.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/websocket.hpp>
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
#include "../support/cpp_source_root.hpp"
#include "../support/stream_connector_cases.hpp"

#include "../support/stream_connector_wire_frames.hpp"
#include "../support/stream_connector_typed_messages.hpp"
#include "../support/stream_connector_scripted_transport.hpp"
#include "../support/stream_connector_callback_sync.hpp"
#include "../support/stream_connector_failure.hpp"

using namespace stream_connector_fixture;

namespace
{
zlink::message_t make_frame_prefix (std::size_t header_size, std::size_t payload_size)
{
    auto prefix =
      zlink::stream_connector::detail::frame_codec_t::encode_prefix (header_size, payload_size);
    return zlink::message_t::from (std::string (prefix.value ().begin (), prefix.value ().end ()));
}
} // namespace

using zlink::stream_connector::codec_t;
using zlink::stream_connector::header_flags_t;
using zlink::stream_connector::message_kind_t;
using zlink::stream_connector::detail::header_codec_t;
using zlink::stream_connector::detail::stream_header_t;

namespace stream_connector_tests
{
int verify_inbound_framing ()
{
    // stream-connector §4.7: retain an incomplete frame after a multi-frame read.
    for (const bool split_payload : {false, true}) {
        using namespace zlink::stream_connector;
        connector_options_t options;
        options.dispatch_mode = dispatch_mode_t::manual;
        options.heartbeat.enabled = false;
        options.reconnect.enabled = false;
        auto connector = connector_factory_t::create (options);
        auto state = std::static_pointer_cast<detail::connector_state_t> (
          connector_internal_handle (connector));
        auto connection = std::make_shared<fed_read_connection_t> ();
        state->connection = connection;
        detail::change_state (state, connection_state_t::connected);
        detail::start_read_loop (state);
        const auto first =
          make_server_frame (message_kind_t::send, 0, "batch", "first").to_string ();
        const auto second =
          make_server_frame (message_kind_t::send, 0, "batch", "second").to_string ();
        const auto third =
          make_server_frame (message_kind_t::send, 0, "batch", "third").to_string ();
        const auto split = split_payload ? third.size () - 2 : std::size_t{3};
        connection->feed (zlink::message_t::from (first + second + third.substr (0, split)));
        if (!eventually ([&] {
                std::lock_guard lock (state->transport_mutex);
                return state->dispatch_queue.size () == 2;
            })) {
            (void) connector.close ();
            return fail (408);
        }
        bool retained;
        {
            std::lock_guard lock (state->transport_mutex);
            retained = std::string (state->inbound_buffer.begin (), state->inbound_buffer.end ())
                       == third.substr (0, split);
        }
        connection->feed (zlink::message_t::from (third.substr (split)));
        const bool completed = eventually ([&] {
            std::lock_guard lock (state->transport_mutex);
            return state->dispatch_queue.size () == 3;
        });
        bool ordered = false;
        if (completed) {
            std::lock_guard lock (state->transport_mutex);
            ordered = state->inbound_buffer.empty ()
                      && as_string (state->dispatch_queue[0].packet.payload) == "first"
                      && as_string (state->dispatch_queue[1].packet.payload) == "second"
                      && as_string (state->dispatch_queue[2].packet.payload) == "third";
        }
        (void) connector.close ();
        if (!retained || !completed || !ordered)
            return fail (409);
    }
    /* stream-connector §4.5: 진단 바이트는 엄격한 UTF-8이다.
     * 잘못된 서버 제어 프레임의 결과를 공개 연결 종료 이벤트로 관찰한다. */
    for (const auto &[diagnostic, valid] :
         std::vector<std::pair<std::string, bool>>{{"valid", true},
                                                   {std::string ("\xed\x9f\xbf", 3), true},
                                                   {std::string ("\xee\x80\x80", 3), true},
                                                   {std::string ("\xf4\x8f\xbf\xbf", 4), true},
                                                   {std::string ("\xe0\x80\x80", 3), false},
                                                   {std::string ("\xed\xa0\x80", 3), false},
                                                   {std::string ("\xf4\x90\x80\x80", 4), false}}) {
        boost::asio::io_context closing_io;
        boost::asio::ip::tcp::acceptor closing_acceptor (
          closing_io, {boost::asio::ip::make_address ("127.0.0.1"), 0});
        callback_latch_t connected;
        callback_latch_t release_server;
        callback_latch_t disconnected;
        joining_thread_t closing_server ([&] {
            boost::asio::ip::tcp::socket accepted (closing_acceptor.get_executor ());
            closing_acceptor.accept (accepted);
            if (connected.wait_for (std::chrono::seconds (5))) {
                std::string payload;
                payload.push_back (1);
                payload.push_back (
                  static_cast<char> (zlink::stream_connector::close_reason_t::server_drain));
                payload.push_back (0);
                payload.push_back (static_cast<char> (diagnostic.size ()));
                payload += diagnostic;
                const auto frame = make_server_frame (
                  zlink::stream_connector::message_kind_t::control, 0, "session-closing", payload);
                boost::system::error_code write_error;
                boost::asio::write (accepted, boost::asio::buffer (frame.to_string ()),
                                    write_error);
                accepted.shutdown (boost::asio::ip::tcp::socket::shutdown_both, write_error);
                accepted.close (write_error);
            }
            (void) release_server.wait_for (std::chrono::seconds (5));
        });
        zlink::stream_connector::connector_options_t options;
        options.endpoint =
          "tcp://127.0.0.1:" + std::to_string (closing_acceptor.local_endpoint ().port ());
        options.heartbeat.enabled = false;
        options.reconnect.enabled = false;
        options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
        auto connector = zlink::stream_connector::connector_factory_t::create (options);
        std::optional<zlink::stream_connector::close_reason_t> observed_reason;
        auto subscription = connector.on_disconnected ([&] (auto reason) {
            observed_reason = reason;
            disconnected.signal ();
        });
        const bool did_connect = static_cast<bool> (connector.connect ());
        connected.signal ();
        const bool did_disconnect = did_connect && disconnected.wait_for (std::chrono::seconds (5));
        release_server.signal ();
        closing_server.join ();
        // §7: close does not wait for callbacks; end this observation before cleanup.
        subscription.unsubscribe ();
        (void) connector.close ();
        const auto expected = valid ? zlink::stream_connector::close_reason_t::server_drain
                                    : zlink::stream_connector::close_reason_t::protocol_error;
        if (!did_disconnect || observed_reason != expected) {
            std::cerr << "session-closing UTF-8 " << (valid ? "valid" : "invalid")
                      << " diagnostic check failed\n";
            return fail (407);
        }
    }

    using zlink::stream_connector::codec_t;
    using zlink::stream_connector::header_flags_t;
    using zlink::stream_connector::message_kind_t;
    using zlink::stream_connector::detail::header_codec_t;
    using zlink::stream_connector::detail::stream_header_t;

    return 0;
}

int verify_read_terminal_order ()
{
    {
        auto state = std::make_shared<zlink::stream_connector::detail::connector_state_t> (
          zlink::stream_connector::connector_options_t{});
        std::optional<zlink::stream_connector::error_code_t> callback_error;
        state->packet_handlers["throwing.handler"].push_back (
          {1, [] (const zlink::stream_connector::detail::dispatch_envelope_t &) {
               throw std::runtime_error ("handler failed");
           }});
        state->error_handlers.push_back ({2, [&] (const zlink::stream_connector::error_t &error) {
                                              callback_error = error.code;
                                          }});
        const zlink::stream_connector::detail::dispatch_envelope_t envelope{
          zlink::stream_connector::packet_t{.name = "throwing.handler"}, std::nullopt};
        auto selected = zlink::stream_connector::detail::select_packet_handlers (*state, envelope);
        zlink::stream_connector::detail::dispatch_packet (*state, envelope, selected);
        (void) zlink::stream_connector::detail::dispatch_pending (state);
        if (callback_error != zlink::stream_connector::error_code_t::user_callback_failed) {
            return fail (319);
        }
    }

    {
        /* A read that returns bytes together with EOF delivers the frame
     * those bytes complete before the connection ends. */
        auto frame = make_server_frame (zlink::stream_connector::message_kind_t::send, 0,
                                        "server.before.eof", "packet")
                       .to_string ();
        auto connection = std::make_shared<scripted_read_connection_t> (
          std::vector<std::uint8_t> (frame.begin (), frame.end ()), true);
        zlink::stream_connector::connector_options_t eof_options;
        eof_options.reconnect.enabled = false;
        auto state =
          std::make_shared<zlink::stream_connector::detail::connector_state_t> (eof_options);
        state->connection = connection;
        state->state = zlink::stream_connector::connection_state_t::connected;
        zlink::stream_connector::detail::start_read_loop (state);
        bool delivered_before_end = false;
        {
            std::lock_guard<std::mutex> lock (state->transport_mutex);
            delivered_before_end =
              state->dispatch_queue.size () == 1
              && state->dispatch_queue.front ().packet.name == "server.before.eof"
              && state->state != zlink::stream_connector::connection_state_t::connected;
        }
        if (!delivered_before_end) {
            return fail (318);
        }
    }

    /* stream-connector §5.2: request_seq correlation decides every terminal.
   * A matched Response completes its request, an unmatched one is
   * discarded, and neither becomes a push - also while a Manual pump,
   * receive or wait is running. Only the read pump reads the socket. */
    {
        using zlink::stream_connector::detail::connector_state_t;
        const auto terminal_text =
          make_server_frame (zlink::stream_connector::message_kind_t::response, 7, "", "matched")
            .to_string ()
          + make_server_frame (zlink::stream_connector::message_kind_t::response, 998, "", "late")
              .to_string ();
        const std::vector<std::uint8_t> terminal_bytes (terminal_text.begin (),
                                                        terminal_text.end ());
        int pushed_paths = 0;
        for (const int path : {0, 2}) {
            auto state =
              std::make_shared<connector_state_t> (zlink::stream_connector::connector_options_t{});
            auto connection = std::make_shared<scripted_read_connection_t> (terminal_bytes, false);
            state->connection = connection;
            state->state = zlink::stream_connector::connection_state_t::connected;
            bool request_completed = false;
            bool request_succeeded = false;
            state->pending_requests.emplace (
              7, zlink::stream_connector::detail::pending_request_t{
                   .write_id = 7,
                   .packet = {.name = "terminal.request"},
                   .callback =
                     [&] (zlink::stream_connector::result_t<
                          zlink::stream_connector::detail::request_reply_t> result) {
                         request_completed = true;
                         request_succeeded = static_cast<bool> (result);
                     },
                   .deliver_direct = true,
                   .attempt_seq = 7});
            bool pushed = false;
            state->packet_handlers[""].push_back (
              {1, [&] (const zlink::stream_connector::detail::dispatch_envelope_t &) {
                   pushed = true;
               }});
            if (path == 0) {
                (void) zlink::stream_connector::detail::dispatch_pending (state);
            } else {
                pushed = pushed
                         || static_cast<bool> (zlink::stream_connector::detail::wait_for_packet (
                           state, "", {}, std::chrono::milliseconds (20)));
            }
            {
                std::lock_guard<std::mutex> lock (state->transport_mutex);
                pushed = pushed || !state->dispatch_queue.empty ();
            }
            if (pushed) {
                connection->shutdown_and_close ();
                pushed_paths |= 1 << path;
                continue;
            }
            zlink::stream_connector::detail::start_read_loop (state);
            bool queue_empty = false;
            {
                std::lock_guard<std::mutex> lock (state->transport_mutex);
                queue_empty = state->dispatch_queue.empty ();
            }
            connection->shutdown_and_close ();
            if (!request_completed || !request_succeeded || !queue_empty) {
                return fail (333);
            }
        }
        if (pushed_paths != 0) {
            return fail (340 + pushed_paths);
        }
    }

    return 0;
}

int verify_protocol_close ()
{
    /* stream-connector §9 (spec D): a frame or header the connector cannot
   * decode ends the connection with the
   * close reason ProtocolError; a transport read failure leaves
   * TransportError. */
    for (int ending = 0; ending < 2; ++ending) {
        zlink::stream_connector::connector_options_t ending_options;
        ending_options.reconnect.enabled = false;
        ending_options.heartbeat.enabled = false;
        auto ending_connector =
          zlink::stream_connector::connector_factory_t::create (ending_options);
        auto state = std::static_pointer_cast<zlink::stream_connector::detail::connector_state_t> (
          connector_internal_handle (ending_connector));
        auto connection = std::make_shared<fed_read_connection_t> ();
        state->connection = connection;
        zlink::stream_connector::detail::change_state (
          state, zlink::stream_connector::connection_state_t::connected);
        zlink::stream_connector::detail::start_read_loop (state);
        /* Spec F: operations the ending fails see Disconnected whatever the cause.
     */
        std::optional<zlink::stream_connector::error_code_t> ending_request_code;
        zlink::stream_connector::detail::submit_request_async (
          state,
          zlink::stream_connector::packet_t{.name = "ending.request", .payload = as_bytes ("q")},
          std::chrono::seconds (5),
          [&] (zlink::stream_connector::result_t<zlink::stream_connector::detail::request_reply_t>
                 result) { ending_request_code = result.error_code (); },
          /*deliver_direct=*/true);
        std::promise<std::optional<zlink::stream_connector::error_code_t>> ending_wait_code;
        auto ending_wait_future = ending_wait_code.get_future ();
        zlink::stream_connector::detail::submit_wait_async (
          state, "ending.wait", {}, std::chrono::seconds (5),
          [&] (zlink::stream_connector::result_t<zlink::stream_connector::packet_t> result) {
              ending_wait_code.set_value (result.error_code ());
          });
        auto expected = zlink::stream_connector::close_reason_t::protocol_error;
        if (ending == 0) {
            connection->feed (zlink::message_t::from (make_frame_prefix (3, 0).to_string ()
                                                      + std::string ("\xff\xff\xff")));
        } else {
            connection->end ();
            expected = zlink::stream_connector::close_reason_t::transport_error;
        }
        const auto ended = ending_connector.state ();
        const auto reason = ending_connector.close_reason ();
        const bool wait_settled =
          ending_wait_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready;
        (void) ending_connector.close ();
        if (ended != zlink::stream_connector::connection_state_t::disconnected
            || reason != expected) {
            return fail (375);
        }
        if (ending_request_code != zlink::stream_connector::error_code_t::disconnected
            || !wait_settled
            || ending_wait_future.get () != zlink::stream_connector::error_code_t::disconnected) {
            return fail (379);
        }
    }

    return 0;
}

static int verify_large_payload_round_trip_for (zlink::stream_connector::transport_t transport,
                                                std::string_view scheme,
                                                std::string_view path = {})
{
    namespace asio = boost::asio;
    namespace beast = boost::beast;
    namespace sc = zlink::stream_connector;
    using asio::ip::tcp;

    asio::io_context io;
    tcp::acceptor acceptor (io, {asio::ip::address_v4::loopback (), 0});
    const auto endpoint = std::string (scheme)
                          + "://127.0.0.1:" + std::to_string (acceptor.local_endpoint ().port ())
                          + std::string (path);
    callback_latch_t release_server;
    joining_thread_t server ([&] {
        tcp::socket socket (io);
        boost::system::error_code error;
        acceptor.accept (socket, error);
        if (error) {
            return;
        }
        const auto echo_stream = [&error] (auto &stream) {
            std::array<std::uint8_t, 4096> bytes;
            while (!error) {
                const auto count = stream.read_some (asio::buffer (bytes), error);
                if (!error) {
                    asio::write (stream, asio::buffer (bytes.data (), count), error);
                }
            }
        };
        if (transport == sc::transport_t::tcp) {
            echo_stream (socket);
            return;
        }
#ifdef ZLINK_STREAM_CONNECTOR_TEST_WITH_OPENSSL
        if (transport == sc::transport_t::tls) {
            asio::ssl::context context (asio::ssl::context::tls_server);
            context.use_certificate_chain_file (zlink::framework::test::tls_certificate_file ());
            context.use_private_key_file (zlink::framework::test::tls_private_key_file (),
                                          asio::ssl::context::pem);
            asio::ssl::stream<tcp::socket> stream (std::move (socket), context);
            stream.handshake (asio::ssl::stream_base::server, error);
            echo_stream (stream);
            return;
        }
#endif
        beast::websocket::stream<tcp::socket> websocket (std::move (socket));
        websocket.accept (error);
        websocket.binary (true);
        for (int i = 0; i < 2 && !error; ++i) {
            beast::flat_buffer buffer;
            websocket.read (buffer, error);
            if (!error) {
                websocket.write (buffer.data (), error);
            }
        }
        if (!error) {
            (void) release_server.wait_for (std::chrono::seconds (5));
        }
    });

    sc::connector_options_t options;
    options.endpoint = endpoint;
    options.transport = transport;
    options.compression = sc::compression_t::lz4;
    options.skip_server_certificate_validation = transport == sc::transport_t::tls;
    options.heartbeat.enabled = false;
    options.reconnect.enabled = false;
    auto connector = sc::connector_factory_t::create (options);
    if (!connector.connect ()) {
        return fail (70);
    }
    const auto payload = as_bytes (std::string (256 * 1024, 'l'));
    for (const bool compressed : {false, true}) {
        constexpr auto packet_name = "large.round.trip";
        auto send = connector.send (
          sc::packet_t{.name = packet_name, .codec = sc::codec_t::raw, .payload = payload});
        if (compressed) {
            send.compress ();
        }
        send.submit ();
        const auto received = connector.wait_for (packet_name, std::chrono::seconds (5));
        if (!received || received.value ().compressed != compressed
            || received.value ().payload != payload) {
            std::cerr << scheme << " 256 KiB round trip failed (LZ4: " << compressed << ")\n";
            (void) connector.close ();
            release_server.signal ();
            return fail (compressed ? 74 : 72);
        }
    }
    (void) connector.close ();
    release_server.signal ();
    return 0;
}

int verify_large_payload_round_trip ()
{
    using zlink::stream_connector::transport_t;
    if (const int failure =
          verify_large_payload_round_trip_for (transport_t::websocket, "ws", "/stream");
        failure != 0)
        return failure;
    if (const int failure = verify_large_payload_round_trip_for (transport_t::tcp, "tcp");
        failure != 0)
        return failure;
#ifdef ZLINK_STREAM_CONNECTOR_TEST_WITH_OPENSSL
    return verify_large_payload_round_trip_for (transport_t::tls, "tls");
#else
    return 0;
#endif
}
} // namespace stream_connector_tests

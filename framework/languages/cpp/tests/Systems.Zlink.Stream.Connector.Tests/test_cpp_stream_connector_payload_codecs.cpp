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
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <nlohmann/json.hpp>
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

#include "../support/stream_connector_wire_frames.hpp"
#include "../support/stream_connector_typed_messages.hpp"
#include "../support/stream_connector_compression_fixture.hpp"
#include "../support/stream_connector_scripted_transport.hpp"
#include "../support/stream_connector_callback_sync.hpp"
#include "../support/stream_connector_failure.hpp"

using namespace stream_connector_fixture;

namespace
{
class counting_compression_codec_t final : public zlink::stream_connector::compression_codec_t
{
  public:
    mutable std::atomic_int decompressions{0};

    std::vector<std::uint8_t> compress (const std::vector<std::uint8_t> &payload) const override
    {
        return payload;
    }

    std::vector<std::uint8_t> decompress (const std::vector<std::uint8_t> &payload) const override
    {
        ++decompressions;
        return payload;
    }
};

} // namespace

namespace stream_connector_tests
{
int verify_encode_failure ()
{
    /* §9.2: encode failures retain their code on send and request surfaces. */
    {
        using namespace zlink::stream_connector;
        connector_t connector;
        int errors = 0;
        auto subscription =
          connector.on_error ([&] (const zlink::stream_connector::error_t &error) {
              if (error.code == error_code_t::send_failed)
                  ++errors;
          });
        connector.send (failed_protobuf_t{}).submit ();
        auto result = connector.request (failed_protobuf_t{}).submit<failed_protobuf_t> ();
        int callbacks = 0;
        connector.request (failed_protobuf_t{})
          .submit<failed_protobuf_t> ([&] (result_t<failed_protobuf_t> value) {
              if (!value && value.error_code () == error_code_t::send_failed)
                  ++callbacks;
          });
        (void) connector.dispatch ();
        (void) connector.dispatch ();
        if (result || result.error_code () != error_code_t::send_failed || errors != 1
            || callbacks != 1)
            return fail (323);
        connector.close ();
    }

    return 0;
}

int verify_metadata_compression_and_framing ()
{
    {
        zlink::stream_connector::detail::metadata_codec_t metadata_codec;
        zlink::stream_connector::metadata_t metadata;
        metadata.with ("trace", "abc");
        auto encoded_metadata = metadata_codec.encode (metadata);
        auto decoded_metadata =
          encoded_metadata
            ? metadata_codec.decode (encoded_metadata.value ())
            : zlink::stream_connector::result_t<zlink::stream_connector::metadata_t>::failure (
                zlink::stream_connector::error_code_t::validation_failed, "metadata encode failed");
        const auto empty_value_metadata = metadata_codec.decode ({1, 1, 'k', 0, 0});
        if (!decoded_metadata || decoded_metadata.value ().values.at ("trace") != "abc"
            || !empty_value_metadata || empty_value_metadata.value ().values.at ("k") != ""
            || metadata_codec.decode ({}).error_code ()
                 != zlink::stream_connector::error_code_t::frame_decode_failed
            || metadata_codec.decode ({1}).error_code ()
                 != zlink::stream_connector::error_code_t::frame_decode_failed
            || metadata_codec.decode ({1, 0}).error_code ()
                 != zlink::stream_connector::error_code_t::frame_decode_failed
            || metadata_codec.decode ({1, 1, 'k'}).error_code ()
                 != zlink::stream_connector::error_code_t::frame_decode_failed
            || metadata_codec.decode ({1, 1, 'k', 0, 1, 'v', 1}).error_code ()
                 != zlink::stream_connector::error_code_t::frame_decode_failed) {
            return fail (70);
        }
        zlink::stream_connector::metadata_t invalid_metadata;
        invalid_metadata.with ("", "value");
        if (metadata_codec.encode (invalid_metadata).error_code ()
            != zlink::stream_connector::error_code_t::validation_failed) {
            return fail (71);
        }
        zlink::stream_connector::metadata_t too_large_metadata;
        too_large_metadata.with ("key", std::string (65536, 'v'));
        if (metadata_codec.encode (too_large_metadata).error_code ()
            != zlink::stream_connector::error_code_t::validation_failed) {
            return fail (260);
        }
        zlink::stream_connector::metadata_t boundary_metadata;
        boundary_metadata.with ("k", std::string (1019, 'v'));
        zlink::stream_connector::metadata_t over_limit_metadata;
        over_limit_metadata.with ("k", std::string (1020, 'v'));
        if (!metadata_codec.encode (boundary_metadata)
            || metadata_codec.encode (over_limit_metadata).error_code ()
                 != zlink::stream_connector::error_code_t::validation_failed) {
            return fail (176);
        }
    }

    {
        if (zlink::stream_connector::detail::frame_codec_t::encode_prefix (
              static_cast<std::size_t> (std::numeric_limits<std::uint16_t>::max ()) + 1, 0)
                .error_code ()
            != zlink::stream_connector::error_code_t::validation_failed) {
            return fail (73);
        }
        if constexpr (sizeof (std::size_t) > sizeof (std::uint32_t)) {
            if (zlink::stream_connector::detail::frame_codec_t::encode_prefix (
                  0, static_cast<std::size_t> (std::numeric_limits<std::uint32_t>::max ()) + 1)
                    .error_code ()
                != zlink::stream_connector::error_code_t::validation_failed) {
                return fail (73);
            }
        }
    }

    {
        const auto lz4 = zlink::stream_connector::lz4_compression_codec ();
        if (!lz4) {
            return fail (19);
        }
        const auto source =
          as_bytes (std::string ("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"));
        const auto compressed = lz4->compress (source);
        const auto restored = lz4->decompress (compressed);
        if (restored != source || compressed == source) {
            return fail (20);
        }
    }

    {
        zlink::stream_connector::detail::header_codec_t header_codec;
        zlink::stream_connector::detail::stream_header_t header;
        header.kind = zlink::stream_connector::message_kind_t::request;
        header.codec = zlink::stream_connector::codec_t::json;
        header.request_seq = 42;
        header.name = "profile.get";
        header.metadata.with ("traceId", "abc");
        auto encoded = header_codec.encode (header);
        if (!encoded) {
            return fail (21);
        }
        auto decoded = header_codec.decode (encoded.value ());
        if (!decoded || decoded.value ().kind != zlink::stream_connector::message_kind_t::request
            || decoded.value ().codec != zlink::stream_connector::codec_t::json
            || decoded.value ().request_seq.value_or (0) != 42
            || decoded.value ().name != "profile.get"
            || decoded.value ().metadata.values.at ("traceId") != "abc") {
            return fail (22);
        }
        const std::vector<std::uint8_t> invalid_flag{1, 1, 0x80, 1,
                                                     static_cast<std::uint8_t> ('x')};
        if (header_codec.decode (invalid_flag).error_code ()
            != zlink::stream_connector::error_code_t::frame_decode_failed) {
            return fail (23);
        }
        zlink::stream_connector::detail::stream_header_t control;
        control.kind = zlink::stream_connector::message_kind_t::control;
        control.codec = zlink::stream_connector::codec_t::raw;
        control.name = "$zlink.heartbeat.ping";
        if (!header_codec.encode (control)) {
            return fail (24);
        }
        control.codec = zlink::stream_connector::codec_t::json;
        if (header_codec.encode (control)
            || header_codec.encode (control).error_code ()
                 != zlink::stream_connector::error_code_t::frame_decode_failed) {
            return fail (25);
        }
        zlink::stream_connector::detail::stream_header_t application_name;
        application_name.kind = zlink::stream_connector::message_kind_t::send;
        application_name.codec = zlink::stream_connector::codec_t::raw;
        application_name.name = "$application.event";
        if (!header_codec.encode (application_name)) {
            return fail (177);
        }
        application_name.name = "$zlink.private";
        if (header_codec.encode (application_name).error_code ()
            != zlink::stream_connector::error_code_t::frame_decode_failed) {
            return fail (178);
        }
        auto frame = zlink::stream_connector::detail::frame_codec_t::encode (
          encoded.value (), std::vector<std::uint8_t>{'o', 'k'});
        if (!frame || frame.value ().size () != encoded.value ().size () + 8
            || frame.value ()[0] != 0 || frame.value ()[1] != encoded.value ().size ()
            || frame.value ()[2] != 0 || frame.value ()[3] != 0 || frame.value ()[4] != 0
            || frame.value ()[5] != 2) {
            return fail (26);
        }
    }

    return 0;
}

int verify_automatic_codec (
  zlink::context_t &context,
  const zlink::stream_connector::connector_options_t &options,
  zlink::stream_connector::connector_t &connector,
  zlink::stream_connector::detail::connector_runtime_t &runtime,
  zlink::stream_connector::result_t<stream_connector_fixture::login_reply_t> &request,
  zlink::stream_connector::connector_t &immediate)
{
    zlink::stream_socket_t auto_server (context);
    auto_server.options ().recv_mode (zlink::stream_recv_mode_t::raw);
    auto_server.options ().notify (false);
    auto_server.bind ("tcp://127.0.0.1:0");
    const auto auto_endpoint = auto_server.options ().last_endpoint ();
    std::atomic_bool auto_json_seen{false};
    joining_thread_t auto_server_thread ([&auto_server, &auto_json_seen] {
        zlink::received_t inbound;
        if (auto_server.recv (inbound) != 0) {
            return;
        }
        std::string buffer =
          inbound.parts ().empty () ? std::string{} : inbound.parts ()[0].to_string ();
        if (auto frame = try_read_server_frame (buffer)) {
            auto_json_seen =
              frame->header.kind == zlink::stream_connector::message_kind_t::send
              && frame->header.codec == zlink::stream_connector::codec_t::json
              && frame->header.name == auto_payload_t::packet_name
              && nlohmann::json::parse (frame->payload).at ("text").get<std::string> () == "auto";
        }
        inbound.close ();
    });

    zlink::stream_connector::connector_options_t auto_options;
    auto_options.endpoint = auto_endpoint;
    auto_options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::manual;
    auto auto_connector = zlink::stream_connector::connector_factory_t::create (auto_options);
    if (!auto_connector.connect ()) {
        return fail (30);
    }
    auto_connector.send (auto_payload_t{"auto"}).submit ();
    auto_server_thread.join ();
    if (!auto_json_seen) {
        return fail (32);
    }

    int auto_dispatch_count = 0;
    auto auto_codec_subscription = zlink::stream_connector::codecs::on<auto_payload_t> (
      auto_connector, [&] (const auto_payload_t &payload) {
          if (payload.text == "callback") {
              ++auto_dispatch_count;
          }
      });
    zlink::stream_connector::detail::connector_runtime_t::from (auto_connector)
      .receive_packet (
        zlink::stream_connector::packet_t{auto_payload_t::packet_name,
                                          {},
                                          zlink::stream_connector::codec_t::json,
                                          false,
                                          to_stream_payload (auto_payload_t{"callback"})});
    if (auto_connector.received_count<auto_payload_t> () != 1
        || auto_connector.received_count<auto_payload_t> ()
             != auto_connector.received_count (auto_payload_t::packet_name)) {
        return fail (285);
    }
    if (auto_connector.pending_dispatch_count () != 1 || auto_dispatch_count != 0) {
        return fail (33);
    }
    if (!auto_connector.dispatch () || auto_dispatch_count != 1
        || auto_connector.pending_dispatch_count () != 0) {
        return fail (34);
    }
    zlink::stream_connector::detail::connector_runtime_t::from (auto_connector)
      .receive_packet (
        zlink::stream_connector::packet_t{auto_payload_t::packet_name,
                                          {},
                                          zlink::stream_connector::codec_t::json,
                                          false,
                                          to_stream_payload (auto_payload_t{"typed-wait"})});
    auto auto_typed_wait = auto_connector.wait_for<auto_payload_t> ().submit ();
    if (!auto_typed_wait || auto_typed_wait.value ().payload.text != "typed-wait") {
        return fail (78);
    }
    zlink::stream_connector::detail::connector_runtime_t::from (auto_connector)
      .receive_packet (zlink::stream_connector::packet_t{
        auto_payload_t::packet_name,
        {},
        zlink::stream_connector::codec_t::json,
        false,
        to_stream_payload (auto_payload_t{"typed-filter-skipped"})});
    zlink::stream_connector::detail::connector_runtime_t::from (auto_connector)
      .receive_packet (
        zlink::stream_connector::packet_t{auto_payload_t::packet_name,
                                          {},
                                          zlink::stream_connector::codec_t::json,
                                          false,
                                          to_stream_payload (auto_payload_t{"typed-filtered"})});
    auto auto_filtered_wait =
      auto_connector.wait_for<auto_payload_t> ()
        .where ([] (const zlink::stream_connector::message_t<auto_payload_t> &message) {
            return message.payload.text == "typed-filtered";
        })
        .submit ();
    if (!auto_filtered_wait || auto_filtered_wait.value ().payload.text != "typed-filtered") {
        return fail (79);
    }
    zlink::stream_connector::detail::connector_runtime_t::from (auto_connector)
      .receive_packet (zlink::stream_connector::packet_t{
        auto_payload_t::packet_name,
        {},
        zlink::stream_connector::codec_t::json,
        false,
        to_stream_payload (auto_payload_t{"member-filter-skipped"})});
    zlink::stream_connector::detail::connector_runtime_t::from (auto_connector)
      .receive_packet (
        zlink::stream_connector::packet_t{auto_payload_t::packet_name,
                                          {},
                                          zlink::stream_connector::codec_t::json,
                                          false,
                                          to_stream_payload (auto_payload_t{"member-filtered"})});
    auto auto_member_filtered_wait =
      auto_connector.wait_for<auto_payload_t> ()
        .where (&auto_payload_t::text, std::string ("member-filtered"))
        .submit ();
    if (!auto_member_filtered_wait
        || auto_member_filtered_wait.value ().payload.text != "member-filtered") {
        return fail (107);
    }
    auto_connector.close ();

    return verify_request_error_and_close (context, options, connector, runtime, request,
                                           immediate);
}

int verify_inbound_decompression (const zlink::stream_connector::connector_options_t &options,
                                  zlink::stream_connector::connector_t &connector)
{
    /* §5.2: a response without a pending request is discarded before its
     * compressed payload reaches the codec. A later packet confirms that the
     * read pump has passed the response. */
    {
        auto codec = std::make_shared<counting_compression_codec_t> ();
        zlink::stream_connector::connector_options_t options;
        options.compression = zlink::stream_connector::compression_t::lz4;
        options.compression_codec = codec;
        options.reconnect.enabled = false;
        options.heartbeat.enabled = false;
        auto connector = zlink::stream_connector::connector_factory_t::create (options);
        auto state = std::static_pointer_cast<zlink::stream_connector::detail::connector_state_t> (
          connector_internal_handle (connector));
        auto connection = std::make_shared<fed_read_connection_t> ();
        state->connection = connection;
        zlink::stream_connector::detail::change_state (
          state, zlink::stream_connector::connection_state_t::connected);
        zlink::stream_connector::detail::start_read_loop (state);
        connection->feed (make_server_frame (zlink::stream_connector::message_kind_t::response,
                                             918273, "", "unused", true));
        connection->feed (make_server_frame (zlink::stream_connector::message_kind_t::send, 0,
                                             "after.unmatched", "ready"));
        auto next = connector.wait_for ("after.unmatched", std::chrono::seconds (5));
        (void) connector.close ();
        if (!next || codec->decompressions != 0) {
            return fail (406);
        }
    }

    return 0;
}

int verify_decompression_failure ()
{
    /* stream-connector §9: a payload that fails to decompress fails only its
   * packet - the pending request it answers, or the error handler for a push -
   * and the connection stays. */
    for (const bool wrong_lz4_size : {false, true}) {
        namespace sc = zlink::stream_connector;
        zlink::stream_connector::connector_options_t broken_options;
        broken_options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
        broken_options.reconnect.enabled = false;
        broken_options.heartbeat.enabled = false;
        broken_options.compression = zlink::stream_connector::compression_t::lz4;
        if (!wrong_lz4_size) {
            broken_options.compression_codec =
              std::make_shared<prefix_compression_codec_t> ("other");
        }
        const std::string payload (64, 'a');
        const auto pickle = sc::lz4_compression_codec ()->compress (as_bytes (payload));
        if (wrong_lz4_size && (pickle.size () < 2 || pickle.front () != 0x40)) {
            return fail (141);
        }
        const auto make_broken_frame = [&] (sc::message_kind_t kind, std::uint64_t seq,
                                             std::string name) {
            auto frame = make_server_frame (kind, seq, std::move (name), payload, true);
            if (wrong_lz4_size) {
                // Increase the one-byte declared size difference without changing the block.
                const auto offset = frame.size () - pickle.size () + 1;
                frame.data ()[offset] = static_cast<std::byte> (pickle[1] + 1);
            }
            return frame;
        };
        auto broken_connector =
          zlink::stream_connector::connector_factory_t::create (broken_options);
        auto state = std::static_pointer_cast<zlink::stream_connector::detail::connector_state_t> (
          connector_internal_handle (broken_connector));
        std::promise<zlink::stream_connector::error_code_t> push_error;
        auto push_error_future = push_error.get_future ();
        std::atomic_bool push_error_set{false};
        auto broken_error_subscription =
          broken_connector.on_error ([&] (const zlink::stream_connector::error_t &error) {
              if (!push_error_set.exchange (true)) {
                  push_error.set_value (error.code);
              }
          });
        auto connection = std::make_shared<fed_read_connection_t> ();
        state->connection = connection;
        zlink::stream_connector::detail::change_state (
          state, zlink::stream_connector::connection_state_t::connected);
        zlink::stream_connector::detail::start_read_loop (state);
        std::promise<std::optional<sc::error_code_t>> request_error;
        auto request_error_future = request_error.get_future ();
        zlink::stream_connector::detail::submit_request_async (
          state,
          zlink::stream_connector::packet_t{.name = "broken.request", .payload = as_bytes ("q")},
          std::chrono::seconds (5),
          [&] (zlink::stream_connector::result_t<zlink::stream_connector::detail::request_reply_t>
                 result) { request_error.set_value (result.error_code ()); },
          /*deliver_direct=*/true);
        std::optional<std::uint64_t> request_seq;
        if (const auto written = connection->wait_for_written (0)) {
            std::string text (written->begin (), written->end ());
            if (const auto frame = try_read_server_frame (text)) {
                request_seq = frame->header.request_seq;
            }
        }
        if (request_seq) {
            connection->feed (
              make_broken_frame (sc::message_kind_t::response, *request_seq, ""));
        }
        connection->feed (make_broken_frame (sc::message_kind_t::send, 0, "broken.push"));
        const bool push_reported =
          push_error_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready;
        const auto still_connected = broken_connector.state ();
        connection->feed (make_server_frame (zlink::stream_connector::message_kind_t::send, 0,
                                             "after.broken", "after"));
        const auto after = broken_connector.wait_for ("after.broken", std::chrono::seconds (2));
        (void) broken_connector.close ();
        if (!request_seq
            || request_error_future.wait_for (std::chrono::seconds (0)) != std::future_status::ready
            || request_error_future.get () != sc::error_code_t::decompression_failed
            || !push_reported
            || push_error_future.get ()
                 != zlink::stream_connector::error_code_t::decompression_failed
            || still_connected != zlink::stream_connector::connection_state_t::connected
            || !after || after.value ().payload != as_bytes ("after")) {
            return fail (wrong_lz4_size ? 141 : 383);
        }
    }

    return 0;
}
} // namespace stream_connector_tests

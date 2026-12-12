/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/utils/available_processor_count.hpp"
#include <zlink/json.hpp>

#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/failure_origin_wire.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/spots/spot_route_packets.hpp"

#include "../support/reply_failure_fixture.hpp"

#include <nlohmann/json.hpp>

#include <zlink/framework/contracts/channels/call.hpp>
#include <zlink/framework/contracts/detail/call_facade.hpp>
#include <zlink/framework/contracts/errors/result.hpp>
#include <zlink/framework/contracts/monitoring/route_mesh_runtime.hpp>

#include <algorithm>
#include <chrono>
#include <atomic>
#include <condition_variable>
#include <ctime>
#include <iomanip>
#include <fstream>
#include <future>
#include <sstream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace wire_pb = ::zlink::framework::service::v1;

namespace
{

class sample_call_t : public zlink::framework::detail::call_facade_t<sample_call_t, int>
{
  public:
    explicit sample_call_t (int value) :
        call_facade_t (zlink::framework::result_t<int>::success (value))
    {
    }
};

class work_latch_t
{
  public:
    explicit work_latch_t (std::size_t remaining) : _remaining (remaining) {}

    void arrive ()
    {
        std::lock_guard lock (_mutex);
        if (_remaining != 0) {
            --_remaining;
            _changed.notify_all ();
        }
    }

    bool wait_for (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, timeout, [&] { return _remaining == 0; });
    }

    bool wait_until_at_most (std::size_t remaining, std::chrono::steady_clock::time_point deadline)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_until (lock, deadline, [&] { return _remaining <= remaining; });
    }

  private:
    std::mutex _mutex;
    std::condition_variable _changed;
    std::size_t _remaining;
};

struct envelope_payload_t
{
    int value{};
};
}

template <> struct zlink::json::dto_traits<envelope_payload_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &envelope_payload_t::value)};
};

namespace
{

} // namespace

int main ()
{
    zlink::framework::completion_owner_t completion_owner;
    // This test drives runtime parts without a host.
    zlink::framework::runtime::install_host_context_hooks ();
    {
        namespace msg = zlink::framework::runtime::messaging;
        const auto timeout = std::chrono::hours (27);
        const auto format = [&] (std::chrono::system_clock::time_point now) {
            const auto seconds = std::chrono::time_point_cast<std::chrono::seconds> (now + timeout);
            const auto time = std::chrono::system_clock::to_time_t (seconds);
            std::tm tm{};
#if defined(_WIN32)
            gmtime_s (&tm, &time);
#else
            gmtime_r (&time, &tm);
#endif
            std::ostringstream output;
            output << std::put_time (&tm, "%Y-%m-%dT%H:%M:%SZ");
            return output.str ();
        };
        const auto before = format (std::chrono::system_clock::now ());
        const auto header = msg::client_call_codec_t{}.create_envelope (
          msg::message_kind_t::request, "channel", "message", timeout);
        const auto after = format (std::chrono::system_clock::now ());
        if (!header.deadline || std::string_view (*header.deadline) < before
            || std::string_view (*header.deadline) > after)
            return 174;
        const auto no_deadline = msg::client_call_codec_t{}.create_envelope (
          msg::message_kind_t::command, "channel", "message", std::chrono::milliseconds (0));
        if (no_deadline.deadline)
            return 175;
    }
    // ChannelHeader generated protobuf preserves Framework values and rejects invalid input.
    {
        namespace msg = zlink::framework::runtime::messaging;
        msg::envelope_codec_t codec;
        msg::envelope_header_t header;
        header.kind = msg::message_kind_t::command;
        header.channel_name = "orders";
        header.message_name = "CreateOrder";
        header.content_type = "application/json";
        header.deadline = "2026-11-16T00:00:00.000Z";
        header.metadata = {{"tenant", "t-1"}, {"locale", "ko-KR"}};
        const auto encoded = codec.encode_header (header);
        const auto decoded = codec.decode_header (encoded);
        if (!decoded || decoded.value ().kind != header.kind
            || decoded.value ().channel_name != header.channel_name
            || decoded.value ().message_name != header.message_name
            || decoded.value ().content_type != header.content_type
            || decoded.value ().deadline != header.deadline
            || decoded.value ().metadata != header.metadata) {
            return 170;
        }
        for (const std::string invalid : {std::string ("\x80", 1), std::string ("a\0b", 3)}) {
            header.channel_name = invalid;
            bool rejected = false;
            try {
                (void) codec.encode_header (header);
            }
            catch (const zlink::framework::framework_exception_t &error) {
                rejected =
                  error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
            }
            if (!rejected)
                return 173;
        }
        header.channel_name = "orders";
        header.metadata = {{"", "value"}};
        bool rejected_empty_key = false;
        try {
            (void) codec.encode_header (header);
        }
        catch (const zlink::framework::framework_exception_t &error) {
            rejected_empty_key =
              error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
        }
        if (!rejected_empty_key)
            return 185;
        header.metadata.clear ();
        header.kind = static_cast<msg::message_kind_t> (9);
        bool rejected_unknown_kind = false;
        try {
            (void) codec.encode_header (header);
        }
        catch (const zlink::framework::framework_exception_t &error) {
            rejected_unknown_kind =
              error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
        }
        if (!rejected_unknown_kind)
            return 180;
    }

    {
        zlink::framework::runtime::messaging::envelope_header_t request;
        request.message_name = "ActorRequest";
        const auto moving = zlink::framework::detail::make_origin_exception (
          zlink::framework::framework_error_kind_t::unavailable,
          zlink::framework::detail::failure_origin_t::actor_transfer_in_progress,
          "wording is not part of retry classification");
        const auto header = zlink::framework::detail::channel_reply_writer_t{}.create_error_header (
          "actor", request, moving);
        const auto restored = zlink::framework::runtime::messaging::restore_failure_origin (
          header, zlink::framework::framework_exception_t (
                    zlink::framework::framework_error_kind_t::unavailable, "translated text"));
        if (zlink::framework::detail::failure_origin (restored)
            != zlink::framework::detail::failure_origin_t::actor_transfer_in_progress) {
            return 106;
        }
    }

    {
        zlink::framework::serializer_registry_t serializers;
        const auto packet_serializer =
          serializers.get<zlink::framework::detail::spot_actor_packet_route_request_t> ();
        const auto packet_wire =
          packet_serializer.serialize (zlink::framework::detail::spot_actor_packet_route_request_t{
            .payload = {0, 1, 2, 253, 254, 255}});
        const auto packet_json = nlohmann::json::parse (packet_wire.to_string ());
        if (packet_serializer.content_type () != "application/json"
            || !packet_json.at ("payload").is_string ()
            || packet_json.at ("payload").get<std::string> () != "AAEC/f7/"
            || packet_serializer.deserialize (packet_wire).payload
                 != std::vector<std::uint8_t> ({0, 1, 2, 253, 254, 255})) {
            return 154;
        }
        auto duplicate_field_wire = packet_wire.to_string ();
        duplicate_field_wire.insert (duplicate_field_wire.size () - 1, R"(,"payload":"AA==")");
        try {
            (void) packet_serializer.deserialize (
              zlink::framework::encoded_payload_t::from_string (duplicate_field_wire));
            return 158;
        }
        catch (const zlink::framework::framework_exception_t &error) {
            if (error.kind () != zlink::framework::framework_error_kind_t::protocol_error)
                return 159;
        }
        const auto actor_node = zlink::routing_id_t::from ("actor-node-b");
        const auto fenced_packet = packet_serializer.deserialize (
          packet_serializer.serialize (zlink::framework::detail::spot_actor_packet_route_request_t{
            .actor_node_rid = actor_node.to_string (),
            .actor_type = "player",
            .actor_id = "actor-1",
            .actor_generation = 7,
            .actor_node_generation = 11,
            .actor_authority_owner_generation = 13,
            .actor_owner_lease_generation = 17,
            .spot_id = "spot-b",
            .packet_name_value = "ProbeReq",
            .message_follow_hop_count = 1,
            .payload = {1}}));
        if (fenced_packet.actor_node_generation != 11
            || fenced_packet.actor_authority_owner_generation != 13
            || fenced_packet.actor_owner_lease_generation != 17
            || fenced_packet.message_follow_hop_count != 1) {
            return 156;
        }
        auto incomplete_fence = packet_json;
        incomplete_fence["messageFollowHopCount"] = 1;
        try {
            (void) packet_serializer.deserialize (
              zlink::framework::encoded_payload_t::from_string (incomplete_fence.dump ()));
            return 157;
        }
        catch (const std::exception &) {
        }
        for (const auto *invalid_payload : {"AQ=", "A===", "AB==", "AQ=A"}) {
            auto invalid_json = packet_json;
            invalid_json["payload"] = invalid_payload;
            try {
                (void) packet_serializer.deserialize (
                  zlink::framework::encoded_payload_t::from_string (invalid_json.dump ()));
                return 155;
            }
            catch (const std::exception &) {
            }
        }
        const auto &admission_serializer =
          serializers.get<zlink::framework::detail::spot_actor_admission_route_reply_t> ();
        const auto admission = admission_serializer.serialize ({true, {1, 2}});
        const auto admission_shape = nlohmann::json::parse (admission.to_string ());
        if (admission_shape.contains ("completionRootReference")
            || admission_shape.contains ("completionRootChecksum")
            || !admission_serializer.deserialize (admission).accepted)
            return 150;
        const auto serialized_commit =
          serializers.get<zlink::framework::detail::spot_actor_commit_route_request_t> ()
            .serialize (zlink::framework::detail::spot_actor_commit_route_request_t{
              .transfer_id = "transfer-root",
              .source_spot_id = "source-spot",
              .session_relocation_route = {3, 5, 8}});
        const auto commit_shape = nlohmann::json::parse (serialized_commit.to_string ());
        if (commit_shape.contains ("coreReserveMessageCount")
            || commit_shape.contains ("coreReserveByteCount")
            || commit_shape.contains ("deferCompletion") || commit_shape.contains ("completionOnly")
            || commit_shape.contains ("completionRootReference")
            || commit_shape.contains ("completionRootChecksum")) {
            return 153;
        }
        const auto commit_root =
          serializers.get<zlink::framework::detail::spot_actor_commit_route_request_t> ()
            .deserialize (serialized_commit);
        if (commit_root.source_spot_id != "source-spot"
            || commit_root.session_relocation_route != std::vector<std::uint8_t> ({3, 5, 8})) {
            return 151;
        }
        //  The handoff backlog has no record-count or stored-size bound, so a
        //  large backlog round-trips instead of being rejected.
        auto large_backlog = zlink::framework::detail::spot_actor_commit_route_request_t{};
        large_backlog.handoff_backlog.resize (2048);
        for (auto &packet : large_backlog.handoff_backlog)
            packet.packet_name_value = "handoff";
        const auto round_tripped =
          serializers.get<zlink::framework::detail::spot_actor_commit_route_request_t> ()
            .deserialize (
              serializers.get<zlink::framework::detail::spot_actor_commit_route_request_t> ()
                .serialize (large_backlog));
        if (round_tripped.handoff_backlog.size () != 2048) {
            return 152;
        }
    }
    {
        zlink::framework::serializer_registry_t serializers;
        serializers.add<envelope_payload_t> (
          [] (const envelope_payload_t &payload) {
              return zlink::framework::encoded_payload_t::from_string (
                std::to_string (payload.value));
          },
          [] (const zlink::framework::encoded_payload_t &payload) {
              return envelope_payload_t{std::stoi (payload.to_string ())};
          });

        zlink::framework::runtime::messaging::client_call_codec_t client_codec;
        const auto header = client_codec.create_envelope (
          zlink::framework::runtime::messaging::message_kind_t::request, "profile",
          "EnvelopePayload", std::chrono::milliseconds (10), std::string ("lookup"),
          std::string ("client"));
        const auto parts =
          client_codec.encode_envelope_parts (header, envelope_payload_t{42}, serializers);
        zlink::framework::runtime::messaging::envelope_codec_t envelope_codec;
        const auto decoded_header = envelope_codec.decode_header (parts);
        if (!decoded_header
            || decoded_header.value ().kind
                 != zlink::framework::runtime::messaging::message_kind_t::request
            || decoded_header.value ().channel_name != "profile"
            || decoded_header.value ().message_name != "EnvelopePayload"
            || decoded_header.value ().content_type != "application/octet-stream"
            || decoded_header.value ().correlation_id.empty () || !decoded_header.value ().deadline
            || decoded_header.value ().topic.value_or ("") != "lookup"
            || decoded_header.value ().source.value_or ("") != "client") {
            return 11;
        }
        const auto decoded_body = envelope_codec.decode_body (parts);
        if (!decoded_body
            || serializers.get<envelope_payload_t> ()
                   .deserialize (
                     zlink::framework::detail::encoded_payload_from_raw (decoded_body.value ()))
                   .value
                 != 42) {
            return 12;
        }

        zlink::framework::runtime::messaging::envelope_header_t reply_header;
        reply_header.kind = zlink::framework::runtime::messaging::message_kind_t::response;
        reply_header.channel_name = "profile";
        reply_header.message_name = "EnvelopePayload";
        reply_header.correlation_id = header.correlation_id;
        const auto reply = envelope_codec.encode_raw_body_parts (
          reply_header, zlink::message_t::from (std::string ("7")));
        const auto reply_result = client_codec.decode_envelope_reply<envelope_payload_t> (
          reply, serializers, "empty reply", "reply failed", "profile request");
        if (!reply_result || reply_result.value ().value != 7) {
            return 13;
        }

        zlink::framework::runtime::messaging::envelope_header_t error_header;
        error_header.kind = zlink::framework::runtime::messaging::message_kind_t::error;
        error_header.channel_name = "profile";
        error_header.message_name = "EnvelopePayload";
        error_header.error_code = "unavailable";
        error_header.error_message = "route is down";
        const auto error_reply = envelope_codec.encode_raw_body_parts (
          error_header, zlink::message_t::from (std::string{}));
        const auto error_result = client_codec.decode_envelope_reply<envelope_payload_t> (
          error_reply, serializers, "empty reply", "reply failed", "profile request");
        if (error_result
            || error_result.error_kind () != zlink::framework::framework_error_kind_t::unavailable
            || error_result.error () == nullptr) {
            return 14;
        }

        zlink::framework::runtime::messaging::envelope_header_t wire_error_header;
        wire_error_header.kind = zlink::framework::runtime::messaging::message_kind_t::error;
        wire_error_header.channel_name = "profile";
        wire_error_header.message_name = "MissingProfileReq";
        wire_error_header.correlation_id = "request-2";
        wire_error_header.error_code = "not_found";
        wire_error_header.error_message = "missing handler";
        const auto decoded_wire_error =
          envelope_codec.decode_header (envelope_codec.encode_header (wire_error_header));
        if (!decoded_wire_error
            || decoded_wire_error.value ().kind
                 != zlink::framework::runtime::messaging::message_kind_t::error
            || decoded_wire_error.value ().error_code != "not_found"
            || decoded_wire_error.value ().error_message != "missing handler") {
            return 54;
        }

        zlink::framework::runtime::messaging::envelope_header_t wire_response_header;
        wire_response_header.kind = zlink::framework::runtime::messaging::message_kind_t::response;
        wire_response_header.channel_name = "profile";
        wire_response_header.message_name = "ProfileReq";
        wire_response_header.correlation_id = "request-3";
        const auto decoded_wire_response =
          envelope_codec.decode_header (envelope_codec.encode_header (wire_response_header));
        if (!decoded_wire_response
            || decoded_wire_response.value ().kind
                 != zlink::framework::runtime::messaging::message_kind_t::response
            || decoded_wire_response.value ().error_code
            || decoded_wire_response.value ().error_message) {
            return 55;
        }

        zlink::framework::runtime::messaging::request_failure_mapper_t mapper;
        using zlink::framework::framework_error_kind_t;
        using zlink::framework::runtime::messaging::map_request_result_exception;
        using zlink::framework::runtime::messaging::map_submit_result_error_kind;
        using zlink::framework::runtime::messaging::map_submit_result_exception;
        if (map_submit_result_error_kind (zlink::submit_result_t::backpressured)
              != framework_error_kind_t::unavailable
            || map_submit_result_error_kind (zlink::submit_result_t::not_connected)
                 != framework_error_kind_t::unavailable
            || map_submit_result_error_kind (zlink::submit_result_t::not_found)
                 != framework_error_kind_t::not_found
            || map_submit_result_error_kind (zlink::submit_result_t::not_admitted)
                 != framework_error_kind_t::rejected
            || map_submit_result_error_kind (zlink::submit_result_t::terminated)
                 != framework_error_kind_t::shutting_down
            || map_submit_result_error_kind (zlink::submit_result_t::invalid_argument)
                 != framework_error_kind_t::invalid_operation
            || map_submit_result_error_kind (zlink::submit_result_t::invalid_state)
                 != framework_error_kind_t::invalid_operation) {
            return 25;
        }
        const auto submit_backpressured =
          map_submit_result_exception (zlink::submit_result_t::backpressured, "native submit");
        const auto submit_disconnected =
          map_submit_result_exception (zlink::submit_result_t::not_connected, "native submit");
        const auto submit_shutdown =
          map_submit_result_exception (zlink::submit_result_t::terminated, "native submit");
        const auto submit_not_found =
          map_submit_result_exception (zlink::submit_result_t::not_found, "native submit");
        if (submit_backpressured.kind () != framework_error_kind_t::unavailable
            || zlink::framework::detail::boundary_state (submit_backpressured)
                 == zlink::framework::detail::boundary_error_t::disconnected
            || std::string (submit_backpressured.what ())
                   .find ("submission capacity is unavailable")
                 == std::string::npos
            || submit_disconnected.kind () != framework_error_kind_t::unavailable
            || zlink::framework::detail::boundary_state (submit_disconnected)
                 != zlink::framework::detail::boundary_error_t::disconnected
            || submit_shutdown.kind () != framework_error_kind_t::shutting_down
            || zlink::framework::detail::boundary_state (submit_shutdown)
                 != zlink::framework::detail::boundary_error_t::shutdown
            || submit_not_found.kind () != framework_error_kind_t::not_found) {
            return 26;
        }
        const auto native_timeout =
          map_request_result_exception (zlink::request_result_t::timed_out, "native request");
        const auto native_disconnected =
          map_request_result_exception (zlink::request_result_t::not_connected, "native request");
        const auto native_shutdown =
          map_request_result_exception (zlink::request_result_t::terminated, "native request");
        const auto native_rejected =
          map_request_result_exception (zlink::request_result_t::rejected, "native request");
        const auto native_busy =
          map_request_result_exception (zlink::request_result_t::busy, "native request");
        const auto worker_queue_full = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_REJECTED,
          wire_pb::FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL, "RouteMesh request");
        const auto spot_moving = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT, wire_pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING,
          "RouteMesh request");
        const auto actor_location_stale = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT,
          wire_pb::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE, "RouteMesh request");
        const auto spot_generation_stale = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT,
          wire_pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE, "RouteMesh request");
        const auto relocation_data_lost = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
          wire_pb::FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST, "RouteMesh request");
        const auto remote_conflict = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT, wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
          "RouteMesh request");
        const auto remote_busy = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_BUSY, wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
          "RouteMesh request");
        const auto already_exists = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT,
          wire_pb::FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS, "RouteMesh request");
        const auto actor_type_mismatch = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT,
          wire_pb::FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH, "RouteMesh request");
        const auto spot_type_mismatch = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT,
          wire_pb::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH, "RouteMesh request");
        const auto session_not_bound = mapper.reply_header_exception (
          wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT,
          wire_pb::FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND, "RouteMesh request");
        if (zlink::framework::detail::boundary_state (native_timeout)
              != zlink::framework::detail::boundary_error_t::timed_out
            || zlink::framework::detail::boundary_state (native_disconnected)
                 != zlink::framework::detail::boundary_error_t::disconnected
            || worker_queue_full.kind () != framework_error_kind_t::unavailable
            || remote_conflict.kind () != framework_error_kind_t::unavailable
            || remote_busy.kind () != framework_error_kind_t::unavailable
            || already_exists.kind () != framework_error_kind_t::already_exists
            || actor_type_mismatch.kind () != framework_error_kind_t::type_mismatch
            || spot_type_mismatch.kind () != framework_error_kind_t::type_mismatch
            || session_not_bound.kind () != framework_error_kind_t::invalid_operation
            || spot_moving.kind () != framework_error_kind_t::unavailable
            || actor_location_stale.kind () != framework_error_kind_t::unavailable
            || spot_generation_stale.kind () != framework_error_kind_t::invalid_operation
            || relocation_data_lost.kind () != framework_error_kind_t::data_lost
            || native_disconnected.code () != std::make_error_code (std::errc::not_connected)
            || zlink::framework::detail::boundary_state (native_shutdown)
                 != zlink::framework::detail::boundary_error_t::shutdown
            || native_shutdown.kind () != framework_error_kind_t::shutting_down
            || native_rejected.kind () != framework_error_kind_t::rejected
            || native_busy.kind () != framework_error_kind_t::unavailable
            || mapper
                   .reply_header_exception (wire_pb::REQUEST_TERMINAL_RESULT_BACKPRESSURED,
                                            wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
                                            "native request")
                   .kind ()
                 != framework_error_kind_t::unavailable) {
            return 26;
        }
        for (const auto kind :
             {framework_error_kind_t::not_found, framework_error_kind_t::already_exists,
              framework_error_kind_t::type_mismatch, framework_error_kind_t::rejected,
              framework_error_kind_t::unavailable, framework_error_kind_t::deadline_exceeded,
              framework_error_kind_t::shutting_down, framework_error_kind_t::protocol_error,
              framework_error_kind_t::invalid_operation, framework_error_kind_t::data_lost,
              framework_error_kind_t::internal_failure}) {
            const auto wire = mapper.target_failure_reply (kind);
            if (!wire
                || !zlink::framework::test::valid_service_reply_failure (*wire)
                || mapper
                       .reply_header_exception (wire->terminal_result, wire->failure_code,
                                                "Instance activation")
                       .kind ()
                     != kind)
                return 26;
        }
        {
            std::ifstream input (ZLINK_ERROR_MAPPING_CONFORMANCE_PATH);
            const auto fixture = nlohmann::json::parse (input);
            const auto sent = mapper.target_failure_reply (framework_error_kind_t::not_configured);
            const auto row = std::find_if (
              fixture.at ("send").begin (), fixture.at ("send").end (),
              [] (const auto &entry) { return entry.at ("kind") == "NotConfigured"; });
            if (row == fixture.at ("send").end () || !sent
                || sent->terminal_result
                     != zlink::framework::test::conformance_terminal_result (
                       row->at ("terminalResult").get<std::uint32_t> ())
                || sent->failure_code
                     != zlink::framework::test::conformance_failure_code (
                       row->at ("failureCode").get<std::uint32_t> ())
                || mapper
                       .reply_header_exception (sent->terminal_result, sent->failure_code,
                                                "not configured")
                       .kind ()
                     != framework_error_kind_t::internal_failure)
                return 26;
        }
        {
            namespace pb = zlink::framework::service::v1;
            namespace enums = zlink::framework::runtime::protocol::wire_enum;
            const auto alias = mapper.reply_header_exception (
              static_cast<std::uint32_t> (enums::decode (pb::REQUEST_TERMINAL_RESULT_TIMED_OUT,
                                                        enums::terminal_results)),
              static_cast<std::uint32_t> (enums::decode (pb::FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH,
                                                        enums::failure_codes)), "alias");
            const auto failed = mapper.reply_header_exception (
              static_cast<std::uint32_t> (enums::decode (pb::REQUEST_TERMINAL_RESULT_OK,
                                                        enums::terminal_results)),
              static_cast<std::uint32_t> (enums::decode (pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED,
                                                        enums::failure_codes)), "compound");
            if (alias.kind () != framework_error_kind_t::type_mismatch
                || std::string (alias.what ())
                     != "alias failed because the object type did not match."
                || failed.kind () != framework_error_kind_t::internal_failure
                || std::string (failed.what ()) != "compound failed.")
                return 26;
        }
        const auto target_timeout =
          mapper.target_failure_reply (framework_error_kind_t::deadline_exceeded);
        const auto target_unavailable =
          mapper.target_failure_reply (framework_error_kind_t::unavailable);
        if (!target_timeout || !target_unavailable
            || zlink::framework::detail::boundary_state (mapper.reply_header_exception (
                 target_timeout->terminal_result, target_timeout->failure_code, "target"))
                 != zlink::framework::detail::boundary_error_t::none
            || zlink::framework::detail::boundary_state (mapper.reply_header_exception (
                 target_unavailable->terminal_result, target_unavailable->failure_code, "target"))
                 != zlink::framework::detail::boundary_error_t::none)
            return 26;
        {
            namespace ust = zlink::framework::runtime::user_spot_terminal;
            using zlink::framework::runtime::protocol::reply_header_t;
            //  Spec 32-framework-error-model:99-108 — user-spot remote reply
            //  ownership: Conflict(107), Busy(108), and placement
            //  Backpressured(113) all mean the remote target is unavailable.
            //  Fine codes still
            //  refine (spotMoving(34)->Unavailable, spotGenerationStale(33)->
            //  InvalidOperation); Terminated(103)->ShuttingDown.
            if (ust::map_user_spot_wire_failure (
                  reply_header_t{0, wire_pb::REQUEST_TERMINAL_RESULT_BUSY,
                                 wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                  true)
                  != framework_error_kind_t::unavailable
                || ust::map_user_spot_wire_failure (
                     reply_header_t{0, wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT,
                                    wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                     true)
                     != framework_error_kind_t::unavailable
                || ust::map_user_spot_wire_failure (
                     reply_header_t{0, wire_pb::REQUEST_TERMINAL_RESULT_BUSY,
                                    wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                     false)
                     != framework_error_kind_t::unavailable
                || ust::map_user_spot_wire_failure (
                     reply_header_t{0, wire_pb::REQUEST_TERMINAL_RESULT_BACKPRESSURED,
                                    wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                     true)
                     != framework_error_kind_t::unavailable
                || ust::map_user_spot_wire_failure (
                     reply_header_t{0, wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT,
                                    wire_pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING},
                     true)
                     != framework_error_kind_t::unavailable
                || ust::map_user_spot_wire_failure (
                     reply_header_t{0, wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT,
                                    wire_pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE},
                     true)
                     != framework_error_kind_t::invalid_operation
                || ust::map_user_spot_wire_failure (
                     reply_header_t{0, wire_pb::REQUEST_TERMINAL_RESULT_TERMINATED,
                                    wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                     true)
                     != framework_error_kind_t::shutting_down
                //  Spec 32:91-92 — a synthesized protocolError terminal from a
                //  malformed reply decode is ProtocolError, not Unavailable.
                || ust::map_user_spot_wire_failure (
                     reply_header_t{0, wire_pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                                    wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                     true)
                     != framework_error_kind_t::protocol_error
                || ust::map_user_spot_wire_failure (
                     reply_header_t{0, wire_pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                                    wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                     false)
                     != framework_error_kind_t::protocol_error) {
                return 27;
            }
        }
        const auto not_connected = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::not_connected, "profile request");
        if (not_connected.kind () != zlink::framework::framework_error_kind_t::unavailable
            || zlink::framework::detail::boundary_state (not_connected)
                 != zlink::framework::detail::boundary_error_t::disconnected
            || not_connected.code () != std::make_error_code (std::errc::not_connected)) {
            return 16;
        }
        const auto not_found = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::not_found, "profile request");
        if (not_found.kind () != zlink::framework::framework_error_kind_t::not_found) {
            return 17;
        }
        const auto timed_out = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::timed_out, "profile request");
        if (zlink::framework::detail::boundary_state (timed_out)
              != zlink::framework::detail::boundary_error_t::timed_out
            || timed_out.kind () != zlink::framework::framework_error_kind_t::deadline_exceeded) {
            return 18;
        }
        const auto busy = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::busy, "profile request");
        if (busy.kind () != zlink::framework::framework_error_kind_t::unavailable) {
            return 15;
        }
        const auto conflict = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::conflict, "profile request");
        const auto rejected = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::rejected, "profile request");
        const auto protocol = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::protocol_error,
          "profile request");
        const auto invalid_argument = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::invalid_argument,
          "profile request");
        const auto invalid_state = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::invalid_state, "profile request");
        const auto not_supported = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::not_supported, "profile request");
        const auto terminated = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::terminated, "profile request");
        const auto internal_error = mapper.completion_exception (
          zlink::framework::runtime::messaging::request_result_t::internal_error,
          "profile request");
        if (conflict.kind () != zlink::framework::framework_error_kind_t::unavailable
            || rejected.kind () != zlink::framework::framework_error_kind_t::rejected
            || protocol.kind () != zlink::framework::framework_error_kind_t::protocol_error
            || invalid_argument.kind ()
                 != zlink::framework::framework_error_kind_t::invalid_operation
            || invalid_state.kind () != zlink::framework::framework_error_kind_t::invalid_operation
            || not_supported.kind () != zlink::framework::framework_error_kind_t::internal_failure
            || terminated.kind () != zlink::framework::framework_error_kind_t::shutting_down
            || zlink::framework::detail::boundary_state (terminated)
                 != zlink::framework::detail::boundary_error_t::shutdown
            || terminated.code () != std::make_error_code (std::errc::operation_canceled)
            || internal_error.kind ()
                 != zlink::framework::framework_error_kind_t::internal_failure) {
            return 22;
        }
        const auto timeout_header =
          mapper.error_header_exception ("timeout", "", "profile request");
        const auto timeout_with_message =
          mapper.error_header_exception ("timeout", "explicit timeout", "profile request");
        const auto route_header =
          mapper.error_header_exception ("route_not_connected", "", "profile request");
        const auto unavailable_header =
          mapper.error_header_exception ("unavailable", "", "profile request");
        const auto shutdown_header =
          mapper.error_header_exception ("shutting_down", "", "profile request");
        const auto deadline_header =
          mapper.error_header_exception ("deadline_exceeded", "", "profile request");
        const auto not_found_header =
          mapper.error_header_exception ("request_target_not_found", "", "profile request");
        const auto unknown_header =
          mapper.error_header_exception ("unknown", "", "profile request");
        const auto unknown_with_message =
          mapper.error_header_exception ("unknown", "explicit", "profile request");
        if (zlink::framework::detail::boundary_state (timeout_header)
              != zlink::framework::detail::boundary_error_t::timed_out
            || std::string (timeout_with_message.what ()) != "explicit timeout"
            || route_header.kind () != zlink::framework::framework_error_kind_t::unavailable
            || zlink::framework::detail::boundary_state (route_header)
                 != zlink::framework::detail::boundary_error_t::disconnected
            || unavailable_header.code () != std::make_error_code (std::errc::not_connected)
            || zlink::framework::detail::boundary_state (shutdown_header)
                 != zlink::framework::detail::boundary_error_t::shutdown
            || shutdown_header.kind () != zlink::framework::framework_error_kind_t::shutting_down
            || zlink::framework::detail::boundary_state (deadline_header)
                 != zlink::framework::detail::boundary_error_t::timed_out
            || not_found_header.kind () != zlink::framework::framework_error_kind_t::not_found
            || unknown_header.kind () != zlink::framework::framework_error_kind_t::internal_failure
            || std::string (unknown_with_message.what ()) != "explicit") {
            return 23;
        }
        const auto rejected_header =
          mapper.error_header_exception ("request_rejected", "", "profile request");
        if (rejected_header.kind () != zlink::framework::framework_error_kind_t::rejected) {
            return 19;
        }
        const auto protocol_header =
          mapper.error_header_exception ("request_protocol_error", "", "profile request");
        if (protocol_header.kind () != zlink::framework::framework_error_kind_t::protocol_error) {
            return 20;
        }
        const auto missing_handler_header =
          mapper.error_header_exception ("handler_not_found", "", "profile request");
        if (missing_handler_header.kind () != zlink::framework::framework_error_kind_t::not_found) {
            return 21;
        }
        const auto decode_header =
          mapper.error_header_exception ("payload_decode_failed", "", "profile request");
        if (decode_header.kind () != zlink::framework::framework_error_kind_t::protocol_error) {
            return 24;
        }
    }

    auto sample_task = sample_call_t (42).async ();
    if (sample_task.result ().value () != 42) {
        return 1;
    }

    {
        /* Copies refer to the same logical call. Exactly one public
         * terminator may start transport admission. */
        std::atomic_int duplicate_attempts{0};
        zlink::framework::send_call_t duplicate_call (
          "duplicate",
          [&] (const std::string &, const zlink::framework::send_call_t::metadata_map_t &) {
              ++duplicate_attempts;
              return zlink::framework::result_t<void>::success ();
          });
        auto duplicate_copy = duplicate_call;
        duplicate_call.async ().result ().value ();
        bool duplicate_rejected = false;
        try {
            (void) duplicate_copy.async ().result ().value ();
        }
        catch (const zlink::framework::framework_exception_t &error) {
            duplicate_rejected =
              error.kind () == zlink::framework::framework_error_kind_t::invalid_operation;
        }
        if (!duplicate_rejected || duplicate_attempts.load () != 1) {
            return 78;
        }

        std::atomic_int multicast_calls{0};
        work_latch_t multicast_work_finished (1);
        zlink::framework::publish_call_t multicast_call (
          [&] (const zlink::framework::publish_call_t::metadata_map_t &) {
              ++multicast_calls;
              multicast_work_finished.arrive ();
              return zlink::framework::result_t<void>::success ();
          });
        auto multicast_copy = multicast_call;
        multicast_call.async ().result ().value ();
        bool duplicate_multicast_rejected = false;
        try {
            (void) multicast_copy.async ().result ().value ();
        }
        catch (const zlink::framework::framework_exception_t &error) {
            duplicate_multicast_rejected =
              error.kind () == zlink::framework::framework_error_kind_t::invalid_operation;
        }
        if (!duplicate_multicast_rejected
            || !multicast_work_finished.wait_for (std::chrono::seconds (2))
            || multicast_calls.load () != 1) {
            return 80;
        }

        zlink::framework::publish_call_t failed_after_completion (
          [] (const zlink::framework::publish_call_t::metadata_map_t &) {
              return zlink::framework::result_t<void>::failure (
                zlink::framework::framework_error_kind_t::rejected,
                "logical multicast observation probe");
          });
        // Dequeue is already terminal for the caller. Application-bound paths
        // report the later failure through their structured observer.
        failed_after_completion.async ().result ().value ();

        /* Logical Multicast uses one direct handoff after its worker slots.
         * Test-owned work latches prove that every slot is occupied before the
         * overflow assertion, without exposing executor state from runtime. */
        const auto worker_count =
          std::max<std::size_t> (2, zlink::framework::runtime::available_processor_count ());
        std::mutex multicast_gate_mutex;
        std::condition_variable multicast_gate_changed;
        bool release_multicast_workers = false;
        work_latch_t occupied_workers_started (worker_count);
        work_latch_t occupied_workers_finished (worker_count);
        std::vector<zlink::framework::task_t<void>> occupied_workers;
        occupied_workers.reserve (worker_count);
        for (std::size_t index = 0; index < worker_count; ++index) {
            zlink::framework::publish_call_t occupied (
              [&] (const zlink::framework::publish_call_t::metadata_map_t &) {
                  occupied_workers_started.arrive ();
                  std::unique_lock lock (multicast_gate_mutex);
                  multicast_gate_changed.wait (lock, [&] { return release_multicast_workers; });
                  occupied_workers_finished.arrive ();
                  return zlink::framework::result_t<void>::success ();
              });
            occupied_workers.push_back (occupied.async ());
        }
        if (!occupied_workers_started.wait_for (std::chrono::seconds (2))) {
            {
                std::lock_guard lock (multicast_gate_mutex);
                release_multicast_workers = true;
            }
            multicast_gate_changed.notify_all ();
            return 85;
        }

        std::atomic_int handoff_calls{0};
        work_latch_t handoff_finished (1);
        zlink::framework::publish_call_t handoff (
          [&] (const zlink::framework::publish_call_t::metadata_map_t &) {
              ++handoff_calls;
              handoff_finished.arrive ();
              return zlink::framework::result_t<void>::success ();
          },
          std::chrono::seconds (1));
        auto handoff_task = handoff.async ();
        std::atomic_int overflow_calls{0};
        zlink::framework::publish_call_t overflow (
          [&] (const zlink::framework::publish_call_t::metadata_map_t &) {
              ++overflow_calls;
              return zlink::framework::result_t<void>::success ();
          },
          std::chrono::milliseconds (25));
        bool overflow_timed_out = false;
        auto overflow_task = overflow.async ();
        const bool overflow_completed_immediately = overflow_task.await_ready ();
        try {
            overflow_task.result ().value ();
        }
        catch (const zlink::framework::framework_exception_t &error) {
            overflow_timed_out =
              error.kind () == zlink::framework::framework_error_kind_t::deadline_exceeded;
        }
        if (!overflow_completed_immediately || !overflow_timed_out || overflow_calls.load () != 0) {
            {
                std::lock_guard lock (multicast_gate_mutex);
                release_multicast_workers = true;
            }
            multicast_gate_changed.notify_all ();
            return 82;
        }
        {
            std::lock_guard lock (multicast_gate_mutex);
            release_multicast_workers = true;
        }
        multicast_gate_changed.notify_all ();
        for (auto &task : occupied_workers)
            task.result ().value ();
        handoff_task.result ().value ();
        if (!occupied_workers_finished.wait_for (std::chrono::seconds (2))
            || !handoff_finished.wait_for (std::chrono::seconds (2))
            || handoff_calls.load () != 1) {
            return 83;
        }

        bool release_deadline_workers = false;
        work_latch_t deadline_workers_started (worker_count);
        work_latch_t deadline_workers_finished (worker_count);
        std::vector<zlink::framework::task_t<void>> deadline_workers;
        deadline_workers.reserve (worker_count);
        const auto deadline_workers_start_deadline =
          std::chrono::steady_clock::now () + std::chrono::seconds (2);
        for (std::size_t index = 0; index < worker_count; ++index) {
            zlink::framework::publish_call_t occupied (
              [&] (const zlink::framework::publish_call_t::metadata_map_t &) {
                  deadline_workers_started.arrive ();
                  std::unique_lock lock (multicast_gate_mutex);
                  multicast_gate_changed.wait (lock, [&] { return release_deadline_workers; });
                  deadline_workers_finished.arrive ();
                  return zlink::framework::result_t<void>::success ();
              });
            deadline_workers.push_back (occupied.async ());
            /* The previous phase's handler-finished latch fires immediately
             * before the executor returns its slot. Admit this phase one
             * confirmed worker at a time so a still-returning slot cannot turn
             * the burst into handoff/overflow jobs. The original two-second
             * budget remains shared by the whole phase. */
            if (!deadline_workers_started.wait_until_at_most (worker_count - index - 1,
                                                              deadline_workers_start_deadline)) {
                {
                    std::lock_guard lock (multicast_gate_mutex);
                    release_deadline_workers = true;
                }
                multicast_gate_changed.notify_all ();
                return 86;
            }
        }

        std::atomic_int expired_handoff_calls{0};
        zlink::framework::publish_call_t expired_handoff (
          [&] (const zlink::framework::publish_call_t::metadata_map_t &) {
              ++expired_handoff_calls;
              return zlink::framework::result_t<void>::success ();
          },
          std::chrono::milliseconds (25));
        auto expired_handoff_task = expired_handoff.async ();
        std::this_thread::sleep_for (std::chrono::milliseconds (35));
        {
            std::lock_guard lock (multicast_gate_mutex);
            release_deadline_workers = true;
        }
        multicast_gate_changed.notify_all ();
        bool handoff_timed_out = false;
        try {
            expired_handoff_task.result ().value ();
        }
        catch (const zlink::framework::framework_exception_t &error) {
            handoff_timed_out =
              error.kind () == zlink::framework::framework_error_kind_t::deadline_exceeded;
        }
        for (auto &task : deadline_workers)
            task.result ().value ();
        if (!deadline_workers_finished.wait_for (std::chrono::seconds (2)) || !handoff_timed_out
            || expired_handoff_calls.load () != 0) {
            return 84;
        }

        work_latch_t recovered_finished (1);
        zlink::framework::publish_call_t recovered (
          [&] (const zlink::framework::publish_call_t::metadata_map_t &) {
              recovered_finished.arrive ();
              return zlink::framework::result_t<void>::success ();
          });
        recovered.async ().result ().value ();
        if (!recovered_finished.wait_for (std::chrono::seconds (2)))
            return 87;
    }

    /* flow-correlation: envelope marker + optional flow pair round-trip,
     * ambient stamping, create-if-absent gate and off-mode propagation. */
    {
        namespace msg = zlink::framework::runtime::messaging;
        namespace rt = zlink::framework::runtime;
        msg::envelope_codec_t codec;
        msg::envelope_header_t header;
        header.kind = msg::message_kind_t::command;
        header.channel_name = "flows";
        header.message_name = "flow.msg";

        const auto plain = codec.decode_header (codec.encode_header (header));
        if (!plain || plain.value ().flow_id || plain.value ().flow_origin) {
            return 40;
        }

        const auto created = rt::flow_id_t::create ();
        if (!rt::flow_id_t::is_valid (created) || created.size () != 36 || created[14] != '7') {
            return 42;
        }
        if (rt::flow_id_t::is_valid ("01890a5d-ac96-474b-bcce-b302099a8057")    // v4
            || rt::flow_id_t::is_valid ("01890A5D-AC96-774B-BCCE-B302099A8057") // uppercase
            || rt::flow_id_t::is_valid ("short")) {
            return 43;
        }

        {
            auto scope =
              rt::flow_context_t::enter (created, zlink::framework::flow_origin_t::inbound,
                                         zlink::framework::message_flow_log_mode_t::normal,
                                         zlink::framework::flow_origin_t::inbound, std::nullopt);
            const auto stamped = codec.decode_header (codec.encode_header (header));
            if (!stamped || stamped.value ().flow_id != created
                || stamped.value ().flow_origin != zlink::framework::flow_origin_t::inbound) {
                return 44;
            }
        }
        if (rt::flow_context_t::current ()) {
            return 45;
        }

        /* create-if-absent: no inbound id + capture on → new id. Off skips
         * inbound propagation and does not install even an empty context. */
        {
            auto scope = rt::flow_context_t::enter (
              std::nullopt, std::nullopt, zlink::framework::message_flow_log_mode_t::normal,
              zlink::framework::flow_origin_t::inbound, std::nullopt);
            if (!rt::flow_context_t::current ()
                || !rt::flow_id_t::is_valid (rt::flow_context_t::current ()->flow_id)) {
                return 46;
            }
        }
        {
            auto scope =
              rt::flow_context_t::enter (created, zlink::framework::flow_origin_t::timer,
                                         zlink::framework::message_flow_log_mode_t::off,
                                         zlink::framework::flow_origin_t::inbound, std::nullopt);
            if (rt::flow_context_t::current ()) {
                return 47;
            }
        }
        {
            auto scope = rt::flow_context_t::enter (
              std::nullopt, std::nullopt, zlink::framework::message_flow_log_mode_t::off,
              zlink::framework::flow_origin_t::inbound, std::nullopt);
            if (rt::flow_context_t::current ()) {
                return 48;
            }
        }
        {
            const std::optional<std::string> malformed_flow{"not-a-uuid"};
            auto scope = rt::flow_context_t::enter (
              malformed_flow, std::nullopt, zlink::framework::message_flow_log_mode_t::off,
              zlink::framework::flow_origin_t::inbound, std::nullopt);
            if (rt::flow_context_t::current ()) {
                return 160;
            }
        }
        /* spec 27 §4: with capture_flow=false the envelope decoder neither
         * validates nor retains the observation-only flow pair, so malformed
         * flow data from a tracing-on sender cannot fail a frame at Off. */
        {
            auto stamped_message = [&] {
                auto scope = rt::flow_context_t::enter (
                  created, zlink::framework::flow_origin_t::inbound,
                  zlink::framework::message_flow_log_mode_t::normal,
                  zlink::framework::flow_origin_t::inbound, std::nullopt);
                return codec.encode_header (header);
            }();
            const auto off_decoded = codec.decode_header (stamped_message, false);
            if (!off_decoded || off_decoded.value ().flow_id || off_decoded.value ().flow_origin) {
                return 161;
            }
            auto corrupted = stamped_message.to_string ();
            const auto position = corrupted.find (created);
            if (position == std::string::npos) {
                return 162;
            }
            corrupted.replace (position, 4, "ZZZZ");
            const auto corrupted_message = zlink::message_t::from (corrupted);
            if (!codec.decode_header (corrupted_message, false)) {
                return 163;
            }
            if (codec.decode_header (corrupted_message)) {
                return 164;
            }
        }
        {
            auto outer = rt::flow_context_t::enter (
              created, zlink::framework::flow_origin_t::application,
              zlink::framework::message_flow_log_mode_t::normal,
              zlink::framework::flow_origin_t::application, std::nullopt);
            {
                auto off = rt::flow_context_t::enter_current_or_create (
                  zlink::framework::flow_origin_t::application,
                  zlink::framework::message_flow_log_mode_t::off);
                if (rt::flow_context_t::current ()) {
                    return 161;
                }
            }
            if (!rt::flow_context_t::current ()
                || rt::flow_context_t::current ()->flow_id != created) {
                return 162;
            }
        }

        /* Header validation rejects a flow pair with only one member. */
        auto half_flow = header;
        half_flow.flow_id = rt::flow_id_t::create ();
        bool rejected_half_flow = false;
        try {
            (void) codec.encode_header (half_flow);
        }
        catch (const zlink::framework::framework_exception_t &error) {
            rejected_half_flow =
              error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
        }
        if (!rejected_half_flow)
            return 50;

        /* MFLOW-EXT-014: an async continuation re-enters the flow captured at
         * registration even when the task completes from a flow-less thread,
         * and nothing leaks into the completing thread afterwards. */
        {
            zlink::framework::task_completion_source_t<int> source;
            std::string observed_in_callback;
            std::promise<void> callback_delivered;
            auto delivered = callback_delivered.get_future ();
            bool leaked_on_completer = false;
            {
                auto scope = rt::flow_context_t::enter (
                  created, zlink::framework::flow_origin_t::inbound,
                  zlink::framework::message_flow_log_mode_t::normal,
                  zlink::framework::flow_origin_t::inbound, std::nullopt);
                auto task = source.task ();
                zlink::framework::detail::observe_task_completion (
                  task, [&observed_in_callback,
                         &callback_delivered] (const zlink::framework::result_t<int> &) {
                      if (const auto &flow = rt::flow_context_t::current ()) {
                          observed_in_callback = flow->flow_id;
                      }
                      callback_delivered.set_value ();
                  });
            }
            std::thread completer ([&source, &leaked_on_completer] {
                source.complete (zlink::framework::result_t<int>::success (1));
                leaked_on_completer = rt::flow_context_t::current ().has_value ();
            });
            completer.join ();
            delivered.get ();
            if (observed_in_callback != created) {
                return 51;
            }
            if (leaked_on_completer || rt::flow_context_t::current ()) {
                return 52;
            }
        }
    }

    return 0;
}

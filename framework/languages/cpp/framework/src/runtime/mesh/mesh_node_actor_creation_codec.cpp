/* SPDX-License-Identifier: Elastic-2.0 */

#include "mesh_node_host_actor_creation_internal.hpp"
#include "mesh_node_host_service_internal.hpp"

#include "service_wire_validator.generated.hpp"

#include <stdexcept>

namespace zlink::framework::runtime::mesh_node_host_service_detail
{
namespace wire = protocol::service_wire;
namespace proto = wire::pb;

namespace
{
proto::CreationOperationTerminalV2
build_creation_terminal (service::v1::RequestTerminalResult terminal_result,
                         std::optional<service::v1::FrameworkErrorCode> failure_code,
                         std::optional<protocol::actor_create_result_t> creation_result,
                         const std::optional<actor_ref_t> &actor,
                         const std::optional<protocol::application_payload_t> &reply)
{
    proto::CreationOperationTerminalV2 terminal;
    terminal.set_terminal_result (terminal_result);
    if (failure_code)
        terminal.set_failure_code (*failure_code);
    if (creation_result) {
        auto &creation = *terminal.mutable_creation ();
        const auto set_actor = [&] (auto &entry) {
            if (!actor)
                throw std::invalid_argument ("creation terminal actor is required");
            entry.set_actor_id (std::string (actor->actor_id ().value ()));
            entry.set_actor_object_generation (actor->object_generation ());
        };
        switch (*creation_result) {
            case protocol::actor_create_result_t::existing:
                set_actor (*creation.mutable_case_1 ());
                break;
            case protocol::actor_create_result_t::created:
                set_actor (*creation.mutable_case_2 ());
                break;
            case protocol::actor_create_result_t::rejected:
                set_actor (*creation.mutable_case_3 ());
                break;
        }
    }
    if (reply) {
        auto &descriptor = *terminal.mutable_payload_descriptor ();
        descriptor.set_packet_name (reply->packet_name ());
        descriptor.set_content_type (reply->content_type ());
        const auto &payload = reply->payload_bytes ();
        auto &inline_payload = *terminal.mutable_payload ();
        inline_payload.assign (payload.begin (), payload.end ());
    }
    return terminal;
}
} // namespace

prepared_creation_terminal_t
prepare_creation_terminal_envelope (placement_object_kind_t kind,
                                    service::v1::RequestTerminalResult terminal_result,
                                    std::optional<service::v1::FrameworkErrorCode> failure_code,
                                    std::optional<protocol::actor_create_result_t> creation_result,
                                    const std::optional<actor_ref_t> &actor,
                                    const std::optional<protocol::application_payload_t> &reply)
{
    try {
        auto terminal =
          build_creation_terminal (terminal_result, failure_code, creation_result, actor, reply);
        const auto byte_size = terminal.ByteSizeLong ();
        if (byte_size > kMaxCreationTerminalResultBytes
            || byte_size > wire::BOUNDS.creationTerminalEnvelopeBytes)
            return {creation_failed_envelope (kind), true, false};
        if (const auto error = wire::validate (terminal)) {
            if (reply
                && reply->payload_bytes ().size () > wire::BOUNDS.creationTerminalEnvelopeBytes)
                return {creation_failed_envelope (kind), true, false};
            // Any reply/envelope validation failure after the callback ran is treated as
            // a typed Failed creation result, never a pre-callback abort (01-location-runtime §7).
            return {creation_failed_envelope (kind), false, true};
        }
        std::vector<std::byte> result (byte_size);
        if (!terminal.SerializeToArray (result.data (), static_cast<int> (result.size ())))
            return {creation_failed_envelope (kind), false, true};
        return {std::move (result), false, false};
    }
    catch (...) {
        return {creation_failed_envelope (kind), false, true};
    }
}

std::vector<std::byte>
actor_terminal_envelope (service::v1::RequestTerminalResult terminal_result,
                         std::optional<service::v1::FrameworkErrorCode> failure_code,
                         std::optional<protocol::actor_create_result_t> creation_result,
                         const std::optional<actor_ref_t> &actor,
                         const std::optional<protocol::application_payload_t> &reply)
{
    auto terminal =
      build_creation_terminal (terminal_result, failure_code, creation_result, actor, reply);
    if (const auto error = wire::validate (terminal))
        throw std::invalid_argument (std::string (error->rule));
    std::vector<std::byte> result (terminal.ByteSizeLong ());
    if (!terminal.SerializeToArray (result.data (), static_cast<int> (result.size ())))
        throw std::invalid_argument ("creation terminal protobuf serialization failed");
    return result;
}

actor_create_result_t
actor_result_from_terminal (const creation_terminal_record_t &terminal,
                            const node_rid_t &target_node_rid,
                            const std::string &mesh_name,
                            const std::string &stable_type,
                            const std::function<message_t (zlink::message_t)> &wrap_message)
{
    const auto &bytes = terminal.terminal_envelope;
    proto::CreationOperationTerminalV2 decoded;
    if (bytes.size () > wire::BOUNDS.creationTerminalEnvelopeBytes
        || !decoded.ParseFromArray (bytes.data (), static_cast<int> (bytes.size ())))
        throw framework_exception_t (framework_error_kind_t::data_lost,
                                     "creation terminal protobuf parsing failed");
    if (const auto error = wire::validate (decoded))
        throw framework_exception_t (framework_error_kind_t::data_lost, std::string (error->rule));
    if (decoded.terminal_result () != proto::REQUEST_TERMINAL_RESULT_OK)
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "Actor creation operation previously failed");
    const auto actor_from = [&] (const auto &entry) {
        return ::zlink::framework::detail::actor_ref_access_t::make (
          target_node_rid, stable_type, entry.actor_id (), entry.actor_object_generation (),
          mesh_name);
    };
    const auto &creation = decoded.creation ();
    if (creation.has_case_1 ())
        return actor_create_existing_t{actor_from (creation.case_1 ())};
    std::optional<message_t> reply;
    if (decoded.has_payload ()) {
        const auto &payload = decoded.payload ();
        reply = wrap_message (zlink::message_t::from (std::as_bytes (std::span (payload))));
    }
    if (creation.has_case_2 ())
        return actor_create_created_t{actor_from (creation.case_2 ()), std::move (reply)};
    if (creation.has_case_3 ())
        return actor_create_rejected_t{std::move (reply)};
    throw framework_exception_t (framework_error_kind_t::data_lost,
                                 "creation terminal is missing a recognized creation result");
}

std::vector<std::byte> creation_failed_envelope (placement_object_kind_t kind)
{
    const auto code = kind == placement_object_kind_t::user_spot
                        ? proto::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED
                        : proto::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED;
    return actor_terminal_envelope (proto::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR, code,
                                    std::nullopt, std::nullopt, std::nullopt);
}

namespace
{
std::optional<proto::CreationOperationTerminalV2>
decode_creation_terminal (const std::vector<std::byte> &envelope)
{
    proto::CreationOperationTerminalV2 decoded;
    if (envelope.size () > wire::BOUNDS.creationTerminalEnvelopeBytes
        || !decoded.ParseFromArray (envelope.data (), static_cast<int> (envelope.size ()))
        || wire::validate (decoded))
        return std::nullopt;
    return decoded;
}

std::optional<protocol::application_payload_t>
decode_terminal_reply (const proto::CreationOperationTerminalV2 &decoded)
{
    if (!decoded.has_payload ())
        return std::nullopt;
    const auto &payload = decoded.payload ();
    return protocol::application_payload_t{
      decoded.payload_descriptor ().packet_name (), decoded.payload_descriptor ().content_type (),
      std::vector<std::uint8_t> (payload.begin (), payload.end ())};
}
} // namespace

std::optional<host::actor_create_operation_result_t>
decode_actor_creation_terminal_reply (const std::vector<std::byte> &envelope,
                                      const protocol::actor_create_header_t &request)
{
    const auto decoded = decode_creation_terminal (envelope);
    if (!decoded)
        return std::nullopt;
    host::actor_create_operation_result_t result;
    result.reply.header = {
      request.correlation, static_cast<std::uint32_t> (decoded->terminal_result ()),
      decoded->has_failure_code () ? static_cast<std::uint32_t> (decoded->failure_code ()) : 0};
    if (decoded->terminal_result () == proto::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR
        && decoded->failure_code () == proto::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED
        && !decoded->has_creation ())
        return result;
    if (decoded->terminal_result () != proto::REQUEST_TERMINAL_RESULT_OK
        || !decoded->has_creation ())
        return std::nullopt;
    const auto &creation = decoded->creation ();
    if (creation.has_case_1 ()) {
        result.reply.result = protocol::actor_create_result_t::existing;
        result.reply.node_routing_id = request.target_node_routing_id;
        result.reply.actor_id = creation.case_1 ().actor_id ();
        result.reply.object_generation = creation.case_1 ().actor_object_generation ();
    } else if (creation.has_case_2 ()) {
        result.reply.result = protocol::actor_create_result_t::created;
        result.reply.node_routing_id = request.target_node_routing_id;
        result.reply.actor_id = creation.case_2 ().actor_id ();
        result.reply.object_generation = creation.case_2 ().actor_object_generation ();
    } else if (creation.has_case_3 ()) {
        result.reply.result = protocol::actor_create_result_t::rejected;
        result.reply.node_routing_id = request.target_node_routing_id;
        result.reply.actor_id = creation.case_3 ().actor_id ();
        result.reply.object_generation = creation.case_3 ().actor_object_generation ();
    } else {
        return std::nullopt;
    }
    result.application_reply = decode_terminal_reply (*decoded);
    return result;
}

std::optional<user_spot_creation_terminal_t>
decode_user_spot_creation_terminal (const std::vector<std::byte> &envelope,
                                    const protocol::user_spot_create_header_t &request)
{
    const auto decoded = decode_creation_terminal (envelope);
    if (!decoded)
        return std::nullopt;
    user_spot_creation_terminal_t result;
    result.reply.header = {
      request.correlation, static_cast<std::uint32_t> (decoded->terminal_result ()),
      decoded->has_failure_code () ? static_cast<std::uint32_t> (decoded->failure_code ()) : 0};
    if (decoded->terminal_result () == proto::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR
        && decoded->failure_code () == proto::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED
        && !decoded->has_creation ())
        return result;
    if (decoded->terminal_result () != proto::REQUEST_TERMINAL_RESULT_OK
        || !decoded->has_creation ())
        return std::nullopt;
    const auto &creation = decoded->creation ();
    if (creation.has_case_1 ()) {
        result.reply.result = proto::USER_SPOT_CREATE_RESULT_EXISTING;
        result.reply.spot_id = creation.case_1 ().actor_id ();
        result.reply.object_generation = creation.case_1 ().actor_object_generation ();
    } else if (creation.has_case_2 ()) {
        result.reply.result = proto::USER_SPOT_CREATE_RESULT_CREATED;
        result.reply.spot_id = creation.case_2 ().actor_id ();
        result.reply.object_generation = creation.case_2 ().actor_object_generation ();
    } else if (creation.has_case_3 ()) {
        result.reply.result = proto::USER_SPOT_CREATE_RESULT_REJECTED;
        result.reply.spot_id = creation.case_3 ().actor_id ();
        result.reply.object_generation = creation.case_3 ().actor_object_generation ();
    } else {
        return std::nullopt;
    }
    result.application_reply = decode_terminal_reply (*decoded);
    return result;
}

} // namespace zlink::framework::runtime::mesh_node_host_service_detail

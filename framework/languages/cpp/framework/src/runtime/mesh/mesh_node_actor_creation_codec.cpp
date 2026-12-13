/* SPDX-License-Identifier: Elastic-2.0 */

#include "mesh_node_host_service_internal.hpp"
#include "mesh_node_host_actor_creation_internal.hpp"

#include <service_wire_codec_types.hpp>

#include <stdexcept>

namespace zlink::framework::runtime::mesh_node_host_service_detail
{
namespace
{
terminal_codec::framework_error_code_t creation_failed_code (placement_object_kind_t kind)
{
    return kind == placement_object_kind_t::user_spot
             ? terminal_codec::framework_error_code_t::spotCreateFailed
             : terminal_codec::framework_error_code_t::actorCreateFailed;
}
} // namespace

// One codec context for encoding and decoding the creation operation terminal in this file.
const terminal_codec::codec_context_t creation_terminal_context{1024 * 1024, 1024 * 1024};

std::vector<std::byte>
actor_terminal_envelope (terminal_codec::request_terminal_result_t terminal_result,
                         terminal_codec::framework_error_code_t failure_code,
                         std::optional<terminal_codec::actor_create_result_t> creation_result,
                         const std::optional<actor_ref_t> &actor,
                         const std::optional<protocol::application_payload_t> &reply)
{
    terminal_codec::creation_operation_terminal_v1_t terminal{
      .terminalResult = terminal_result,
      .failureCode = failure_code,
      .hasCreation =
        creation_result ? terminal_codec::bool8_t::true_ : terminal_codec::bool8_t::false_,
      .hasApplicationPayload =
        reply ? terminal_codec::bool8_t::true_ : terminal_codec::bool8_t::false_};
    if (creation_result) {
        if ((*creation_result == terminal_codec::actor_create_result_t::existing
             || *creation_result == terminal_codec::actor_create_result_t::created)
            && !actor)
            throw std::invalid_argument ("creation terminal actor is required");
        terminal_codec::actor_create_terminal_t creation;
        creation.createResult = *creation_result;
        if (*creation_result == terminal_codec::actor_create_result_t::existing) {
            creation.tag = terminal_codec::actor_create_terminal_t::tag_t::case_0;
            creation.value.emplace<terminal_codec::actor_create_terminal_t::case_0_t> (
              terminal_codec::actor_create_terminal_t::case_0_t{
                {terminal_codec::text8_t{std::string (actor->actor_id ().value ())},
                 terminal_codec::nonzero_u64_t{actor->object_generation ()}}});
        } else if (*creation_result == terminal_codec::actor_create_result_t::created) {
            creation.tag = terminal_codec::actor_create_terminal_t::tag_t::case_1;
            creation.value.emplace<terminal_codec::actor_create_terminal_t::case_1_t> (
              terminal_codec::actor_create_terminal_t::case_1_t{
                {terminal_codec::text8_t{std::string (actor->actor_id ().value ())},
                 terminal_codec::nonzero_u64_t{actor->object_generation ()}}});
        } else {
            creation.tag = terminal_codec::actor_create_terminal_t::tag_t::case_2;
            creation.value.emplace<terminal_codec::actor_create_terminal_t::case_2_t> ();
        }
        terminal.creation = std::move (creation);
    }
    if (reply) {
        terminal.applicationPayload = terminal_codec::application_payload_envelope_v1_t{
          terminal_codec::packet_name_t{reply->packet_name ()},
          terminal_codec::content_type_t{reply->content_type ()},
          terminal_codec::application_payload_bytes_t{reply->payload_bytes ()}};
    }
    const auto &context = creation_terminal_context;
    terminal_codec::writer_t writer;
    if (terminal_codec::encode_value_creation_operation_terminal_v1 (writer, terminal, context)
        != terminal_codec::error_code::ok)
        throw std::invalid_argument ("creation terminal schema encoding failed");
    std::vector<std::byte> result;
    result.reserve (writer.data.size ());
    for (const auto byte : writer.data)
        result.push_back (static_cast<std::byte> (byte));
    return result;
}

std::vector<std::byte> creation_failed_envelope (placement_object_kind_t kind)
{
    return actor_terminal_envelope (terminal_codec::request_terminal_result_t::internalError,
                                    creation_failed_code (kind), std::nullopt, std::nullopt,
                                    std::nullopt);
}

std::optional<terminal_codec::creation_operation_terminal_v1_t>
decode_creation_terminal (const std::vector<std::byte> &envelope)
{
    std::vector<std::uint8_t> bytes;
    bytes.reserve (envelope.size ());
    for (const auto byte : envelope)
        bytes.push_back (std::to_integer<std::uint8_t> (byte));
    terminal_codec::reader_t reader{bytes};
    terminal_codec::creation_operation_terminal_v1_t decoded;
    if (terminal_codec::decode_value_creation_operation_terminal_v1 (reader, decoded,
                                                                     creation_terminal_context)
          != terminal_codec::error_code::ok
        || !reader.empty ())
        return std::nullopt;
    return decoded;
}

namespace
{
std::optional<protocol::application_payload_t>
decode_terminal_reply (terminal_codec::creation_operation_terminal_v1_t &terminal)
{
    if (!terminal.applicationPayload)
        return std::nullopt;
    auto &payload = *terminal.applicationPayload;
    return protocol::application_payload_t{std::move (payload.packetName.value),
                                           std::move (payload.contentType.value),
                                           std::move (payload.payload.value)};
}
} // namespace

std::optional<host::actor_create_operation_result_t>
decode_actor_creation_terminal_reply (const std::vector<std::byte> &envelope,
                                      const protocol::actor_create_header_t &request)
{
    auto decoded = decode_creation_terminal (envelope);
    if (!decoded)
        return std::nullopt;
    host::actor_create_operation_result_t result;
    result.reply.header = {request.correlation,
                           static_cast<std::uint32_t> (decoded->terminalResult),
                           static_cast<std::uint32_t> (decoded->failureCode)};
    if (decoded->terminalResult == terminal_codec::request_terminal_result_t::internalError
        && decoded->failureCode == creation_failed_code (placement_object_kind_t::actor)
        && !decoded->creation)
        return result;
    if (decoded->terminalResult != terminal_codec::request_terminal_result_t::ok
        || !decoded->creation)
        return std::nullopt;
    const auto &creation = *decoded->creation;
    if (creation.createResult == terminal_codec::actor_create_result_t::created) {
        const auto &actor =
          std::get<terminal_codec::actor_create_terminal_t::case_1_t> (creation.value).actor;
        result.reply.result = protocol::actor_create_result_t::created;
        result.reply.node_routing_id = request.reservation.target_node_routing_id;
        result.reply.actor_id = actor.actorId.value;
        result.reply.object_generation = actor.objectGeneration.value;
    } else if (creation.createResult == terminal_codec::actor_create_result_t::existing) {
        const auto &actor =
          std::get<terminal_codec::actor_create_terminal_t::case_0_t> (creation.value).actor;
        result.reply.result = protocol::actor_create_result_t::existing;
        result.reply.node_routing_id = request.reservation.target_node_routing_id;
        result.reply.actor_id = actor.actorId.value;
        result.reply.object_generation = actor.objectGeneration.value;
    }
    result.application_reply = decode_terminal_reply (*decoded);
    return result;
}

std::optional<user_spot_creation_terminal_t>
decode_user_spot_creation_terminal (const std::vector<std::byte> &envelope,
                                    const protocol::user_spot_create_header_t &request)
{
    auto parsed = decode_creation_terminal (envelope);
    if (!parsed)
        return std::nullopt;
    auto &decoded = *parsed;
    user_spot_creation_terminal_t result;
    result.reply.header = {request.correlation, static_cast<std::uint32_t> (decoded.terminalResult),
                           static_cast<std::uint32_t> (decoded.failureCode)};
    if (decoded.terminalResult == terminal_codec::request_terminal_result_t::internalError
        && decoded.failureCode == creation_failed_code (placement_object_kind_t::user_spot)
        && !decoded.creation)
        return result;
    if (decoded.terminalResult != terminal_codec::request_terminal_result_t::ok || !decoded.creation
        || decoded.creation->createResult != terminal_codec::actor_create_result_t::rejected)
        return std::nullopt;

    result.reply.spot_id = request.spot_id;
    result.reply.object_generation = request.reservation.object_generation;
    result.application_reply = decode_terminal_reply (decoded);
    return result;
}

} // namespace zlink::framework::runtime::mesh_node_host_service_detail

/* SPDX-License-Identifier: Elastic-2.0 */

#include "mesh_node_host_service_internal.hpp"

#include <service_wire_codec_types.hpp>

#include <stdexcept>

namespace zlink::framework::runtime::mesh_node_host_service_detail
{

namespace terminal_codec = protocol::generated::detail;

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
    return actor_terminal_envelope (
      terminal_codec::request_terminal_result_t::internalError,
      kind == placement_object_kind_t::user_spot
        ? terminal_codec::framework_error_code_t::spotCreateFailed
        : terminal_codec::framework_error_code_t::actorCreateFailed,
      std::nullopt, std::nullopt, std::nullopt);
}

std::optional<creation_failed_terminal_t>
decode_creation_failed_terminal (const std::vector<std::byte> &envelope)
{
    std::vector<std::uint8_t> bytes;
    bytes.reserve (envelope.size ());
    for (const auto byte : envelope)
        bytes.push_back (std::to_integer<std::uint8_t> (byte));
    const auto &context = creation_terminal_context;
    terminal_codec::reader_t reader{bytes};
    terminal_codec::creation_operation_terminal_v1_t decoded;
    if (terminal_codec::decode_value_creation_operation_terminal_v1 (reader, decoded, context)
          != terminal_codec::error_code::ok
        || !reader.empty ()
        || decoded.terminalResult != terminal_codec::request_terminal_result_t::internalError
        || decoded.creation)
        return std::nullopt;
    return creation_failed_terminal_t{static_cast<std::uint32_t> (decoded.terminalResult),
                                      static_cast<std::uint32_t> (decoded.failureCode)};
}

} // namespace zlink::framework::runtime::mesh_node_host_service_detail

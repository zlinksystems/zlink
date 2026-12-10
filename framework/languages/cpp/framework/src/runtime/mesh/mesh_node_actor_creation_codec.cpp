/* SPDX-License-Identifier: Elastic-2.0 */

#include "mesh_node_host_service_internal.hpp"

#include <service_wire_codec_types.hpp>

#include <stdexcept>

namespace zlink::framework::runtime::mesh_node_host_service_detail
{

namespace terminal_codec = protocol::generated::detail;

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
    const terminal_codec::codec_context_t context{1024 * 1024, 1024 * 1024};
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

} // namespace zlink::framework::runtime::mesh_node_host_service_detail

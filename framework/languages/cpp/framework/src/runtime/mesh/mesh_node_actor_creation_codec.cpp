/* SPDX-License-Identifier: Elastic-2.0 */

#include "mesh_node_host_actor_creation_internal.hpp"
#include "mesh_node_host_service_internal.hpp"

#include "service_wire_validator.generated.hpp"

#include <stdexcept>

namespace zlink::framework::runtime::mesh_node_host_service_detail
{

namespace wire = protocol::service_wire;
namespace proto = wire::pb;

std::vector<std::byte>
actor_terminal_envelope (terminal_codec::request_terminal_result_t terminal_result,
                         terminal_codec::framework_error_code_t failure_code,
                         std::optional<terminal_codec::actor_create_result_t> creation_result,
                         const std::optional<actor_ref_t> &actor,
                         const std::optional<protocol::application_payload_t> &reply)
{
    proto::CreationOperationTerminalV2 terminal;
    // The generated v2 enum reserves zero and offsets the binding result values by one.
    terminal.set_terminal_result (
      static_cast<proto::RequestTerminalResult> (static_cast<int> (terminal_result) + 1));
    if (failure_code != terminal_codec::framework_error_code_t::none)
        terminal.set_failure_code (
          static_cast<proto::FrameworkErrorCode> (static_cast<int> (failure_code) + 1));
    if (creation_result) {
        auto &creation = *terminal.mutable_creation ();
        const auto set_actor = [&] (auto &entry) {
            if (!actor)
                throw std::invalid_argument ("creation terminal actor is required");
            entry.set_actor_id (std::string (actor->actor_id ().value ()));
            entry.set_actor_object_generation (actor->object_generation ());
        };
        switch (*creation_result) {
            case terminal_codec::actor_create_result_t::existing:
                set_actor (*creation.mutable_case_1 ());
                break;
            case terminal_codec::actor_create_result_t::created:
                set_actor (*creation.mutable_case_2 ());
                break;
            case terminal_codec::actor_create_result_t::rejected:
                creation.mutable_case_3 ();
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
    if (const auto error = wire::validate (terminal))
        throw std::invalid_argument (std::string (error->rule));
    std::vector<std::byte> result (terminal.ByteSizeLong ());
    if (!terminal.SerializeToArray (result.data (), static_cast<int> (result.size ())))
        throw std::invalid_argument ("creation terminal protobuf serialization failed");
    return result;
}

actor_create_result_t actor_result_from_terminal (
  const creation_terminal_record_t &terminal,
  const node_rid_t &target_node_rid,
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
        throw framework_exception_t (framework_error_kind_t::data_lost,
                                     std::string (error->rule));
    if (decoded.terminal_result () != proto::REQUEST_TERMINAL_RESULT_OK)
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "Actor creation operation previously failed");
    const auto actor_from = [&] (const auto &entry) {
        return ::zlink::framework::detail::actor_ref_access_t::make (
          target_node_rid, stable_type, entry.actor_id (), entry.actor_object_generation ());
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
    return actor_create_rejected_t{std::move (reply)};
}

} // namespace zlink::framework::runtime::mesh_node_host_service_detail

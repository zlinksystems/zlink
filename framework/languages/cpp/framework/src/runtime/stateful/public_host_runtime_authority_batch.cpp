/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/stateful/public_host_runtime_internal.hpp"
#include "runtime/stateful/public_host_runtime_authority_shared.hpp"

#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/session_binding_diagnostics.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/stateful/relocation_transfer.hpp"

#include <algorithm>
#include <exception>
#include <functional>
#include <iomanip>
#include <limits>
#include <ranges>
#include <runtime/locations/location_repository.hpp>
#include <service_wire_codec_types.hpp>
#include <service_wire_constants.hpp>
#include <service_wire_pilot_codec.hpp>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <zlink/framework/contracts/detail/handler_invocation.hpp>

namespace zlink::framework::runtime::host
{

using public_host_runtime_detail::session_relocation_key;
using public_host_runtime_detail::stateful_failure_pair;
using public_host_runtime_detail::trace_mesh_host_enabled;
using ::zlink::framework::detail::mesh_trace_enabled;

namespace
{
task_t<std::optional<mesh_node_host_service_detail::user_spot_creation_terminal_t>>
record_user_spot_creation_terminal (
  location_repository_t &store,
  const protocol::user_spot_create_header_t &request,
  const creation_operation_identity_t &operation,
  const object_creation_key_t &key,
  const object_reservation_fence_t &fence,
  bool rejected,
  const std::optional<protocol::application_payload_t> &reply = std::nullopt)
{
    namespace codec = protocol::generated::detail;
    creation_terminal_publication_t publication{
      operation,
      rejected ? mesh_node_host_service_detail::actor_terminal_envelope (
                   codec::request_terminal_result_t::ok, codec::framework_error_code_t::none,
                   codec::actor_create_result_t::rejected, std::nullopt, reply)
               : mesh_node_host_service_detail::creation_failed_envelope (key.kind),
      messaging::request_deadline_utc_from_unix_ms (request.deadline_unix_ms)};
    object_creation_completion_t completion;
    if (rejected)
        completion = object_creation_rejected_t{std::move (publication)};
    else
        completion = object_creation_failed_t{std::move (publication)};
    const auto completed = co_await store.complete_creation ({key, fence, std::move (completion)});
    const creation_terminal_record_t *stored = nullptr;
    if (const auto *done = std::get_if<object_creation_completed_result_t> (&completed))
        stored = &done->terminal;
    else if (const auto *again =
               std::get_if<object_creation_already_completed_result_t> (&completed))
        stored = &again->terminal;
    if (!stored)
        co_return std::nullopt;
    co_return mesh_node_host_service_detail::decode_user_spot_creation_terminal (
      stored->terminal_envelope, request);
}

task_t<user_spot_materialize_result_t> materialize_user_spot (user_spot_materializer_t materializer,
                                                              stateful::object_ref_t object,
                                                              std::string stable_type,
                                                              std::vector<std::byte> payload)
{
    // The callback can settle after its caller has timed out. Keep its inputs alive.
    co_return co_await materializer (object, stable_type, payload);
}

bool user_spot_operation_replay_expired (std::uint64_t deadline_unix_ms,
                                         std::int64_t now_unix_ms,
                                         std::chrono::milliseconds replay_retention)
{
    return now_unix_ms >= 0 && static_cast<std::uint64_t> (now_unix_ms) > deadline_unix_ms
           && static_cast<std::uint64_t> (now_unix_ms) - deadline_unix_ms
                > static_cast<std::uint64_t> (
                  std::max<std::int64_t> (0, replay_retention.count ()));
}

void append_u32 (std::vector<std::uint8_t> &out, std::uint32_t value)
{
    out.push_back (static_cast<std::uint8_t> ((value >> 24u) & 0xffu));
    out.push_back (static_cast<std::uint8_t> ((value >> 16u) & 0xffu));
    out.push_back (static_cast<std::uint8_t> ((value >> 8u) & 0xffu));
    out.push_back (static_cast<std::uint8_t> (value & 0xffu));
}

std::uint32_t read_u32 (const std::vector<std::uint8_t> &bytes, std::size_t &offset)
{
    if (offset + 4 > bytes.size ()) {
        throw protocol::service_wire_error_t ("framework multipart payload is truncated");
    }
    const auto value = (static_cast<std::uint32_t> (bytes[offset]) << 24u)
                       | (static_cast<std::uint32_t> (bytes[offset + 1]) << 16u)
                       | (static_cast<std::uint32_t> (bytes[offset + 2]) << 8u)
                       | static_cast<std::uint32_t> (bytes[offset + 3]);
    offset += 4;
    return value;
}

struct canonical_actor_join_decode_t
{
    protocol::actor_join_request_t request;
    std::optional<protocol::application_payload_t> payload;
};

std::optional<canonical_actor_join_decode_t>
try_decode_canonical_actor_join (const std::vector<std::vector<std::uint8_t>> &parts)
{
    try {
        const auto decoded = protocol::decode_actor_join_28 (parts);
        canonical_actor_join_decode_t result{
          protocol::actor_join_request_t{
            decoded.correlation,
            protocol::actor_route_fence_t{decoded.actor.id, decoded.actor.generation,
                                          decoded.actor.target_node_rid,
                                          decoded.actor.target_node_generation,
                                          decoded.actor.expected_authority_owner_generation,
                                          decoded.actor.expected_owner_lease_generation},
            decoded.entry,
            protocol::spot_route_fence_t{decoded.target_spot.id, decoded.target_spot.generation,
                                         decoded.target_spot.target_node_rid,
                                         decoded.target_spot.target_node_generation,
                                         decoded.target_spot.expected_authority_owner_generation,
                                         decoded.target_spot.expected_owner_lease_generation}},
          std::nullopt};
        if (decoded.payload) {
            result.payload = protocol::application_payload_t{decoded.payload->packet_name,
                                                             decoded.payload->content_type,
                                                             decoded.payload->payload};
        }
        return result;
    }
    catch (const std::exception &) {
        return std::nullopt;
    }
}

std::string user_spot_operation_key (const std::vector<std::uint8_t> &source,
                                     std::uint64_t source_generation,
                                     const protocol::wire_operation_id_t &operation)
{
    std::ostringstream stream;
    stream << std::hex << std::setfill ('0');
    for (const auto value : source)
        stream << std::setw (2) << static_cast<unsigned> (value);
    stream << ':' << source_generation << ':' << operation.high << ':' << operation.low;
    return stream.str ();
}

std::uint64_t unix_milliseconds_now ()
{
    return static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                         std::chrono::system_clock::now ().time_since_epoch ())
                                         .count ());
}

zlink::framework::object_reservation_fence_t
public_fence (const protocol::user_spot_reservation_fence_t &wire,
              const std::string &mesh_name,
              const std::string &stable_type)
{
    if (wire.target_owner_lease_generation
        > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ()))
        throw protocol::service_wire_error_t (
          "target owner lease generation exceeds the public Store range");
    return {
      wire.reservation_id,
      wire.expected_store_version,
      wire.object_generation,
      wire.authority_owner_generation,
      {mesh_name,
       node_rid_t::from_string (
         zlink::routing_id_t::from (wire.target_node_routing_id).to_string ()),
       wire.target_node_generation,
       {wire.target_owner_id, static_cast<std::int64_t> (wire.target_owner_lease_generation)}},
      {0, wire.pending_capacity_delta,
       spot_type_capacity_delta_t{placement_object_kind_t::user_spot, stable_type,
                                  wire.pending_capacity_delta}}};
}
} // namespace

task_t<std::pair<std::size_t, receive_batch_budget_t>>
public_host_runtime_t::dispatch_user_spot_batch (
  std::shared_ptr<location_repository_t> store,
  user_spot_materializer_t materializer,
  user_spot_closer_t user_spot_closer,
  actor_destroy_target_t actor_destroy_target,
  actor_create_operation_target_t actor_create_target,
  actor_join_operation_target_t actor_join_target,
  std::function<std::optional<location_owner_token_t> ()> session_route_owner_resolver,
  std::function<void (const protocol::message_follow_notice_t &)> message_follow_handler,
  bound_session_operations_t bound_session_operations,
  std::function<void (const protocol::session_relocation_route_t &)>
    late_session_route_update_reporter,
  receive_batch_budget_t infrastructure_budget,
  std::size_t count,
  std::shared_ptr<mesh::service_mailbox_claim_t> claim)
{
    struct instance_input_t
    {
        std::vector<zlink::message_t> parts;
        std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply;
        std::uint64_t peer_generation;
    };
    using retained_input_t = std::variant<instance_input_t, mesh::service_mailbox_record_t *>;
    for (std::size_t index = 0; index < claim->claimed_messages; ++index) {
        const mesh::service_mailbox_t::claim_handle_t slot{claim, index};
        std::optional<protocol::instance_spot_activation_header_t> activation;
        auto ingress = _transport->mailbox ().take_unless (
          slot, [&activation] (auto &original) -> std::optional<retained_input_t> {
              try {
                  const auto kind = original.service_header ().kind;
                  // Only this infrastructure claim can take or release this original.
                  if (kind == protocol::command::relocationPrepare)
                      return retained_input_t{&original};
                  if (kind != protocol::command::instanceSpot)
                      return std::nullopt;
                  activation = protocol::decode_instance_spot_activation_header (
                    protocol::message_bytes (original.parts ().front ()));
                  if (activation->target.authority_owner_generation == 0)
                      return std::nullopt;
                  instance_input_t input{
                    {}, original.reply_source (), original.source_node_generation};
                  input.parts.reserve (original.parts ().size ());
                  for (const auto &part : original.parts ())
                      input.parts.push_back (part.copy ());
                  return retained_input_t{std::move (input)};
              }
              catch (const protocol::service_wire_error_t &) {
                  return std::nullopt; // The ordinary infrastructure path owns rejection.
              }
          });
        auto *original = std::get_if<mesh::service_mailbox_record_t> (&ingress);
        auto *retained = std::get_if<retained_input_t> (&ingress);
        const auto *ready_input = retained ? std::get_if<instance_input_t> (retained) : nullptr;
        const bool retained_prepare = retained && !ready_input;
        if (retained_prepare)
            original = std::get<mesh::service_mailbox_record_t *> (*retained);
        if (!original && !ready_input)
            continue;
        const auto &parts = ready_input ? ready_input->parts : original->parts ();
        std::size_t record_bytes = 0;
        for (const auto &part : parts)
            record_bytes = part.size () > std::numeric_limits<std::size_t>::max () - record_bytes
                             ? std::numeric_limits<std::size_t>::max ()
                             : record_bytes + part.size ();
        infrastructure_budget.account (record_bytes);
        ++count;
        activation_terminal_t preparation_terminal;
        std::optional<std::pair<std::uint32_t, std::uint32_t>> dispatch_failure;
        const messaging::request_failure_mapper_t failure_mapper;
        std::optional<protocol::command> kind;
        try {
            kind = ready_input ? protocol::command::instanceSpot : original->service_header ().kind;
            if (kind == protocol::command::instanceSpot
                || kind == protocol::command::instanceSpotFollow) {
                const auto header = protocol::message_bytes (parts.front ());
                const bool followed = kind == protocol::command::instanceSpotFollow;
                auto request = activation ? std::move (*activation)
                               : followed
                                 ? protocol::decode_instance_spot_follow_header (header)
                                 : protocol::decode_instance_spot_activation_header (header);
                if (parts.size () != (request.has_metadata ? 3u : 2u))
                    throw protocol::service_wire_error_t (
                      "Instance Spot activation has an invalid part count");
                std::optional<std::vector<std::uint8_t>> metadata;
                if (request.has_metadata)
                    metadata = parts[1].to_bytes ();
                const auto &payload = parts.back ();
                if (ready_input && !request.request) {
                    const auto &peer = ready_input->reply->source_routing_id;
                    const auto peer_generation = ready_input->peer_generation;
                    if (co_await accept_relocated_instance_spot_send (request, metadata, payload,
                                                                      peer, peer_generation)) {
                        (void) _transport->mailbox ().take (slot);
                        continue;
                    }
                    if (request.source_node_routing_id != peer
                        || (peer_generation != 0
                            && request.source_node_generation != peer_generation))
                        throw protocol::service_wire_error_t (
                          "Instance Spot relay has no matching target attempt");
                }
                if (!request.request && request.target.authority_owner_generation != 0) {
                    const bool invalid_follow =
                      followed
                      && (request.target.target_node_routing_id
                            != _options.mesh.descriptor.node_routing_id
                          || request.target.target_node_generation
                               != _options.mesh.descriptor.lifecycle_generation);
                    auto route = stateful::stateful_error_t::conflict;
                    if (!invalid_follow)
                        route = co_await _objects.forward_committed_instance_spot (
                          request, metadata, payload);
                    if (route != stateful::stateful_error_t::not_found) {
                        if (ready_input)
                            (void) _transport->mailbox ().take (slot);
                        if (route != stateful::stateful_error_t::none)
                            stateful::report_instance_spot_follow_drop (*_transport, request,
                                                                        payload);
                        continue;
                    }
                }
                auto application = protocol::decode_application_payload (
                  protocol::message_bytes (payload), capture_flow ());
                auto running = dispatch_instance_spot_activation (
                  {std::move (request), std::move (metadata), std::move (application)},
                  ready_input ? ready_input->reply : original->reply_source (), {},
                  ready_input ? std::make_optional (slot) : std::nullopt);
                if (ready_input) {
                    // Admission must own the original before visiting the next claim slot.
                    co_await std::move (running);
                    (void) _transport->mailbox ().take (slot);
                } else {
                    detail::observe_task_terminal (
                      running, [self = shared_from_this ()] (const result_t<void> &result) {
                          if (!result)
                              self->_options.mesh.runtime_failures->report (result.exception ());
                      });
                }
                continue;
            }
            auto &mailbox_record = *original;
            const auto wire = mailbox_record.service_header ();
            if (wire.kind == protocol::command::actorLeft) {
                if (_actor_left_target) {
                    auto command = protocol::decode_actor_left (
                      protocol::message_bytes (mailbox_record.parts ().front ()));
                    auto pending =
                      _actor_left_target (std::move (command), mailbox_record.source_routing_id,
                                          mailbox_record.source_node_generation);
                    detail::observe_task_completion (pending, [] (const result_t<void> &result) {
                        if (!result && result.error ())
                            trace_mesh_host ("actor-left-failed", result.error ()->what ());
                    });
                }
                continue;
            }
            if (wire.kind == protocol::command::actorDestroy) {
                if (actor_destroy_target) {
                    auto command = protocol::decode_actor_destroy (
                      protocol::message_bytes (mailbox_record.parts ().front ()));
                    auto pending = actor_destroy_target (std::move (command.actor));
                    detail::observe_task_completion (pending, [] (const result_t<bool> &result) {
                        if (!result && result.error ())
                            trace_mesh_host ("actor-destroy-failed", result.error ()->what ());
                    });
                }
                continue;
            }
            if (wire.kind == protocol::command::messageFollow) {
                if (mailbox_record.parts ().size () != 1
                    || mailbox_record.source_node_generation == 0)
                    continue;
                const auto notice = protocol::decode_message_follow (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                if (message_follow_handler) {
                    try {
                        message_follow_handler (notice);
                    }
                    catch (...) {
                        _options.mesh.runtime_failures->report (std::current_exception ());
                    }
                }
                continue;
            }
            if (wire.kind == protocol::command::boundSessionBind) {
                const auto bind = protocol::decode_bound_session_bind (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                const auto local = status ();
                const auto actor = co_await _objects.find_async (stateful::object_kind_t::actor,
                                                                 bind.actor.actor_id);
                const auto authority_matches = bound_session_bind_actor_matches (
                  bind.actor, actor, local.routing_id (), local.lifecycle_generation ());
                const auto admission = classify_bound_session_bind_admission (authority_matches);
                trace_mesh_host ("bound-session-bind-admission",
                                 "actor=" + bind.actor.actor_id + " admission="
                                   + (admission == bound_session_bind_admission_t::ready ? "ready"
                                      : admission == bound_session_bind_admission_t::stale_route
                                        ? "stale_route"
                                        : "actor_not_ready")
                                   + " requested_authority="
                                   + std::to_string (bind.actor.authority_owner_generation)
                                   + " requested_lease="
                                   + std::to_string (bind.actor.owner_lease_generation)
                                   + " authority_matches=" + (authority_matches ? "true" : "false")
                                   + " local_actor=" + (actor ? "found" : "missing"));
                bound_session_bind_operation_result_t operation_result{
                  stateful::stateful_error_t::conflict, std::nullopt};
                bool terminal_replied = false;
                const auto session_owner_rid = mailbox_record.source_rid ();
                std::optional<location_owner_token_t> session_owner;
                if (admission == bound_session_bind_admission_t::ready
                    && bound_session_operations.bind && bound_session_operations.session_owner)
                    session_owner = co_await bound_session_operations.session_owner (
                      session_owner_rid, mailbox_record.source_node_generation);
                if (admission == bound_session_bind_admission_t::ready && session_owner) {
                    operation_result = co_await bound_session_operations.bind (
                      bind, session_owner_rid, mailbox_record.source_node_generation,
                      *session_owner,
                      [this, &mailbox_record,
                       &terminal_replied] (std::uint32_t terminal, std::uint32_t failure,
                                           std::optional<protocol::stream_bind_reply_tail_t> tail) {
                          terminal_replied = _transport->reply_bound_session_bind (
                            mailbox_record, terminal, failure, std::move (tail));
                          return terminal_replied;
                      });
                }
                // One terminal per bind. Session-Actor binding §4: without the Session
                // owner descriptor the bind is Unavailable.
                using terminal_t = protocol::request_terminal_result;
                using code_t = protocol::framework_error_code;
                const auto [terminal, code] =
                  operation_result.terminal_result
                    ? std::pair{static_cast<terminal_t> (*operation_result.terminal_result),
                                static_cast<code_t> (operation_result.failure_code)}
                  : operation_result.error == stateful::stateful_error_t::none
                    ? std::pair{terminal_t::ok, code_t::none}
                  : admission == bound_session_bind_admission_t::stale_route
                    ? std::pair{terminal_t::conflict, code_t::actorLocationStale}
                  : admission == bound_session_bind_admission_t::actor_not_ready
                    ? std::pair{terminal_t::busy, code_t::none}
                    : std::pair{terminal_t::internalError, code_t::routeNotConnected};
                const auto replied =
                  terminal_replied
                  || _transport->reply_bound_session_bind (
                    mailbox_record, static_cast<std::uint32_t> (terminal),
                    static_cast<std::uint32_t> (code), operation_result.reply_tail);
                if (replied && operation_result.replacement) {
                    (void) co_await _transport->send_bound_session_replaced (
                      operation_result.replacement->retired_session.session_owner_node_routing_id,
                      *operation_result.replacement);
                }
                continue;
            }
            if (wire.kind == protocol::command::boundSessionClose) {
                const auto request = protocol::decode_bound_session_close (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                const auto local = status ();
                // Session-Actor binding §4: compare with this host's current
                // descriptor identity.
                const auto owner =
                  session_route_owner_resolver ? session_route_owner_resolver () : std::nullopt;
                auto closed = result_t<void>::failure (framework_error_kind_t::unavailable,
                                                       "Session owner has no live descriptor");
                if (owner && owner->lease_generation > 0)
                    closed = co_await runtime::await_result (_sessions.close_current (
                      request, {local.routing_id ().to_bytes (),
                                local.lifecycle_generation (),
                                owner->owner_id,
                                static_cast<std::uint64_t> (owner->lease_generation),
                                {},
                                0}));
                const auto failure =
                  closed
                    ? std::optional<messaging::request_wire_failure_t>{}
                    : messaging::request_failure_mapper_t{}.target_failure_reply (*closed.error ());
                _transport->reply_bound_session_bind (
                  mailbox_record,
                  failure ? failure->terminal_result
                          : static_cast<std::uint32_t> (protocol::request_terminal_result::ok),
                  failure ? failure->failure_code
                          : static_cast<std::uint32_t> (protocol::framework_error_code::none));
                continue;
            }
            if (wire.kind == protocol::command::boundSessionReplaced) {
                const auto replacement = protocol::decode_bound_session_replaced (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                trace_mesh_host ("bound-session-replacement-received",
                                 "actor=" + replacement.actor_authority.actor_id);
                if (bound_session_operations.replaced)
                    bound_session_operations.replaced (replacement);
                continue;
            }
            if (wire.kind == protocol::command::relocationPrepare) {
                if (!mailbox_record.reply_token () || !session_route_owner_resolver) {
                    (void) _transport->mailbox ().take (slot);
                    continue;
                }
                const auto received_at =
                  std::get<std::chrono::steady_clock::time_point> (mailbox_record.received_at);
                const auto control = protocol::decode_relocation_control (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                const auto *prepare = std::get_if<protocol::relocation_prepare_t> (&control);
                const auto local = status ();
                const auto owner = session_route_owner_resolver ();
                if (!prepare || !owner
                    || prepare->initiator_role != protocol::relocation_role_t::source
                    || prepare->target.target_node_routing_id != local.routing_id ().to_bytes ()
                    || prepare->target.target_node_generation != local.lifecycle_generation ()
                    || prepare->target.target_owner_id != owner->owner_id
                    || prepare->target.target_owner_lease_generation
                         != static_cast<std::uint64_t> (owner->lease_generation)
                    || prepare->source_node_routing_id != mailbox_record.source_routing_id
                    || prepare->source_node_generation != mailbox_record.source_node_generation) {
                    (void) _transport->mailbox ().take (slot);
                    continue;
                }

                const relocation_attempt_key_t key{prepare->relocation.high,
                                                   prepare->relocation.low,
                                                   prepare->target_attempt_generation};
                enum class prepare_state_t
                {
                    fresh,
                    duplicate,
                    conflict,
                    rejected
                };
                const auto deadline =
                  messaging::request_deadline_from_unix_ms (prepare->deadline_unix_ms);
                const auto [prepare_state, prior_ready, other_attempt] =
                  co_await _relocation_session_terminal_lane.run_task ([&] {
                      using state_t =
                        std::tuple<prepare_state_t, std::shared_ptr<task_completion_source_t<void>>,
                                   bool>;
                      const auto attempt = _relocation_target_attempts.find (key);
                      if (attempt != _relocation_target_attempts.end ())
                          return attempt->second.prepare == *prepare && attempt->second.pending
                                   ? state_t{prepare_state_t::duplicate,
                                             attempt->second.pending->ready, false}
                                   : state_t{prepare_state_t::conflict, nullptr, false};
                      const auto assembly = _relocation_assemblies.find (key);
                      if (assembly != _relocation_assemblies.end ()) {
                          if (assembly->second.prepare != *prepare)
                              return state_t{prepare_state_t::conflict, nullptr, false};
                          return state_t{prepare_state_t::duplicate, assembly->second.ready, false};
                      }
                      if (prepare->payload_total_length == 0
                          || prepare->payload_total_length > protocol::relocationLogicalBytes
                          || prepare->payload_chunk_count == 0
                          || prepare->payload_chunk_count > protocol::relocationChunkCount)
                          return state_t{prepare_state_t::conflict, nullptr, false};
                      if (_options.mesh.shutdown_admission_seal->load (std::memory_order_acquire)
                          || local.state == node_status_t::state_t::draining
                          || local.state == node_status_t::state_t::stopped
                          || local.state == node_status_t::state_t::error)
                          return state_t{prepare_state_t::rejected, nullptr, false};
                      if (prepare->object.kind != protocol::relocation_object_kind_t::actor)
                          return state_t{prepare_state_t::fresh, nullptr, false};
                      const relocation_attempt_key_t first{prepare->relocation.high,
                                                           prepare->relocation.low, 0};
                      const auto same_relocation = [&] (const auto &candidate) {
                          return std::get<0> (candidate) == prepare->relocation.high
                                 && std::get<1> (candidate) == prepare->relocation.low;
                      };
                      const auto assembly_for_transfer = _relocation_assemblies.lower_bound (first);
                      const auto attempt_for_transfer =
                        _relocation_target_attempts.lower_bound (first);
                      const bool other_attempt =
                        (assembly_for_transfer != _relocation_assemblies.end ()
                         && same_relocation (assembly_for_transfer->first))
                        || (attempt_for_transfer != _relocation_target_attempts.end ()
                            && same_relocation (attempt_for_transfer->first));
                      return state_t{prepare_state_t::fresh, nullptr, other_attempt};
                  });

                const auto ready = prepare_state == prepare_state_t::fresh
                                     ? std::make_shared<task_completion_source_t<void>> ()
                                     : nullptr;
                std::optional<result_t<void>> join_prepare;
                if (_actor_join_relocation_prepare_validator)
                    join_prepare = co_await _actor_join_relocation_prepare_validator (
                      *prepare, received_at, deadline, other_attempt ? nullptr : ready);
                // The sweep can see the original until the admission decision completes.
                auto request = _transport->mailbox ().take (slot);
                // The active batch owns this FIFO slot through validation, even during mailbox close.
                if (!request)
                    continue;
                const auto reply_failed = [&] (framework_error_kind_t failure) {
                    (void) _transport->reply_relocation_failed (
                      *request,
                      protocol::relocation_failed_t{
                        prepare->relocation, prepare->target_attempt_generation,
                        prepare->coordinator, prepare->target, prepare->object,
                        protocol::relocation_role_t::target,
                        messaging::request_failure_mapper_t{}.target_failure_code (failure)});
                };
                if (join_prepare && !*join_prepare) {
                    reply_failed (join_prepare->error_kind ());
                } else if (join_prepare && other_attempt) {
                    reply_failed (framework_error_kind_t::unavailable);
                } else if (prepare_state == prepare_state_t::fresh) {
                    // PREPARE and State use the same infrastructure mailbox owner.
                    // Keep its claim until the admitted assembly is visible.
                    const auto installed =
                      co_await _relocation_session_terminal_lane.run_task ([&] {
                          if (_options.mesh.shutdown_admission_seal->load (
                                std::memory_order_acquire))
                              return false;
                          const auto expires_at = join_prepare ? deadline
                                                               : std::chrono::steady_clock::now ()
                                                                   + relocation_assembly_retention;
                          _relocation_assemblies.emplace (
                            key, pending_relocation_assembly_t{
                                   *prepare, std::move (*request),
                                   stateful::relocation_state_assembly_t{
                                     prepare->relocation,
                                     prepare->target_attempt_generation,
                                     prepare->coordinator,
                                     prepare->object,
                                     {prepare->payload_total_length, prepare->payload_chunk_count,
                                      prepare->payload_checksum_crc32c}},
                                   expires_at, ready});
                          lower_relocation_next_due_on_lane (expires_at);
                          return true;
                      });
                    if (!installed) {
                        ready->complete (result_t<void>::failure (
                          framework_error_kind_t::shutting_down, "Relocation admission stopped"));
                        reply_failed (framework_error_kind_t::shutting_down);
                    }
                } else if (prepare_state == prepare_state_t::duplicate) {
                    if (!join_prepare)
                        co_await _relocation_session_terminal_lane.run_task ([&] {
                            const auto assembly = _relocation_assemblies.find (key);
                            if (assembly == _relocation_assemblies.end ()
                                || assembly->second.ready != prior_ready)
                                return;
                            assembly->second.expires_at =
                              std::chrono::steady_clock::now () + relocation_assembly_retention;
                            lower_relocation_next_due_on_lane (assembly->second.expires_at);
                        });
                    observe_relocation_ready (prior_ready, std::move (*request), *prepare);
                } else {
                    reply_failed (prepare_state == prepare_state_t::conflict
                                    ? framework_error_kind_t::protocol_error
                                    : framework_error_kind_t::shutting_down);
                }
                continue;
            }
            if (wire.kind == protocol::command::relocationState) {
                if (mailbox_record.parts ().size () != 1)
                    continue;
                const auto control = protocol::decode_relocation_control (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                const auto *state = std::get_if<protocol::relocation_state_t> (&control);
                if (!state || state->sender_role != protocol::relocation_role_t::source
                    || state->chunk_data.empty ())
                    continue;
                const relocation_attempt_key_t key{state->relocation.high, state->relocation.low,
                                                   state->target_attempt_generation};
                std::shared_ptr<pending_relocation_assembly_t> completed;
                std::optional<pending_relocation_assembly_t> failed;
                const auto assembly_current =
                  co_await _relocation_session_terminal_lane.run_task ([&] {
                      const auto found = _relocation_assemblies.find (key);
                      if (found == _relocation_assemblies.end ()
                          || found->second.prepare.coordinator != state->coordinator
                          || found->second.prepare.object != state->object
                          || found->second.prepare.source_node_routing_id
                               != mailbox_record.source_routing_id
                          || found->second.prepare.source_node_generation
                               != mailbox_record.source_node_generation)
                          return false;
                      const auto accepted = found->second.assembly.accept (*state);
                      if (accepted == stateful::relocation_assembly_result_t::conflict) {
                          failed.emplace (std::move (found->second));
                          _relocation_assemblies.erase (found);
                      } else if (accepted == stateful::relocation_assembly_result_t::completed) {
                          completed = std::make_shared<pending_relocation_assembly_t> (
                            std::move (found->second));
                          relocation_target_attempt_t attempt;
                          attempt.prepare = completed->prepare;
                          attempt.pending = completed;
                          attempt.terminal = std::make_shared<task_completion_source_t<void>> ();
                          lower_relocation_next_due_on_lane (relocation_due_now);
                          _relocation_target_attempts.emplace (key, std::move (attempt));
                          _relocation_assemblies.erase (found);
                      }
                      return true;
                  });
                if (!assembly_current)
                    continue;
                if (failed)
                    reply_relocation_assembly_failure (
                      *failed, protocol::framework_error_code::relocationDataLost);
                if (completed)
                    complete_relocation_assembly (key, std::move (completed));
                continue;
            }
            if (wire.kind == protocol::command::relocationCutover) {
                if (mailbox_record.parts ().size () != 1)
                    continue;
                const auto control = protocol::decode_relocation_control (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                const auto *cutover = std::get_if<protocol::relocation_cutover_t> (&control);
                if (!cutover || cutover->sender_role != protocol::relocation_role_t::source)
                    continue;
                const relocation_attempt_key_t key{cutover->relocation.high,
                                                   cutover->relocation.low,
                                                   cutover->target_attempt_generation};
                std::shared_ptr<std::vector<store_put_t>> replies;
                location_owner_token_t writer;
                std::optional<std::vector<
                  std::tuple<stateful::object_ref_t, protocol::relocation_data_t, std::uint64_t>>>
                  verified;
                std::optional<relocation_target_attempt_t> mismatched;
                co_await _relocation_session_terminal_lane.run_task ([&] {
                    const auto found = _relocation_target_attempts.find (key);
                    if (found == _relocation_target_attempts.end ()
                        || !relocation_target_wire_ready (found->second)
                        || found->second.prepare.coordinator != cutover->coordinator
                        || found->second.prepare.object != cutover->object
                        || found->second.prepare.source_node_routing_id
                             != mailbox_record.source_routing_id
                        || found->second.prepare.source_node_generation
                             != mailbox_record.source_node_generation
                        || _options.mesh.shutdown_admission_seal->load (std::memory_order_acquire)
                        || found->second.phase != relocation_target_phase_t::waiting_cutover) {
                        /* Late or duplicate cutover (28 §4.4): the
                           * boundary already resolved and is never
                           * re-verified or changed. */
                        return;
                    }
                    /* The batch the source sent right before this
                       * cutover on the ordered connection is the
                       * received suffix of the declared length; a
                       * retransmitted whole batch replaces any partial
                       * earlier copy (28 §4.4). */
                    auto &batch = found->second.boundary_batch;
                    const auto count = cutover->boundary_record_count;
                    bool matches = count <= batch.size ();
                    if (matches) {
                        const auto records = std::ranges::subrange (
                          batch.end () - static_cast<std::ptrdiff_t> (count), batch.end ());
                        matches = stateful::compute_relocation_boundary_checksum (
                                    records,
                                    [] (const auto &entry) -> const protocol::relocation_data_t & {
                                        return std::get<1> (entry);
                                    })
                                  == cutover->boundary_checksum_crc32c;
                    }
                    if (matches) {
                        found->second.phase = relocation_target_phase_t::cutover_received;
                        set_relocation_finalize_at_on_lane (
                          found->second, std::chrono::steady_clock::time_point::max ());
                        replies = found->second.replies;
                        const auto &target = found->second.prepare.target;
                        writer = {target.target_owner_id,
                                  static_cast<std::int64_t> (target.target_owner_lease_generation)};
                        verified.emplace (std::make_move_iterator (
                                            batch.end () - static_cast<std::ptrdiff_t> (count)),
                                          std::make_move_iterator (batch.end ()));
                        batch.clear ();
                        return;
                    }
                    /* Ordered connection: a declared batch that does
                       * not match what arrived before it is an
                       * implementation defect, not a retryable
                       * condition (28 §4.4) — no CAS on a possibly
                       * incomplete batch; discard the staging. */
                    mismatched = take_relocation_target_discard (found->second);
                });
                if (verified) {
                    bool staged = true;
                    try {
                        for (const auto &[target, data, participant_id] : *verified) {
                            if (!co_await stage_relocation_record (target, data, participant_id,
                                                                   writer, *replies)) {
                                staged = false;
                                break;
                            }
                        }
                    }
                    catch (...) {
                        _options.mesh.runtime_failures->report (std::current_exception ());
                        staged = false;
                    }
                    co_await _relocation_session_terminal_lane.run_task ([&] {
                        const auto found = _relocation_target_attempts.find (key);
                        if (found == _relocation_target_attempts.end ())
                            return;
                        if (staged) {
                            set_relocation_finalize_at_on_lane (found->second,
                                                                std::chrono::steady_clock::now ());
                            return;
                        }
                        mismatched = take_relocation_target_discard (found->second);
                    });
                    if (staged)
                        start_relocation_target_finalize (key);
                }
                if (mismatched) {
                    std::vector<relocation_target_attempt_t> cleanup;
                    cleanup.push_back (std::move (*mismatched));
                    co_await discard_relocation_target_attempts (std::move (cleanup));
                }
                continue;
            }
            if (wire.kind == protocol::command::relocationData
                || wire.kind == protocol::command::replyRelay
                || wire.kind == protocol::command::replyRelayAck) {
                (void) co_await _relocation_wire->process (mailbox_record);
                continue;
            }
            if (wire.kind != protocol::command::sessionRelocationSeal
                && wire.kind != protocol::command::sessionRelocationRoute
                && wire.kind != protocol::command::userSpotCreate
                && wire.kind != protocol::command::userSpotClose
                && wire.kind != protocol::command::actorCreate
                && wire.kind != protocol::command::actorJoin)
                throw protocol::service_wire_error_t ("unsupported infrastructure mailbox command");

            if (wire.kind == protocol::command::sessionRelocationSeal) {
                if (mailbox_record.parts ().size () != 1)
                    continue;
                const auto seal = [&] {
                    try {
                        return protocol::decode_session_relocation_seal (
                          protocol::message_bytes (mailbox_record.parts ().front ()));
                    }
                    catch (const protocol::service_wire_error_t &) {
                        detail::dispatch_error_reporter_t (_options.mesh.dispatch)
                          .report_lazy ([&] {
                              message_dispatch_error_event_t event{};
                              event.surface = dispatch_error_surface_t::stream_session;
                              event.message_kind = dispatch_message_kind_t::control;
                              event.reason = detail::dispatch_reason_from_error (
                                framework_error_kind_t::protocol_error);
                              event.action = dispatch_error_action_t::drop;
                              event.packet_name = "sessionRelocationSeal";
                              event.source_rid = mailbox_record.source_rid ().to_hex ();
                              event.exception = std::current_exception ();
                              return event;
                          });
                        throw;
                    }
                }();
                const auto owner =
                  session_route_owner_resolver ? session_route_owner_resolver () : std::nullopt;
                if (!owner) {
                    detail::trace_session_binding_control_drop (
                      _options.mesh.dispatch, mailbox_record.source_routing_id, seal.actor.actor_id,
                      "sessionRelocationSeal", message_flow_reason_t::location_unavailable);
                    continue;
                }
                const auto reconcile = _transport->peer_reconcile ();
                const auto [accepted, immediate] = admit_session_relocation_seal (
                  seal, *owner, mailbox_record.source_routing_id, {}, reconcile);
                if (!accepted) {
                    detail::trace_session_binding_control_drop (
                      _options.mesh.dispatch, mailbox_record.source_routing_id, seal.actor.actor_id,
                      "sessionRelocationSeal", message_flow_reason_t::stale_target);
                    continue;
                }
                if (immediate)
                    (void) co_await _transport->send_session_relocation_sealed (
                      mailbox_record.source_routing_id, *immediate);
                continue;
            }

            if (wire.kind == protocol::command::sessionRelocationRoute) {
                if (mailbox_record.parts ().size () != 1 || !session_route_owner_resolver) {
                    continue;
                }
                const auto route = protocol::decode_session_relocation_route (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                const auto authenticated_sender =
                  route.route.action == protocol::session_relocation_route_action_t::commit
                    ? route.sender_role == protocol::relocation_role_t::target
                        && mailbox_record.source_node_generation != 0
                        && mailbox_record.source_routing_id == route.route.target_node_routing_id
                        && mailbox_record.source_node_generation
                             == route.route.target_node_generation
                    : route.sender_role == protocol::relocation_role_t::source
                        && mailbox_record.source_node_generation != 0
                        && mailbox_record.source_routing_id == route.coordinator.node_routing_id
                        && mailbox_record.source_node_generation
                             == route.coordinator.node_generation;
                if (!authenticated_sender) {
                    continue;
                }

                const auto owner = session_route_owner_resolver ();
                if (!owner || owner->owner_id != route.session_owner_id
                    || route.session_owner_lease_generation
                         > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ())
                    || owner->lease_generation
                         != static_cast<std::int64_t> (route.session_owner_lease_generation)) {
                    continue;
                }

                const auto relocation_key = session_relocation_key (route);
                bool late_session_route_update = false;
                const auto route_matches_seal =
                  co_await _relocation_session_terminal_lane.run_task ([&] {
                      const auto sealed = _session_seal_terminals.find (relocation_key);
                      if (sealed == _session_seal_terminals.end () || sealed->second.consumed
                          || sealed->second.sealed.seal_result
                               == protocol::session_relocation_seal_result_t::binding_absent) {
                          late_session_route_update = true;
                          return true;
                      }
                      if (!sealed->second.ready
                          || sealed->second.seal.relocation != route.relocation
                          || sealed->second.seal.actor.actor_id != route.actor.actor_id
                          || sealed->second.seal.actor.object_generation
                               != route.actor.object_generation
                          || sealed->second.seal.session_owner_node_routing_id
                               != route.session_owner_node_routing_id
                          || sealed->second.seal.session_owner_node_generation
                               != route.session_owner_node_generation
                          || sealed->second.seal.session_owner_id != route.session_owner_id
                          || sealed->second.seal.session_owner_lease_generation
                               != route.session_owner_lease_generation
                          || sealed->second.seal.session_routing_id != route.session_routing_id
                          || sealed->second.seal.binding_generation != route.binding_generation)
                          return false;
                      return true;
                  });
                if (!route_matches_seal)
                    continue;
                if (late_session_route_update) {
                    if (late_session_route_update_reporter) {
                        try {
                            late_session_route_update_reporter (route);
                        }
                        catch (...) {
                            _options.mesh.runtime_failures->report (std::current_exception ());
                        }
                    }
                    continue;
                }

                const auto session_id = stateful::stream_session_registry_t::connection_key (
                  zlink::routing_id_t::from (route.session_routing_id));
                stateful::stream_route_admission_t admission;
                if (route.route.action == protocol::session_relocation_route_action_t::commit) {
                    const auto current = _sessions.current_binding (route.actor.actor_id);
                    if (!current) {
                        continue;
                    }
                    const auto target_node =
                      zlink::routing_id_t::from (route.route.target_node_routing_id);
                    auto target = current->actor;
                    target.node_id = target_node.to_string ();
                    target.authority_owner_generation =
                      route.route.target_authority_owner_generation;
                    stateful::stream_session_registry_t::route_terminal_commit_t commit_projection;
                    if (bound_session_operations.commit_relocation_route) {
                        commit_projection = [&route, &bound_session_operations,
                                             previous = *current] (
                                              const stateful::stream_route_admission_t &committed) {
                            return committed.binding
                                   && bound_session_operations.commit_relocation_route (
                                     route, previous, *committed.binding);
                        };
                    }
                    admission = _sessions.commit_remote_route (
                      session_id, route.binding_generation, route.actor.actor_id,
                      route.actor.object_generation, std::move (target),
                      route.route.target_node_generation, route.route.target_owner_lease_generation,
                      std::move (commit_projection));
                } else {
                    admission = _sessions.acknowledge_remote_abort (
                      session_id, route.binding_generation, route.actor.actor_id,
                      route.actor.object_generation);
                }
                if (admission.error != stateful::stateful_error_t::none || !admission.binding) {
                    continue;
                }

                co_await _relocation_session_terminal_lane.run_task ([&] {
                    const auto sealed = _session_seal_terminals.find (relocation_key);
                    if (sealed != _session_seal_terminals.end () && !sealed->second.consumed
                        && sealed->second.ready)
                        sealed->second.consumed = true;
                });
                continue;
            }

            if (wire.kind == protocol::command::actorCreate) {
                const auto request = protocol::decode_actor_create_header (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                if (!actor_create_target) {
                    actor_create_operation_result_t result;
                    const auto failure =
                      failure_mapper.target_failure_reply (framework_error_kind_t::unavailable)
                        .value ();
                    result.reply.header = {request.correlation, failure.terminal_result,
                                           failure.failure_code};
                    (void) _transport->reply_actor_create (mailbox_record, result.reply,
                                                           std::move (result.application_reply));
                } else {
                    auto completed = std::make_shared<std::atomic_bool> (false);
                    auto reply = [weak = weak_from_this (),
                                  reply_source = mailbox_record.reply_source (),
                                  completed] (actor_create_operation_result_t result) mutable {
                        if (completed->exchange (true, std::memory_order_acq_rel))
                            return;
                        const auto host = weak.lock ();
                        if (!host)
                            return;
                        try {
                            (void) host->_transport->reply_actor_create (
                              *reply_source, result.reply, std::move (result.application_reply));
                        }
                        catch (...) {
                            host->_options.mesh.runtime_failures->report (
                              std::current_exception ());
                        }
                    };
                    try {
                        actor_create_target (request, reply);
                    }
                    catch (...) {
                        actor_create_operation_result_t result;
                        result.reply.header = {
                          request.correlation, 105u,
                          static_cast<std::uint32_t> (
                            protocol::framework_error_code::actorCreateFailed)};
                        reply (std::move (result));
                    }
                }
                continue;
            }

            if (wire.kind == protocol::command::actorJoin) {
                if (mailbox_record.parts ().empty () || mailbox_record.parts ().size () > 2)
                    throw protocol::service_wire_error_t ("Actor join has an invalid part count");
                auto canonical = try_decode_canonical_actor_join (
                  ::zlink::framework::detail::backend::copy_binding_parts (
                    mailbox_record.parts ()));
                if (!canonical)
                    throw protocol::service_wire_error_t (
                      "Actor join is not a canonical command-28 record");
                const auto &request = canonical->request;
                auto payload = std::move (canonical->payload);
                if (!actor_join_target) {
                    (void) _transport->reply_actor_join (
                      mailbox_record, protocol::actor_join_result_t::rejected, std::nullopt, 0, 0);
                    continue;
                }
                auto completed = std::make_shared<std::atomic_bool> (false);
                auto reply = [weak = weak_from_this (),
                              reply_source = mailbox_record.reply_source (),
                              completed] (actor_join_operation_result_t result) mutable {
                    if (completed->exchange (true, std::memory_order_acq_rel))
                        return;
                    const auto host = weak.lock ();
                    if (!host)
                        return;
                    try {
                        (void) host->_transport->reply_actor_join (
                          *reply_source, result.join_result, result.spot, result.membership_epoch,
                          result.receive_chunk_limit_bytes, result.terminal_result,
                          result.failure_code, std::move (result.application_reply));
                    }
                    catch (...) {
                        host->_options.mesh.runtime_failures->report (std::current_exception ());
                    }
                };
                try {
                    actor_join_target (request, std::move (payload), reply);
                }
                catch (...) {
                    reply (actor_join_operation_result_t{});
                }
                continue;
            }

            if (wire.kind == protocol::command::userSpotCreate) {
                const auto request = protocol::decode_user_spot_create_header (
                  protocol::message_bytes (mailbox_record.parts ().front ()));
                auto fingerprint_request = request;
                fingerprint_request.correlation = 1;
                const auto request_fingerprint =
                  protocol::encode_user_spot_create_header (fingerprint_request);
                const auto operation_key =
                  user_spot_operation_key (request.source_node_routing_id,
                                           request.source_node_generation, request.operation);
                std::optional<user_spot_terminal_record_t> cached;
                co_await _user_spot_terminal_lane.run_task ([&] {
                    const auto now = unix_milliseconds_now ();
                    std::erase_if (_user_spot_terminals, [this, now] (const auto &entry) {
                        return (!entry.second.header || !entry.second.header.value ().empty ())
                               && user_spot_operation_replay_expired (
                                 entry.second.deadline_unix_ms, now,
                                 _options.user_spot_operation_replay_retention);
                    });
                    const auto found = _user_spot_terminals.find (operation_key);
                    if (found != _user_spot_terminals.end ())
                        cached = found->second;
                });
                if (cached) {
                    if (cached->kind != protocol::command::userSpotCreate
                        || cached->request_fingerprint != request_fingerprint)
                        throw protocol::service_wire_error_t (
                          "user spot operation identity was reused with a different request");
                    if (!cached->header) {
                        (void) _transport->reply_user_spot_create (
                          mailbox_record,
                          detail::propagate_failure<protocol::user_spot_create_reply_t> (
                            cached->header, "User Spot creation failed"),
                          std::nullopt);
                        continue;
                    }
                    auto reply = protocol::decode_user_spot_create_reply (cached->header.value ());
                    reply.header.correlation = request.correlation;
                    (void) _transport->reply_user_spot_create (mailbox_record, reply,
                                                               cached->application_reply);
                    continue;
                }
                const creation_operation_identity_t operation{
                  node_rid_t::from_string (
                    zlink::routing_id_t::from (request.source_node_routing_id).to_string ()),
                  request.source_node_generation,
                  {request.operation.high, request.operation.low}};
                using wire_terminal = protocol::request_terminal_result;
                using wire_code = protocol::framework_error_code;
                const auto reply_wire_failure = [&] (messaging::request_wire_failure_t failure) {
                    protocol::user_spot_create_reply_t reply{
                      {request.correlation, failure.terminal_result, failure.failure_code},
                      protocol::user_spot_create_result_t::rejected,
                      {},
                      0};
                    (void) _transport->reply_user_spot_create (mailbox_record, reply, std::nullopt);
                };
                const auto reply_failure = [&] (wire_terminal result, wire_code failure) {
                    reply_wire_failure (
                      {static_cast<std::uint32_t> (result), static_cast<std::uint32_t> (failure)});
                };
                if (!store) {
                    reply_wire_failure (
                      failure_mapper.target_failure_reply (framework_error_kind_t::unavailable)
                        .value ());
                    continue;
                }
                const auto retained = co_await store->read_creation_terminal (operation);
                if (retained) {
                    const auto decoded =
                      mesh_node_host_service_detail::decode_user_spot_creation_terminal (
                        retained->terminal_envelope, request);
                    if (decoded) {
                        (void) _transport->reply_user_spot_create (mailbox_record, decoded->reply,
                                                                   decoded->application_reply);
                        continue;
                    }
                }
                const auto terminal =
                  [&] (std::uint32_t terminal_result, std::uint32_t failure_code,
                       protocol::user_spot_create_result_t result, const std::string &spot,
                       std::uint64_t generation,
                       std::optional<protocol::application_payload_t> application_reply =
                         std::nullopt) {
                      protocol::user_spot_create_reply_t reply{
                        {request.correlation, terminal_result, failure_code},
                        result,
                        spot,
                        generation};
                      user_spot_terminal_record_t stored{
                        protocol::command::userSpotCreate, request.deadline_unix_ms,
                        request_fingerprint,
                        result_t<std::vector<std::uint8_t>>::success (
                          protocol::encode_user_spot_create_reply (request.correlation,
                                                                   terminal_result, failure_code,
                                                                   result, spot, generation)),
                        application_reply};
                      _user_spot_terminal_lane.run_sync ([&] {
                          _user_spot_terminals.insert_or_assign (operation_key, std::move (stored));
                      });
                      (void) _transport->reply_user_spot_create (mailbox_record, reply,
                                                                 std::move (application_reply));
                  };
                const auto operation_deadline =
                  messaging::request_deadline_utc_from_unix_ms (request.deadline_unix_ms);
                const auto &global_id = request.spot_id;
                const auto read = co_await store->read_authority (spot_authority_key (global_id));
                const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
                const auto &reservation = request.reservation;
                if (!retained && snapshot
                    && snapshot->allocation.object_kind == placement_object_kind_t::user_spot
                    && snapshot->allocation.state == placement_allocation_state_t::active
                    && snapshot->object_generation == reservation.object_generation) {
                    const protocol::user_spot_create_reply_t reply{
                      {request.correlation, 0, 0},
                      protocol::user_spot_create_result_t::created,
                      global_id,
                      reservation.object_generation};
                    (void) _transport->reply_user_spot_create (mailbox_record, reply, std::nullopt);
                    continue;
                }
                const auto exact =
                  snapshot && snapshot->store_version == reservation.expected_store_version
                  && snapshot->object_generation == reservation.object_generation
                  && snapshot->authority_owner_generation == reservation.authority_owner_generation
                  && snapshot->owner.owner_id == reservation.target_owner_id
                  && snapshot->owner.lease_generation == reservation.target_owner_lease_generation
                  && snapshot->allocation.object_kind == placement_object_kind_t::user_spot
                  && snapshot->allocation.stable_type == request.stable_type
                  && snapshot->allocation.target.node_rid.value ()
                       == node_rid_t::from_string (
                            zlink::routing_id_t::from (reservation.target_node_routing_id)
                              .to_string ())
                            .value ()
                  && snapshot->allocation.target.node_lifecycle_generation
                       == reservation.target_node_generation
                  && snapshot->allocation.capacity_bundle.spot_slots
                       == reservation.pending_capacity_delta;
                const auto interruption =
                  mesh_node_host_service_detail::creation_interruption (operation_deadline);
                const bool same_reservation =
                  snapshot && snapshot->pending_creation
                  && snapshot->pending_creation->reservation_id == reservation.reservation_id;
                if (!same_reservation) {
                    reply_failure (wire_terminal::conflict, wire_code::spotMoving);
                    continue;
                }
                if (!exact) {
                    const auto stale = snapshot->object_generation != reservation.object_generation;
                    const auto type_mismatch =
                      snapshot->allocation.object_kind == placement_object_kind_t::user_spot
                      && snapshot->allocation.stable_type != request.stable_type;
                    terminal (static_cast<std::uint32_t> (wire_terminal::conflict),
                              static_cast<std::uint32_t> (stale ? wire_code::spotGenerationStale
                                                          : type_mismatch
                                                            ? wire_code::spotTypeMismatch
                                                            : wire_code::spotMoving),
                              protocol::user_spot_create_result_t::rejected, {}, 0);
                    continue;
                }
                const auto fence = public_fence (reservation, snapshot->allocation.target.mesh_name,
                                                 request.stable_type);
                const object_creation_key_t key{placement_object_kind_t::user_spot, global_id};
                const auto abort_wire = [&] (messaging::request_wire_failure_t failure) {
                    return
                      [] (location_repository_t &store, const object_creation_key_t &key,
                          const object_reservation_fence_t &fence, const auto &reply_wire_failure,
                          messaging::request_wire_failure_t failure) -> task_t<void> {
                          (void) co_await store.abort ({key, fence});
                          reply_wire_failure (failure);
                      }(*store, key, fence, reply_wire_failure, failure);
                };
                const auto abort = [&] (auto failure) {
                    return abort_wire (failure_mapper.target_failure_reply (failure).value ());
                };
                const auto publish =
                  [&] (bool rejected, const std::optional<protocol::application_payload_t> &reply,
                       std::exception_ptr local_cause = {}) {
                      return [] (location_repository_t &store, const auto &request,
                                 const creation_operation_identity_t &operation,
                                 const object_creation_key_t &key,
                                 const object_reservation_fence_t &fence, auto operation_deadline,
                                 const auto &abort, const auto &reply_failure, auto &transport,
                                 const auto &mailbox_record, bool rejected,
                                 const std::optional<protocol::application_payload_t> &reply,
                                 std::exception_ptr local_cause) -> task_t<void> {
                          if (const auto interrupted =
                                mesh_node_host_service_detail::creation_interruption (
                                  operation_deadline)) {
                              co_await abort (*interrupted);
                              co_return;
                          }
                          const auto published =
                            co_await await_result (record_user_spot_creation_terminal (
                              store, request, operation, key, fence, rejected, reply));
                          if (!published) {
                              const auto interrupted =
                                mesh_node_host_service_detail::creation_interruption (
                                  operation_deadline, published.exception ());
                              if (interrupted)
                                  co_await abort (*interrupted);
                              else
                                  co_await abort (published.exception ());
                              co_return;
                          }
                          if (const auto &stored = published.value ())
                              (void) transport.reply_user_spot_create (
                                mailbox_record, stored->reply, stored->application_reply,
                                stored->reply.header.failure_code
                                    == static_cast<std::uint32_t> (wire_code::spotCreateFailed)
                                  ? std::move (local_cause)
                                  : std::exception_ptr{});
                          else
                              reply_failure (wire_terminal::conflict, wire_code::spotMoving);
                      }(*store, request, operation, key, fence, operation_deadline, abort,
                                                                 reply_failure, *_transport,
                                                                 mailbox_record, rejected, reply,
                                                                 std::move (local_cause));
                  };
                if (interruption || !materializer) {
                    co_await abort (interruption.value_or (framework_error_kind_t::not_configured));
                    continue;
                }
                const auto reading = co_await await_result (
                  store->read_creation_request (*snapshot->pending_creation));
                const auto read_interruption =
                  mesh_node_host_service_detail::creation_interruption (operation_deadline,
                                                                        reading.exception ());
                if (read_interruption) {
                    co_await abort (*read_interruption);
                    continue;
                }
                if (!reading) {
                    co_await abort (reading.exception ());
                    continue;
                }
                const auto &stored_request = reading.value ();
                const auto creation_payload =
                  stored_request
                    ? mesh_node_host_service_detail::decode_creation_intent (*stored_request)
                    : std::nullopt;
                if (!creation_payload) {
                    co_await publish (false, std::nullopt);
                    continue;
                }
                const stateful::object_ref_t exact_ref{
                  stateful::object_kind_t::user_spot,
                  request.spot_id,
                  reservation.object_generation,
                  reservation.authority_owner_generation,
                  snapshot->allocation.target.mesh_name,
                  std::string (snapshot->allocation.target.node_rid.value ())};
                auto preparing = co_await await_result (
                  _objects.begin_reserved_object_async (exact_ref, request.stable_type, [&] {
                      std::vector<std::uint8_t> bytes;
                      bytes.reserve (creation_payload->size ());
                      for (const auto value : *creation_payload)
                          bytes.push_back (std::to_integer<std::uint8_t> (value));
                      return bytes;
                  }()));
                if (!preparing) {
                    if (const auto interrupted =
                          mesh_node_host_service_detail::creation_interruption (
                            operation_deadline, preparing.exception ()))
                        co_await abort (*interrupted);
                    else
                        co_await abort (preparing.exception ());
                    continue;
                }
                const auto &local = preparing.value ();
                if (local.status == stateful::create_status_t::existing) {
                    terminal (static_cast<std::uint32_t> (protocol::request_terminal_result::ok), 0,
                              protocol::user_spot_create_result_t::existing, request.spot_id,
                              exact_ref.object_generation);
                    continue;
                }
                if (!local.factory_owner) {
                    const auto [classified_terminal, classified_code] =
                      stateful_failure_pair (local.error);
                    if (local.status != stateful::create_status_t::joined)
                        co_await abort_wire ({classified_terminal, classified_code});
                    else
                        reply_wire_failure ({classified_terminal, classified_code});
                    continue;
                }
                if (const auto interrupted =
                      mesh_node_host_service_detail::creation_interruption (operation_deadline)) {
                    (void) _objects.abort_create (local.attempt);
                    co_await abort (*interrupted);
                    continue;
                }
                auto materialization = co_await observe_until (
                  materialize_user_spot (materializer, exact_ref, request.stable_type,
                                         *creation_payload),
                  messaging::request_deadline_from_unix_ms (request.deadline_unix_ms), {},
                  std::chrono::steady_clock::now, [] (const user_spot_materialize_result_t &late) {
                      // A late callback must discard its staged activation.
                      (void) activation_terminal_t{.preparation = late.preparation_terminal};
                  });
                if (materialization)
                    preparation_terminal.preparation =
                      std::move (materialization.value ().preparation_terminal);
                if (const auto interrupted = mesh_node_host_service_detail::creation_interruption (
                      operation_deadline, materialization.exception ())) {
                    co_await preparation_terminal.finish (false);
                    (void) _objects.abort_create (local.attempt);
                    co_await abort (*interrupted);
                    continue;
                }
                if (!materialization) {
                    (void) _objects.abort_create (local.attempt);
                    if (materialization.error ()
                        && detail::error_origin (*materialization.error ())
                             == detail::error_origin_t::framework)
                        co_await abort (materialization.exception ());
                    else
                        co_await publish (false, std::nullopt, materialization.exception ());
                    continue;
                }
                auto &materialized = materialization.value ();
                if (!materialized.accepted) {
                    co_await preparation_terminal.finish (false);
                    (void) _objects.abort_create (local.attempt);
                    co_await publish (true, materialized.application_reply);
                    continue;
                }
                auto confirm = co_await prepare_store_ready (exact_ref);
                const auto committed = co_await await_result (
                  store->commit ({key, fence,
                                  ready_user_spot_authority_payload (exact_ref, request.stable_type,
                                                                     fence.target)},
                                 {}, operation_deadline));
                if (!committed) {
                    co_await preparation_terminal.finish (false);
                    (void) _objects.abort_create (local.attempt);
                    const auto interrupted = mesh_node_host_service_detail::creation_interruption (
                      operation_deadline, committed.exception ());
                    if (interrupted)
                        co_await abort (*interrupted);
                    else
                        co_await abort (committed.exception ());
                    continue;
                }
                const auto *ready = std::get_if<object_committed_t> (&committed.value ());
                const auto *already = std::get_if<object_already_committed_t> (&committed.value ());
                if (!ready && !already) {
                    co_await preparation_terminal.finish (false);
                    (void) _objects.abort_create (local.attempt);
                    terminal (
                      static_cast<std::uint32_t> (protocol::request_terminal_result::conflict),
                      static_cast<std::uint32_t> (protocol::framework_error_code::spotMoving),
                      protocol::user_spot_create_result_t::rejected, {}, 0);
                    continue;
                }
                if (confirm)
                    co_await confirm (ready ? ready->ready : already->ready);
                auto local_commit = co_await _objects.commit_create_async (local.attempt);
                if (local_commit != stateful::stateful_error_t::none) {
                    std::vector<std::uint8_t> creation_bytes;
                    creation_bytes.reserve (creation_payload->size ());
                    for (const auto value : *creation_payload)
                        creation_bytes.push_back (std::to_integer<std::uint8_t> (value));
                    const auto reconciled = co_await _objects.begin_reserved_object_async (
                      exact_ref, request.stable_type, std::move (creation_bytes));
                    if (reconciled.status == stateful::create_status_t::existing
                        && reconciled.object == exact_ref)
                        local_commit = stateful::stateful_error_t::none;
                    else if ((reconciled.status == stateful::create_status_t::reserved
                              || reconciled.status == stateful::create_status_t::joined)
                             && reconciled.attempt != 0)
                        local_commit = co_await _objects.commit_create_async (reconciled.attempt);
                }
                if (local_commit != stateful::stateful_error_t::none) {
                    co_await preparation_terminal.finish (false);
                    terminal (
                      static_cast<std::uint32_t> (protocol::request_terminal_result::internalError),
                      static_cast<std::uint32_t> (protocol::framework_error_code::spotCreateFailed),
                      protocol::user_spot_create_result_t::rejected, {}, 0);
                    continue;
                }
                co_await preparation_terminal.finish ();
                terminal (static_cast<std::uint32_t> (protocol::request_terminal_result::ok), 0,
                          protocol::user_spot_create_result_t::created, request.spot_id,
                          exact_ref.object_generation, std::move (materialized.application_reply));
                continue;
            }

            const auto request = protocol::decode_user_spot_close_header (
              protocol::message_bytes (mailbox_record.parts ().front ()));
            auto fingerprint_request = request;
            fingerprint_request.correlation = 1;
            const auto request_fingerprint =
              protocol::encode_user_spot_close_header (fingerprint_request);
            const auto operation_key = user_spot_operation_key (
              request.source_node_routing_id, request.source_node_generation, request.operation);
            /* One operation ID has one terminal result (§7.1). The table
             * decides in one lane turn whether this record replays the
             * terminal, joins the running operation, or starts it. */
            enum class admission_t
            {
                start,
                replay,
                joined,
                expired
            };
            std::optional<user_spot_terminal_record_t> cached;
            const auto admission = co_await _user_spot_terminal_lane.run_task ([&] {
                const auto now = unix_milliseconds_now ();
                std::erase_if (_user_spot_terminals, [this, now] (const auto &entry) {
                    return (!entry.second.header || !entry.second.header.value ().empty ())
                           && user_spot_operation_replay_expired (
                             entry.second.deadline_unix_ms, now,
                             _options.user_spot_operation_replay_retention);
                });
                const auto found = _user_spot_terminals.find (operation_key);
                if (found != _user_spot_terminals.end ()) {
                    if (found->second.kind != protocol::command::userSpotClose
                        || found->second.request_fingerprint != request_fingerprint)
                        throw protocol::service_wire_error_t (
                          "user spot operation identity was reused with a different "
                          "request");
                    if (found->second.header && found->second.header.value ().empty ()) {
                        found->second.waiting.emplace_back (mailbox_record.reply_source (),
                                                            request.correlation);
                        return admission_t::joined;
                    }
                    cached = found->second;
                    return admission_t::replay;
                }
                if (request.deadline_unix_ms <= now)
                    return admission_t::expired;
                _user_spot_terminals.insert_or_assign (
                  operation_key,
                  user_spot_terminal_record_t{protocol::command::userSpotClose,
                                              request.deadline_unix_ms,
                                              request_fingerprint,
                                              result_t<std::vector<std::uint8_t>>::success ({}),
                                              std::nullopt,
                                              {}});
                return admission_t::start;
            });
            if (admission == admission_t::joined)
                continue;
            if (admission == admission_t::replay) {
                auto reply = protocol::decode_user_spot_close_reply (cached->header.value ());
                reply.header.correlation = request.correlation;
                (void) _transport->reply_user_spot_close (mailbox_record, reply);
                continue;
            }
            if (admission == admission_t::expired) {
                protocol::user_spot_close_reply_t reply{{request.correlation, 101, 0}, false};
                (void) _transport->reply_user_spot_close (mailbox_record, reply);
                continue;
            }
            auto terminal = [this, transport = _transport,
                             reply_source = mailbox_record.reply_source (), operation_key,
                             correlation = request.correlation] (std::uint32_t terminal_result,
                                                                 std::uint32_t failure_code,
                                                                 bool closed) {
                std::vector<std::pair<std::shared_ptr<const mesh::service_mailbox_reply_target_t>,
                                      std::uint64_t>>
                  waiting;
                _user_spot_terminal_lane.run_sync ([&] {
                    auto &stored = _user_spot_terminals[operation_key];
                    stored.header = result_t<std::vector<std::uint8_t>>::success (
                      protocol::encode_user_spot_close_reply (correlation, terminal_result,
                                                              failure_code, closed));
                    waiting = std::exchange (stored.waiting, {});
                });
                waiting.emplace (waiting.begin (), reply_source, correlation);
                for (const auto &[record, record_correlation] : waiting) {
                    protocol::user_spot_close_reply_t reply{
                      {record_correlation, terminal_result, failure_code}, closed};
                    (void) transport->reply_user_spot_close (*record, reply);
                }
            };
            if (!store) {
                terminal (
                  105, static_cast<std::uint32_t> (protocol::framework_error_code::requestFailed),
                  false);
                continue;
            }
            // The owner runtime checks the authority and runs every Close
            // step on the Spot lifecycle lane (Spot address messaging §7.1).
            auto begin = [this, target = request.target] { return begin_user_spot_close (target); };
            auto done = [terminal] (result_t<bool> result) {
                if (result) {
                    terminal (0, 0, result.value ());
                    return;
                }
                const auto failure =
                  messaging::request_failure_mapper_t{}.target_failure_reply (result.exception ());
                terminal (failure->terminal_result, failure->failure_code, false);
            };
            // The started operation settles its terminal record once, also
            // when the Close cannot be scheduled.
            try {
                if (user_spot_closer)
                    user_spot_closer (
                      request.target.spot_id, request.target.object_generation,
                      messaging::request_deadline_utc_from_unix_ms (request.deadline_unix_ms),
                      begin, done);
                else
                    run_authority_close (begin, done, {});
            }
            catch (...) {
                done (detail::current_exception_result<bool> ());
            }
        }
        catch (const protocol::service_wire_error_t &) {
            dispatch_failure = {104, static_cast<std::uint32_t> (
                                       protocol::framework_error_code::requestProtocolError)};
        }
        catch (...) {
            const auto error = detail::current_exception_result<void> ();
            if (kind == protocol::command::userSpotCreate
                || kind == protocol::command::actorCreate) {
                const auto failure =
                  failure_mapper.target_failure_reply (error.exception ()).value ();
                dispatch_failure = {failure.terminal_result, failure.failure_code};
            } else if (error.error ()
                       && error.error ()->kind () == framework_error_kind_t::deadline_exceeded) {
                dispatch_failure = {
                  static_cast<std::uint32_t> (protocol::request_terminal_result::timedOut),
                  static_cast<std::uint32_t> (protocol::framework_error_code::none)};
            } else {
                const auto failure =
                  failure_mapper.target_failure_reply (framework_error_kind_t::internal_failure)
                    .value ();
                dispatch_failure = {failure.terminal_result, failure.failure_code};
            }
        }
        if (dispatch_failure) {
            const auto cleanup = co_await await_result (preparation_terminal.finish (false));
            if (!cleanup) {
                const auto failure =
                  messaging::request_failure_mapper_t{}.target_failure_reply (*cleanup.error ());
                if (failure)
                    dispatch_failure = {failure->terminal_result, failure->failure_code};
            }
            if (ready_input) {
                (void) _transport->mailbox ().take (slot);
                (void) _transport->reply_instance_spot_activation (
                  *ready_input->reply, dispatch_failure->first, dispatch_failure->second,
                  std::nullopt);
            } else {
                auto failed_prepare =
                  retained_prepare ? _transport->mailbox ().take (slot) : std::nullopt;
                const auto &failed = failed_prepare ? *failed_prepare : *original;
                if (failed.reply_token () && failed.correlation)
                    (void) _transport->reply_failure (failed, dispatch_failure->first,
                                                      dispatch_failure->second);
            }
        }
    }
    co_return std::pair{count, infrastructure_budget};
}

} // namespace zlink::framework::runtime::host

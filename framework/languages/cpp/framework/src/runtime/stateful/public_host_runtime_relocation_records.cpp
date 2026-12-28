/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/actor_join_recovery_codec.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/stateful/public_host_runtime_internal.hpp"

#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/blocking_task.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"

#include <algorithm>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <runtime/locations/location_repository.hpp>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <zlink/framework/detail/deadline_scheduler.hpp>

namespace zlink::framework::runtime::host
{
namespace
{
relocation_completion::row_t completion_identity (const stateful::object_ref_t &target,
                                                  const protocol::request_source_fence_t &source,
                                                  const protocol::reply_relay_t &relay,
                                                  const location_owner_token_t &writer)
{
    auto operation =
      authority_aggregate_codec::wire_uuid (relay.operation.high, relay.operation.low);
    std::erase (operation, '-');
    return {authority_aggregate_codec::wire_uuid (relay.relocation.high, relay.relocation.low),
            stateful::relocation_authority_key (target).value,
            {source.owner_id, source.lease_generation,
             detail::encode_hex (std::span<const std::uint8_t> (source.node_routing_id)),
             source.node_generation},
            std::move (operation),
            relay.reply_route_id,
            writer};
}
}

relocation_completion::repository_t &public_host_runtime_t::relocation_replies () const
{
    if (_relocation_authority)
        if (auto *rows = _relocation_authority->relocation_replies ())
            return *rows;
    throw framework_exception_t (framework_error_kind_t::not_configured,
                                 "Relocation replies require a Location Store");
}

bool public_host_runtime_t::register_relocation_completion (
  relocation_completion::row_t identity,
  const protocol::request_source_fence_t &source,
  protocol::reply_relay_t relay,
  const std::optional<protocol::application_payload_t> &reply,
  std::function<bool ()> binding_turn)
{
    using relocation_completion::delivery_t;
    auto saved_frames =
      std::make_shared<std::shared_ptr<const std::vector<std::vector<std::uint8_t>>>> ();
    const auto confirm = [this, identity] (delivery_t state) {
        return infrastructure_result (
                 [&] { return relocation_replies ().confirm (identity, state); })
          .value ();
    };
    return _relocation_wire->register_terminal_target (
      {std::move (relay), source, reply,
       [confirm] (protocol::reply_relay_ack_status_t status) {
           const auto delivery = relocation_completion::acknowledged_delivery (status);
           return delivery && confirm (*delivery);
       },
       [confirm] { return confirm (delivery_t::source_lease_expired); },
       [this, identity = std::move (identity),
        saved_frames] (const protocol::reply_relay_t &wire,
                       const std::optional<protocol::application_payload_t> &payload,
                       std::shared_ptr<const std::vector<std::vector<std::uint8_t>>> &outbound,
                       bool holds_binding_turn) {
           using stateful::raw_relocation_delivery_t;
           try {
               if (!*saved_frames) {
                   auto &rows = relocation_replies ();
                   auto failure = wire;
                   failure.terminal_result = static_cast<std::uint32_t> (
                     protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR);
                   failure.failure_code = protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED;
                   auto frames = protocol::encode_reply_relay_service_record (
                     wire, payload ? &*payload : nullptr);
                   const auto encoded = protocol::encode_relocation_completion_frames (frames);
                   const auto saved =
                     infrastructure_result ([&] {
                         return rows.record_result (
                           identity, encoded,
                           protocol::encode_relocation_completion_reply (failure, std::nullopt));
                     }).value ();
                   if (!saved || saved->state != delivery_t::pending)
                       return raw_relocation_delivery_t::already_confirmed;
                   if (saved->reply != encoded) {
                       try {
                           frames = protocol::read_relocation_completion_frames (saved->reply);
                       }
                       catch (const protocol::service_wire_error_t &error) {
                           throw framework_exception_t (framework_error_kind_t::data_lost,
                                                        error.what ());
                       }
                   }
                   *saved_frames = std::make_shared<const std::vector<std::vector<std::uint8_t>>> (
                     std::move (frames));
               } else if (holds_binding_turn
                          && !infrastructure_result ([&] {
                                  return relocation_replies ().lease_live (identity.writer);
                              }).value ()) {
                   // The fenced writer may no longer submit this saved reply.
                   return raw_relocation_delivery_t::already_confirmed;
               }
               if (!infrastructure_result ([&] {
                        return relocation_replies ().lease_live (
                          {identity.source.owner_id,
                           static_cast<std::int64_t> (identity.source.lease_generation)});
                    }).value ())
                   return raw_relocation_delivery_t::source_lease_expired;
               outbound = *saved_frames;
               return raw_relocation_delivery_t::ready;
           }
           catch (const framework_exception_t &error) {
               if (!detail::is_transient_error (error.kind ()))
                   throw;
               return raw_relocation_delivery_t::retry;
           }
       },
       std::move (binding_turn)});
}

task_t<bool> public_host_runtime_t::accept_relocated_instance_spot_send (
  const protocol::instance_spot_activation_header_t &header,
  const std::optional<std::map<std::string, std::string>> &metadata,
  const protocol::application_payload_t &payload,
  const std::vector<std::uint8_t> &peer,
  std::uint64_t peer_generation)
{
    if (!_stateful_dispatch || peer_generation == 0)
        co_return false;

    const auto &route = header.target;
    const auto staging = co_await _relocation_session_terminal_lane.run_task (
      [&] () -> std::optional<
               std::pair<stateful::object_ref_t, stateful::relocation_restore_identity_t>> {
          for (const auto &[key, attempt] : _relocation_target_attempts) {
              const auto &prepare = attempt.prepare;
              if (!relocation_target_wire_ready (attempt) || prepare.source_node_routing_id != peer
                  || prepare.source_node_generation != peer_generation
                  || prepare.target.target_node_routing_id != route.target_node_routing_id
                  || prepare.target.target_node_generation != route.target_node_generation)
                  continue;

              const protocol::request_source_fence_t source{
                prepare.coordinator.owner_id, prepare.coordinator.lease_generation,
                prepare.coordinator.node_routing_id, prepare.coordinator.node_generation};
              for (std::size_t i = 0; i < attempt.sources.size (); ++i) {
                  const auto &participant = attempt.sources[i];
                  if (participant.kind == stateful::object_kind_t::instance_spot
                      && participant.key == route.spot_id
                      && stateful::match_relocation_follow_source (
                           participant, source, route.object_generation,
                           route.authority_owner_generation, peer, peer_generation,
                           route.owner_lease_generation, route.owner_id)
                           == stateful::stateful_error_t::none)
                      return std::pair{attempt.targets[i], attempt.restore_identity};
              }
          }
          return std::nullopt;
      });
    if (!staging)
        co_return false;

    auto *sources = _transport->request_sources ();
    if (!sources) {
        stateful::report_instance_spot_follow_drop (*_transport, header, payload);
        co_return true;
    }
    const auto sender = co_await sources->request_source (
      staging->first.mesh_name, header.source_node_routing_id, header.source_node_generation);
    if (!sender) {
        stateful::report_instance_spot_follow_drop (*_transport, header, payload);
        co_return true;
    }
    stateful::turn_record_t turn;
    turn.application_record = freeze_ready_instance_spot (
      {header, metadata, payload},
      {sender->owner_id, static_cast<std::uint64_t> (sender->lease_generation),
       header.source_node_routing_id, header.source_node_generation},
      capture_flow ());
    auto accepted_owner = staging->first;
    const auto accepted = co_await _stateful_dispatch->stage_relocated (
      staging->first, std::move (turn), {}, &staging->second, &accepted_owner);
    if (accepted != stateful::stateful_error_t::none)
        stateful::report_instance_spot_follow_drop (*_transport, header, payload);
    else if (accepted_owner.authority_owner_generation > route.authority_owner_generation)
        (void) co_await notify_stateful_owner (accepted_owner);
    co_return true;
}

task_t<bool>
public_host_runtime_t::stage_relocation_record (const stateful::object_ref_t &target,
                                                protocol::relocation_data_t &data,
                                                std::uint64_t participant_id,
                                                const location_owner_token_t &writer,
                                                std::vector<store_put_t> &accepted,
                                                std::optional<std::size_t> payload_bytes)
{
    if (!_stateful_dispatch)
        co_return false;
    std::optional<store_put_t> row;
    std::function<bool (const std::optional<protocol::application_payload_t> &)> complete;
    const auto &frozen = data.record.record;
    if (const auto reply_route = protocol::saved_reply_route_id (frozen)) {
        auto source = protocol::saved_request_source (frozen);
        const protocol::wire_operation_id_t operation{frozen.operation_id ().high (),
                                                      frozen.operation_id ().low ()};
        (void) relocation_replies ();
        const auto local = _transport->topology ().local_descriptor ();
        const protocol::relocation_coordinator_fence_t relay_peer{
          writer.owner_id, static_cast<std::uint64_t> (writer.lease_generation),
          local.node_routing_id, local.lifecycle_generation,
          data.coordinator.expected_authority_store_version};
        auto relay = stateful::maintenance_runtime_t::terminal_identity (
          data.relocation, data.target_attempt_generation, relay_peer, participant_id, operation,
          *reply_route);
        auto identity = completion_identity (target, source, relay, writer);
        row = relocation_completion::accepted (identity);
        complete = [this, source = std::move (source), identity = std::move (identity), relay,
                    session = frozen.source ().has_case_4 ()
                                ? std::make_optional (frozen.source ().case_4 ())
                                : std::nullopt,
                    instance_activation = frozen.body ().has_case_14 ()] (
                     const std::optional<protocol::application_payload_t> &reply) {
            auto terminal = relay;
            const auto failure =
              !reply ? messaging::request_failure_mapper_t{}.target_failure_reply (
                         framework_error_kind_t::internal_failure)
              : instance_activation ? messaging::instance_spot_reply_failure (*reply)
                                    : std::nullopt;
            if (failure) {
                terminal.terminal_result = failure->terminal_result;
                terminal.failure_code =
                  static_cast<protocol::pb::FrameworkErrorCode> (failure->failure_code);
            }
            std::function<bool ()> binding_turn;
            if (session && _bound_session_operations
                && _bound_session_operations->reserve_relocation_reply)
                binding_turn = _bound_session_operations->reserve_relocation_reply (
                  session->source_actor_id (), session->source_actor_object_generation (),
                  session->source_session_rid (), session->source_binding_generation (),
                  [weak = weak_from_this (), operation = relay.operation,
                   relocation = relay.relocation, source] {
                      if (const auto host = weak.lock ())
                          host->_relocation_wire->resume_terminal_relay (relocation, operation,
                                                                         source);
                  });
            return register_relocation_completion (identity, source, std::move (terminal),
                                                   failure ? std::nullopt : reply,
                                                   std::move (binding_turn));
        };
    } else
        complete = [] (const auto &) { return true; };
    const auto staged = co_await _stateful_dispatch->stage_relocated (
      target,
      {.application_payload_bytes = payload_bytes, .frozen_record = std::move (data.record)},
      std::move (complete));
    if (staged != stateful::stateful_error_t::none)
        co_return false;
    if (row)
        accepted.push_back (std::move (*row));
    co_return true;
}

} // namespace zlink::framework::runtime::host

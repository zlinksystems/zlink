/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "spot_runtime_internal.hpp"

#include <zlink/framework/contracts/configuration/zlink_builder.hpp>

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/channels/route_channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/actor_execution_context.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/configuration/request_defaults.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/spots/spot_route_internal_dispatcher.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime/timers/core_timer_drain_loop.hpp"
#include "runtime/utils/uuid.hpp"

#include <zlink/framework/contracts/channels/call.hpp>

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/timers.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Messaging/topic_message.hpp>
#include <zlink/Contracts/Sockets/results.hpp>

#include <algorithm>
#include <charconv>
#include <cassert>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <sstream>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

namespace zlink::framework::detail
{
namespace spot_ingress_detail
{
inline constexpr std::string_view actor_handoff_terminal_packet = "__zlink.actorHandoffTerminal";

inline constexpr std::string_view actor_handoff_terminal_success_key =
  "__zlink.actorHandoffTerminalSuccess";

inline constexpr std::string_view actor_handoff_terminal_error_kind_key =
  "__zlink.actorHandoffTerminalErrorKind";

inline constexpr std::string_view actor_handoff_terminal_error_message_key =
  "__zlink.actorHandoffTerminalErrorMessage";

inline detail::spot_node_builder_state_t::pending_handoff_request_key_t
handoff_pending_key (const zlink::routing_id_t &source_node,
                     const runtime::protocol::wire_operation_id_t &operation,
                     runtime::protocol::actor_route_fence_t source_fence)
{
    return {source_node.to_hex (), operation.high, operation.low, std::move (source_fence)};
}

inline void
report_handoff_terminal_drop (const std::shared_ptr<detail::spot_node_builder_state_t> &,
                              std::string_view reason)
{
    if (std::getenv ("ZLINK_CPP_HANDOFF_TRACE"))
        std::cerr << "zlink-cpp-handoff-terminal dropped reason=" << reason << '\n';
}

inline void stamp_handoff_actor_route (std::map<std::string, std::string> &metadata,
                                       const runtime::protocol::actor_route_fence_t &route,
                                       std::optional<std::uint64_t> hop_count = std::nullopt)
{
    metadata[std::string (detail::actor_handoff_route_actor_id_key)] = route.actor_id;
    metadata[std::string (detail::actor_handoff_route_object_generation_key)] =
      std::to_string (route.object_generation);
    metadata[std::string (detail::actor_handoff_route_target_node_key)] =
      zlink::routing_id_t::from (route.target_node_routing_id).to_hex ();
    metadata[std::string (detail::actor_handoff_route_target_node_generation_key)] =
      std::to_string (route.target_node_generation);
    metadata[std::string (detail::actor_handoff_route_authority_generation_key)] =
      std::to_string (route.authority_owner_generation);
    metadata[std::string (detail::actor_handoff_route_lease_generation_key)] =
      std::to_string (route.owner_lease_generation);
    if (hop_count)
        metadata[std::string (detail::actor_handoff_hop_count_key)] = std::to_string (*hop_count);
}

inline std::optional<std::string> actor_type_from_authority (runtime::live_location_reader_t &store,
                                                             std::string_view actor_id)
{
    const auto read = runtime::infrastructure_result (
      [&] { return store.read_authority (runtime::actor_authority_key (actor_id)); });
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read.value ());
    if (!snapshot || snapshot->allocation.state != placement_allocation_state_t::active
        || snapshot->allocation.object_kind != placement_object_kind_t::actor)
        return std::nullopt;
    const auto projection =
      runtime::decode_actor_authority_payload (snapshot->payload, snapshot->object_generation);
    if (!projection || projection->actor.actor_id ().value () != actor_id)
        return std::nullopt;
    return std::string (
      ::zlink::framework::detail::actor_ref_access_t::actor_type (projection->actor));
}

} // namespace spot_ingress_detail

using namespace spot_ingress_detail;

class actor_dispatch_admission_token_t final
    : public std::enable_shared_from_this<actor_dispatch_admission_token_t>
{
  public:
    using actor_message_follow_relay_t =
      decltype (std::declval<spot_node_builder_state_t> ().actor_message_follow_relay);

    struct phase_snapshot_t
    {
        std::optional<runtime::protocol::actor_route_fence_t> authority_fence;
        struct warm_materialization_t
        {
            spot_node_builder_state_t::actor_factory_registration_t factory;
            spot_id_t found_location;
            std::shared_ptr<void> actor_instance;
            std::shared_ptr<spot_context_state_t> context_state;
            std::shared_ptr<void> spot_instance;
            std::string mesh_name;
            std::uint64_t current_generation = 0;
            bool dispatch_on_spot_serial = true;
        };
        std::optional<warm_materialization_t> warm_materialization;
    };

    actor_dispatch_admission_token_t (
      std::shared_ptr<spot_node_builder_state_t> state,
      std::string actor_key,
      std::optional<framework_error_kind_t> destroy_rejection,
      std::optional<runtime::protocol::actor_route_fence_t> authority_fence,
      actor_message_follow_relay_t actor_message_follow_relay) :
        _state (std::move (state)),
        _actor_key (std::move (actor_key)),
        _initial_destroy_rejection (destroy_rejection),
        _initial_authority_fence (std::move (authority_fence)),
        _actor_message_follow_relay (std::move (actor_message_follow_relay))
    {
    }

    ~actor_dispatch_admission_token_t () noexcept { settle (); }

    std::optional<framework_error_kind_t> initial_destroy_rejection () const noexcept
    {
        return _initial_destroy_rejection;
    }

    const std::optional<runtime::protocol::actor_route_fence_t> &
    initial_authority_fence () const noexcept
    {
        return _initial_authority_fence;
    }

    actor_message_follow_relay_t actor_message_follow_relay () const
    {
        return _actor_message_follow_relay;
    }

    void reserve_handoff_reply (spot_node_builder_state_t::pending_handoff_request_key_t key,
                                spot_node_builder_state_t::pending_handoff_request_t pending)
    {
        _pending_handoff_key = std::move (key);
        _pending_handoff = std::move (pending);
    }

    result_t<phase_snapshot_t> acquire_dispatch_phase (const actor_ref_t &actor_ref)
    {
        try {
            return _state->lane
              .run ([this, &actor_ref] {
                  if (const auto rejected = _state->actor_destroy_rejection (_actor_key)) {
                      return result_t<phase_snapshot_t>::failure (*rejected,
                                                                  "actor destruction is pending");
                  }

                  phase_snapshot_t snapshot;
                  const auto current = _state->actor_authority_fences.find (_actor_key);
                  if (current != _state->actor_authority_fences.end ())
                      snapshot.authority_fence = current->second;

                  const auto found_location = _state->actor_spot_ids.find (_actor_key);
                  if (found_location != _state->actor_spot_ids.end ()) {
                      const auto found_context =
                        _state->spot_contexts_by_id.find (std::string (found_location->second));
                      if (found_context != _state->spot_contexts_by_id.end ()
                          && found_context->second._state
                          && found_context->second._state->spot_instance) {
                          const auto inherited =
                            inherit_materialized_context (found_context->second._state);
                          if (!inherited) {
                              return detail::propagate_failure<phase_snapshot_t> (
                                inherited, "actor spot lifecycle admission failed");
                          }

                          const auto actor_type = std::string (
                            ::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref));
                          const auto found_factory = _state->actor_factories.find (actor_type);
                          const auto found_instance = _state->actor_instances.find (_actor_key);
                          if (found_factory != _state->actor_factories.end ()
                              && found_instance != _state->actor_instances.end ()
                              && found_instance->second) {
                              auto warm = phase_snapshot_t::warm_materialization_t{};
                              warm.factory = found_factory->second;
                              warm.found_location = found_location->second;
                              warm.actor_instance = found_instance->second;
                              warm.context_state = found_context->second._state;
                              warm.spot_instance = warm.context_state->spot_instance;
                              warm.mesh_name = warm.context_state->mesh_name;
                              const auto found_generation =
                                _state->actor_generations.find (_actor_key);
                              warm.current_generation =
                                found_generation != _state->actor_generations.end ()
                                  ? found_generation->second
                                  : actor_ref.object_generation ();
                              if (_state->snapshot.entry_spot_name) {
                                  const auto entry_id = _state->spot_ids_by_name.find (
                                    *_state->snapshot.entry_spot_name);
                                  warm.dispatch_on_spot_serial =
                                    entry_id == _state->spot_ids_by_name.end ()
                                    || entry_id->second != warm.found_location;
                              }
                              if (warm.context_state->execution_mode
                                  == user_spot_execution_mode_t::per_actor) {
                                  warm.dispatch_on_spot_serial = false;
                              }
                              detail::record_actor_instance_index_unlocked (
                                *_state, actor_ref, warm.actor_instance.get ());
                              snapshot.warm_materialization.emplace (std::move (warm));
                          }
                      }
                  }

                  if (_pending_handoff_key && _pending_handoff) {
                      if (_state->pending_handoff_requests.contains (*_pending_handoff_key)) {
                          _pending_handoff.reset ();
                          return result_t<phase_snapshot_t>::failure (
                            framework_error_kind_t::unavailable,
                            "actor handoff reply operation is already pending");
                      }
                      const auto [_, inserted] = _state->pending_handoff_requests.emplace (
                        *_pending_handoff_key, std::move (*_pending_handoff));
                      _state->management_next_due.store (
                        spot_node_builder_state_t::management_due_now, std::memory_order_release);
                      if (!inserted) {
                          _pending_handoff.reset ();
                          return result_t<phase_snapshot_t>::failure (
                            framework_error_kind_t::unavailable,
                            "actor handoff reply reservation was not acquired");
                      }
                      _handoff_reserved.store (true, std::memory_order_release);
                      _pending_handoff.reset ();
                  }
                  return result_t<phase_snapshot_t>::success (std::move (snapshot));
              })
              .get ();
        }
        catch (const std::exception &error) {
            return result_t<phase_snapshot_t>::failure (framework_error_kind_t::unavailable,
                                                        error.what ());
        }
    }

    bool protects_context (const std::shared_ptr<spot_context_state_t> &context) const noexcept
    {
        return !_lifecycle_claimed || _context == context;
    }

    result_t<void>
    inherit_materialized_context (const std::shared_ptr<spot_context_state_t> &context)
    {
        assert (_state->lane.is_on_lane ());
        if (!context || !context->spot_instance) {
            return result_t<void>::failure (framework_error_kind_t::not_found,
                                            "actor spot context is not materialized");
        }
        if (_lifecycle_claimed) {
            return _context == context
                     ? result_t<void>::success ()
                     : result_t<void>::failure (framework_error_kind_t::unavailable,
                                                "actor spot changed after lifecycle admission");
        }
        if (_settled.load (std::memory_order_acquire)) {
            return result_t<void>::failure (framework_error_kind_t::unavailable,
                                            "actor spot lifecycle admission is closed");
        }
        if (!context->admit (true))
            return detail::result_access_t::failure<void> (context->admission_error ());
        _context = context;
        _lifecycle_claimed = true;
        return result_t<void>::success ();
    }

    bool lifecycle_claimed () const noexcept { return _lifecycle_claimed; }

    bool handoff_reserved () const noexcept
    {
        return _handoff_reserved.load (std::memory_order_acquire);
    }

    std::function<void ()> handler_terminal ()
    {
        if (!_lifecycle_claimed)
            return {};
        return [self = shared_from_this ()] { self->settle (); };
    }

    void settle () noexcept
    {
        if (_settled.exchange (true, std::memory_order_acq_rel))
            return;
        try {
            if (_lifecycle_claimed && _context)
                _context->leave_callback ();
        }
        catch (...) {
        }
    }

  private:
    std::shared_ptr<spot_node_builder_state_t> _state;
    std::string _actor_key;
    std::optional<framework_error_kind_t> _initial_destroy_rejection;
    std::optional<runtime::protocol::actor_route_fence_t> _initial_authority_fence;
    actor_message_follow_relay_t _actor_message_follow_relay;
    std::optional<spot_node_builder_state_t::pending_handoff_request_key_t> _pending_handoff_key;
    std::optional<spot_node_builder_state_t::pending_handoff_request_t> _pending_handoff;
    std::shared_ptr<spot_context_state_t> _context;
    bool _lifecycle_claimed = false;
    std::atomic_bool _handoff_reserved{false};
    std::atomic_bool _settled{false};
};

} // namespace zlink::framework::detail

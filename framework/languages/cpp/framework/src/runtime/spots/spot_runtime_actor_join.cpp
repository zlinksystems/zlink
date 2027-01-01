/* SPDX-License-Identifier: Elastic-2.0 */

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
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/actor_execution_context.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/locations/location_runtime.hpp"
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
#include <exception>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <span>
#include <sstream>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

namespace zlink::framework
{

namespace
{
using detail::handoff_u64;

constexpr std::uint32_t actor_recv_info_no_bind_flag = 1u;

zlink::message_t framework_reply_or_empty (const std::optional<message_t> &reply,
                                           serializer_registry_t &serializers)
{
    return reply ? detail::message_to_raw (*reply, serializers) : zlink::message_t{};
}

} // namespace

namespace detail
{

std::shared_ptr<join_completion_delivery_fence_scope_t>
join_completion_delivery_fence_scope_t::begin (const detail::actor_gateway_runtime_t &gateway,
                                               const actor_ref_t &actor,
                                               std::function<void ()> abandoned)
{
    auto gateway_owner = std::make_shared<detail::actor_gateway_runtime_t> (gateway);
    auto fence = gateway_owner->begin_join_completion_delivery_fence (actor);
    auto abandon_owner = std::make_shared<std::function<void ()>> (std::move (abandoned));
    return std::shared_ptr<join_completion_delivery_fence_scope_t> (
      new join_completion_delivery_fence_scope_t (std::move (gateway_owner), actor,
                                                  std::move (fence), std::move (abandon_owner)));
}

join_completion_delivery_fence_scope_t::~join_completion_delivery_fence_scope_t () noexcept
{
    const auto abandoned = _abandoned;
    try {
        settle_owned (
          result_t<void>::failure (framework_error_kind_t::unavailable,
                                   "Actor Join ended before bound Session delivery settlement"),
          [abandoned] (result_t<void>) noexcept { invoke_abandoned (abandoned); }, false);
    }
    catch (...) {
        invoke_abandoned (abandoned);
    }
}

void join_completion_delivery_fence_scope_t::settle (
  result_t<void> result, std::function<void (result_t<void>)> settled) noexcept
{
    settle_owned (std::move (result), std::move (settled), true);
}

void join_completion_delivery_fence_scope_t::invoke_settled (
  const std::shared_ptr<settled_callback_t> &settled, result_t<void> result) noexcept
{
    try {
        if (settled && *settled)
            (*settled) (std::move (result));
    }
    catch (...) {
    }
}

void join_completion_delivery_fence_scope_t::invoke_abandoned (
  const std::shared_ptr<abandoned_callback_t> &abandoned) noexcept
{
    try {
        if (abandoned && *abandoned)
            (*abandoned) ();
    }
    catch (...) {
    }
}

void join_completion_delivery_fence_scope_t::settle_owned (result_t<void> result,
                                                           settled_callback_t settled,
                                                           bool invoke_if_already_settled) noexcept
{
    std::shared_ptr<settled_callback_t> settled_owner;
    try {
        settled_owner = std::make_shared<settled_callback_t> (std::move (settled));
    }
    catch (...) {
        invoke_abandoned (_abandoned);
        return;
    }

    std::shared_ptr<detail::actor_gateway_runtime_t> gateway;
    std::shared_ptr<detail::bound_session_delivery_fence_t> fence;
    {
        std::lock_guard lock (_mutex);
        if (!_settled && _gateway && _fence) {
            _settled = true;
            gateway = _gateway;
            fence = _fence;
        }
    }
    if (!gateway || !fence) {
        if (invoke_if_already_settled)
            invoke_settled (settled_owner, std::move (result));
        return;
    }
    try {
        gateway->settle_join_completion_delivery_fence (
          _actor, fence, std::move (result), [settled_owner] (result_t<void> value) noexcept {
              invoke_settled (settled_owner, std::move (value));
          });
    }
    catch (...) {
        try {
            invoke_settled (settled_owner, result_t<void>::failure (
                                             framework_error_kind_t::internal_failure,
                                             "Actor Join delivery fence settlement failed"));
        }
        catch (...) {
            invoke_abandoned (_abandoned);
        }
    }
}

join_completion_delivery_fence_scope_t::join_completion_delivery_fence_scope_t (
  std::shared_ptr<detail::actor_gateway_runtime_t> gateway,
  actor_ref_t actor,
  std::shared_ptr<detail::bound_session_delivery_fence_t> fence,
  std::shared_ptr<abandoned_callback_t> abandoned) :
    _gateway (std::move (gateway)),
    _actor (std::move (actor)),
    _fence (std::move (fence)),
    _abandoned (std::move (abandoned))
{
}

task_t<std::shared_ptr<spot_node_runtime_t::actor_join_state_snapshot_t>>
spot_node_runtime_t::actor_join_state_snapshot (const actor_ref_t &actor_ref,
                                                spot_id_t spot_id,
                                                const zlink::message_t &request)
{
    std::optional<std::string> dynamic_spot_name;
    const auto key = actor_key (actor_ref);
    auto select = [&] {
        return _state->lane.run_task ([&] {
            auto snapshot_state = std::make_shared<actor_join_state_snapshot_t> ();
            auto &snapshot = *snapshot_state;
            dynamic_spot_name.reset ();
            auto context = find_context_core (spot_id);
            if (context && context->_state->accepts_membership_core (*_state)) {
                snapshot.context.emplace (std::move (*context));
                const auto &context_state = snapshot.context->_state;
                snapshot.spot_instance = context_state->spot_instance;
                snapshot.serializers = context_state->channel_runtime
                                         ? context_state->channel_runtime->serializers
                                         : nullptr;
                snapshot.mesh_name = context_state->mesh_name;
                snapshot.node_rid = detail::effective_spot_node_rid (_state->snapshot);
                if (const auto source = _state->actor_spot_ids.find (key);
                    source != _state->actor_spot_ids.end ()) {
                    snapshot.source_spot_id = source->second;
                }
                snapshot.message_follow_duration = _state->message_follow_duration;

                const auto factory = _state->actor_factories.find (std::string (
                  ::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)));
                if (factory != _state->actor_factories.end ()) {
                    snapshot.registration.emplace (factory->second);
                    const auto admission =
                      context_state->actor_admissions.find (factory->second.actor_type);
                    if (admission != context_state->actor_admissions.end ()
                        && (context_state->is_entry_spot () || admission->second.join)) {
                        snapshot.admission.emplace (admission->second);
                    }
                }

                const auto instance = _state->actor_instances.find (key);
                if (instance != _state->actor_instances.end () && instance->second)
                    snapshot.actor_instance = instance->second;
                return snapshot_state;
            }
            for (const auto &[spot_name, _] : _state->spot_factories) {
                if (_state->snapshot.entry_spot_name
                    && spot_name == *_state->snapshot.entry_spot_name) {
                    continue;
                }
                if (dynamic_spot_name) {
                    dynamic_spot_name.reset ();
                    break;
                }
                dynamic_spot_name = spot_name;
            }
            return snapshot_state;
        });
    };
    auto selected = co_await select ();
    if (!selected->context && dynamic_spot_name) {
        (void) co_await get_or_create_spot_async (*dynamic_spot_name, spot_id, request);
        co_return co_await select ();
    }
    co_return selected;
}

result_t<spot_actor_admission_callbacks_t>
spot_node_runtime_t::actor_admission (spot_context_t &context,
                                      std::type_index actor_type,
                                      spot_id_t spot_id,
                                      const actor_ref_t &actor_ref)
{
    std::optional<spot_actor_admission_callbacks_t> selected;
    _state->lane
      .run ([&] {
          const auto current = find_context_core (context.spot_id ());
          if (!current || current->_state.get () != context._state.get ()
              || !context._state->accepts_membership_core (*_state)) {
              return;
          }
          const auto admission = context._state->actor_admissions.find (actor_type);
          if (admission != context._state->actor_admissions.end ()
              && (context._state->is_entry_spot () || admission->second.join))
              selected.emplace (admission->second);
      })
      .get ();
    if (!selected) {
        report_spot_dispatch_error (
          _state, dispatch_error_surface_t::spot_actor, dispatch_message_kind_t::actor_request,
          dispatch_error_reason_t::handler_missing, dispatch_error_action_t::reply_error,
          "actor.join", std::nullopt, std::string (spot_id),
          std::string (actor_ref.actor_id ().value ()));
        return result_t<spot_actor_admission_callbacks_t>::failure (
          framework_error_kind_t::not_found, "spot actor join callback is not registered");
    }
    return result_t<spot_actor_admission_callbacks_t>::success (std::move (*selected));
}

task_t<actor_join_reply_t> spot_node_runtime_t::join_actor_to_spot_erased (
  const actor_ref_t &actor_ref,
  spot_id_t spot_id,
  const zlink::message_t &request,
  const std::optional<zlink::message_t> &actor_snapshot,
  actor_context_t actor_context,
  std::uint64_t operation_id_high,
  std::uint64_t operation_id_low,
  std::function<void (std::function<void (result_t<void>)>)> *source_leave,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  std::string create_content_type,
  bool *has_reply)
{
    /* Host relocation §15: reject new actor joins while Relocating, Relocated,
     * or Draining; already-admitted source claims and transfer commits continue. */
    if (!reserved_actor_transfer_id (actor_ref).has_value ()) {
        if (const auto rejected = co_await _state->lane.run_task (
              [&] { return _state->host_relocation_admission_rejection (); })) {
            co_return result_t<actor_join_reply_t>::failure (
              *rejected, *rejected == framework_error_kind_t::shutting_down
                           ? "spot node is draining and rejects new actor joins"
                           : "spot node is relocating and rejects new actor joins");
        }
    }
    if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "actor ref is empty");
    }
    const auto key = actor_key (actor_ref);
    auto join_state = co_await actor_join_state_snapshot (actor_ref, spot_id, request);
    auto &join_snapshot = *join_state;
    if (!join_snapshot.context) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "target spot is not registered");
    }
    if (!join_snapshot.registration) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "actor factory is not registered");
    }
    auto &context = *join_snapshot.context;
    auto &registration = *join_snapshot.registration;
    const auto committed = ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid_t::from_string (join_snapshot.node_rid),
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)),
      std::string (actor_ref.actor_id ().value ()), actor_ref.object_generation (),
      context._state->mesh_name);
    /* Registration is double-checked: an already-registered actor is taken
     * in one node state turn without touching the factory, and only a first
     * registration constructs outside the lane because the factory is user
     * code. The map entry and its identity index entry are then installed
     * together in one turn, so a
     * concurrent destroy never sees one without the other. */
    std::shared_ptr<void> actor_instance = join_snapshot.actor_instance;
    bool application_callback_crossed = false;
    if (!actor_instance) {
        std::shared_ptr<void> created_instance;
        if (registration.create_context_instance) {
            if (!actor_context._state) {
                co_return result_t<actor_join_reply_t>::failure (
                  framework_error_kind_t::not_configured,
                  "Actor factory requires a Framework Actor context");
            }
            if (actor_context.serializer_registry () == nullptr) {
                co_return result_t<actor_join_reply_t>::failure (
                  framework_error_kind_t::protocol_error,
                  "Actor materialization Context has no serializer registry");
            }
            auto committed_context =
              actor_context_t (actor_context._state, committed, 0, join_snapshot.mesh_name);
            created_instance = registration.create_context_instance (std::move (committed_context));
        } else {
            created_instance =
              registration.create_instance (std::string (actor_ref.actor_id ().value ()));
        }
        application_callback_crossed = true;
        if (!created_instance) {
            co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                             "actor factory returned null");
        }
        const bool initial_entry_join =
          join_snapshot.source_spot_id.empty () && context._state->is_entry_spot ();
        actor_instance =
          install_actor_instance (actor_ref, key, std::move (created_instance), initial_entry_join);
        if (!actor_instance) {
            co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                             "actor has been destroyed");
        }
    }
    if (actor_snapshot) {
        registration.deserialize_instance (actor_instance.get (), *actor_snapshot,
                                           *join_snapshot.serializers);
        application_callback_crossed = true;
    }
    if (application_callback_crossed) {
        auto refreshed_admission =
          actor_admission (context, registration.actor_type, spot_id, actor_ref);
        if (!refreshed_admission) {
            co_return detail::propagate_failure<actor_join_reply_t> (refreshed_admission,
                                                                     "actor admission failed");
        }
        join_snapshot.admission.emplace (std::move (refreshed_admission.value ()));
    }
    if (!join_snapshot.admission) {
        report_spot_dispatch_error (
          _state, dispatch_error_surface_t::spot_actor, dispatch_message_kind_t::actor_request,
          dispatch_error_reason_t::handler_missing, dispatch_error_action_t::reply_error,
          "actor.join", std::nullopt, std::string (spot_id),
          std::string (actor_ref.actor_id ().value ()));
        co_return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::not_found, "spot actor join callback is not registered");
    }

    auto &admission_callbacks = *join_snapshot.admission;
    auto &serializers = *join_snapshot.serializers;
    auto response =
      context._state->is_entry_spot ()
        ? spot_actor_join_result_t::accept ()
        : admission_callbacks.join (join_snapshot.spot_instance.get (),
                                    actor_ref.actor_id ().value (), request, serializers);
    if (!response.accepted) {
        if (has_reply)
            *has_reply = response.reply.has_value ();
        co_return result_t<actor_join_reply_t>::success (
          actor_join_reply_t{1, actor_ref, framework_reply_or_empty (response.reply, serializers)});
    }

    try {
        co_await seal_actor_application_suffix (actor_ref, [state = _state, key] {
            state->actor_transfer_coordinator->try_begin_local (key).value ();
        });
    }
    catch (const framework_exception_t &) {
        co_return detail::result_access_t::failure<actor_join_reply_t> (std::current_exception ());
    }
    bool claimed_location = false;
    const auto location_claim = claim_pending_actor_location_before_activation (
      _state, actor_ref, join_snapshot.source_spot_id, committed, *context._state,
      claimed_location);
    if (!location_claim) {
        replay_actor_handoff_until_move_closed (actor_ref);
        co_return result_t<actor_join_reply_t>::failure (detail::failure_kind (location_claim),
                                                         location_claim.error ()
                                                           ? location_claim.error ()->what ()
                                                           : "actor location claim failed");
    }
    bool authority_committed = false;
    auto fail_local_commit = [&] {
        if (!authority_committed && (claimed_location || join_snapshot.source_spot_id.empty ())) {
            release_actor_location (_state, committed);
        }
        if (authority_committed) {
            _state->actor_transfer_coordinator->mark_reconcile (
              key, join_snapshot.message_follow_duration);
            replay_actor_handoff_until_move_closed (committed);
        } else {
            replay_actor_handoff_until_move_closed (actor_ref);
        }
    };
    try {
        if (!registration.create_context_instance) {
            registration.configure_instance (actor_instance.get (), committed, nullptr);
        }
        // An Actor already placed in a Spot on this node returns to the Entry Spot without
        // invoking on_create_actor (Spot-Actor membership §4.1).
        const bool brings_known_actor =
          context._state->is_entry_spot () && !join_snapshot.source_spot_id.empty ();
        auto leave = co_await commit_accepted_actor_join (
          key, context, committed, registration.actor_type, actor_instance.get (),
          admission_callbacks, !brings_known_actor, request,
          /* The operation id string only feeds the actor-transfer marker —
           * do not assemble it when the marker gate is off (spec 26 §4). */
          !actor_transfer_marker_enabled () || (operation_id_high == 0 && operation_id_low == 0)
            ? std::string{}
            : std::to_string (operation_id_high) + ":" + std::to_string (operation_id_low),
          authority_committed, deadline, std::nullopt, std::nullopt,
          brings_known_actor ? std::string_view{} : std::string_view (create_content_type),
          &response);
        if (has_reply)
            *has_reply = response.reply.has_value ();
        // Creation callbacks must never wait for their own handoff to open.
        if (response.accepted && context._state->is_entry_spot () && !brings_known_actor)
            co_await _state->actor_transfer_coordinator->mark_initial_entry_committed (
              key, committed.object_generation ());
        if (!response.accepted)
            fail_local_commit ();
        else if (source_leave)
            *source_leave = std::move (leave);
        else if (leave)
            leave ({});
    }
    catch (...) {
        fail_local_commit ();
        co_return detail::current_exception_result<actor_join_reply_t> ();
    }
    co_return result_t<actor_join_reply_t>::success (
      actor_join_reply_t{response.accepted ? 0 : 1, response.accepted ? committed : actor_ref,
                         framework_reply_or_empty (response.reply, serializers)});
}

task_t<actor_join_reply_t> spot_node_runtime_t::join_remote_actor_to_spot_erased (
  const actor_ref_t &actor_ref,
  spot_id_t spot_id,
  const zlink::message_t &request,
  actor_context_t actor_context,
  std::optional<std::chrono::steady_clock::time_point> deadline)
{
    /* Host relocation §15: reject new actor joins while Relocating, Relocated,
     * or Draining; already-admitted source claims and transfer commits continue. */
    if (!reserved_actor_transfer_id (actor_ref).has_value ()) {
        if (const auto rejected = co_await _state->lane.run_task (
              [&] { return _state->host_relocation_admission_rejection (); })) {
            co_return result_t<actor_join_reply_t>::failure (
              *rejected, *rejected == framework_error_kind_t::shutting_down
                           ? "spot node is draining and rejects new actor joins"
                           : "spot node is relocating and rejects new actor joins");
        }
    }
    if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "actor ref is empty");
    }
    const auto key = actor_key (actor_ref);
    auto join_state = co_await actor_join_state_snapshot (actor_ref, spot_id, request);
    auto &join_snapshot = *join_state;
    if (!join_snapshot.context) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "target spot is not registered");
    }
    if (!join_snapshot.registration) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "actor factory is not registered");
    }
    auto &context = *join_snapshot.context;
    auto &registration = *join_snapshot.registration;
    const auto committed = ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid_t::from_string (join_snapshot.node_rid),
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)),
      std::string (actor_ref.actor_id ().value ()), actor_ref.object_generation (),
      context._state->mesh_name);
    /* Registration is double-checked: an already-registered actor is taken
     * in one node state turn without touching the factory, and only a first
     * registration constructs outside the lane because the factory is user
     * code. The map entry and its identity index entry are then installed
     * together in one turn, so a
     * concurrent destroy never sees one without the other. */
    std::shared_ptr<void> actor_instance = join_snapshot.actor_instance;
    bool application_callback_crossed = false;
    if (!actor_instance) {
        std::shared_ptr<void> created_instance;
        if (registration.create_context_instance) {
            if (!actor_context._state) {
                co_return result_t<actor_join_reply_t>::failure (
                  framework_error_kind_t::not_configured,
                  "Actor factory requires a Framework Actor context");
            }
            auto committed_context =
              actor_context_t (actor_context._state, committed, 0, join_snapshot.mesh_name);
            created_instance = registration.create_context_instance (std::move (committed_context));
        } else {
            created_instance =
              registration.create_instance (std::string (actor_ref.actor_id ().value ()));
        }
        application_callback_crossed = true;
        if (!created_instance) {
            co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                             "actor factory returned null");
        }
        actor_instance = install_actor_instance (actor_ref, key, std::move (created_instance));
        if (!actor_instance) {
            co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                             "actor has been destroyed");
        }
    }
    if (!registration.create_context_instance) {
        auto committed_context =
          actor_context_t (actor_context._state, committed, 0, join_snapshot.mesh_name);
        registration.configure_instance (actor_instance.get (), committed, &committed_context);
        application_callback_crossed = true;
    }

    if (application_callback_crossed) {
        auto refreshed_admission =
          actor_admission (context, registration.actor_type, spot_id, actor_ref);
        if (!refreshed_admission) {
            co_return detail::propagate_failure<actor_join_reply_t> (refreshed_admission,
                                                                     "actor admission failed");
        }
        join_snapshot.admission.emplace (std::move (refreshed_admission.value ()));
    }
    if (!join_snapshot.admission) {
        report_spot_dispatch_error (
          _state, dispatch_error_surface_t::spot_actor, dispatch_message_kind_t::actor_request,
          dispatch_error_reason_t::handler_missing, dispatch_error_action_t::reply_error,
          "actor.join", std::nullopt, std::string (spot_id),
          std::string (actor_ref.actor_id ().value ()));
        co_return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::not_found, "spot actor join callback is not registered");
    }

    auto &admission_callbacks = *join_snapshot.admission;
    auto &serializers = *join_snapshot.serializers;
    const auto response =
      context._state->is_entry_spot ()
        ? spot_actor_join_result_t::accept ()
        : admission_callbacks.join (join_snapshot.spot_instance.get (),
                                    actor_ref.actor_id ().value (), request, serializers);
    if (!response.accepted) {
        if (!registration.create_context_instance) {
            registration.configure_instance (actor_instance.get (), actor_ref, &actor_context);
        }
        co_return result_t<actor_join_reply_t>::success (
          actor_join_reply_t{1, actor_ref, framework_reply_or_empty (response.reply, serializers)});
    }

    bool claimed_location = false;
    const auto location_claim = claim_pending_actor_location_before_activation (
      _state, actor_ref, spot_id_t{}, committed, *context._state, claimed_location);
    if (!location_claim) {
        co_return result_t<actor_join_reply_t>::failure (detail::failure_kind (location_claim),
                                                         location_claim.error ()
                                                           ? location_claim.error ()->what ()
                                                           : "actor location claim failed");
    }
    bool authority_committed = false;
    try {
        auto leave = co_await commit_accepted_actor_join (
          key, context, committed, registration.actor_type, actor_instance.get (),
          admission_callbacks, false, request, key, authority_committed, deadline);
        if (leave)
            leave ({});
    }
    catch (...) {
        if (claimed_location && !authority_committed) {
            release_actor_location (_state, committed);
        }
        throw;
    }
    co_return result_t<actor_join_reply_t>::success (
      actor_join_reply_t{0, committed, framework_reply_or_empty (response.reply, serializers)});
}

task_t<actor_join_reply_t> spot_node_runtime_t::finalize_remote_actor_to_spot (
  std::string transfer_id,
  const actor_ref_t &actor_ref,
  spot_id_t target_spot_id,
  service_provider_t &services,
  actor_gateway_runtime_t *actor_gateway,
  std::optional<std::chrono::steady_clock::time_point> deadline)
{
    auto completion = std::make_shared<task_completion_source_t<actor_join_reply_t>> ();
    auto result = completion->task ();
    finalize_remote_actor_to_spot_async (
      std::move (transfer_id), actor_ref, std::move (target_spot_id), services, actor_gateway,
      deadline, [completion] (result_t<actor_join_reply_t> value) mutable {
          completion->complete (std::move (value));
      });
    return result;
}

task_t<actor_join_reply_t> spot_node_runtime_t::join_actor_to_entry_spot_erased (
  const actor_ref_t &actor_ref,
  node_rid_t spot_node_rid,
  const zlink::message_t &request,
  const std::optional<zlink::message_t> &actor_snapshot,
  actor_context_t actor_context,
  std::function<void (std::function<void (result_t<void>)>)> *source_leave,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  std::string create_content_type,
  bool *has_reply)
{
    /* Host relocation §15: reject new actor joins while Relocating, Relocated,
     * or Draining; already-admitted source claims and transfer commits continue. */
    if (!reserved_actor_transfer_id (actor_ref).has_value ()) {
        if (const auto rejected = co_await _state->lane.run_task (
              [&] { return _state->host_relocation_admission_rejection (); })) {
            co_return result_t<actor_join_reply_t>::failure (
              *rejected, *rejected == framework_error_kind_t::shutting_down
                           ? "spot node is draining and rejects new actor joins"
                           : "spot node is relocating and rejects new actor joins");
        }
    }
    enum class entry_selection_t
    {
        selected,
        node_mismatch,
        not_registered,
        not_created
    };
    struct entry_selection_result_t
    {
        entry_selection_t selection = entry_selection_t::not_created;
        std::optional<spot_id_t> entry_id;
    };
    const auto entry =
      _state->lane
        .run ([&] {
            entry_selection_result_t result;
            if (spot_node_rid.empty ()
                || spot_node_rid.value () != detail::effective_spot_node_rid (_state->snapshot)) {
                result.selection = entry_selection_t::node_mismatch;
                return result;
            }
            if (!_state->snapshot.entry_spot_name) {
                result.selection = entry_selection_t::not_registered;
                return result;
            }
            const auto entry_id = _state->spot_ids_by_name.find (*_state->snapshot.entry_spot_name);
            if (entry_id == _state->spot_ids_by_name.end ()) {
                result.selection = entry_selection_t::not_created;
                return result;
            }
            result.selection = entry_selection_t::selected;
            result.entry_id = entry_id->second;
            return result;
        })
        .get ();
    if (entry.selection == entry_selection_t::node_mismatch) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "spot node rid does not match this node");
    }
    if (entry.selection == entry_selection_t::not_registered) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "entry spot is not registered");
    }
    if (!entry.entry_id) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "entry spot is not created");
    }
    co_return co_await join_actor_to_spot_erased (
      actor_ref, *entry.entry_id, request, actor_snapshot, std::move (actor_context), 0, 0,
      source_leave, deadline, std::move (create_content_type), has_reply);
}

void spot_node_runtime_t::record_core_actor_transfer_activation (std::string actor_id,
                                                                 std::uint64_t membership_epoch)
{
    _state->lane
      .run ([&] {
          _state->mesh_runtime_owned_native_actor_ids.insert (actor_id);
          _state->core_actor_membership_epochs[std::move (actor_id)] = membership_epoch;
      })
      .get ();
}

task_t<zlink::submit_result_t>
spot_node_runtime_t::send_actor_leave_notification (zlink::routing_id_t target_node_rid,
                                                    runtime::messaging::message_parts_t parts) const
{
    const auto state = _state;
    auto sender =
      co_await state->lane.run_task ([state] { return state->actor_leave_notification_sender; });
    if (!sender) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "Actor OnLeave node notification transport is not configured");
    }
    auto native_parts = parts.items ();
    if (native_parts.empty ()) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "Actor OnLeave notification requires at least one message part");
    }
    co_return co_await sender (target_node_rid, std::move (native_parts));
}

result_t<std::uint64_t> spot_node_runtime_t::resolve_wire_actor_join_target (
  const runtime::protocol::spot_route_fence_t &fence, bool entry) const
{
    return runtime::infrastructure_result (
      [&] { return resolve_wire_actor_join_target_async (fence, entry); });
}

task_t<std::uint64_t> spot_node_runtime_t::resolve_wire_actor_join_target_async (
  const runtime::protocol::spot_route_fence_t &fence, bool entry) const
{
    if (fence.spot_id.empty () || fence.object_generation == 0
        || fence.target_node_routing_id.empty () || fence.target_node_generation == 0
        || fence.authority_owner_generation == 0 || fence.owner_lease_generation == 0) {
        co_return result_t<std::uint64_t>::failure (
          framework_error_kind_t::protocol_error,
          "remote Actor Join target Spot fence is incomplete");
    }

    auto [services, node] = co_await _state->lane.run_task ([&] {
        return std::pair{_state->root_services, entry ? _state->native_node.lock () : nullptr};
    });
    if (!services) {
        co_return result_t<std::uint64_t>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor Join target Spot Authority Store is unavailable");
    }
    if (entry) {
        const auto owner =
          services->get_required<runtime::location_runtime_t> ().current_owner_token ();
        if (!owner)
            co_return result_t<std::uint64_t>::failure (framework_error_kind_t::shutting_down,
                                                        "Location admission is closed");
        if (!node || node->entry_spot ().spot_id () != fence.spot_id
            || node->status ().routing_id ().to_bytes () != fence.target_node_routing_id
            || node->status ().lifecycle_generation () != fence.target_node_generation
            || fence.object_generation != fence.target_node_generation
            || fence.authority_owner_generation != fence.target_node_generation
            || owner->lease_generation <= 0
            || static_cast<std::uint64_t> (owner->lease_generation) != fence.owner_lease_generation)
            co_return result_t<std::uint64_t>::failure (
              framework_error_kind_t::unavailable, "Entry Spot descriptor fence is unavailable");
        co_return result_t<std::uint64_t>::success (fence.object_generation);
    }
    runtime::live_location_reader_t *store = nullptr;
    try {
        store = &services->get_required<runtime::live_location_reader_t> ();
    }
    catch (const std::exception &) {
        co_return result_t<std::uint64_t>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor Join target Spot Authority Store is unavailable");
    }

    try {
        // Admission fences must read the Authority row at this boundary.
        // store_location_resolvers_t may return a valid-but-stale cache
        // projection, which is suitable for routing but cannot authorize a
        // canonical actorJoin target.
        const auto read = runtime::infrastructure_result (
          [&] { return store->read_authority (runtime::spot_authority_key (fence.spot_id)); });
        if (!read) {
            co_return result_t<std::uint64_t>::failure (
              framework_error_kind_t::unavailable,
              "remote Actor Join target Spot Authority row could not be read");
        }
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read.value ());
        if (snapshot == nullptr) {
            co_return result_t<std::uint64_t>::failure (
              framework_error_kind_t::not_found,
              "remote Actor Join target Spot Authority row is missing");
        }
        if (snapshot->allocation.state != placement_allocation_state_t::active
            || snapshot->allocation.object_kind != placement_object_kind_t::user_spot
            || snapshot->object_generation != fence.object_generation
            || snapshot->allocation.target.node_rid.value ()
                 != zlink::routing_id_t::from (fence.target_node_routing_id).to_string ()
            || snapshot->allocation.target.node_lifecycle_generation != fence.target_node_generation
            || snapshot->authority_owner_generation != fence.authority_owner_generation
            || snapshot->owner.lease_generation <= 0
            || static_cast<std::uint64_t> (snapshot->owner.lease_generation)
                 != fence.owner_lease_generation) {
            co_return result_t<std::uint64_t>::failure (
              framework_error_kind_t::protocol_error,
              "remote Actor Join target Spot Authority row does not exactly match its route fence");
        }
        co_return result_t<std::uint64_t>::success (snapshot->object_generation);
    }
    catch (const std::exception &) {
        co_return result_t<std::uint64_t>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor Join target Spot Authority row could not be read");
    }
    catch (...) {
        co_return result_t<std::uint64_t>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor Join target Spot Authority row could not be read");
    }
}

/* One local Actor Join control (spot_control JOINED with an actor_join
 * operation). It runs in the target Spot's lifecycle item, so the target's
 * own lifecycle steps run inline (Spot-Actor membership: Join on the
 * lifecycle lane; handler turn and execution gate §7). */
task_t<actor_join_reply_t> spot_node_runtime_t::run_actor_join_control (
  const actor_ref_t &actor,
  const runtime::host::actor_control_t &control,
  const std::string &join_spot_id,
  const std::vector<zlink::message_t> &parts,
  const zlink::message_t &request,
  bool remote_transfer,
  bool targets_entry_spot,
  const std::string &local_node_rid,
  service_provider_t &services,
  serializer_registry_t &serializers,
  std::function<void (std::function<void (result_t<void>)>)> *source_leave,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  std::string create_content_type,
  bool *has_reply)
{
    spot_node_runtime_t owner (_state);
    if (remote_transfer) {
        const auto target_spot = spot_id_t (join_spot_id);
        const auto transfer_id = parts[2].to_string ();
        auto admitted = co_await runtime::await_result (owner.admit_remote_actor_to_spot (
          transfer_id, actor, spot_id_t (parts[3].to_string ()), target_spot, request));
        if (!admitted) {
            co_return detail::propagate_failure<actor_join_reply_t> (
              admitted, "remote actor admission failed");
        }
        if (has_reply)
            *has_reply = admitted.value ().reply.has_value ();
        const auto admission_reply =
          framework_reply_or_empty (admitted.value ().reply, serializers);
        if (!admitted.value ().accepted) {
            co_return result_t<actor_join_reply_t>::success (
              actor_join_reply_t{1, actor, admission_reply});
        }
        auto native = co_await owner.native_node_async ();
        if (!native) {
            co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::unavailable,
                                                             "target Core MeshNode is unavailable");
        }
        const auto transfer_failure = [&] {
            return _state->lane
              .run ([&] {
                  return _state->host_relocation_admission_rejection ().value_or (
                    framework_error_kind_t::internal_failure);
              })
              .get ();
        };
        runtime::host::actor_transfer_prepare_t transfer_prepare{
          .role = runtime::host::actor_transfer_role_t::target,
          .transfer_id = transfer_id,
          .actor = control.current_actor,
          .source_spot_id = parts[3].to_string (),
          .target_spot_id = join_spot_id,
          .target_node_rid = native->status ().routing_id ()};
        runtime::host::actor_transfer_token_t transfer_token;
        runtime::host::actor_transfer_prepare_result_t transfer_result{actor, 0};
        if (!co_await native->prepare_actor_transfer_async (transfer_prepare, transfer_token,
                                                            transfer_result)) {
            co_return result_t<actor_join_reply_t>::failure (
              transfer_failure (), "target Framework Actor relocation prepare failed");
        }
        _state->lane
          .run ([&] {
              // Framework target prepare installed the transferred Actor with the
              // source generation. Application materialization must reuse it.
              _state->mesh_runtime_owned_native_actor_ids.insert (
                std::string (actor.actor_id ().value ()));
          })
          .get ();
        auto committed = co_await runtime::await_result (owner.commit_remote_actor_to_spot (
          transfer_id, actor, target_spot, parts[1],
          services.get_required<actor_gateway_runtime_t> ().actor_context (actor), {}, &services));
        if (!committed) {
            _state->lane
              .run ([&] {
                  _state->mesh_runtime_owned_native_actor_ids.erase (
                    std::string (actor.actor_id ().value ()));
              })
              .get ();
            co_return committed;
        }
        const auto new_membership_epoch = transfer_result.membership_epoch + 1;
        const auto core_committed = co_await transfer_token.commit (new_membership_epoch);
        bool activated = false;
        if (core_committed)
            activated = co_await transfer_token.activate ();
        if (!activated) {
            co_return result_t<actor_join_reply_t>::failure (
              transfer_failure (), "target Framework Actor relocation activation failed");
        }
        if (actor_transfer_marker_enabled ()) {
            emit_actor_transfer_marker ("location_committed", committed.value ().actor, transfer_id,
                                        target_spot);
        }
        co_return result_t<actor_join_reply_t>::success (actor_join_reply_t{
          committed.value ().result_code, committed.value ().actor, admission_reply});
    }
    if (targets_entry_spot) {
        auto &actor_gateway = services.get_required<actor_gateway_runtime_t> ();
        auto actor_context = actor_gateway.actor_context (actor);
        if (actor_context.serializer_registry () == nullptr)
            co_return result_t<actor_join_reply_t>::failure (
              framework_error_kind_t::protocol_error,
              "Actor gateway Context has no serializer registry");
        co_return co_await owner.join_actor_to_entry_spot_erased (
          actor, node_rid_t::from_string (local_node_rid), request, std::nullopt,
          std::move (actor_context), source_leave, deadline, std::move (create_content_type),
          has_reply);
    }
    co_return co_await owner.join_actor_to_spot_erased (actor, spot_id_t (join_spot_id), request,
                                                        std::nullopt, {}, 0, 0, source_leave,
                                                        deadline, {}, has_reply);
}

} // namespace detail

} // namespace zlink::framework

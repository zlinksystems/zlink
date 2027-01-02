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

namespace zlink::framework
{

namespace
{
using detail::framework_worker_executor_core;
using detail::is_blank;

class spot_worker_scheduler_t final : public detail::worker_scheduler_t
{
  public:
    spot_worker_scheduler_t (std::shared_ptr<runtime::offload_executor_t> workers,
                             std::weak_ptr<detail::spot_context_state_t> owner) :
        _workers (std::move (workers)), _owner (std::move (owner))
    {
    }

    bool try_schedule (std::function<void (std::stop_token)> work) override
    {
        return _workers && _workers->try_submit_cancellable (std::move (work), owner_id ());
    }

    std::shared_ptr<void> retain_io () override { return _workers->retain_io (owner_id ()); }

    std::shared_ptr<const std::string> owner_id () const
    {
        if (auto owner = _owner.lock ())
            return {owner, &owner->spot_id};
        return {};
    }

    std::stop_token stop_token () const noexcept override
    {
        if (auto owner = _owner.lock (); owner && owner->node) {
            return owner->node->worker_cancellation.get_token ();
        }
        return {};
    }

  private:
    std::shared_ptr<runtime::offload_executor_t> _workers;
    std::weak_ptr<detail::spot_context_state_t> _owner;
};

std::shared_ptr<runtime::offload_executor_t>
framework_worker_executor (const std::shared_ptr<detail::spot_node_builder_state_t> &node)
{
    return node->lane.run ([&] { return framework_worker_executor_core (node); }).get ();
}

void configure_spot_execution (
  const std::shared_ptr<detail::spot_context_state_t> &state,
  const std::shared_ptr<runtime::offload_executor_t> &worker_executor,
  std::shared_ptr<runtime::serial_execution_queue_t> retained_queue = {})
{
    /* The queue owns turn ordering. Execution resources are shared by the
     * node; a Spot must not allocate its own worker pool. A yielded turn is
     * resumed through this same queue, so it does not require a Spot-local
     * executor. */
    state->serial_executor = worker_executor;
    state->serial_queue =
      retained_queue ? std::move (retained_queue)
                     : std::make_shared<runtime::serial_execution_queue_t> (
                         state->serial_executor, runtime::serial_execution_queue_options_t{},
                         runtime::serial_execution_queue_t::error_handler_t{},
                         state->is_entry_spot () ? runtime::serial_lane_policy_t::entry_spot ()
                         : state->execution_mode == user_spot_execution_mode_t::spot_wide
                           ? runtime::serial_lane_policy_t::spot_wide ()
                           : runtime::serial_lane_policy_t::per_actor_spot ());
    auto [admission, new_actor_admission] =
      detail::spot_execution_admission (state->node.get (), state->is_entry_spot ());
    state->spot_serial_executor = std::make_shared<detail::spot_serial_executor_t> (
      worker_executor, state->node->lane,
      state->is_entry_spot () ? runtime::serial_lane_policy_t::entry_spot ()
      : state->execution_mode == user_spot_execution_mode_t::spot_wide
        ? runtime::serial_lane_policy_t::spot_wide ()
        : runtime::serial_lane_policy_t::per_actor_spot (),
      state->serial_queue, std::move (admission), std::move (new_actor_admission));
    state->worker_scheduler = std::make_shared<spot_worker_scheduler_t> (worker_executor, state);
    state->worker_scheduler->set_on_finish (
      [weak = std::weak_ptr<detail::spot_context_state_t> (state)] {
          if (auto locked = weak.lock ())
              locked->last_application_work_completed_ns.store (
                std::chrono::duration_cast<std::chrono::nanoseconds> (
                  std::chrono::steady_clock::now ().time_since_epoch ())
                  .count (),
                std::memory_order_relaxed);
      });
}

spot_location_t make_spot_location (const detail::spot_node_builder_state_t &state,
                                    const std::string &spot_name,
                                    const spot_id_t &spot_id)
{
    const auto kind = state.snapshot.entry_spot_name && *state.snapshot.entry_spot_name == spot_name
                        ? zlink::spot_kind::entry
                        : zlink::spot_kind::user;
    return spot_location_t{
      .mesh_name = state.snapshot.name,
      .spot_id = spot_id,
      .spot_type = spot_name,
      .node_rid = zlink::routing_id_t::from (detail::effective_spot_node_rid (state.snapshot)),
      .spot_kind = kind,
      .route_endpoint = state.snapshot.router_bind_endpoint};
}
} // namespace

namespace detail
{

task_t<std::shared_ptr<local_spot_create_result_t>> spot_node_runtime_t::create_spot_context (
  std::string spot_name,
  spot_id_t spot_id,
  zlink::message_t request,
  std::uint64_t object_generation,
  std::string mesh_name,
  std::function<task_t<void> (void *)> staged_restore,
  std::uint64_t authority_owner_generation,
  std::shared_ptr<runtime::serial_execution_queue_t> retained_queue,
  std::function<task_t<void> (bool)> *preparation_terminal,
  std::shared_ptr<spot_serial_executor_t::preparation_t> inherited_operation,
  std::string content_type,
  spot_creation_reservation_t reservation)
{
    auto context_state = std::make_shared<spot_context_state_t> ();
    const auto id_value = std::string (spot_id);
    struct creation_plan_t
    {
        spot_lifecycle_callbacks_t lifecycle;
        std::optional<service_provider_t> root_services;
        std::shared_ptr<runtime::offload_executor_t> worker_executor;
        runtime::location_lifecycle_t *location_lifecycle = nullptr;
        std::shared_ptr<monitoring_runtime_state_t> monitoring;
        std::optional<spot_location_t> location;
        // Keep the original handle alive through discard even after the ID is rebound.
        std::shared_ptr<service::spot_t> reserved_native;
        bool entry_spot = false;
    };
    auto plan = co_await _state->lane.run_task ([&] {
        const auto instance_spot =
          std::find (_state->snapshot.instance_spot_names.begin (),
                     _state->snapshot.instance_spot_names.end (), spot_name)
          != _state->snapshot.instance_spot_names.end ();
        const auto entry_spot =
          _state->snapshot.entry_spot_name && *_state->snapshot.entry_spot_name == spot_name;
        /* Host relocation §15: reject new Spot creation while Relocating,
         * Relocated, or Draining. Already-reserved creations continue. */
        if (!reservation.number && !preparation_terminal && !inherited_operation
            && !staged_restore) {
            if (const auto rejected = _state->host_relocation_admission_rejection ()) {
                throw framework_exception_t (
                  *rejected, *rejected == framework_error_kind_t::shutting_down
                               ? "spot node is draining and rejects new spot creation"
                               : "spot node is relocating and rejects new spot creation");
            }
        }
        const auto found = _state->spot_factories.find (spot_name);
        if (found == _state->spot_factories.end ()) {
            throw detail::make_framework_origin_exception (framework_error_kind_t::internal_failure,
                                                           "spot factory is not registered");
        }

        creation_plan_t result;
        if (const auto lifecycle = _state->spot_lifecycles.find (spot_name);
            lifecycle != _state->spot_lifecycles.end ()) {
            result.lifecycle = lifecycle->second;
        }
        result.entry_spot = entry_spot;
        result.root_services = _state->root_services;
        result.worker_executor = framework_worker_executor_core (_state);
        result.location_lifecycle = _state->location_lifecycle;
        result.monitoring = _state->monitoring;
        if (result.location_lifecycle)
            result.location.emplace (make_spot_location (*_state, spot_name, spot_id));

        context_state->node = _state;
        context_state->lane_owner = _state;
        context_state->channel_runtime = _state->channel_runtime;
        context_state->node_rid =
          node_rid_t::from_string (detail::effective_spot_node_rid (_state->snapshot));
        context_state->mesh_name =
          mesh_name.empty () ? _state->snapshot.name : std::move (mesh_name);
        context_state->spot_id = spot_id;
        context_state->object_generation = object_generation;
        context_state->authority_owner_generation = authority_owner_generation;
        context_state->spot_name = spot_name;
        context_state->lifecycle_domain = result.entry_spot ? spot_lifecycle_domain_t::entry ()
                                          : instance_spot   ? spot_lifecycle_domain_t::instance ()
                                                            : spot_lifecycle_domain_t::user ();
        if (const auto mode = _state->snapshot.spot_execution_modes.find (spot_name);
            mode != _state->snapshot.spot_execution_modes.end ()) {
            context_state->execution_mode = mode->second;
        }
        if (const auto mode = _state->spot_relocation_coordination_modes.find (spot_name);
            mode != _state->spot_relocation_coordination_modes.end ()) {
            context_state->relocation_coordination_mode = mode->second;
        }
        context_state->lifecycle = result.lifecycle;
        configure_spot_execution (context_state, result.worker_executor, retained_queue);
        if (reservation.number) {
            const auto pending = _state->pending_spot_creations_by_id.find (id_value);
            if (pending == _state->pending_spot_creations_by_id.end ()
                || pending->second.reservation != reservation.number)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Spot creation was superseded");
            if (preparation_terminal && !instance_spot && !entry_spot && !staged_restore) {
                const auto binding = _state->native_spots_by_id.find (id_value);
                if (binding == _state->native_spots_by_id.end ()
                    || binding->second->status ().generation != object_generation)
                    throw framework_exception_t (framework_error_kind_t::unavailable,
                                                 "User Spot reservation changed");
                result.reserved_native = binding->second;
                context_state->native_spot = result.reserved_native;
                context_state->has_reserved_native = true;
            }
            pending->second.context = context_state;
        }
        return result;
    });

    // MeshNode §5.1: creating a User Spot or cold-activating an Instance Spot holds one
    // activation admission until this activation ends. The Entry Spot never enters, and a
    // relocation target's Restore holds its admission from restore_spot_relocation_state.
    const auto activation_admission =
      plan.entry_spot || staged_restore
        ? std::shared_ptr<void>{}
        : _state->activation_admission->enter_scoped (
            activation_admission_t::spot_key (std::string (spot_id)),
            plan.reserved_native ? reservation.number : 0);

    context_state->last_application_work_completed_ns.store (
      std::chrono::duration_cast<std::chrono::nanoseconds> (
        std::chrono::steady_clock::now ().time_since_epoch ())
        .count (),
      std::memory_order_relaxed);
    if (plan.root_services) {
        context_state->activation_scope = std::make_shared<service_scope_t> (
          service_scope_t::create (*plan.root_services, context_state->is_entry_spot ()
                                                          ? service_scope_kind_t::entry_spot
                                                          : service_scope_kind_t::spot_activation));
    }
    spot_context_t context (context_state);
    std::optional<message_t> create_reply;
    std::shared_ptr<runtime::host::spot_t> staged_native;
    // Barrier cancellation can settle this caller while the creation turn still runs, so
    // the turn's coroutine frame owns its inputs and outputs; parameters live in the frame,
    // unlike lambda captures. Keep the turn alive until asynchronous preparation
    // cleanup completes, including the staged native Spot on failed creation.
    struct creation_turn_t
    {
        spot_lifecycle_callbacks_t lifecycle;
        zlink::message_t request;
        std::function<task_t<void> (void *)> staged_restore;
        std::string content_type;
        spot_create_response_t response = spot_create_response_t::accept ();
        std::optional<message_t> create_reply;
        std::shared_ptr<runtime::host::spot_t> staged_native;
    };
    const auto turn = std::make_shared<creation_turn_t> (creation_turn_t{
      plan.lifecycle, std::move (request), staged_restore, std::move (content_type)});

    const auto preparation = inherited_operation
                               ? inherited_operation
                               : context_state->spot_serial_executor->begin_preparation ();
    const auto abort = [&] {
        if (inherited_operation)
            return preparation->lifecycle->run (
              [context_state, native = context_state->native_spot.lock ()] {
                  return context_state->discard_preparation (native);
              });
        return context_state->complete_preparation (false);
    };
    std::exception_ptr creation_failure;
    std::optional<local_spot_create_result_t> created;
    try {
        // The barrier may keep this callable after the turn, so it holds only weak references
        // and the running frame alone owns the turn; a failed creation then releases the
        // staged native Spot when this caller returns.
        do {
            co_await preparation->lifecycle->run ([weak_turn = std::weak_ptr (turn),
                                                   weak_preparation = std::weak_ptr (preparation),
                                                   inherited =
                                                     static_cast<bool> (inherited_operation),
                                                   weak_context = std::weak_ptr (context_state)] {
                auto turn = weak_turn.lock ();
                auto preparation = weak_preparation.lock ();
                auto context_state = weak_context.lock ();
                if (!turn || !preparation || !context_state)
                    return task_t<void> (result_t<void>::failure (
                      framework_error_kind_t::shutting_down, "Spot creation caller has returned"));
                return [] (std::shared_ptr<creation_turn_t> turn,
                           std::shared_ptr<spot_serial_executor_t::preparation_t> preparation,
                           bool inherited,
                           std::shared_ptr<spot_context_state_t> context_state) -> task_t<void> {
                    auto &plan = *turn;
                    auto &request = turn->request;
                    auto &staged_restore = turn->staged_restore;
                    auto &response = turn->response;
                    auto &create_reply = turn->create_reply;
                    auto &staged_native = turn->staged_native;
                    if (inherited)
                        context_state->spot_serial_executor->attach_preparation (preparation);
                    if (plan.lifecycle.create_entry_context_instance
                        || plan.lifecycle.create_instance_context_instance
                        || plan.lifecycle.create_spot_context_instance) {
                        service_provider_t empty_services;
                        auto &activation_services = context_state->activation_scope
                                                      ? context_state->activation_scope->provider ()
                                                      : empty_services;
                        if (plan.lifecycle.create_entry_context_instance) {
                            context_state->spot_instance =
                              plan.lifecycle.create_entry_context_instance (
                                entry_spot_context_t (context_state), activation_services);
                        } else if (plan.lifecycle.create_instance_context_instance) {
                            context_state->spot_instance =
                              plan.lifecycle.create_instance_context_instance (
                                instance_spot_context_t (context_state), activation_services);
                        } else {
                            context_state->spot_instance =
                              plan.lifecycle.create_spot_context_instance (
                                spot_context_t (context_state), activation_services);
                        }
                        if (!context_state->spot_instance)
                            throw framework_exception_t (framework_error_kind_t::internal_failure,
                                                         "SPOT factory returned null");
                    }
                    if (context_state->spot_instance) {
                        if (staged_restore) {
                            co_await staged_restore (context_state->spot_instance.get ());
                        } else {
                            staged_native = attach_native_spot (context_state, false, false);
                            if (!context_state->is_instance_spot () && plan.lifecycle.on_create)
                                response = co_await plan.lifecycle.on_create (
                                  context_state->spot_instance.get (), request,
                                  *context_state->channel_runtime->serializers, turn->content_type);
                        }
                        if (!response.accepted)
                            co_return;
                        create_reply = response.reply;
                        if (!staged_restore && plan.lifecycle.on_initialize)
                            co_await plan.lifecycle.on_initialize (
                              context_state->spot_instance.get ());
                        if (staged_restore)
                            staged_native = attach_native_spot (context_state, true, false);
                    } else {
                        staged_native = attach_native_spot (context_state, false, false);
                    }
                    co_return;
                }(std::move (turn), std::move (preparation), inherited, std::move (context_state));
            });
            auto &response = turn->response;
            create_reply = turn->create_reply;
            staged_native = turn->staged_native;
            if (!response.accepted) {
                created.emplace (local_spot_create_result_t{spot_id, spot_create_state_t::rejected,
                                                            response.reply, std::move (context)});
                break;
            }

            bool location_claimed = false;
            if (plan.location_lifecycle && plan.location) {
                auto location = std::move (*plan.location);
                if (const auto native = context_state->native_spot.lock ())
                    location.spot_generation = native->status ().lifecycle_generation ();
                const auto claimed =
                  co_await plan.location_lifecycle->claim_spot (std::move (location));
                if (claimed.status != location_write_status_t::stored) {
                    if (preparation_terminal && !context_state->is_instance_spot ())
                        throw detail::make_framework_origin_exception (
                          framework_error_kind_t::unavailable, "User Spot location claim failed");
                    created.emplace (local_spot_create_result_t{
                      spot_id, spot_create_state_t::rejected, std::nullopt, std::move (context)});
                    break;
                }
                location_claimed = true;
            }

            const auto native = staged_native ? staged_native : context_state->native_spot.lock ();
            const auto published = co_await _state->lane.run_task ([&] {
                if (context_state->serial_queue
                    && context_state->serial_queue->execution_status ()
                         == runtime::serial_execution_queue_t::execution_status_t::ownership_lost)
                    return false;
                if (reservation.number && !staged_restore) {
                    const auto pending = _state->pending_spot_creations_by_id.find (id_value);
                    if (pending == _state->pending_spot_creations_by_id.end ()
                        || pending->second.reservation != reservation.number
                        || pending->second.context.lock () != context_state)
                        return false;
                }
                const auto previous = _state->spot_contexts_by_id.find (id_value);
                const bool replacing_closed_instance =
                  previous != _state->spot_contexts_by_id.end () && previous->second._state
                  && previous->second._state->is_instance_spot () && previous->second._state->closed
                  && object_generation != 0
                  && previous->second._state->object_generation != object_generation
                  && (previous->second._state->closed == spot_close_reason_t::host_shutdown
                      || (previous->second._state->serial_queue
                          && (previous->second._state->serial_queue->closed ()
                              || previous->second._state->serial_queue->execution_status ()
                                   == runtime::serial_execution_queue_t::execution_status_t::
                                     ownership_lost)));
                if ((previous != _state->spot_contexts_by_id.end () && !replacing_closed_instance
                     && (!retained_queue || !previous->second._state->closed))
                    || (!replacing_closed_instance && _state->native_spots_by_id.contains (id_value)
                        && _state->native_spots_by_id.at (id_value) != native)) {
                    return false;
                }
                _state->spot_contexts_by_id.erase (id_value);
                _state->spot_contexts_by_id.emplace (id_value, spot_context_t (context_state));
                _state->spot_ids_by_name[spot_name] = spot_id;
                _state->spot_names_by_id[id_value] = spot_name;
                if (native)
                    _state->native_spots_by_id[id_value] = native;
                return true;
            });
            if (!published) {
                if (location_claimed && plan.location_lifecycle)
                    (void) co_await plan.location_lifecycle->release_spot_async (
                      spot_location_key_t{id_value});
                if (preparation_terminal && !context_state->is_instance_spot ())
                    throw detail::make_framework_origin_exception (
                      framework_error_kind_t::unavailable, "User Spot context publication failed");
                created.emplace (local_spot_create_result_t{spot_id, spot_create_state_t::rejected,
                                                            std::nullopt, std::move (context)});
                break;
            }

            if (plan.monitoring) {
                runtime::runtime_metrics_t metrics (plan.monitoring);
                if (metrics.enabled ()) {
                    const auto kind = plan.entry_spot                      ? "entry"
                                      : context_state->is_instance_spot () ? "instance"
                                                                           : "user";

                    metrics.updown ("zlink.spot.count", "{spot}", 1,
                                    {{"mesh_name", _state->snapshot.name}, {"spot_kind", kind}});
                }
            }
            if (!inherited_operation) {
                if (preparation_terminal)
                    *preparation_terminal = [context_state] (bool ready) {
                        return context_state->complete_preparation (ready);
                    };
                else if (!staged_restore)
                    context_state->complete_preparation (true);
            }
            created.emplace (local_spot_create_result_t{spot_id, spot_create_state_t::created,
                                                        create_reply, std::move (context)});
        } while (false);
    }
    catch (...) {
        creation_failure = std::current_exception ();
    }
    if (!created || created->state != spot_create_state_t::created) {
        try {
            co_await abort ();
        }
        catch (...) {
            report_spot_close_diagnostic (_state, std::string (context_state->spot_id),
                                          "preparation_terminal_failed", std::current_exception ());
        }
    }
    if (creation_failure)
        std::rethrow_exception (creation_failure);
    co_return std::make_shared<local_spot_create_result_t> (std::move (*created));
}

local_spot_create_result_t spot_node_runtime_t::create_spot (std::string spot_name,
                                                             zlink::message_t request)
{
    auto spot_id =
      _state->lane
        .run ([&] {
            const auto is_entry_spot =
              _state->snapshot.entry_spot_name && *_state->snapshot.entry_spot_name == spot_name;
            return is_entry_spot ? detail::new_entry_spot_id (_state->snapshot.name)
                                 : detail::new_user_spot_id ();
        })
        .get ();
    return get_or_create_spot (std::move (spot_name), std::move (spot_id), std::move (request));
}

local_spot_create_result_t spot_node_runtime_t::get_or_create_spot (std::string spot_name,
                                                                    spot_id_t spot_id)
{
    return get_or_create_spot (std::move (spot_name), std::move (spot_id), zlink::message_t{});
}

local_spot_create_result_t
spot_node_runtime_t::get_or_create_spot (std::string spot_name,
                                         spot_id_t spot_id,
                                         zlink::message_t request,
                                         std::uint64_t object_generation,
                                         std::string mesh_name,
                                         std::uint64_t authority_owner_generation,
                                         std::function<task_t<void> (bool)> *preparation_terminal)
{
    auto creation =
      get_or_create_spot_async (std::move (spot_name), std::move (spot_id), std::move (request),
                                object_generation, std::move (mesh_name),
                                authority_owner_generation, preparation_terminal)
        .result ()
        .value ();
    return std::move (*creation);
}

task_t<std::shared_ptr<local_spot_create_result_t>> spot_node_runtime_t::get_or_create_spot_async (
  std::string spot_name,
  spot_id_t spot_id,
  zlink::message_t request,
  std::uint64_t object_generation,
  std::string mesh_name,
  std::uint64_t authority_owner_generation,
  std::function<task_t<void> (bool)> *preparation_terminal,
  std::string content_type)
{
    const auto state = _state;
    spot_node_runtime_t owner (state);
    const auto id_value = std::string (spot_id);
    struct creation_admission_t
    {
        std::shared_ptr<local_spot_create_result_t> existing;
        std::shared_ptr<task_completion_source_t<void>> pending;
        std::shared_ptr<task_completion_source_t<void>> completion;
        std::shared_ptr<service::spot_t> stale_native;
        std::shared_ptr<task_completion_source_t<void>> displaced;
        bool discard = false;
        std::uint64_t reservation = 0;
    };
    const auto qualify_generation = [&] (std::uint64_t generation) {
        if (object_generation == 0 || generation == object_generation)
            return;
        // Instance admission validates Store authority. During Reincarnate the old
        // context still addresses the retained FIFO while the new incarnation initializes.
        const auto &instance_types = state->snapshot.instance_spot_names;
        if (std::find (instance_types.begin (), instance_types.end (), spot_name)
            == instance_types.end ())
            throw detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                                           "Spot creation has another incarnation");
    };
    const auto lost = [] (const runtime::serial_execution_queue_t &queue) {
        using status_t = runtime::serial_execution_queue_t::execution_status_t;
        return queue.execution_status () == status_t::ownership_lost ? status_t::ownership_lost
                                                                     : status_t::allowed;
    };
    const auto obsolete = [&] (const auto &spot) {
        return spot && !spot->is_entry_spot () && spot->serial_queue
               && lost (*spot->serial_queue)
                    == runtime::serial_execution_queue_t::execution_status_t::ownership_lost;
    };
    auto admit = [&] {
        auto same_spot_type = [&] (const std::string &existing_name) {
            const auto existing_factory = state->spot_factories.find (existing_name);
            const auto requested_factory = state->spot_factories.find (spot_name);
            return existing_factory == state->spot_factories.end ()
                   || requested_factory == state->spot_factories.end ()
                   || existing_factory->second == requested_factory->second;
        };
        creation_admission_t result;
        if (const auto existing = state->spot_contexts_by_id.find (id_value);
            existing != state->spot_contexts_by_id.end ()) {
            const auto &existing_state = existing->second._state;
            if (obsolete (existing_state)) {
                result.discard = true;
                return result;
            }
            const bool stale_closed_instance =
              existing_state && existing_state->is_instance_spot () && existing_state->closed
              && (existing_state->closed == spot_close_reason_t::host_shutdown
                  || (existing_state->serial_queue
                      && (existing_state->serial_queue->closed ()
                          || existing_state->serial_queue->execution_status ()
                               == runtime::serial_execution_queue_t::execution_status_t::
                                 ownership_lost)));
            if (!stale_closed_instance) {
                qualify_generation (existing_state->object_generation);
                const auto existing_name = state->spot_names_by_id.find (id_value);
                if (existing_name != state->spot_names_by_id.end ()
                    && !same_spot_type (existing_name->second)) {
                    throw framework_exception_t (
                      framework_error_kind_t::type_mismatch,
                      "spot id is already bound to a different spot type");
                }
                result.existing = std::make_shared<local_spot_create_result_t> (
                  local_spot_create_result_t{spot_id, spot_create_state_t::existing, std::nullopt,
                                             spot_context_t (existing_state)});
                return result;
            }
            result.stale_native = existing_state->native_spot.lock ();
        }
        if (const auto pending = state->pending_spot_creations_by_id.find (id_value);
            pending != state->pending_spot_creations_by_id.end ()) {
            if (const auto prior = pending->second.context.lock (); obsolete (prior)) {
                result.stale_native = prior->native_spot.lock ();
                state->pending_spot_creations_by_id.erase (pending);
            } else if (preparation_terminal
                       && std::find (state->snapshot.instance_spot_names.begin (),
                                     state->snapshot.instance_spot_names.end (), spot_name)
                            == state->snapshot.instance_spot_names.end ()
                       && pending->second.object_generation < object_generation
                       && pending->second.object_generation != 0) {
                const auto native = state->native_spots_by_id.find (id_value);
                if (native == state->native_spots_by_id.end ()
                    || native->second->status ().generation != object_generation)
                    throw framework_exception_t (framework_error_kind_t::unavailable,
                                                 "User Spot reservation changed");
                result.displaced = pending->second.completion;
            } else {
                qualify_generation (pending->second.object_generation);
                if (!same_spot_type (pending->second.spot_name)) {
                    throw framework_exception_t (
                      framework_error_kind_t::type_mismatch,
                      "spot id is already bound to a different spot type");
                }
                result.pending = pending->second.completion;
                return result;
            }
        }
        /* Host relocation §7.1 / §15: reject new Spot creation before reserving
         * a pending creation slot once admission closes or host drains. */
        if (const auto rejected = state->host_relocation_admission_rejection ()) {
            throw framework_exception_t (
              *rejected, *rejected == framework_error_kind_t::shutting_down
                           ? "spot node is draining and rejects new spot creation"
                           : "spot node is relocating and rejects new spot creation");
        }
        result.completion = std::make_shared<task_completion_source_t<void>> ();
        if (state->next_pending_spot_creation_reservation == 0) {
            throw framework_exception_t (framework_error_kind_t::internal_failure,
                                         "spot creation reservation sequence is exhausted");
        }
        result.reservation = state->next_pending_spot_creation_reservation++;
        detail::spot_node_builder_state_t::pending_spot_creation_t replacement{
          spot_name, result.completion, result.reservation, object_generation};
        if (result.displaced) {
            // Keep the old operation reachable until the new admission has succeeded.
            state->pending_spot_creations_by_id.at (id_value) = std::move (replacement);
            return result;
        }
        const auto inserted =
          state->pending_spot_creations_by_id.emplace (id_value, std::move (replacement));
        if (!inserted.second) {
            throw framework_exception_t (framework_error_kind_t::internal_failure,
                                         "spot creation reservation was not acquired");
        }
        return result;
    };
    auto admission = co_await state->lane.run_task (admit);
    if (admission.discard) {
        co_await owner.request_location_execution_discard (lost);
        admission = co_await state->lane.run_task (admit);
        if (admission.discard)
            throw detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                                           "Spot ownership has ended");
    }

    if (admission.displaced)
        admission.displaced->complete (
          detail::result_access_t::failure<void> (std::make_exception_ptr (framework_exception_t (
            framework_error_kind_t::unavailable, "User Spot reservation ended"))));
    if (admission.existing)
        co_return admission.existing;
    if (admission.pending) {
        co_await admission.pending->task ();
        co_return co_await state->lane.run_task ([&] {
            const auto created = state->spot_contexts_by_id.find (id_value);
            if (created == state->spot_contexts_by_id.end ()) {
                throw framework_exception_t (
                  framework_error_kind_t::internal_failure,
                  "concurrent spot creation completed without a context");
            }
            qualify_generation (created->second._state->object_generation);
            return std::make_shared<local_spot_create_result_t> (
              local_spot_create_result_t{spot_id_t (id_value), spot_create_state_t::existing,
                                         std::nullopt, spot_context_t (created->second._state)});
        });
    }

    if (admission.stale_native)
        (void) admission.stale_native->close ();

    std::exception_ptr failure;
    std::shared_ptr<local_spot_create_result_t> creation;
    try {
        creation = co_await owner.create_spot_context (
          std::move (spot_name), std::move (spot_id), std::move (request), object_generation,
          std::move (mesh_name), {}, authority_owner_generation, {}, preparation_terminal, {},
          std::move (content_type), spot_creation_reservation_t{admission.reservation});
    }
    catch (...) {
        failure = std::current_exception ();
    }
    const auto owned = co_await state->lane.run_task ([&] {
        const auto found = state->pending_spot_creations_by_id.find (id_value);
        if (found == state->pending_spot_creations_by_id.end ()
            || found->second.reservation != admission.reservation)
            return false;
        state->pending_spot_creations_by_id.erase (found);
        state->notify_creation_drain_waiters_on_lane ();
        return true;
    });
    if (failure) {
        if (owned)
            admission.completion->complete (detail::result_access_t::failure<void> (failure));
        std::rethrow_exception (failure);
    }
    if (!owned)
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "spot creation reservation ownership was lost");
    admission.completion->complete (result_t<void>::success ());
    co_return creation;
}

task_t<zlink::message_t> spot_node_runtime_t::dispatch_instance_activation (
  const spot_id_t &spot_id,
  std::string packet_name,
  std::string content_type,
  zlink::message_t payload,
  std::map<std::string, std::string> metadata,
  const runtime::protocol::instance_spot_activation_header_t &activation,
  service_provider_t &services,
  serializer_registry_t &serializers,
  std::function<void ()> accept_activation,
  std::optional<std::string> flow_id,
  std::optional<flow_origin_t> flow_origin,
  std::function<void ()> *accepted_turn_terminal,
  std::shared_ptr<const instance_spot_retained_message_t> retained_message,
  std::optional<runtime::flow_value_t> *terminal_flow,
  std::function<void ()> after_application_admission)
{
    auto correlation_id = activation.operation == runtime::protocol::wire_operation_id_t{}
                            ? std::nullopt
                            : std::make_optional (std::to_string (activation.operation.high) + ":"
                                                  + std::to_string (activation.operation.low));
    const auto received_at = std::chrono::system_clock::now ();
    if (accepted_turn_terminal)
        *accepted_turn_terminal = {};
    /* Instance Spot cold activation carries the first application message
     * outside the normal Spot route record. Keep it in the same diagnostic
     * stream as a Ready Spot dispatch so an operator can follow activation,
     * handler completion, and a reply in one file. The activation payload
     * carries the framework-owned flow pair when tracing is enabled; a target
     * creates a new inbound flow only when the source did not carry one. */
    const auto diagnostics_mode = detail::message_flow_tracer_t (_state->dispatch).mode ();
    auto flow_scope = runtime::flow_context_t::enter (
      std::move (flow_id), flow_origin, diagnostics_mode, flow_origin_t::inbound, std::nullopt);
    auto context = find_context (spot_id);
    const auto context_state = context ? context->_state : nullptr;
    const auto materialized =
      _state->lane
        .run ([&] {
            return context_state
                   && (context_state->spot_instance || (retained_message && context_state->closed))
                   && std::find (_state->snapshot.instance_spot_names.begin (),
                                 _state->snapshot.instance_spot_names.end (),
                                 context_state->spot_name)
                        != _state->snapshot.instance_spot_names.end ();
        })
        .get ();
    if (!materialized) {
        const auto error = detail::with_failure_code (
          detail::make_framework_origin_exception (
            framework_error_kind_t::unavailable,
            "Instance Spot activation target no longer holds its owner fence"),
          static_cast<std::uint32_t> (runtime::protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
        return task_t<zlink::message_t> (
          detail::result_access_t::failure<zlink::message_t> (error));
    }
    auto state = context_state;
    std::function<void ()> release_accepted_turn;
    if (accepted_turn_terminal) {
        if (!state->admit (true, retained_message.get ())) {
            const auto error = state->admission_error ();
            return task_t<zlink::message_t> (
              detail::result_access_t::failure<zlink::message_t> (error));
        }
        const auto settled = std::make_shared<std::atomic_bool> (false);
        release_accepted_turn = [state, settled] {
            if (!settled->exchange (true, std::memory_order_acq_rel))
                state->leave_callback ();
        };
        *accepted_turn_terminal = release_accepted_turn;
    }
    const auto message_kind =
      activation.request ? dispatch_message_kind_t::request : dispatch_message_kind_t::send;
    report_spot_dispatch_trace (_state, message_flow_outcome_t::received,
                                dispatch_error_surface_t::spot_route, message_kind, packet_name, {},
                                spot_id, {}, correlation_id ? *correlation_id : std::string_view{});
    /* Copies exist only for the completion-time trace/error report; skip them
     * while tracing is fully off (spec 26 §4: no allocation before the gate). */
    const bool activation_trace_enabled =
      message_flow_tracer_t (_state->dispatch).capture_enabled ();
    if (activation_trace_enabled && terminal_flow) {
        try {
            *terminal_flow = runtime::flow_context_t::current ();
        }
        catch (...) {
            message_flow_tracer_t::record_observer_failure ();
        }
    }
    std::string trace_packet_name;
    std::string trace_spot_id;
    std::string trace_correlation_id;
    if (activation_trace_enabled) {
        trace_packet_name = packet_name;
        trace_spot_id = std::string (spot_id);
        if (correlation_id)
            trace_correlation_id = *correlation_id;
    }
    state->spot_serial_executor->admit_preparation_message (retained_message);
    auto handler_task = [&] {
        try {
            return spot_handler_registry_t (state).invoke_erased (
              [node = _state, state, accept_activation = std::move (accept_activation),
               activation_trace_enabled, message_kind, trace_packet_name, trace_spot_id,
               trace_correlation_id] {
                  accept_activation ();
                  state->spot_serial_executor->open_preparation_admission ();
                  if (activation_trace_enabled)
                      report_spot_dispatch_trace (node, message_flow_outcome_t::dispatched,
                                                  dispatch_error_surface_t::spot_route,
                                                  message_kind, trace_packet_name, {},
                                                  trace_spot_id, {}, trace_correlation_id);
              },
              spot_handler_kind_t::packet, packet_name, {}, std::type_index (typeid (void)),
              state->spot_instance.get (), nullptr, services, serializers, std::move (payload),
              spot_inbound_message_t{
                .content_type = std::move (content_type),
                .values = std::move (metadata),
                .mesh_name = state->mesh_name,
                .correlation_id = std::move (correlation_id),
                .source =
                  zlink::routing_id_t::from (activation.source_node_routing_id).to_string (),
                .received_at = received_at},
              true, {}, {}, {}, spot_handler_registry_t::actor_queue_dispatch_t::acquire,
              std::move (after_application_admission), {}, 0, {}, {}, retained_message);
        }
        catch (...) {
            if (release_accepted_turn)
                release_accepted_turn ();
            if (accepted_turn_terminal)
                *accepted_turn_terminal = {};
            throw;
        }
    }();
    detail::observe_task_completion (
      handler_task,
      [node = _state, state, message_kind, activation_trace_enabled,
       trace_packet_name = std::move (trace_packet_name), trace_spot_id = std::move (trace_spot_id),
       trace_correlation_id =
         std::move (trace_correlation_id)] (const result_t<zlink::message_t> &result) {
          state->last_application_work_completed_ns.store (
            std::chrono::duration_cast<std::chrono::nanoseconds> (
              std::chrono::steady_clock::now ().time_since_epoch ())
              .count (),
            std::memory_order_relaxed);
          if (result && activation_trace_enabled)
              report_spot_handler_completed (node, message_kind, trace_packet_name, trace_spot_id,
                                             trace_correlation_id);
      });
    return handler_task;
}

} // namespace detail
} // namespace zlink::framework

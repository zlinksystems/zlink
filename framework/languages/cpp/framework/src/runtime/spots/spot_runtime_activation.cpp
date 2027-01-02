/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_internal.hpp"
#include "join_settlement_test_probe.hpp"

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

namespace zlink::framework
{

namespace detail
{

std::shared_ptr<runtime::offload_executor_t>
framework_worker_executor_core (const std::shared_ptr<detail::spot_node_builder_state_t> &node)
{
    if (node && node->worker_executor) {
        return node->worker_executor;
    }
    const auto &options = node->worker_options;
    auto executor = std::make_shared<runtime::offload_executor_t> (
      options.min_threads (), options.max_threads (), options.idle_timeout (), "zlink-spot-wrk");
    if (node) {
        node->worker_executor = executor;
    }
    return executor;
}

std::shared_ptr<runtime::runtime_failure_collector_t>
spot_node_builder_state_t::runtime_failures () const
{
    return runtime_failures_for (
      monitoring ? monitoring : (channel_runtime ? channel_runtime->monitoring : nullptr));
}

spot_node_builder_state_t::~spot_node_builder_state_t () = default;

std::uint64_t spot_generation (const detail::spot_context_state_t &context)
{
    if (const auto native = context.native_spot.lock ()) {
        return native->status ().lifecycle_generation ();
    }
    return 0;
}

task_t<std::optional<spot_route_version_t>>
resolve_target_spot_version (std::shared_ptr<detail::spot_node_builder_state_t> state,
                             zlink::routing_id_t target_node_rid,
                             spot_id_t target_spot_id)
{
    if (!state) {
        co_return std::nullopt;
    }
    std::shared_ptr<runtime::spot_address_resolver_t> resolver;
    std::string mesh_name;
    std::shared_ptr<runtime::host::spot_t> local_spot;
    co_await state->lane.run_task ([&] {
        mesh_name = state->snapshot.name;
        resolver = state->spot_location_resolver;
        const auto local = state->native_spots_by_id.find (target_spot_id);
        if (local != state->native_spots_by_id.end ()
            && detail::effective_spot_node_rid (state->snapshot) == target_node_rid.to_string ()) {
            local_spot = local->second;
        }
    });
    if (local_spot) {
        const auto generation = local_spot->status ().lifecycle_generation ();
        if (generation != 0) {
            co_return spot_route_version_t{generation};
        }
    }
    if (!resolver) {
        co_return std::nullopt;
    }
    const auto address =
      co_await resolver->resolve_spot_address (std::move (mesh_name), target_spot_id);
    if (!address || address->node_rid != target_node_rid || address->spot_generation == 0) {
        co_return std::nullopt;
    }
    co_return address->route_version ();
}

spot_node_runtime_t::spot_node_runtime_t (std::shared_ptr<spot_node_builder_state_t> state) :
    _state (std::move (state))
{
}

spot_manager_t spot_node_runtime_t::manager () const
{
    return spot_manager_t (_state);
}

spot_node_runtime_t spot_node_runtime_t::from (const spot_node_builder_t &builder)
{
    return spot_node_runtime_t (builder._state);
}

std::optional<spot_node_runtime_t> spot_node_runtime_t::from (const zlink_builder_t &builder,
                                                              const std::string &spot_node_name)
{
    if (!builder._state)
        return std::nullopt;
    const auto found = builder._state->mesh_nodes.find (spot_node_name);
    if (found != builder._state->mesh_nodes.end () && found->second && found->second->spot_state) {
        return spot_node_runtime_t (found->second->spot_state);
    }
    return std::nullopt;
}

std::vector<spot_node_snapshot_t> spot_node_runtime_t::snapshots (const zlink_builder_t &builder)
{
    std::vector<spot_node_snapshot_t> result;
    if (!builder._state)
        return result;
    result.reserve (builder._state->mesh_nodes.size ());
    for (const auto &[_, registration] : builder._state->mesh_nodes) {
        if (!registration || !registration->spot_state)
            continue;
        result.push_back (registration->spot_state->lane
                            .run ([state = registration->spot_state] { return state->snapshot; })
                            .get ());
    }
    return result;
}

local_spot_create_result_t spot_node_runtime_t::create_spot (std::string spot_name)
{
    return create_spot (std::move (spot_name), zlink::message_t{});
}

std::optional<spot_info_t> spot_node_runtime_t::find_spot (spot_id_t spot_id) const
{
    if (const auto name = spot_name_for (spot_id)) {
        return spot_info_t{std::move (spot_id), *name};
    }
    return std::nullopt;
}

bool spot_node_runtime_t::matches_instance_activation (
  const std::string &spot_id,
  const std::string &stable_type,
  const std::string &mesh_name,
  std::uint64_t object_generation,
  std::uint64_t authority_owner_generation) const
{
    return _state->lane
      .run ([&] {
          const auto found = _state->spot_contexts_by_id.find (spot_id);
          if (found == _state->spot_contexts_by_id.end ())
              return false;
          const auto &local = *found->second._state;
          return local.node == _state && local.lifecycle_domain.is_instance ()
                 && local.spot_name == stable_type && local.mesh_name == mesh_name
                 && local.object_generation == object_generation
                 && local.authority_owner_generation == authority_owner_generation;
      })
      .get ();
}

std::vector<spot_info_t> spot_node_runtime_t::list_spots () const
{
    return _state->lane
      .run ([&] {
          std::vector<spot_info_t> spots;
          spots.reserve (_state->spot_names_by_id.size ());
          for (const auto &[rid, name] : _state->spot_names_by_id) {
              spots.push_back (spot_info_t{spot_id_t (rid), name});
          }
          return spots;
      })
      .get ();
}

task_t<bool> spot_node_runtime_t::close_spot (spot_id_t spot_id,
                                              spot_close_reason_t reason,
                                              std::chrono::system_clock::time_point deadline,
                                              std::stop_token cleanup_cancellation)
{
    struct close_plan_t
    {
        std::optional<spot_context_t> context;
    };
    auto plan = _state->lane
                  .run ([&] {
                      close_plan_t result;
                      const auto found = _state->spot_contexts_by_id.find (std::string (spot_id));
                      if (found != _state->spot_contexts_by_id.end ()) {
                          result.context.emplace (spot_context_t (found->second._state));
                      }
                      return result;
                  })
                  .get ();
    if (!plan.context) {
        return task_t<bool> (result_t<bool>::success (false));
    }
    auto completion = std::make_shared<task_completion_source_t<bool>> ();
    auto closed = completion->task ();
    auto context = plan.context->_state;
    auto submit = [context, completion, reason, deadline, cleanup_cancellation] {
        context->request_close (
          {}, [completion] (result_t<bool> result) { completion->complete (std::move (result)); },
          reason, deadline, cleanup_cancellation);
    };
    // A deadline can end the host's move wait before the Actor receives
    // its completion. Keep this Spot open without blocking other Spots.
    if (reason == spot_close_reason_t::host_shutdown && context->has_active_callback ()) {
        auto returned = context->admitted_callbacks_terminal ();
        detail::observe_task_terminal (
          returned, [submit = std::move (submit), completion] (const result_t<void> &result) {
              if (!result) {
                  completion->complete (
                    detail::propagate_failure<bool> (result, "Spot callback failed"));
                  return;
              }
              try {
                  submit ();
              }
              catch (...) {
                  completion->complete (detail::current_exception_result<bool> ());
              }
          });
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (host_close_waiting_for_callbacks)
            host_close_waiting_for_callbacks (spot_id);
#endif
    } else {
        submit ();
    }
    return closed;
}

void spot_node_runtime_t::close_user_spot_owner (const std::string &spot_id,
                                                 std::uint64_t object_generation,
                                                 std::chrono::system_clock::time_point deadline,
                                                 runtime::host::spot_close_begin_t begin,
                                                 runtime::host::spot_close_done_t done)
{
    auto state = _state->lane
                   .run ([&] {
                       const auto found = _state->spot_contexts_by_id.find (spot_id);
                       return found == _state->spot_contexts_by_id.end () || !found->second._state
                                  || found->second._state->object_generation != object_generation
                                ? std::shared_ptr<spot_context_state_t>{}
                                : found->second._state;
                   })
                   .get ();
    if (state) {
        state->request_close (std::move (begin), std::move (done),
                              spot_close_reason_t::explicit_close, deadline);
        return;
    }
    // 해당 generation의 local activation이 없으면 기존 authority owner가
    // Missing·다른 generation·owner fence를 분류합니다.
    runtime::host::run_authority_close (std::move (begin), std::move (done), {});
}

std::string spot_node_runtime_t::running_application ()
{
    std::string record;
    std::vector<std::pair<std::string, std::shared_ptr<runtime::serial_execution_queue_t>>> queues;
    _state->lane
      .run ([&] {
          if (_state->worker_executor)
              record += _state->worker_executor->running_application ("worker");
          for (auto &[id, context] : _state->spot_contexts_by_id) {
              auto spot = context._state;
              if (!spot)
                  continue;
              auto owner = "spot=" + id;
              const auto closing = spot->closing_started.load ();
              if (closing != std::chrono::steady_clock::time_point{}) {
                  auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
                    std::chrono::steady_clock::now () - closing);
                  record += " [" + owner + " lifecycle on_closing "
                            + std::to_string (elapsed.count ()) + "ms]";
              } else if (spot->serial_queue)
                  queues.emplace_back (owner, spot->serial_queue);
              if (spot->spot_serial_executor)
                  spot->spot_serial_executor->collect_callback_queues (owner, queues);
          }
      })
      .get ();
    for (const auto &[owner, queue] : queues)
        if (queue)
            record += queue->running_application (owner);
    return record;
}

void spot_node_runtime_t::cancel_application_waits ()
{
    auto cancellation = _state->lane.run ([&] { return _state->worker_cancellation; }).get ();
    cancellation.request_stop ();
}

bool spot_node_runtime_t::wait_for_workers_until (std::chrono::steady_clock::time_point deadline)
{
    auto executor = _state->lane.run ([&] { return _state->worker_executor; }).get ();
    return !executor || executor->wait_for_application_until (deadline);
}

bool spot_node_runtime_t::close_all_spots (std::chrono::steady_clock::time_point deadline_at,
                                           std::chrono::system_clock::time_point closing_deadline,
                                           std::stop_source &cleanup_cancellation,
                                           const std::function<void ()> &force_shutdown)
{
    return begin_close_all_spots (deadline_at, closing_deadline, cleanup_cancellation,
                                  force_shutdown) ();
}

std::function<bool ()>
spot_node_runtime_t::begin_close_all_spots (std::chrono::steady_clock::time_point deadline_at,
                                            std::chrono::system_clock::time_point closing_deadline,
                                            std::stop_source &cleanup_cancellation,
                                            const std::function<void ()> &force_shutdown)
{
    {
        std::lock_guard lock (_state->shutdown_closing_mutex);
        _state->shutdown_closing_deadline = {closing_deadline, deadline_at,
                                             cleanup_cancellation.get_token ()};
        _state->shutdown_closing_active.store (true, std::memory_order_release);
    }
    const auto remaining = [deadline_at] {
        return std::max (std::chrono::milliseconds::zero (),
                         std::chrono::ceil<std::chrono::milliseconds> (
                           deadline_at - std::chrono::steady_clock::now ()));
    };
    // Host relocation §15: Draining finishes accepted operations. A Join stays
    // moving until its completion ordering ends (Spot-Actor membership §4), so
    // the shutdown Close retires its Actor only after that move closes.
    // The Join barrier releases its reservation when the operation settles.
    _state->actor_transfer_coordinator->seal_source_admission ();
    // The coordinator applies the deadline to actual moves. An expired
    // timer must not skip a lane turn that finds no remaining moves.
    const auto moves_closed =
      _state->actor_transfer_coordinator->wait_for_source_completions (deadline_at).result ();
    // A move can consume the shutdown budget. Preserve its failure, but
    // let each Ready Spot enter its own Close gate (§14).
    if ((!moves_closed || std::chrono::steady_clock::now () >= deadline_at) && force_shutdown)
        force_shutdown ();
    std::vector<spot_id_t> spots;
    std::vector<std::pair<std::string, task_t<bool>>> running_closes;
    _state->lane
      .run ([&] {
          spots.reserve (_state->spot_contexts_by_id.size ());
          for (const auto &[rid, context] : _state->spot_contexts_by_id) {
              if (!context._state)
                  continue;
              // A Close already running releases its authority before the
              // owner cleanup (Host relocation §14). Shutdown waits for it.
              auto running = std::make_shared<task_completion_source_t<bool>> ();
              if (context._state->merge_into_running_close_core ([running] (result_t<bool> result) {
                      running->complete (std::move (result));
                  })) {
                  running_closes.emplace_back (rid, running->task ());
                  continue;
              }
              if (context._state->closed || context._state->native_spot.expired ())
                  continue;
              if (!context._state->is_entry_spot () && context._state->spot_serial_executor
                  && context._state->spot_serial_executor->preparation_operation ())
                  continue;
              spots.push_back (spot_id_t (rid));
          }
      })
      .get ();
    // Every Spot enters its existing Close gate before the host observes the
    // shared deadline. Entry closing must precede owner and transport teardown.
    for (const auto &spot_id : spots)
        running_closes.emplace_back (
          std::string (spot_id), close_spot (spot_id, spot_close_reason_t::host_shutdown,
                                             closing_deadline, cleanup_cancellation.get_token ()));
    {
        std::lock_guard lock (_state->detached_relocation_mutex);
        for (auto &[id, detached] : _state->detached_relocation_cleanups)
            running_closes.push_back (std::move (detached));
        _state->detached_relocation_cleanups.clear ();
    }
    return [node = *this, remaining, &cleanup_cancellation, force_shutdown,
            moves_closed = static_cast<bool> (moves_closed),
            pending =
              std::make_shared<decltype (running_closes)> (std::move (running_closes))] () mutable {
        const auto wait_for_close = [&] (const auto &running) {
            const auto &[spot_id, closing] = running;
            const auto result = closing.result_for (remaining ());
            // Host shutdown §14 observes accepted Close completion before local teardown.
            if (!result) {
                cleanup_cancellation.request_stop ();
                if (force_shutdown)
                    force_shutdown ();
                static_cast<void> (detail::task_result_access_t::read (closing));
                return false;
            }
            // One failed Close leaves the others to finish before owner cleanup.
            if (!*result) {
                report_spot_close_diagnostic (node._state, spot_id, "close_failed",
                                              result->exception ());
                return false;
            }
            return result->value ();
        };
        return static_cast<std::size_t> (std::ranges::count_if (*pending, wait_for_close))
                 == pending->size ()
               && moves_closed && node.remaining_user_spot_count () == 0
               && !cleanup_cancellation.stop_requested ();
    };
}

node_rid_t spot_node_runtime_t::node_rid () const
{
    return _state->lane
      .run ([&] {
          return node_rid_t::from_string (detail::effective_spot_node_rid (_state->snapshot));
      })
      .get ();
}

std::string spot_node_runtime_t::mesh_name () const
{
    return _state->lane.run ([&] { return _state->snapshot.name; }).get ();
}

std::optional<std::string> spot_node_runtime_t::spot_name_for (spot_id_t spot_id) const
{
    return _state->lane.run ([&] { return spot_name_for_unlocked (spot_id); }).get ();
}

std::optional<std::string>
spot_node_runtime_t::spot_name_for_unlocked (const spot_id_t &spot_id) const
{
    const auto found = _state->spot_names_by_id.find (std::string (spot_id));
    if (found == _state->spot_names_by_id.end ()) {
        return std::nullopt;
    }
    return found->second;
}

std::optional<spot_route_t> spot_node_runtime_t::resolve_spot (spot_id_t spot_id) const
{
    struct resolution_plan_t
    {
        std::optional<spot_route_t> local;
        std::vector<std::function<std::optional<spot_route_t> (spot_id_t)>> resolvers;
        std::shared_ptr<runtime::spot_address_resolver_t> location_resolver;
        std::string mesh_name;
    };
    auto plan =
      _state->lane
        .run ([&] {
            resolution_plan_t result;
            const auto found = _state->spot_names_by_id.find (std::string (spot_id));
            if (found != _state->spot_names_by_id.end ()) {
                result.local = spot_route_t{
                  node_rid_t::from_string (detail::effective_spot_node_rid (_state->snapshot)),
                  spot_id, found->second};
                return result;
            }
            result.resolvers.reserve (_state->resolvers.size ());
            for (const auto &[_, resolver] : _state->resolvers)
                result.resolvers.push_back (resolver);
            result.location_resolver = _state->spot_location_resolver;
            result.mesh_name = _state->snapshot.name;
            return result;
        })
        .get ();
    if (plan.local)
        return std::move (plan.local);
    for (const auto &resolver : plan.resolvers) {
        if (auto route = resolver (spot_id)) {
            return route;
        }
    }
    if (plan.location_resolver) {
        const auto address = runtime::infrastructure_result ([&] {
                                 return plan.location_resolver->resolve_spot_address (
                                   std::move (plan.mesh_name), spot_id);
                             }).value ();
        if (address) {
            return spot_route_t{node_rid_t::from_string (address->node_rid.to_string ()),
                                spot_id_t (address->spot_id),
                                {}};
        }
    }
    return std::nullopt;
}

void spot_node_runtime_t::cancel_pending_work (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    try {
        detail::drain_spot_node_executors (*_state, deadline);
    }
    catch (...) {
        _state->runtime_failures ()->report (std::current_exception ());
    }
}

void spot_node_runtime_t::release_native_handles () noexcept
{
    std::vector<std::shared_ptr<detail::spot_context_state_t>> contexts;
    try {
        const auto shutdown = _state->lane.run_sync ([&] {
            contexts.reserve (_state->spot_contexts_by_id.size ());
            for (auto &[_, context] : _state->spot_contexts_by_id) {
                if (context._state) {
                    context._state->closed = spot_close_reason_t::host_shutdown;
                    contexts.push_back (context._state);
                }
            }
            _state->spot_contexts_by_id.clear ();
            _state->spot_ids_by_name.clear ();
            _state->spot_names_by_id.clear ();
            _state->native_actors.clear ();
            _state->native_spots_by_id.clear ();
            _state->routed_control_spot.reset ();
            return _state->host_lifecycle ? _state->host_lifecycle () : host_lifecycle_snapshot_t{};
        });
        for (auto &context : contexts) {
            try {
                context->detach_application_instance (
                  true, spot_close_reason_t::host_shutdown,
                  shutdown.shutdown_deadline.value_or (
                    std::chrono::system_clock::time_point::max ()),
                  shutdown.cleanup_cancellation);
            }
            catch (...) {
                report_spot_close_diagnostic (_state, std::string (context->spot_id),
                                              "on_closing_failed", std::current_exception ());
            }
        }
        _state->lane.run_sync ([&] {
            std::atomic_store_explicit (&_state->route_client,
                                        std::shared_ptr<const route_client_t>{},
                                        std::memory_order_release);
            _state->channel_runtime.reset ();
            _state->root_services.reset ();
        });
    }
    catch (...) {
    }
}

void spot_node_runtime_t::request_stop () noexcept
{
    _state->stopping.store (true, std::memory_order_release);
}

void spot_node_runtime_t::bind_service_provider (service_provider_t &services)
{
    _state->lane.run_sync ([&] { _state->root_services = services; });
}

bool spot_node_runtime_t::stopping () const noexcept
{
    return _state->stopping.load (std::memory_order_acquire);
}

void spot_node_runtime_t::cancel_dispatch_waits () noexcept
{
    detail::visit_spot_node_dispatch_queues (*_state, [] (auto &queue) { queue.cancel_waits (); });
}

void spot_node_runtime_t::cancel_pending_dispatch () noexcept
{
    detail::visit_spot_node_dispatch_queues (*_state,
                                             [] (auto &queue) { queue.cancel_pending (); });
}

void spot_node_runtime_t::cancel_timers () noexcept
{
    try {
        const auto contexts = _state->lane.run_sync ([&] {
            std::vector<std::shared_ptr<spot_context_state_t>> result;
            result.reserve (_state->spot_contexts_by_id.size ());
            for (const auto &[_, context] : _state->spot_contexts_by_id) {
                if (context._state)
                    result.push_back (context._state);
            }
            return result;
        });
        for (const auto &context : contexts)
            detail::timer_runtime_t (context).cancel_all ();
    }
    catch (...) {
    }
}

void spot_node_runtime_t::attach_native_node (std::shared_ptr<runtime::host::mesh_node_t> node)
{
    struct attach_plan_t
    {
        std::vector<std::shared_ptr<spot_context_state_t>> contexts;
        std::chrono::milliseconds idle_timeout{0};
        bool create_control_spot = false;
        bool create_idle_timer = false;
    };
    const auto native = node;
    _state->actor_transfer_coordinator = node->objects ().actor_transfers ();
    _state->actor_transfer_coordinator->set_activity_handler (
      [weak = std::weak_ptr<runtime::host::mesh_node_t> (node)] {
          if (const auto host = weak.lock ())
              host->signal_dispatch_activity ();
      });
    const auto plan = _state->lane.run_sync ([&] {
        attach_plan_t result;
        _state->stopping.store (false, std::memory_order_release);
        _state->worker_cancellation = std::stop_source{};
        _state->native_node = node;
        if (_state->node_rid.empty ())
            _state->node_rid =
              node_rid_t::from_string (detail::effective_spot_node_rid (_state->snapshot));
        result.create_control_spot = _state->spot_contexts_by_id.empty ();
        result.contexts.reserve (_state->spot_contexts_by_id.size ());
        for (const auto &[_, context] : _state->spot_contexts_by_id) {
            if (context._state)
                result.contexts.push_back (context._state);
        }
        result.idle_timeout = _state->instance_spot_idle_timeout;
        result.create_idle_timer = result.idle_timeout > std::chrono::milliseconds::zero ()
                                   && !_state->instance_spot_idle_timer;
        return result;
    });
    if (plan.create_control_spot && native) {
        auto control = std::make_shared<runtime::host::spot_t> (native->entry_spot ());
        _state->lane.run_sync ([&] {
            if (_state->spot_contexts_by_id.empty () && !_state->routed_control_spot)
                _state->routed_control_spot = std::move (control);
        });
    }
    for (const auto &context : plan.contexts)
        attach_native_spot (context);
    if (plan.create_idle_timer) {
        auto weak_state = std::weak_ptr<spot_node_builder_state_t> (_state);
        auto timer =
          std::make_unique<detail::core_timer_drain_loop_t> (_state->runtime_failures ());
        timer->start (plan.idle_timeout, std::numeric_limits<std::uint64_t>::max (),
                      [weak_state] (std::uint64_t) {
                          if (auto state = weak_state.lock ()) {
                              if (!state->stopping.load (std::memory_order_acquire))
                                  spot_node_runtime_t (std::move (state)).evict_idle_spots ();
                          }
                      });
        _state->lane.run_sync ([&] {
            if (!_state->instance_spot_idle_timer)
                _state->instance_spot_idle_timer = std::move (timer);
        });
    }
}

void spot_node_runtime_t::detach_native_node ()
{
    detail::core_timer_drain_loop_t *idle_timer = nullptr;
    auto native_spots = _state->lane.run_sync ([&] {
        std::vector<std::shared_ptr<runtime::host::spot_t>> result;
        idle_timer = _state->instance_spot_idle_timer.get ();
        result.reserve (_state->native_spots_by_id.size ());
        for (const auto &[_, native] : _state->native_spots_by_id) {
            if (native)
                result.push_back (native);
        }
        return result;
    });
    if (idle_timer)
        idle_timer->close ();

    std::exception_ptr close_error;
    for (const auto &native : native_spots) {
        try {
            native->close ();
        }
        catch (...) {
            if (!close_error) {
                close_error = std::current_exception ();
            }
        }
    }
    if (close_error) {
        std::rethrow_exception (close_error);
    }
    _state->lane.run_sync ([&] {
        _state->instance_spot_idle_timer.reset ();
        _state->native_node.reset ();
        _state->native_spots_by_id.clear ();
        _state->routed_control_spot.reset ();
        for (auto &[_, context] : _state->spot_contexts_by_id)
            context._state->native_spot.reset ();
    });
}

void spot_node_runtime_t::evict_idle_spots () noexcept
{
    try {
        auto [idle_timeout, admit_eviction, initial_candidates] =
          _state->lane
            .run ([&] {
                std::vector<std::shared_ptr<spot_context_state_t>> states;
                states.reserve (_state->spot_contexts_by_id.size ());
                for (const auto &[_, context] : _state->spot_contexts_by_id) {
                    if (context._state)
                        states.push_back (context._state);
                }
                return std::make_tuple (_state->instance_spot_idle_timeout,
                                        _state->admit_instance_spot_idle_eviction,
                                        std::move (states));
            })
            .get ();
        if (idle_timeout <= std::chrono::milliseconds::zero () || !admit_eviction
            || _state->stopping.load (std::memory_order_acquire))
            return;

        const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds> (
                              std::chrono::steady_clock::now ().time_since_epoch ())
                              .count ();
        const auto timeout_ns =
          std::chrono::duration_cast<std::chrono::nanoseconds> (idle_timeout).count ();
        std::vector<std::pair<std::shared_ptr<spot_context_state_t>, std::uint64_t>> candidates;
        for (const auto &state : initial_candidates) {
            const auto queue = state->serial_queue;
            if (!queue || queue->pending_count (runtime::serial_work_lane_t::application) != 0
                || queue->pending_count (runtime::serial_work_lane_t::lifecycle) != 0
                || (state->worker_scheduler && state->worker_scheduler->has_running ()))
                continue;
            bool timer_busy = false;
            for (const auto &timer : state->timers) {
                if (!timer)
                    continue;
                std::lock_guard timer_lock (timer->mutex);
                if (!timer->disposed
                    && (timer->running || timer->pending_fire || timer->pending_fire_count != 0)) {
                    timer_busy = true;
                    break;
                }
            }
            if (timer_busy)
                continue;
            const auto last_ns =
              state->last_application_work_completed_ns.load (std::memory_order_relaxed);
            if (last_ns <= 0 || now_ns < last_ns || now_ns - last_ns < timeout_ns)
                continue;
            const auto reservation =
              _state->lane
                .run ([&] {
                    const auto found =
                      _state->spot_contexts_by_id.find (std::string (state->spot_id));
                    const auto last =
                      state->last_application_work_completed_ns.load (std::memory_order_relaxed);
                    const bool accepted =
                      found != _state->spot_contexts_by_id.end () && found->second._state == state
                      && !state->closed && state->is_instance_spot () && state->spot_instance
                      && state->actor_count == 0 && !state->relocation_boundary_active
                      && state->relocation_ready.phase == relocation_ready_phase_t::unregistered
                      && state->queued_routed_packets.empty ()
                      && state->authority_owner_generation != 0
                      && !_state->pending_spot_creations_by_id.contains (
                        std::string (state->spot_id))
                      && last > 0 && now_ns >= last && now_ns - last >= timeout_ns
                      && state->close_reservation == 0 && !state->admission_sealed
                      && state->callback_depth == 0
                      && !(state->worker_scheduler && state->worker_scheduler->has_running ());
                    if (!accepted)
                        return std::uint64_t{0};
                    /* Seal and reserve in this one node-owner turn. Admitted
                 * work either precedes this point and keeps callback_depth
                 * non-zero, or observes the seal and is refused (admit). */
                    const auto reservation = state->begin_idle_close_reservation ();
                    if (reservation == 0)
                        return std::uint64_t{0};
                    state->admission_sealed = true;
                    return reservation;
                })
                .get ();
            if (reservation == 0)
                continue;
            candidates.emplace_back (state, reservation);
        }

        for (const auto &[state, reservation] : candidates) {
            // Quiescence and age are re-checked before any authority write
            // (Object lifecycle §5); after that the local close cannot refuse.
            bool evicted = false;
            try {
                evicted =
                  state->idle_close_ready (reservation)
                  && admit_eviction (state->spot_id, state->spot_name, state->object_generation,
                                     state->authority_owner_generation, [state, reservation] {
                                         state->commit_idle_close (reservation);
                                     });
            }
            catch (...) {
                evicted = false;
            }
            if (!evicted) {
                state->cancel_idle_close_reservation (reservation);
            }
        }
    }
    catch (...) {
    }
}

void spot_node_runtime_t::bind_drain_flag (std::shared_ptr<std::atomic_bool> flag)
{
    _state->lane.run ([&] { _state->drain_flag = std::move (flag); }).get ();
}
void spot_node_runtime_t::bind_host_lifecycle (
  std::function<host_lifecycle_snapshot_t ()> read_lifecycle)
{
    _state->lane.run ([&] { _state->host_lifecycle = std::move (read_lifecycle); }).get ();
}

void spot_node_runtime_t::bind_spot_location_resolver (
  std::shared_ptr<runtime::spot_address_resolver_t> resolver)
{
    _state->lane.run ([&] { _state->spot_location_resolver = std::move (resolver); }).get ();
}

std::shared_ptr<runtime::host::mesh_node_t> spot_node_runtime_t::native_node () const
{
    return native_node_async ().result ().value ();
}

task_t<std::shared_ptr<runtime::host::mesh_node_t>> spot_node_runtime_t::native_node_async () const
{
    const auto state = _state;
    return state->lane.run_task ([state] { return state->native_node.lock (); });
}

task_t<void>
spot_node_runtime_t::send_spot_mesh_parts (const zlink::routing_id_t &target_node_rid,
                                           const spot_id_t &target_spot_id,
                                           runtime::messaging::message_parts_t parts) const
{
    const auto state = _state;
    const spot_node_runtime_t owner (state);
    auto node = co_await owner.native_node_async ();
    if (!node) {
        throw framework_exception_t (framework_error_kind_t::not_found,
                                     "SPOT mesh route requires a running native node");
    }
    try {
        auto native_parts = parts.items ();
        if (native_parts.empty ()) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "SPOT mesh send requires at least one message part");
        }
        auto egress = node->entry_spot ();
        const auto target_generation =
          co_await resolve_target_spot_version (state, target_node_rid, target_spot_id);
        if (!target_generation) {
            throw framework_exception_t (framework_error_kind_t::not_found,
                                         "SPOT mesh send target generation is unavailable");
        }
        const auto submitted = co_await egress.send_to_spot (target_node_rid, target_spot_id,
                                                             *target_generation, native_parts);
        if (submitted != zlink::submit_result_t::ok) {
            throw framework_exception_t (
              runtime::messaging::map_submit_result_error_kind (submitted),
              "SPOT mesh send was not submitted");
        }
        co_return;
    }
    catch (const framework_exception_t &) {
        throw;
    }
    catch (const std::exception &error) {
        throw framework_exception_t (framework_error_kind_t::internal_failure, error.what ());
    }
}

task_t<void>
spot_node_runtime_t::send_spot_mesh_parts_exact (const spot_id_t &source_spot_id,
                                                 const zlink::routing_id_t &target_node_rid,
                                                 const spot_id_t &target_spot_id,
                                                 std::uint64_t target_spot_generation,
                                                 runtime::messaging::message_parts_t parts) const
{
    const auto source = _state->lane.run_sync ([&] {
        const auto found = _state->native_spots_by_id.find (source_spot_id);
        if (found != _state->native_spots_by_id.end ())
            return found->second;
        return std::shared_ptr<runtime::host::spot_t>{};
    });
    if (!source || target_spot_generation == 0) {
        throw framework_exception_t (
          framework_error_kind_t::not_found,
          "SPOT mesh send exact source or target generation is unavailable");
    }
    auto native_parts = std::move (parts).take_items ();
    if (native_parts.empty ()) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "SPOT mesh send requires at least one message part");
    }
    const auto submitted = co_await source->send_to_spot (target_node_rid, target_spot_id,
                                                          target_spot_generation, native_parts);
    if (submitted != zlink::submit_result_t::ok) {
        throw framework_exception_t (runtime::messaging::map_submit_result_error_kind (submitted),
                                     "SPOT mesh send was not submitted");
    }
}

task_t<std::optional<spot_route_version_t>>
spot_node_runtime_t::resolve_spot_version (const zlink::routing_id_t &target_node_rid,
                                           const spot_id_t &target_spot_id) const
{
    return resolve_target_spot_version (_state, target_node_rid, target_spot_id);
}

void spot_node_runtime_t::set_route_client (route_client_t route_client)
{
    std::atomic_store_explicit (&_state->route_client,
                                std::make_shared<const route_client_t> (std::move (route_client)),
                                std::memory_order_release);
}

std::vector<spot_context_t> spot_node_runtime_t::active_contexts () const
{
    return _state->lane
      .run ([&] {
          std::vector<spot_context_t> contexts;
          contexts.reserve (_state->spot_contexts_by_id.size ());
          for (const auto &[_, context] : _state->spot_contexts_by_id) {
              if (!context._state->closed && !context._state->native_spot.expired ()) {
                  contexts.push_back (spot_context_t (context._state));
              }
          }
          return contexts;
      })
      .get ();
}

std::size_t spot_node_runtime_t::active_user_spot_count () const
{
    return active_user_spot_count_async ().result ().value ();
}

task_t<std::size_t> spot_node_runtime_t::active_user_spot_count_async () const
{
    const auto state = _state;
    return state->lane.run_task (
      [state] { return spot_node_runtime_t (state).active_user_spot_count_on_lane (); });
}

std::size_t spot_node_runtime_t::active_user_spot_count_on_lane () const
{
    return static_cast<std::size_t> (std::count_if (
      _state->spot_contexts_by_id.begin (), _state->spot_contexts_by_id.end (),
      [&] (const auto &entry) {
          const auto &context = entry.second;
          return !context._state->closed && !context._state->relocated_out
                 && !context._state->native_spot.expired ()
                 && (!_state->snapshot.entry_spot_name
                     || context._state->spot_name != *_state->snapshot.entry_spot_name);
      }));
}

std::size_t spot_node_runtime_t::remaining_user_spot_count () const
{
    const auto state = _state;
    return state->lane
      .run ([state] { return spot_node_runtime_t (state).remaining_user_spot_count_on_lane (); })
      .get ();
}

std::size_t spot_node_runtime_t::remaining_user_spot_count_on_lane () const
{
    return static_cast<std::size_t> (std::count_if (
      _state->spot_contexts_by_id.begin (), _state->spot_contexts_by_id.end (),
      [&] (const auto &entry) {
          const auto &context = entry.second;
          return !context._state->closed && !context._state->native_spot.expired ()
                 && (!_state->snapshot.entry_spot_name
                     || context._state->spot_name != *_state->snapshot.entry_spot_name);
      }));
}

task_t<std::pair<std::size_t, std::size_t>> spot_node_runtime_t::monitoring_counts_async () const
{
    const auto state = _state;
    const spot_node_runtime_t runtime (state);
    const auto actors = co_await runtime.local_actor_inventory_async ();
    const auto spot_count = co_await runtime.active_user_spot_count_async ();
    co_return std::pair{actors.size (), spot_count};
}

} // namespace detail

std::shared_ptr<runtime::host::spot_t> detail::spot_node_runtime_t::attach_native_spot (
  const std::shared_ptr<detail::spot_context_state_t> &state, bool relocation_restore, bool publish)
{
    if (!state || !state->node) {
        return {};
    }
    struct attachment_plan_t
    {
        std::shared_ptr<runtime::host::mesh_node_t> native_node;
        std::shared_ptr<runtime::host::spot_t> native;
        std::string rid;
        std::string spot_name;
        std::string mesh_name;
        std::string node_rid;
        std::uint64_t object_generation = 0;
        std::uint64_t authority_owner_generation = 0;
        bool entry_spot = false;
        bool instance_spot = false;
        std::vector<spot_handler_descriptor_t> handlers;
    };
    auto owner = state->node;
    auto plan = owner->lane.run_sync ([&] {
        attachment_plan_t result;
        result.native_node = owner->native_node.lock ();
        result.rid = std::string (state->spot_id);
        result.spot_name = state->spot_name;
        result.mesh_name = state->mesh_name;
        result.node_rid = std::string (state->node_rid.value ());
        result.object_generation = state->object_generation;
        result.authority_owner_generation = state->authority_owner_generation;
        result.entry_spot =
          owner->snapshot.entry_spot_name && *owner->snapshot.entry_spot_name == state->spot_name;
        result.instance_spot = state->is_instance_spot ();
        result.handlers = state->handlers;
        result.native = state->native_spot.lock ();
        if (state->has_reserved_native) {
            const auto current = owner->native_spots_by_id.find (result.rid);
            if (!result.native || current == owner->native_spots_by_id.end ()
                || current->second != result.native)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "User Spot reservation ended before attachment");
        } else if (!result.native) {
            const auto found = owner->native_spots_by_id.find (result.rid);
            if (found != owner->native_spots_by_id.end ())
                result.native = found->second;
        }
        return result;
    });
    if (!plan.native_node)
        return {};

    auto native = plan.native;
    if (!native) {
        if (plan.entry_spot) {
            native = std::make_shared<runtime::host::spot_t> (plan.native_node->entry_spot ());
        } else {
            try {
                auto spot = [&] {
                    if (!relocation_restore && !plan.instance_spot)
                        return plan.native_node->get_or_create_spot (plan.rid);
                    runtime::stateful::object_ref_t object{
                      plan.instance_spot ? runtime::stateful::object_kind_t::instance_spot
                                         : runtime::stateful::object_kind_t::user_spot,
                      plan.rid,
                      plan.object_generation,
                      plan.authority_owner_generation,
                      plan.mesh_name,
                      plan.node_rid};
                    if (relocation_restore)
                        return plan.native_node->bind_relocation_spot (std::move (object));
                    return plan.native_node
                      ->get_or_create_spot_async (plan.rid, std::move (object), plan.spot_name)
                      .result ()
                      .value ();
                }();
                native = std::make_shared<runtime::host::spot_t> (std::move (spot));
            }
            catch (const std::exception &error) {
                throw framework_exception_t (framework_error_kind_t::internal_failure,
                                             "native spot facade creation failed for '"
                                               + plan.spot_name + "' (rid='" + plan.rid
                                               + "'): " + error.what ());
            }
        }
    }
    if (publish) {
        native = owner->lane.run_sync ([&] {
            auto [found, inserted] = owner->native_spots_by_id.emplace (plan.rid, native);
            if (!inserted)
                native = found->second;
            state->native_spot = native;
            return native;
        });
    } else {
        // Keep the facade out of the public native index until activation succeeds.
        owner->lane.run_sync ([&] { state->native_spot = native; });
    }

    for (const auto &handler : plan.handlers) {
        if (handler.kind == spot_handler_kind_t::subscription) {
            native->set_subscription (handler.channel_name, handler.topic);
        }
    }
    return native;
}

} // namespace zlink::framework

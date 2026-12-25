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
#include "runtime/dispatch/completion_turn.hpp"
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
#include <atomic>
#include <charconv>
#include <cassert>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <iostream>
#include <iterator>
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
using detail::actor_request_dedup_prefix;
using detail::deactivate_actor_location;
using detail::decrement_actor_count_unlocked;
using detail::erase_actor_route_unlocked;
using detail::release_actor_location_async;
using detail::report_spot_dispatch_trace;
using detail::spot_generation;

using detail::owner_node_generation;
} // namespace

namespace detail
{

namespace
{
struct discarded_spot_t
{
    std::shared_ptr<spot_context_state_t> spot;
    std::vector<task_t<void>> completions;
    runtime::serial_execution_queue_t::execution_status_t status;
};
using discarded_actor_t =
  std::pair<actor_ref_t, runtime::serial_execution_queue_t::execution_status_t>;

framework_error_kind_t
discard_disposal (runtime::serial_execution_queue_t::execution_status_t status)
{
    return status == runtime::serial_execution_queue_t::execution_status_t::ownership_lost
             ? framework_error_kind_t::unavailable
             : framework_error_kind_t::not_found;
}

// Closes objects whose queues are already closed. A failure is reported and leaves that object.
task_t<void> close_discarded_objects (std::shared_ptr<spot_node_builder_state_t> state,
                                      std::shared_ptr<std::vector<discarded_spot_t>> spots,
                                      std::vector<discarded_actor_t> actors)
{
    for (const auto &[actor, status] : actors) {
        const auto result = co_await spot_node_runtime_t (state).discard_local_actor_async (
          actor, status, discard_disposal (status));
        if (!result)
            report_spot_close_diagnostic (state, {}, "location_actor_discard_failed",
                                          result.exception ());
    }
    for (auto &[spot, completions, status] : *spots) {
        for (auto &completion : completions)
            co_await completion;
        const auto closed =
          co_await runtime::await_result (runtime::run_blocking_step<bool> ([spot, status] {
              auto completion = std::make_shared<task_completion_source_t<bool>> ();
              auto result = completion->task ();
              spot->close_now (
                spot_context_state_t::local_close_step (),
                [completion] (result_t<bool> closed) { completion->complete (std::move (closed)); },
                {}, spot_close_reason_t::host_shutdown, {},
                std::chrono::system_clock::time_point::max (), {}, discard_disposal (status));
              return result;
          }));
        if (!closed)
            report_spot_close_diagnostic (state, std::string (spot->spot_id),
                                          "location_discard_failed", closed.exception ());
    }
}

// The local cleanup of one isolated object. A Spot carries its isolated members with it. The IDs stay
// unfinished for the lifetime of this object, so every way out of the cleanup ends that state.
struct isolated_cleanup_t
{
    std::vector<std::string> ids;
    std::shared_ptr<std::vector<discarded_spot_t>> spots =
      std::make_shared<std::vector<discarded_spot_t>> ();
    std::vector<discarded_actor_t> actors;
    std::vector<task_t<void>> handlers;

    // Await every started handler together so one failed wait ends the cleanup for retry instead
    // of blocking behind an earlier pending handler.
    static task_t<void> wait_handlers (std::vector<task_t<void>> &handlers)
    {
        if (handlers.empty ())
            co_return;
        auto done = std::make_shared<task_completion_source_t<void>> ();
        auto remaining = std::make_shared<std::atomic<std::size_t>> (handlers.size ());
        auto failed = std::make_shared<std::atomic<bool>> (false);
        for (auto &handler : handlers) {
            detail::observe_task_terminal (
              handler, [done, remaining, failed] (const result_t<void> &result) {
                  if (!result) {
                      failed->store (true, std::memory_order_release);
                      done->complete (result);
                  } else if (remaining->fetch_sub (1, std::memory_order_acq_rel) == 1) {
                      done->complete (result_t<void>::success ());
                  }
              });
            if (failed->load (std::memory_order_acquire))
                break;
        }
        co_await done->task ();
    }

    // A failure leaves the object registered, and the next heartbeat selects it again. The handlers
    // therefore end before the Close, which removes the object and its queues.
    static task_t<void> finish (std::shared_ptr<spot_node_builder_state_t> state,
                                std::shared_ptr<isolated_cleanup_t> cleanup,
                                bool close)
    {
        co_await wait_handlers (cleanup->handlers);
        if (!close)
            co_return;
        co_await state->lane.run_task ([spots = cleanup->spots] {
            for (auto &[spot, completions, status] : *spots)
                if (spot->spot_serial_executor)
                    spot->spot_serial_executor->close (&completions, status);
        });
        co_await close_discarded_objects (state, cleanup->spots, cleanup->actors);
    }
};

struct isolated_selection_t
{
    std::shared_ptr<runtime::host::mesh_node_t> native;
    std::set<std::string> unfinished;
    std::vector<std::shared_ptr<isolated_cleanup_t>> cleanups;
};
} // namespace

task_t<std::set<std::string>>
spot_node_runtime_t::isolate_location_execution (isolated_authorities_t isolated)
{
    struct select_t
    {
        // Closes the queues of the isolated objects in one turn and takes over their cleanup.
        static isolated_selection_t on_lane (spot_node_builder_state_t &state,
                                             const std::set<std::string> &isolated)
        {
            using status_t = runtime::serial_execution_queue_t::execution_status_t;
            isolated_selection_t result;
            result.native = state.native_node.lock ();
            std::erase_if (state.isolated_cleanups,
                           [] (const auto &entry) { return entry.second.expired (); });
            for (const auto &[id, _] : state.isolated_cleanups)
                if (isolated.contains (id))
                    result.unfinished.insert (id);
            for (const auto &[id, pending] : state.pending_spot_creations_by_id) {
                auto key = runtime::spot_authority_key (id).value;
                if (!isolated.contains (key))
                    continue;
                // The creation ends by itself, because its commit cannot pass the isolation marker.
                if (const auto spot = pending.context.lock (); spot && spot->serial_queue)
                    spot->serial_queue->cancel_pending (status_t::ownership_lost);
                result.unfinished.insert (std::move (key));
            }
            const auto selects = [&] (const std::string &id) {
                return isolated.contains (id) && !result.unfinished.contains (id);
            };
            const auto claim = [&] (const std::shared_ptr<isolated_cleanup_t> &cleanup,
                                    std::string id) {
                state.isolated_cleanups.insert_or_assign (id, cleanup);
                result.unfinished.insert (id);
                cleanup->ids.push_back (std::move (id));
            };
            for (const auto &[_, context] : state.spot_contexts_by_id) {
                const auto spot = spot_context_access_t::state (context);
                if (!spot || spot->is_entry_spot ())
                    continue;
                auto key = runtime::spot_authority_key (spot->spot_id).value;
                if (!selects (key))
                    continue;
                const auto cleanup =
                  result.cleanups.emplace_back (std::make_shared<isolated_cleanup_t> ());
                claim (cleanup, std::move (key));
                for (const auto &[id, type] : state.actor_types_by_id) {
                    auto actor = runtime::actor_authority_key (id).value;
                    const auto member = state.actor_spot_ids.find (actor_key (type, id));
                    if (member != state.actor_spot_ids.end () && member->second == spot->spot_id
                        && selects (actor))
                        claim (cleanup, std::move (actor));
                }
                std::vector<std::shared_ptr<runtime::serial_execution_queue_t>> queues;
                // Timer state can retain a queue outside the coordinator's named queues.
                for (const auto &timer : spot->timers)
                    if (timer->serial_queue)
                        queues.push_back (timer->serial_queue);
                if (const auto executor = spot->spot_serial_executor) {
                    // The coordinator keeps its queues until the Close, so a retry finds them.
                    std::ranges::move (executor->timer_queues (), std::back_inserter (queues));
                    std::ranges::move (executor->actor_queues (), std::back_inserter (queues));
                    if (const auto &queue = executor->spot_queue ())
                        queues.push_back (queue);
                }
                for (const auto &queue : queues) {
                    queue->cancel_pending (status_t::ownership_lost);
                    cleanup->handlers.push_back (queue->started_handlers_ended ());
                }
                cleanup->spots->push_back ({spot, {}, status_t::ownership_lost});
            }
            for (const auto &[id, type] : state.actor_types_by_id) {
                auto authority = runtime::actor_authority_key (id).value;
                if (!selects (authority))
                    continue;
                const auto key = actor_key (type, id);
                std::shared_ptr<spot_context_state_t> spot;
                if (const auto member = state.actor_spot_ids.find (key);
                    member != state.actor_spot_ids.end ()) {
                    const auto context =
                      state.spot_contexts_by_id.find (std::string (member->second));
                    if (context != state.spot_contexts_by_id.end ())
                        spot = spot_context_access_t::state (context->second);
                }
                const auto executor = spot && spot->spot_serial_executor
                                        ? spot->spot_serial_executor->find_actor_executor (key)
                                        : nullptr;
                if (!executor) {
                    // An instance without its mailbox is being created, moved or removed.
                    if (state.actor_instances.contains (key))
                        result.unfinished.insert (std::move (authority));
                    continue;
                }
                const auto cleanup =
                  result.cleanups.emplace_back (std::make_shared<isolated_cleanup_t> ());
                claim (cleanup, std::move (authority));
                executor->queue ()->cancel_pending (status_t::ownership_lost);
                const auto generation = state.actor_generations.at (key);
                cleanup->actors.emplace_back (::zlink::framework::detail::actor_ref_access_t::make (
                                                spot->node_rid, type, id, generation),
                                              status_t::ownership_lost);
                cleanup->handlers.push_back (executor->queue ()->started_handlers_ended ());
            }
            return result;
        }
    };
    const auto state = _state;
    auto selected = co_await state->lane.run_task (
      [state, isolated] { return select_t::on_lane (*state, *isolated); });
    std::set<std::string> unresolved;
    if (selected.native)
        unresolved = co_await selected.native->objects ().isolate_location_execution (isolated);
    for (const auto &cleanup : selected.cleanups) {
        // An object in a local transition keeps its state. The next heartbeat closes it.
        const bool close = std::ranges::none_of (
          cleanup->ids, [&unresolved] (const auto &id) { return unresolved.contains (id); });
        const auto submitted =
          state->worker_executor->try_submit_internal ([state, cleanup, close] {
              auto finished = isolated_cleanup_t::finish (state, cleanup, close);
              detail::observe_task_terminal (finished, [state] (const result_t<void> &result) {
                  if (!result)
                      report_spot_close_diagnostic (state, {}, "location_discard_failed",
                                                    result.exception ());
              });
          });
        if (!submitted)
            report_spot_close_diagnostic (
              state, {}, "location_discard_rejected",
              std::make_exception_ptr (detail::make_framework_origin_exception (
                framework_error_kind_t::shutting_down, "Local discard executor is closed")));
    }
    selected.unfinished.merge (unresolved);
    co_return std::move (selected.unfinished);
}

task_t<void> spot_node_runtime_t::request_location_execution_discard (
  runtime::serial_execution_queue_t::execution_admission_t allowed)
{
    using status_t = runtime::serial_execution_queue_t::execution_status_t;
    struct cleanup_t
    {
        static task_t<void> prepare (
          std::shared_ptr<runtime::host::mesh_node_t> native,
          runtime::serial_execution_queue_t::execution_admission_t allowed,
          std::function<task_t<void> (authority_key_t, authority_snapshot_t, task_t<void>)> cleanup,
          std::shared_ptr<task_completion_source_t<void>> settled)
        {
            if (!native)
                co_return;
            auto authorities =
              co_await native->objects ().discard_location_execution (std::move (allowed));
            if (cleanup)
                for (auto &[key, fence] : authorities)
                    co_await cleanup (std::move (key), std::move (fence), settled->task ());
        }

        static task_t<void>
        run (std::shared_ptr<spot_node_builder_state_t> state,
             std::shared_ptr<task_t<void>> prepared,
             std::shared_ptr<std::vector<discarded_spot_t>> spots,
             std::vector<discarded_actor_t> actors,
             runtime::serial_execution_queue_t::execution_admission_t retained_fence)
        {
            // Preserve authority fences before local Close removes their objects.
            co_await *prepared;
            // Keep the discarded episode's fence until the existing cleanup continuation finishes.
            (void) retained_fence;
            // Ordinary cleanup waits for terminal drain, including failed Close callbacks.
            co_await close_discarded_objects (std::move (state), std::move (spots),
                                              std::move (actors));
        }
    };
    const auto state = _state;
    auto applied = std::make_shared<task_completion_source_t<void>> ();
    auto settled = std::make_shared<task_completion_source_t<void>> ();
    // Publish the actual close turn before returning, even when the lane is busy.
    // Claim waits for terminal application; repository cleanup waits for local drain.
    auto abandon = [applied, settled] (std::exception_ptr error) {
        const auto result = detail::result_access_t::failure<void> (std::move (error));
        applied->complete (result);
        settled->complete (result);
    };
    const auto posted = state->lane.try_post (
      [state, allowed = std::move (allowed), applied, settled, abandon] {
          try {
              auto prepared = std::make_shared<task_t<void>> (cleanup_t::prepare (
                state->native_node.lock (), allowed, state->discarded_authority_cleanup, settled));
              auto spots = std::make_shared<std::vector<discarded_spot_t>> ();
              std::vector<discarded_actor_t> actors;
              for (const auto &[_, context] : state->spot_contexts_by_id) {
                  const auto spot = context._state;
                  if (!spot || !spot->spot_serial_executor)
                      continue;
                  if (!spot->is_entry_spot () && spot->serial_queue
                      && allowed (*spot->serial_queue)
                           != runtime::serial_execution_queue_t::execution_status_t::allowed) {
                      std::vector<task_t<void>> completions;
                      const auto status = allowed (*spot->serial_queue);
                      // Timer state can retain a queue outside the coordinator's named queues.
                      // Apply its terminal before a new lease can reopen execution admission.
                      for (const auto &timer : spot->timers)
                          if (timer->serial_queue)
                              completions.push_back (
                                timer->serial_queue->cancel_pending_async (status));
                      spot->spot_serial_executor->close (&completions, status);
                      spots->push_back ({spot, std::move (completions), status});
                      continue;
                  }
                  for (const auto &[id, type] : state->actor_types_by_id) {
                      const auto key = actor_key (type, id);
                      const auto member = state->actor_spot_ids.find (key);
                      if (member == state->actor_spot_ids.end () || member->second != spot->spot_id)
                          continue;
                      const auto executor = spot->spot_serial_executor->find_actor_executor (key);
                      if (executor
                          && allowed (*executor->queue ())
                               != runtime::serial_execution_queue_t::execution_status_t::allowed) {
                          executor->queue ()->cancel_pending (allowed (*executor->queue ()));
                          actors.emplace_back (
                            ::zlink::framework::detail::actor_ref_access_t::make (
                              spot->node_rid, type, id, state->actor_generations.at (key)),
                            allowed (*executor->queue ()));
                      }
                  }
              }
              if (spots->empty () && actors.empty ()) {
                  settled->complete (result_t<void>::success ());
              } else {
                  // Existing Close uses its infrastructure executor outside the owner turn.
                  const auto submitted = state->worker_executor->try_submit_internal (
                    [state, prepared, spots = std::move (spots), actors = std::move (actors),
                     allowed = std::move (allowed), settled] () mutable {
                        auto cleanup = cleanup_t::run (state, prepared, std::move (spots),
                                                       std::move (actors), std::move (allowed));
                        detail::observe_task_terminal (
                          cleanup, [state, settled] (const result_t<void> &result) {
                              settled->complete (result);
                              if (!result)
                                  report_spot_close_diagnostic (
                                    state, {}, "location_discard_failed", result.exception ());
                          });
                    });
                  if (!submitted) {
                      const auto result = result_t<void>::failure (
                        framework_error_kind_t::shutting_down, "Local discard executor is closed");
                      applied->complete (result);
                      settled->complete (result);
                      report_spot_close_diagnostic (
                        state, {}, "location_discard_rejected",
                        std::make_exception_ptr (detail::make_framework_origin_exception (
                          framework_error_kind_t::shutting_down,
                          "Local discard executor is closed")));
                      return;
                  }
              }
              detail::observe_task_terminal (
                *prepared,
                [applied, prepared] (const result_t<void> &result) { applied->complete (result); });
          }
          catch (...) {
              abandon (std::current_exception ());
          }
      },
      abandon);
    if (!posted)
        abandon (std::make_exception_ptr (detail::make_framework_origin_exception (
          framework_error_kind_t::shutting_down, "Local discard lane is closed")));
    return applied->task ();
}

std::vector<actor_ref_t> spot_node_runtime_t::local_actor_refs () const
{
    const auto inventory_result = local_actor_inventory_async ().result ();
    const auto &inventory = inventory_result.value ();
    std::vector<actor_ref_t> refs;
    refs.reserve (inventory.size ());
    for (const auto &actor : inventory) {
        refs.push_back (::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (actor.owner.node_id), actor.stable_type, actor.owner.key,
          actor.owner.object_generation));
    }
    return refs;
}

std::size_t spot_node_runtime_t::local_actor_count () const
{
    return local_actor_count_async ().result ().value ();
}

task_t<std::size_t> spot_node_runtime_t::local_actor_count_async () const
{
    const auto state = _state;
    const auto native =
      co_await state->lane.run_task ([state] { return state->native_node.lock (); });
    if (!native)
        co_return 0;
    /* actor_instances is a std::map, so the copied keys stay sorted for binary_search. */
    auto active_keys = co_await state->lane.run_task ([state] {
        auto keys = std::make_shared<std::vector<std::string>> ();
        keys->reserve (state->actor_instances.size ());
        for (const auto &[key, instance] : state->actor_instances) {
            if (instance)
                keys->push_back (key);
        }
        return std::pair{detail::effective_spot_node_rid (state->snapshot), std::move (keys)};
    });
    co_return co_await native->objects ().actor_count_async (
      [node_rid = std::move (active_keys.first), keys = std::move (active_keys.second)] (
        const runtime::stateful::object_ref_t &owner, std::string_view stable_type,
        runtime::stateful::object_state_t status) {
          return is_active_local_actor (node_rid, owner, status, [&] {
              return std::binary_search (keys->begin (), keys->end (),
                                         actor_key (stable_type, owner.key));
          });
      });
}

void spot_node_runtime_t::filter_local_actor_inventory_on_lane (
  const spot_node_builder_state_t &state,
  std::vector<runtime::stateful::object_inventory_t> &inventory)
{
    const auto node_rid = detail::effective_spot_node_rid (state.snapshot);
    std::erase_if (inventory, [&] (const auto &actor) {
        return !is_active_local_actor (node_rid, actor.owner, actor.state, [&] {
            const auto instance =
              state.actor_instances.find (actor_key (actor.stable_type, actor.owner.key));
            return instance != state.actor_instances.end () && instance->second;
        });
    });
}
task_t<std::vector<runtime::stateful::object_inventory_t>>
spot_node_runtime_t::local_actor_inventory_async () const
{
    const auto state = _state;
    const auto native =
      co_await state->lane.run_task ([state] { return state->native_node.lock (); });
    if (!native)
        co_return std::vector<runtime::stateful::object_inventory_t>{};
    auto inventory = co_await native->objects ().actor_inventory ();
    co_return co_await state->lane.run_task ([state, inventory = std::move (inventory)] {
        filter_local_actor_inventory_on_lane (*state, *inventory);
        return std::move (*inventory);
    });
}

std::optional<zlink::message_t>
spot_node_runtime_t::serialize_actor_snapshot (const actor_ref_t &actor_ref) const
{
    struct snapshot_plan_t
    {
        std::shared_ptr<void> actor;
        std::function<std::optional<zlink::message_t> (void *, serializer_registry_t &)> serialize;
        serializer_registry_t *serializers = nullptr;
    };
    const auto plan =
      _state->lane
        .run ([&] {
            snapshot_plan_t result;
            const auto actor = _state->actor_instances.find (actor_key (actor_ref));
            const auto factory = _state->actor_factories.find (
              std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)));
            if (actor != _state->actor_instances.end () && actor->second
                && factory != _state->actor_factories.end () && _state->channel_runtime
                && _state->channel_runtime->serializers) {
                result.actor = actor->second;
                result.serialize = factory->second.serialize_instance;
                result.serializers = _state->channel_runtime->serializers;
            }
            return result;
        })
        .get ();
    if (!plan.actor || !plan.serialize || !plan.serializers) {
        return std::nullopt;
    }
    return plan.serialize (plan.actor.get (), *plan.serializers);
}

task_t<bool> spot_node_runtime_t::relocation_ready_async () const
{
    const auto state = _state;
    return state->lane.run_task ([state] {
        for (const auto &[_, context] : state->spot_contexts_by_id) {
            const auto state = context._state;
            if (!state || !state->uses_application_readiness ())
                continue;
            // A target Spot that waits for its commit is not a source readiness.
            if (state->relocation_ready.phase != relocation_ready_phase_t::source_registered)
                return false;
        }
        return true;
    });
}

spot_node_runtime_t::relocation_units_t spot_node_runtime_t::collect_relocation_units_on_lane (
  const spot_node_builder_state_t &node,
  const std::vector<runtime::stateful::object_inventory_t> &inventory)
{
    relocation_units_t units;
    for (const auto &[_, context] : node.spot_contexts_by_id) {
        const auto &state = context._state;
        if (!state || state->closed || state->native_spot.expired () || state->is_entry_spot ())
            continue;
        units.spots.push_back ({state->spot_id,
                                state->is_instance_spot () ? placement_object_kind_t::instance_spot
                                                           : placement_object_kind_t::user_spot,
                                state->spot_name,
                                state->object_generation,
                                !state->is_instance_spot ()
                                  && state->execution_mode == user_spot_execution_mode_t::per_actor,
                                {}});
    }
    for (const auto &actor : inventory) {
        auto ref = ::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (actor.owner.node_id), actor.stable_type, actor.owner.key,
          actor.owner.object_generation);
        const auto spot =
          std::find_if (units.spots.begin (), units.spots.end (), [&] (const auto &unit) {
              if (unit.spot_id != actor.membership)
                  return false;
              return !unit.per_actor_shell;
          });
        if (spot != units.spots.end ())
            spot->actors.push_back (std::move (ref));
        else
            units.standalone_actors.push_back (std::move (ref));
    }
    return units;
}

task_t<spot_node_runtime_t::relocation_units_t> spot_node_runtime_t::read_relocation_units () const
{
    const auto state = _state;
    auto inventory = co_await local_actor_inventory_async ();
    co_return co_await state->lane.run_task ([state, inventory = std::move (inventory)] {
        return collect_relocation_units_on_lane (*state, inventory);
    });
}

task_t<spot_node_runtime_t::relocation_units_t> spot_node_runtime_t::relocation_units () const
{
    const auto state = _state;
    const auto native =
      co_await state->lane.run_task ([state] { return state->native_node.lock (); });
    if (!native)
        co_return relocation_units_t{};
    auto inventory = co_await native->objects ().try_begin_maintenance_inventory (true);
    if (!inventory)
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "Actor maintenance inventory is already sealed");
    relocation_units_t units;
    std::exception_ptr error;
    try {
        units =
          co_await state->lane.run_task ([state, inventory = std::move (*inventory)] () mutable {
              filter_local_actor_inventory_on_lane (*state, inventory);
              return collect_relocation_units_on_lane (*state, inventory);
          });
    }
    catch (...) {
        error = std::current_exception ();
    }
    co_await native->objects ().end_maintenance_inventory ();
    if (error)
        std::rethrow_exception (error);
    co_return units;
}

void spot_node_runtime_t::begin_relocation_readiness ()
{
    begin_relocation_readiness_async ().result ().value ();
}

task_t<void> spot_node_runtime_t::begin_relocation_readiness_async ()
{
    const auto node = _state;
    return node->lane.run_task ([node] {
        for (const auto &[_, context] : node->spot_contexts_by_id) {
            const auto state = context._state;
            if (!state || state->is_entry_spot () || state->is_instance_spot ()
                || state->execution_mode != user_spot_execution_mode_t::spot_wide
                || state->relocation_coordination_mode
                     != spot_relocation_coordination_mode_t::application_signaled)
                continue;
            if (state->serial_queue)
                state->serial_queue->invalidate_execution_ready ();
            state->relocation_boundary_active = true;
        }
    });
}

void spot_node_runtime_t::end_relocation_readiness (const std::vector<spot_id_t> &relocated_spots)
{
    auto states = _state->lane
                    .run ([&] {
                        std::vector<std::shared_ptr<spot_context_state_t>> result;
                        for (const auto &[_, context] : _state->spot_contexts_by_id) {
                            const auto state = context._state;
                            if (!state || !state->relocation_boundary_active)
                                continue;
                            state->relocation_boundary_active = false;
                            result.push_back (state);
                        }
                        return result;
                    })
                    .get ();
    for (const auto &state : states) {
        const auto relocated =
          std::find (relocated_spots.begin (), relocated_spots.end (), state->spot_id)
          != relocated_spots.end ();
        state->complete_relocation_ready (relocated ? spot_relocation_ready_outcome_t::relocated
                                                    : spot_relocation_ready_outcome_t::continued);
    }
}

} // namespace detail

} // namespace zlink::framework

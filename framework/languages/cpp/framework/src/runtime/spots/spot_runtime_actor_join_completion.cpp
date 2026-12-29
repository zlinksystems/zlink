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

namespace detail
{

bool spot_node_builder_state_t::has_actor_join_barrier_on_lane (
  const std::string &key, std::optional<std::uint64_t> membership_epoch) const
{
    return std::any_of (pending_join_delivery_work.begin (), pending_join_delivery_work.end (),
                        [&] (const auto &work) {
                            return work && work->actor_key == key
                                   && (!membership_epoch
                                       || work->source_membership_epoch == *membership_epoch);
                        });
}

void spot_node_runtime_t::deliver_actor_join_completion_async (
  actor_ref_t actor_ref,
  actor_join_completion_t completion,
  std::function<void (result_t<void>)> completed,
  std::function<void (result_t<void>, std::function<void (result_t<void>)>)> settle_delivery,
  const char *stop_deadline_message,
  bool completion_requested)
{
    /* A commit-preceding failure can arrive after source membership removal.
     * The Actor instance and generation are the completion fence. */
    std::optional<result_t<void>> immediate;
    std::shared_ptr<join_completion_delivery_fence_scope_t> fallback_delivery_scope;
    if (!settle_delivery) {
        auto root_services = _state->lane.run ([&] { return _state->root_services; }).get ();
        if (root_services) {
            try {
                fallback_delivery_scope = join_completion_delivery_fence_scope_t::begin (
                  root_services->get_required<actor_gateway_runtime_t> (), actor_ref);
            }
            catch (const framework_exception_t &) {
                immediate.emplace (
                  detail::result_access_t::failure<void> (std::current_exception ()));
            }
            catch (const std::exception &error) {
                immediate.emplace (result_t<void>::failure (
                  framework_error_kind_t::internal_failure, error.what ()));
            }
            catch (...) {
                immediate.emplace (
                  result_t<void>::failure (framework_error_kind_t::internal_failure,
                                           "Actor Join delivery fence initialization failed"));
            }
            if (!immediate) {
                settle_delivery =
                  [fallback_delivery_scope] (result_t<void> result,
                                             std::function<void (result_t<void>)> settled) mutable {
                      fallback_delivery_scope->settle (std::move (result), std::move (settled));
                  };
            }
        }
    }
    auto settle_result = [settle_delivery = std::move (settle_delivery)] (
                           result_t<void> result,
                           std::function<void (result_t<void>)> settled) mutable {
        if (settle_delivery) {
            settle_delivery (std::move (result), std::move (settled));
        } else if (settled) {
            settled (std::move (result));
        }
    };
    auto completion_owner = std::make_shared<actor_join_completion_t> (std::move (completion));
    const auto operation = std::visit (
      [] (const auto &value) {
          return std::pair<std::uint64_t, std::uint64_t>{value.operation_id_high,
                                                         value.operation_id_low};
      },
      *completion_owner);
    if (!immediate && operation.first == 0 && operation.second == 0)
        immediate.emplace (
          result_t<void>::failure (framework_error_kind_t::protocol_error,
                                   "Actor Join completion operation ID must be non-zero"));

    actor_join_completion_callback_t callback;
    std::shared_ptr<spot_context_state_t> callback_context;
    std::shared_ptr<void> actor;
    std::shared_ptr<spot_node_builder_state_t::join_delivery_work_t> work;
    std::stop_token callback_cancellation;
    if (!immediate) {
        _state->lane
          .run ([&] {
              const auto key = actor_key (actor_ref);
              if (_state->delivered_join_completions.contains (operation)
                  || _state->delivering_join_completions.contains (operation)) {
                  immediate.emplace (result_t<void>::success ());
              } else if (_state->stopping.load (std::memory_order_acquire)
                         && !_state->has_actor_join_barrier_on_lane (key)) {
                  immediate.emplace (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                              "Spot node is stopping"));
              } else {
                  const auto factory = _state->actor_factories.find (std::string (
                    ::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)));
                  const auto instance = _state->actor_instances.find (key);
                  if (factory == _state->actor_factories.end ()
                      || instance == _state->actor_instances.end () || !instance->second) {
                      immediate.emplace (
                        result_t<void>::failure (framework_error_kind_t::not_found,
                                                 "Actor Join completion Actor is not registered"));
                  } else {
                      if (completion_requested)
                          callback = factory->second.on_join_completed;
                      actor = instance->second;
                      const auto membership = _state->actor_spot_ids.find (key);
                      if (membership != _state->actor_spot_ids.end ()) {
                          const auto context =
                            _state->spot_contexts_by_id.find (std::string (membership->second));
                          if (context != _state->spot_contexts_by_id.end ())
                              callback_context = context->second._state;
                      }
                      work = std::make_shared<spot_node_builder_state_t::join_delivery_work_t> (
                        operation);
                      callback_cancellation = _state->worker_cancellation.get_token ();
                      _state->pending_join_delivery_work.insert (work);
                      _state->delivering_join_completions.insert (operation);
                      // Delivery may outlive the source barrier, or run in the target Spot.
                      if (callback_context && callback)
                          callback_context->enter_callback ();
                  }
              }
          })
          .get ();
    }

    // A stop-deadline terminal is observable even if the callback cannot be admitted.
    if (const auto *failure = std::get_if<actor_join_failed_t> (completion_owner.get ());
        failure && (stop_deadline_message || !immediate)) {
        detail::message_flow_tracer_t (_state->dispatch)
          .trace (message_flow_outcome_t::replied, message_flow_result_t::failed, [&] {
              return message_flow_event_t{
                .outcome = message_flow_outcome_t::replied,
                .surface = dispatch_error_surface_t::spot_actor,
                .message_kind = dispatch_message_kind_t::actor_request,
                .packet_name = "JoinSpot",
                .actor_id = std::string (actor_ref.actor_id ().value ()),
                .error_reason = dispatch_error_reason_t::handler_exception,
                .error_action = dispatch_error_action_t::reply_error,
                .exception = std::make_exception_ptr (framework_exception_t (
                  failure->error_kind,
                  stop_deadline_message ? stop_deadline_message : "deferred Actor Join failed")),
                .result = message_flow_result_t::failed,
                .reason = stop_deadline_message ? message_flow_reason_t::shutdown
                                                : message_flow_reason_t::activation_rejected};
          });
    }
    if (immediate) {
        settle_result (std::move (*immediate), std::move (completed));
        return;
    }

    const auto settle_state =
      [] (std::shared_ptr<spot_node_builder_state_t> node, actor_ref_t actor,
          std::shared_ptr<spot_node_builder_state_t::join_delivery_work_t> work, bool accepted,
          result_t<void> result, std::function<void (result_t<void>)> completed) -> task_t<void> {
        const auto failures = node->runtime_failures ();
        std::shared_ptr<runtime::host::mesh_node_t> native;
        std::optional<runtime::stateful::object_ref_t> owner;
        try {
            work->waiting.store ("spot_lane_settlement", std::memory_order_relaxed);
            auto settlement = node->lane.run_task ([node, operation = work->operation, result] {
                node->delivering_join_completions.erase (operation);
                if (result)
                    node->delivered_join_completions.insert (operation);
                return node->native_node.lock ();
            });
            native = co_await settlement;
            if (!result && accepted) {
                work->waiting.store ("failed_completion_cleanup", std::memory_order_relaxed);
                const auto sealed =
                  co_await node->actor_transfer_coordinator->seal_failed_join_completion (
                    actor_key (actor));
                if (sealed)
                    report_spot_dispatch_error (
                      node, dispatch_error_surface_t::actor_relocation,
                      dispatch_message_kind_t::control, dispatch_error_reason_t::handler_exception,
                      dispatch_error_action_t::drop, "OnJoinCompleted", {}, {},
                      std::string (actor.actor_id ().value ()), result.exception (), {});
            }
            if (native && result) {
                work->waiting.store ("local_actor_owner", std::memory_order_relaxed);
                owner = co_await native->resolve_actor_async (actor);
            }
        }
        catch (...) {
            result = detail::current_exception_result<void> ();
        }

        std::optional<task_t<bool>> notification;
        if (owner)
            failures->capture (
              [&] { notification.emplace (native->notify_stateful_owner (*owner)); });
        work->waiting.store ("caller_completion", std::memory_order_relaxed);
        failures->capture ([&] { completed (std::move (result)); });
        completed = {};
        if (notification) {
            try {
                work->waiting.store ("owner_notification", std::memory_order_relaxed);
                (void) co_await *notification;
            }
            catch (...) {
                failures->report (std::current_exception ());
            }
        }
    };
    auto settle = [node = _state, actor_ref, settle_state, work,
                   accepted = std::holds_alternative<actor_join_accepted_t> (*completion_owner),
                   completed = std::move (completed)] (result_t<void> result) mutable {
        auto settled = [&] {
            // The drain owns infrastructure settlement even after the
            // application turn and its cancellable waits have ended.
            auto context = detail::capture_ambient_context ();
            context.wait_owner = {};
            detail::serial_turn_scope_t turn (nullptr);
            const auto ambient = detail::enter_ambient_context (context, false);
            return settle_state (node, actor_ref, work, accepted, std::move (result),
                                 std::move (completed));
        }();
        detail::observe_task_terminal (settled, [node, work] (const result_t<void> &result) {
            if (!result)
                node->runtime_failures ()->report (result.exception ());
            work->waiting.store ("spot_lane_retirement", std::memory_order_relaxed);
            auto retired =
              node->lane.run_task ([node, work] { node->pending_join_delivery_work.erase (work); });
            detail::observe_task_terminal (retired, [work] (const result_t<void> &terminal) {
                work->terminal.complete (terminal);
            });
        });
    };
    auto settle_after_delivery = [work, context = callback ? callback_context : nullptr,
                                  settle_result = std::move (settle_result),
                                  settle = std::move (settle)] (result_t<void> result) mutable {
        if (context)
            context->leave_callback ();
        work->waiting.store ("delivery_fence", std::memory_order_relaxed);
        settle_result (std::move (result), std::move (settle));
    };

    if (!callback) {
        settle_after_delivery (result_t<void>::success ());
        return;
    }
    try {
        auto invoke_callback = [callback, actor, completion_owner, operation, actor_ref,
                                callback_context] {
            runtime::actor_execution_scope_t actor_scope (
              actor_key (actor_ref),
              callback_context ? std::string (callback_context->spot_id) : std::string{});
            return callback (actor.get (),
                             std::holds_alternative<actor_join_accepted_t> (*completion_owner)
                               ? actor_join_completion_outcome_t::accepted
                               : (std::holds_alternative<actor_join_rejected_t> (*completion_owner)
                                    ? actor_join_completion_outcome_t::rejected
                                    : actor_join_completion_outcome_t::failed),
                             operation.first, operation.second,
                             std::get_if<actor_join_accepted_t> (completion_owner.get ())
                               ? &std::get<actor_join_accepted_t> (*completion_owner).actor
                               : nullptr,
                             std::holds_alternative<actor_join_accepted_t> (*completion_owner)
                               ? std::get<actor_join_accepted_t> (*completion_owner).reply
                               : (std::holds_alternative<actor_join_rejected_t> (*completion_owner)
                                    ? std::get<actor_join_rejected_t> (*completion_owner).reply
                                    : std::optional<message_t>{}),
                             std::holds_alternative<actor_join_failed_t> (*completion_owner)
                               ? std::get<actor_join_failed_t> (*completion_owner).error_kind
                               : framework_error_kind_t::internal_failure,
                             std::holds_alternative<actor_join_failed_t> (*completion_owner)
                               && detail::is_transient_error (
                                 std::get<actor_join_failed_t> (*completion_owner).error_kind));
        };
        auto finish_callback = [settle =
                                  settle_after_delivery] (const result_t<void> &result) mutable {
            if (result) {
                settle (result_t<void>::success ());
                return;
            }
            settle (
              detail::propagate_failure<void> (result, "Actor Join completion callback failed"));
        };
        const auto callback_executor =
          callback_context ? callback_context->ensure_spot_serial_executor () : nullptr;
        if (callback_executor && callback_executor->uses_spot_execution_gate ()) {
            const auto turn = detail::capture_current_serial_turn ();
            callback_context->continue_serial_task_async ("actor-join-completion",
                                                          std::move (invoke_callback),
                                                          std::move (finish_callback), turn);
            return;
        }
        auto observed = [&] {
            auto context = detail::capture_ambient_context ();
            context.wait_owner = callback_cancellation;
            const auto ambient = detail::enter_ambient_context (context);
            return invoke_callback ();
        }();
        detail::observe_task_terminal (observed, [completion_owner, actor = std::move (actor),
                                                  finish_callback = std::move (finish_callback)] (
                                                   const result_t<void> &result) mutable {
            (void) completion_owner;
            (void) actor;
            finish_callback (result);
        });
    }
    catch (const framework_exception_t &) {
        settle_after_delivery (detail::result_access_t::failure<void> (std::current_exception ()));
    }
    catch (const std::exception &error) {
        settle_after_delivery (detail::result_access_t::failure<void> (detail::with_cause (
          framework_exception_t (framework_error_kind_t::internal_failure, error.what ()))));
    }
    catch (...) {
        settle_after_delivery (
          detail::result_access_t::failure<void> (detail::with_cause (framework_exception_t (
            framework_error_kind_t::internal_failure, "Actor Join completion callback failed"))));
    }
}

} // namespace detail

} // namespace zlink::framework

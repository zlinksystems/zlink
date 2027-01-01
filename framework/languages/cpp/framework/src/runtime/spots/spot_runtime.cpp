/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_internal.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime/locations/location_runtime.hpp"
#include <zlink/framework/contracts/configuration/zlink_builder.hpp>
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
using detail::callback_context_scope_t;
using detail::is_blank;
using detail::report_actor_dispatch_stage_trace;
using detail::report_actor_dispatch_stage_trace_lazy;
using detail::report_spot_dispatch_error;
using detail::resolve_target_spot_version;

} // namespace

namespace detail
{

transferred_owner_reservation_guard_t::transferred_owner_reservation_guard_t (
  std::function<void ()> settle) :
    _settle (std::move (settle))
{
}

transferred_owner_reservation_guard_t::~transferred_owner_reservation_guard_t () noexcept
{
    settle ();
}

transferred_owner_reservation_guard_t::operator bool () const noexcept
{
    return static_cast<bool> (_settle);
}

const std::function<void ()> &transferred_owner_reservation_guard_t::callback () const noexcept
{
    return _settle;
}

std::function<void ()> transferred_owner_reservation_guard_t::release () noexcept
{
    return std::exchange (_settle, {});
}

void transferred_owner_reservation_guard_t::dismiss () noexcept
{
    _settle = {};
}

void transferred_owner_reservation_guard_t::settle () noexcept
{
    auto callback = std::exchange (_settle, {});
    if (!callback)
        return;
    try {
        callback ();
    }
    catch (...) {
    }
}

thread_local constinit const spot_context_state_t *current_callback_context = nullptr;

callback_context_scope_t::callback_context_scope_t (const spot_context_state_t *owner) noexcept :
    _previous (std::exchange (current_callback_context, owner))
{
}

callback_context_scope_t::~callback_context_scope_t ()
{
    current_callback_context = _previous;
}

namespace
{
struct spot_execution_snapshot_t
{
    std::vector<std::shared_ptr<spot_context_state_t>> contexts;
    std::vector<task_t<void>> creations;
};

spot_execution_snapshot_t snapshot_spot_execution_owned (spot_node_builder_state_t &node)
{
    spot_execution_snapshot_t result;
    result.contexts.reserve (node.spot_contexts_by_id.size ()
                             + node.pending_spot_creations_by_id.size ());
    const auto include = [&] (std::shared_ptr<spot_context_state_t> state) {
        if (state
            && std::find (result.contexts.begin (), result.contexts.end (), state)
                 == result.contexts.end ())
            result.contexts.push_back (std::move (state));
    };
    for (const auto &[_, context] : node.spot_contexts_by_id)
        include (spot_context_access_t::state (context));
    for (const auto &[_, creation] : node.pending_spot_creations_by_id) {
        include (creation.context.lock ());
        if (creation.completion)
            result.creations.push_back (creation.completion->task ());
    }
    return result;
}
} // namespace

void drain_spot_node_executors (spot_node_builder_state_t &node,
                                std::chrono::steady_clock::time_point deadline)
{
    struct drain_plan_t
    {
        struct context_t
        {
            std::shared_ptr<spot_context_state_t> state;
            std::vector<std::shared_ptr<runtime::serial_execution_queue_t>> retained_queues;
            std::shared_ptr<runtime::serial_execution_queue_t> serial_queue;
            task_t<void> admitted_callbacks;
        };
        std::vector<context_t> contexts;
        std::vector<task_t<void>> creations;
        std::vector<std::shared_ptr<spot_node_builder_state_t::join_delivery_work_t>>
          join_deliveries;
        std::shared_ptr<runtime::offload_executor_t> deadline_executor;
        std::shared_ptr<runtime::offload_executor_t> worker_executor;
        std::stop_source cancellation;
    };
    auto plan = node.lane.run_sync ([&] {
        drain_plan_t result;
        node.stopping.store (true, std::memory_order_release);
        auto execution = snapshot_spot_execution_owned (node);
        result.creations = std::move (execution.creations);
        result.join_deliveries.assign (node.pending_join_delivery_work.begin (),
                                       node.pending_join_delivery_work.end ());
        result.contexts.reserve (execution.contexts.size ());
        for (const auto &state : execution.contexts) {
            result.contexts.push_back (drain_plan_t::context_t{
              state, {}, state->serial_queue, state->admitted_callbacks_terminal ()});
            auto &context_plan = result.contexts.back ();
            if (state->spot_serial_executor) {
                context_plan.retained_queues = state->spot_serial_executor->timer_queues ();
                auto actors = state->spot_serial_executor->actor_queues ();
                context_plan.retained_queues.insert (context_plan.retained_queues.end (),
                                                     std::make_move_iterator (actors.begin ()),
                                                     std::make_move_iterator (actors.end ()));
            }
        }
        result.cancellation = node.worker_cancellation;
        result.deadline_executor = node.deadline_executor;
        result.worker_executor = node.worker_executor;
        return result;
    });

    // Host relocation §14: accepted work retains its execution resources
    // until it settles, including cancellation after the host deadline.
    const auto wait_until_deadline = [deadline] (const task_t<void> &terminal) {
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
          deadline - std::chrono::steady_clock::now ());
        return terminal.result_for (std::max (remaining, std::chrono::milliseconds::zero ()))
          .has_value ();
    };
    const bool deliveries_settled =
      std::ranges::all_of (plan.join_deliveries, [&] (const auto &delivery) {
          const auto terminal = delivery->terminal.task ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
          if (!terminal.await_ready () && node.join_delivery_drain_wait_probe)
              node.join_delivery_drain_wait_probe ();
#endif
          return wait_until_deadline (terminal);
      });
    const bool callbacks_settled =
      deliveries_settled
      && std::ranges::all_of (plan.contexts, wait_until_deadline,
                              &drain_plan_t::context_t::admitted_callbacks);
    if (!callbacks_settled || std::chrono::steady_clock::now () >= deadline) {
        plan.cancellation.request_stop ();
        if (plan.worker_executor)
            plan.worker_executor->request_stop ();
        if (plan.deadline_executor)
            plan.deadline_executor->request_stop ();
        for (const auto &context : plan.contexts) {
            for (const auto &queue : context.retained_queues)
                if (queue)
                    queue->cancel_pending ();
            if (context.serial_queue)
                context.serial_queue->cancel_pending ();
        }
        if (node.monitoring
            && node.monitoring->diagnostics_logger.is_enabled (log_level_t::error)) {
            std::size_t pending_count = 0;
            std::string pending;
            for (const auto &delivery : plan.join_deliveries) {
                if (delivery->terminal.task ().await_ready ())
                    continue;
                if (pending_count++ != 0)
                    pending += ", ";
                pending += "operation_id=" + std::to_string (delivery->operation.first) + ":"
                           + std::to_string (delivery->operation.second)
                           + " waiting=" + delivery->waiting.load (std::memory_order_relaxed);
            }
            if (pending_count != 0)
                monitoring_runtime_t (node.monitoring)
                  .publish_unfinished_join_deliveries (pending_count, std::move (pending));
        }
    }
    // The host owns the shutdown deadline outcome. Join ready can still publish
    // controls until its claim or cancellation settles.
    for (const auto &delivery : plan.join_deliveries)
        (void) detail::task_result_access_t::read (delivery->terminal.task ());
    for (const auto &context : plan.contexts) {
        for (const auto &queue : context.retained_queues)
            if (queue)
                queue->drain ();
        if (context.serial_queue)
            context.serial_queue->drain ();
        detail::task_result_access_t::read (context.admitted_callbacks).value ();
    }
    // The creation caller owns its result. Keep its execution resources until
    // that existing terminal has settled, including cancellation cleanup.
    for (const auto &creation : plan.creations)
        (void) detail::task_result_access_t::read (creation);
    if (plan.deadline_executor)
        plan.deadline_executor->drain ();
    if (plan.worker_executor)
        plan.worker_executor->drain ();

    node.lane.run_sync ([&] {
        for (const auto &context : plan.contexts) {
            context.state->serial_executor.reset ();
            if (context.state->spot_serial_executor)
                context.state->spot_serial_executor->close ();
            context.state->worker_scheduler.reset ();
        }
        node.deadline_executor.reset ();
        node.worker_executor.reset ();
    });
}

void visit_spot_node_dispatch_queues (
  spot_node_builder_state_t &node,
  const std::function<void (runtime::serial_execution_queue_t &)> &visitor)
{
    const auto queues = node.lane.run_sync ([&] {
        std::vector<std::shared_ptr<runtime::serial_execution_queue_t>> result;
        const auto execution = snapshot_spot_execution_owned (node);
        result.reserve (execution.contexts.size ());
        for (const auto &state : execution.contexts)
            if (state->serial_queue)
                result.push_back (state->serial_queue);
        return result;
    });
    for (const auto &queue : queues)
        if (queue)
            visitor (*queue);
}

void report_spot_dispatch_error (const std::shared_ptr<detail::spot_node_builder_state_t> &state,
                                 dispatch_error_surface_t surface,
                                 dispatch_message_kind_t message_kind,
                                 dispatch_error_reason_t reason,
                                 dispatch_error_action_t action,
                                 std::optional<std::string> packet_name,
                                 std::optional<std::string> topic,
                                 std::optional<std::string> spot_id,
                                 std::optional<std::string> actor_id,
                                 std::exception_ptr exception,
                                 std::optional<std::string> correlation_id)
{
    if (!state) {
        return;
    }
    detail::dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
        return message_dispatch_error_event_t{surface,
                                              message_kind,
                                              reason,
                                              action,
                                              std::move (packet_name),
                                              std::nullopt,
                                              std::move (topic),
                                              std::move (spot_id),
                                              std::move (actor_id),
                                              std::nullopt,
                                              std::move (correlation_id),
                                              std::move (exception),
                                              std::nullopt,
                                              std::nullopt};
    });
}

void report_actor_control_terminal (const std::shared_ptr<detail::spot_node_builder_state_t> &node,
                                    const result_t<void> &terminal,
                                    std::optional<std::string> spot_id,
                                    std::optional<std::string> actor_id)
{
    if (terminal)
        return;
    report_spot_dispatch_error (
      node, dispatch_error_surface_t::spot_actor, dispatch_message_kind_t::control,
      detail::dispatch_reason_from_error (detail::failure_kind (terminal)),
      dispatch_error_action_t::drop, std::nullopt, std::nullopt, std::move (spot_id),
      std::move (actor_id), terminal.exception ());
}

void report_spot_dispatch_trace (const std::shared_ptr<detail::spot_node_builder_state_t> &state,
                                 message_flow_outcome_t outcome,
                                 dispatch_error_surface_t surface,
                                 dispatch_message_kind_t message_kind,
                                 std::string_view packet_name,
                                 std::string_view topic,
                                 std::string_view spot_id,
                                 std::string_view actor_id,
                                 std::string_view correlation_id,
                                 std::optional<message_flow_result_t> result,
                                 std::optional<message_flow_reason_t> reason,
                                 std::string_view detail_result,
                                 std::exception_ptr error)
{
    if (!state) {
        return;
    }
    // string_view params + lazy build: callers pass cheap views; std::string is
    // only allocated inside the lambda after the gate passes (zero cost when off).
    if (detail::message_flow_tracer_t (state->dispatch).enabled_for (outcome, result)) {
        detail::message_flow_tracer_t (state->dispatch).trace (outcome, result, [&] {
            auto field = [] (std::string_view value) -> std::optional<std::string> {
                if (value.empty ()) {
                    return std::nullopt;
                }
                return std::string (value);
            };
            auto event = message_flow_event_t{outcome,
                                              surface,
                                              message_kind,
                                              field (packet_name),
                                              std::nullopt,
                                              field (topic),
                                              field (correlation_id),
                                              std::nullopt,
                                              field (spot_id),
                                              field (actor_id),
                                              std::nullopt};
            event.result = result;
            event.reason = reason;
            event.detail_result = field (detail_result);
            event.exception = error;
            return event;
        });
    }
}

void report_actor_dispatch_stage_trace (
  const std::shared_ptr<detail::spot_node_builder_state_t> &state,
  message_flow_outcome_t outcome,
  dispatch_message_kind_t message_kind,
  std::string_view packet_name,
  std::string_view spot_id,
  std::string_view actor_id,
  std::string_view stage,
  std::string_view result)
{
    if (state
        && detail::message_flow_tracer_t (state->dispatch)
             .enabled (message_flow_log_mode_t::detailed)) {
        report_actor_dispatch_stage_trace_lazy (state, outcome, message_kind, packet_name, spot_id,
                                                actor_id, stage,
                                                [&] { return std::string (result); });
    }
}

bool spot_context_state_t::idle_quiescent () const
{
    auto owner = state_lane_owner ();
    if (!owner)
        return false;

    struct snapshot_t
    {
        bool state_quiescent = false;
        std::shared_ptr<runtime::serial_execution_queue_t> queue;
        std::vector<std::shared_ptr<timer_state_t>> timers;
    };
    auto snapshot =
      owner->lane
        .run ([this] {
            return snapshot_t{actor_count == 0 && !relocation_boundary_active
                                && relocation_ready.phase == relocation_ready_phase_t::unregistered
                                && queued_routed_packets.empty (),
                              serial_queue, timers};
        })
        .get ();
    if (!snapshot.state_quiescent || !snapshot.queue)
        return false;
    if (snapshot.queue->pending_count (runtime::serial_work_lane_t::application) != 0
        || snapshot.queue->pending_count (runtime::serial_work_lane_t::lifecycle) != 0) {
        return false;
    }
    for (const auto &timer : snapshot.timers) {
        if (!timer)
            continue;
        std::lock_guard<std::mutex> timer_lock (timer->mutex);
        if (!timer->disposed
            && (timer->running || timer->pending_fire || timer->pending_fire_count != 0)) {
            return false;
        }
    }
    return true;
}

bool spot_context_state_t::admit_core (bool claim,
                                       const instance_spot_retained_message_t *retained_record,
                                       std::string_view actor_request_packet_name) noexcept
{
    // Host relocation §14 waits for the session barrier before closing Spots.
    if ((claim && node
         && (node->stopping.load (std::memory_order_acquire)
             || (node->host_draining ()
                 && actor_request_packet_name
                      != runtime::protocol::session_disconnected_packet_name)))
        || admission_sealed || (closed && claim && !retained_record))
        return false;
    if (claim)
        ++callback_depth;
    return true;
}

bool spot_context_state_t::admit (bool claim,
                                  const instance_spot_retained_message_t *retained_record,
                                  std::string_view actor_request_packet_name)
{
    return state_sync ([this, claim, retained_record, actor_request_packet_name] {
        return admit_core (claim, retained_record, actor_request_packet_name);
    });
}

framework_exception_t spot_context_state_t::target_not_found (std::string message)
{
    return detail::make_framework_origin_exception (framework_error_kind_t::not_found,
                                                    std::move (message));
}

framework_exception_t spot_context_state_t::admission_error () const
{
    return state_sync ([this] {
        // Spot 주소 메시징 §9의 Closing·Draining 분류를 이곳에서 결정합니다.
        // Relocation ingress는 이 분류 전에 native seal의 hold에 보관됩니다.
        // 미확정 idle reservation과 relocation 정리의 기존 오류는 유지합니다.
        if ((node && (node->host_draining () || node->stopping.load (std::memory_order_acquire)))
            || closed == spot_close_reason_t::host_shutdown)
            return detail::make_framework_origin_exception (framework_error_kind_t::shutting_down,
                                                            "SPOT is closed.");
        if (closed == spot_close_reason_t::explicit_close
            || closed == spot_close_reason_t::idle_evicted)
            return target_not_found ("SPOT is closing.");
        return detail::make_framework_origin_exception (framework_error_kind_t::rejected,
                                                        "Spot admission is sealed");
    });
}

task_t<void>
spot_context_state_t::discard_preparation (std::shared_ptr<runtime::host::spot_t> native,
                                           std::function<void ()> release_admitted_work)
{
    struct discard_preparation_t
    {
        static task_t<void>
        run (std::shared_ptr<spot_context_state_t> self,
             std::decay_t<decltype (native)> native,
             std::decay_t<decltype (std::move (release_admitted_work))> release_admitted_work)
        {
            const auto owner = self->state_lane_owner ();
            auto callbacks = owner->lane
                               .run ([self] {
                                   self->closed = spot_close_reason_t::explicit_close;
                                   return self->admitted_callbacks_terminal ();
                               })
                               .get ();
            self->cancel_timers ();
            // Only the operation that owns preparation may release its admission.
            // A borrowed Close keeps the old incarnation's pending messages held.
            if (release_admitted_work)
                release_admitted_work ();
            co_await callbacks;
            // Completion can arrive on the state lane; synchronous teardown
            // remains on the existing infrastructure executor.
            std::exception_ptr teardown_failure;
            struct teardown_preparation_t
            {
                static task_t<void>
                run (decltype (self) self, decltype (owner) owner, decltype (native) native)
                {
                    const auto id_value = std::string (self->spot_id);
                    owner->lane
                      .run ([&] {
                          self->native_spot.reset ();
                          if (const auto found = owner->native_spots_by_id.find (id_value);
                              found != owner->native_spots_by_id.end () && found->second == native)
                              owner->native_spots_by_id.erase (found);
                          const auto context_found = owner->spot_contexts_by_id.find (id_value);
                          const bool owns_context =
                            context_found != owner->spot_contexts_by_id.end ()
                            && spot_context_access_t::state (context_found->second) == self;
                          const auto release_context = [self, owner,
                                                        id_value] (const result_t<void> &) {
                              self->state_sync ([&] {
                                  if (const auto found = owner->spot_contexts_by_id.find (id_value);
                                      found != owner->spot_contexts_by_id.end ()
                                      && spot_context_access_t::state (found->second) == self)
                                      owner->spot_contexts_by_id.erase (found);
                              });
                          };
                          const auto preparation =
                            self->spot_serial_executor
                              ? self->spot_serial_executor->preparation_operation ()
                              : nullptr;
                          if (preparation) {
                              // Preparation cleanup remains in the node's execution snapshot
                              // until its existing lifecycle terminal releases the queue.
                              auto terminal = preparation->lifecycle->terminal ();
                              detail::observe_task_terminal (terminal, release_context);
                          } else {
                              release_context (result_t<void>::success ());
                          }
                          if (owns_context) {
                              if (const auto found = owner->spot_names_by_id.find (id_value);
                                  found != owner->spot_names_by_id.end ()
                                  && found->second == self->spot_name)
                                  owner->spot_names_by_id.erase (found);
                              if (const auto found = owner->spot_ids_by_name.find (self->spot_name);
                                  found != owner->spot_ids_by_name.end ()
                                  && found->second == self->spot_id)
                                  owner->spot_ids_by_name.erase (found);
                          }
                      })
                      .get ();
                    if (native)
                        (void) native->close ();
                    try {
                        self->detach_application_instance (false);
                    }
                    catch (...) {
                        const auto detach_failure = std::current_exception ();
                        report_spot_close_diagnostic (owner, id_value, "preparation_detach_failed",
                                                      detach_failure);
                        throw;
                    }
                    co_return;
                }
            };

            try {
                co_await runtime::run_blocking_step<void> ([self, owner, native] {
                    return teardown_preparation_t::run (self, owner, native);
                });
            }
            catch (...) {
                teardown_failure = std::current_exception ();
            }
            if (teardown_failure)
                std::rethrow_exception (teardown_failure);
            co_return;
        }
    };
    return runtime::run_blocking_step<void> (
      [self = shared_from_this (), native,
       release_admitted_work = std::move (release_admitted_work)] () -> task_t<void> {
          return discard_preparation_t::run (self, native, std::move (release_admitted_work));
      });
}

task_t<void> spot_context_state_t::complete_preparation (bool ready)
{
    const auto coordinator = spot_serial_executor;
    if (!coordinator)
        return task_t<void> (result_t<void>::success ());
    return coordinator->finish_preparation (
      ready
        ? detail::deferred_barrier_t::async_work_t{}
        : [self = shared_from_this (), native = native_spot.lock (), coordinator] (auto complete) {
              auto cleanup = std::make_shared<task_t<void>> (self->discard_preparation (
                native, [coordinator] { coordinator->open_preparation_admission (); }));
              detail::observe_task_terminal (
                *cleanup,
                [cleanup, complete] (const result_t<void> &result) mutable { complete (result); });
          });
}

bool spot_context_state_t::admit_timer_fire (
  const std::shared_ptr<runtime::serial_execution_queue_t> &queue)
{
    return state_sync ([this, &queue] {
        const auto &execution = queue ? queue : serial_queue;
        return channel_runtime && channel_runtime->serializers
               && (!execution
                   || execution->execution_status ()
                        == runtime::serial_execution_queue_t::execution_status_t::allowed)
               && admit_core (true);
    });
}

void spot_context_state_t::enter_callback ()
{
    state_sync ([this] { ++callback_depth; });
}

void spot_context_state_t::leave_callback (std::function<void ()> settle_owner_state) noexcept
{
    struct leave_decision_t
    {
        std::exception_ptr settle_error;
    };
    leave_decision_t decision;
    try {
        decision = state_sync ([this, &settle_owner_state] {
            leave_decision_t current;
            if (callback_depth > 0)
                --callback_depth;
            if (settle_owner_state) {
                try {
                    settle_owner_state ();
                }
                catch (...) {
                    current.settle_error = std::current_exception ();
                }
            }
            settle_admitted_callbacks_core ();
            return current;
        });
    }
    catch (...) {
        return;
    }
    if (decision.settle_error)
        report_spot_dispatch_trace (
          node, message_flow_outcome_t::completed, dispatch_error_surface_t::spot_actor,
          dispatch_message_kind_t::control, "spot_turn_settle", {}, spot_id, {}, {},
          message_flow_result_t::failed, std::nullopt, "failed", decision.settle_error);
}

void spot_context_state_t::request_close (runtime::host::spot_close_begin_t begin,
                                          runtime::host::spot_close_done_t done,
                                          spot_close_reason_t reason,
                                          std::chrono::system_clock::time_point deadline,
                                          std::stop_token cleanup_cancellation)
{
    /* The lifecycle item ends when the Close result is decided. A queue that
     * discards the item before it runs reports ShuttingDown once. */
    struct close_report_t
    {
        explicit close_report_t (runtime::host::spot_close_done_t value) : done (std::move (value))
        {
        }
        ~close_report_t ()
        {
            if (!reported.exchange (true))
                done (result_t<bool>::failure (framework_error_kind_t::shutting_down,
                                               "Spot lifecycle lane closed before Close ran"));
        }
        void operator() (result_t<bool> result)
        {
            if (!reported.exchange (true))
                done (std::move (result));
        }
        runtime::host::spot_close_done_t done;
        std::atomic_bool reported{false};
    };
    auto report = std::make_shared<close_report_t> (std::move (done));
    enum class close_submission_t
    {
        joined,
        detached,
        moving,
        submit
    };
    // A Close registration stays eligible for joins through local detachment.
    const auto submission = state_sync ([this, report, reason] {
        if (is_relocation_out_close_conflict_core (reason))
            return close_submission_t::moving;
        if (merge_into_running_close_core (
              [report] (result_t<bool> result) { (*report) (std::move (result)); }))
            return close_submission_t::joined;
        return node ? close_submission_t::submit : close_submission_t::detached;
    });
    if (submission == close_submission_t::joined)
        return;
    if (submission == close_submission_t::moving) {
        (*report) (detail::result_access_t::failure<bool> (make_relocation_out_close_failure ()));
        return;
    }
    if (submission == close_submission_t::detached) {
        (*report) (result_t<bool>::success (false));
        return;
    }
    auto shared_begin = std::make_shared<runtime::host::spot_close_begin_t> (std::move (begin));
    auto run = [state = shared_from_this (), shared_begin, reason, deadline, cleanup_cancellation,
                report] (std::function<void ()> finished, detail::task_scheduler_t resume,
                         std::shared_ptr<spot_serial_executor_t::preparation_t> operation) {
        state->close_now (
          std::move (*shared_begin),
          [report, finished = std::move (finished)] (result_t<bool> result) {
              (*report) (std::move (result));
              finished ();
          },
          std::move (resume), reason, std::move (operation), deadline, cleanup_cancellation,
          framework_error_kind_t::not_found);
    };
    const auto queue = serial_queue;
    if (!queue) {
        run ([] {}, {}, {});
        return;
    }
    const auto coordinator = ensure_spot_serial_executor ();
    if (!coordinator) {
        (*report) (result_t<bool>::failure (framework_error_kind_t::shutting_down,
                                            "Spot lifecycle coordinator is unavailable"));
        return;
    }
    const auto reserved = queue->reserve_barrier_next ("spot-close");
    if (!reserved) {
        (*report) (result_t<bool>::failure (framework_error_kind_t::shutting_down,
                                            "Spot lifecycle lane is closed"));
        return;
    }
    const auto barrier = reserved.value ();
    // Preparation policy cleanup still uses the node lane after the Close
    // continuation releases its activation and node references.
    auto terminal = barrier->terminal ();
    detail::observe_task_terminal (terminal,
                                   [owner = state_lane_owner ()] (const result_t<void> &) {});
    auto executing = std::make_shared<task_t<void>> (barrier->run ([run, coordinator, barrier] {
        const auto operation = coordinator->begin_preparation (barrier);
        auto completion = std::make_shared<task_completion_source_t<void>> ();
        const auto turn = detail::capture_current_serial_turn ();
        run ([completion] { completion->complete (result_t<void>::success ()); },
             turn ? turn->resume_scheduler () : detail::task_scheduler_t{}, operation);
        return completion->task ();
    }));
    detail::observe_task_terminal (
      *executing, [executing, coordinator, barrier, report] (const result_t<void> &result) {
          if (!result)
              (*report) (detail::propagate_failure<bool> (result, "Spot close preparation failed"));
          const auto operation = coordinator->preparation_operation ();
          if (operation && operation->lifecycle == barrier)
              (void) coordinator->finish_preparation ();
      });
}

runtime::host::spot_close_begin_t spot_context_state_t::local_close_step ()
{
    return [] {
        return task_t<runtime::host::spot_close_commit_t> (
          result_t<runtime::host::spot_close_commit_t>::success (runtime::host::spot_close_commit_t{
            result_t<bool>::success (true),
            [] { return task_t<bool> (result_t<bool>::success (true)); }}));
    };
}

} // namespace detail

} // namespace zlink::framework

namespace zlink::framework::detail
{

bool spot_node_builder_state_t::actor_disposed (const std::string &key) const
{
    const auto found = actor_cleanups.find (key);
    return found != actor_cleanups.end () && found->second.disposal.has_value ();
}

std::shared_ptr<spot_node_builder_state_t::actor_destroy_t>
spot_node_builder_state_t::actor_destroy (const std::string &key, std::uint64_t generation) const
{
    const auto found = destroying_actors.find (key);
    return found != destroying_actors.end () && found->second->generation == generation
             ? found->second
             : nullptr;
}

bool spot_node_builder_state_t::actor_ended (const std::string &key, std::uint64_t generation) const
{
    if (const auto destroy = actor_destroy (key, generation))
        return destroy->accepted.task ().await_ready ();
    const auto cleanup = actor_cleanups.find (key);
    return cleanup != actor_cleanups.end () && cleanup->second.generation == generation
           && cleanup->second.disposal == framework_error_kind_t::not_found;
}

std::optional<framework_error_kind_t>
spot_node_builder_state_t::actor_destroy_rejection (const std::string &key) const
{
    const auto found = destroying_actors.find (key);
    if (found == destroying_actors.end ())
        return std::nullopt;
    return found->second->accepted.task ().await_ready () ? framework_error_kind_t::not_found
                                                          : framework_error_kind_t::unavailable;
}

void spot_serial_executor_t::attach_preparation (const std::shared_ptr<preparation_t> &preparation)
{
    std::atomic_store (&_preparation, preparation);
    preparation->release_aliases =
      [weak_self = weak_from_this (), weak_preparation = std::weak_ptr (preparation),
       previous = std::move (preparation->release_aliases)] (result_t<void> result) mutable {
          try {
              if (auto self = weak_self.lock ()) {
                  auto expected = weak_preparation.lock ();
                  if (std::atomic_compare_exchange_strong (&self->_preparation, &expected,
                                                           std::shared_ptr<preparation_t>{}))
                      self->update_preparation_policy ({});
              }
          }
          catch (...) {
              if (result)
                  result = detail::current_exception_result<void> ();
          }
          return previous ? previous (std::move (result)) : result;
      };
    update_preparation_policy (preparation);
}

std::shared_ptr<spot_serial_executor_t::preparation_t>
spot_serial_executor_t::begin_preparation (std::shared_ptr<detail::deferred_barrier_t> lifecycle)
{
    auto preparation = std::make_shared<preparation_t> ();
    if (!lifecycle) {
        auto reserved = _spot_queue->reserve_barrier_next ("spot-preparation");
        if (!reserved)
            throw *reserved.error ();
        lifecycle = reserved.value ();
        preparation->admission =
          std::make_shared<const preparation_t::admission_t> (preparation_t::closed_t{});
    } else {
        // An existing lifecycle operation has no activation record to admit.
        // Close retains every pending intent until its own terminal.
        preparation->admission =
          std::make_shared<const preparation_t::admission_t> (preparation_t::first_record_t{});
    }
    preparation->lifecycle = std::move (lifecycle);
    try {
        attach_preparation (preparation);
    }
    catch (...) {
        finish_preparation ();
        throw;
    }
    return preparation;
}

void spot_serial_executor_t::admit_preparation_message (std::shared_ptr<const void> message)
{
    auto preparation = std::atomic_load (&_preparation);
    if (!preparation)
        return;
    auto admission = std::atomic_load (&preparation->admission);
    if (!admission || !std::holds_alternative<preparation_t::closed_t> (*admission))
        return;
    if (std::atomic_compare_exchange_strong (&preparation->admission, &admission,
                                             std::make_shared<const preparation_t::admission_t> (
                                               preparation_t::first_record_t{std::move (message)})))
        update_preparation_policy (preparation);
}

void spot_serial_executor_t::close_preparation_admission ()
{
    if (const auto preparation = std::atomic_load (&_preparation)) {
        std::atomic_store (
          &preparation->admission,
          std::make_shared<const preparation_t::admission_t> (preparation_t::closed_t{}));
        update_preparation_policy (preparation);
    }
}

void spot_serial_executor_t::open_preparation_admission ()
{
    if (const auto preparation = std::atomic_load (&_preparation)) {
        std::atomic_store (&preparation->admission,
                           std::shared_ptr<const preparation_t::admission_t>{});
        update_preparation_policy ({});
    }
}

task_t<void>
spot_serial_executor_t::finish_preparation (detail::deferred_barrier_t::async_work_t cleanup)
{
    auto preparation = std::atomic_load (&_preparation);
    if (!preparation)
        return task_t<void> (result_t<void>::success ());
    auto release = std::exchange (preparation->release_aliases, {});
    if (!release)
        return preparation->terminal.task ();
    auto release_admission = [preparation,
                              release = std::move (release)] (result_t<void> result) mutable {
        std::atomic_store (&preparation->admission,
                           std::shared_ptr<const preparation_t::admission_t>{});
        return release (std::move (result));
    };
    const auto publish = [preparation] (const result_t<void> &result) {
        preparation->terminal.complete (result);
    };
    if (!cleanup) {
        const auto activated = preparation->lifecycle->activate_async (
          [self = shared_from_this (), release_admission, publish] (auto complete) mutable {
              const auto result = release_admission (result_t<void>::success ());
              try {
                  complete (result);
              }
              catch (...) {
                  publish (result);
                  throw;
              }
              publish (result);
          });
        if (!activated)
            publish (release_admission (activated));
        return preparation->terminal.task ();
    }

    // A closed queue can settle the lifecycle without ever entering cleanup.
    // Only the side that claims the operation releases its aliases.
    auto claimed = std::make_shared<std::atomic_flag> ();
    auto skipped = [claimed, release_admission, publish] (const result_t<void> &result) mutable {
        if (!claimed->test_and_set ())
            publish (release_admission (result));
    };
    const auto activated = preparation->lifecycle->activate_async (
      [self = shared_from_this (), preparation, cleanup = std::move (cleanup), claimed,
       release_admission, publish] (auto complete) {
          if (claimed->test_and_set ())
              return;
          auto finish = [preparation, release_admission, publish,
                         complete] (result_t<void> result) mutable {
              result = release_admission (std::move (result));
              // discard_preparation registered the context removal first. Observe
              // the same terminal before handing the turn back, even on this lane.
              auto terminal = preparation->lifecycle->terminal ();
              detail::observe_task_terminal (terminal,
                                             [publish, result] (const result_t<void> &ended) {
                                                 publish (result ? ended : result);
                                             });
              complete (result);
          };
          try {
              self->close_preparation_admission ();
              cleanup (finish);
          }
          catch (...) {
              finish (detail::current_exception_result<void> ());
          }
      });
    if (!activated)
        skipped (activated);
    else if (!claimed->test ()) {
        auto terminal = preparation->lifecycle->terminal ();
        detail::observe_task_terminal (terminal, std::move (skipped));
    }
    return preparation->terminal.task ();
}

void spot_serial_executor_t::execution_operation_changed ()
{
    assert_on_lane ();
    if (_spot_queue)
        _spot_queue->execution_operation_changed ();
    for (const auto &[_, executor] : _actor_executors)
        executor->queue ()->execution_operation_changed ();
    for (const auto &[_, queue] : _timer_queues)
        queue->execution_operation_changed ();
}

bool spot_serial_executor_t::execute_spot (std::string name,
                                           queue_t::async_work_t work,
                                           runtime::serial_work_options_t options) const
{
    return _spot_queue
           && _spot_queue->try_post_async (std::move (name), std::move (work), std::move (options));
}

spot_serial_executor_t::actor_executor_ptr_t
spot_serial_executor_t::actor_executor (const std::string &actor_id)
{
    if (!_state_lane || _state_lane->is_on_lane ())
        return actor_executor_on_lane (actor_id);
    if (auto executor = find_actor_executor (actor_id))
        return executor;
    return _state_lane->run_sync_result (
      [this, &actor_id] { return actor_executor_on_lane (actor_id); });
}

spot_serial_executor_t::actor_executor_ptr_t
spot_serial_executor_t::find_actor_executor (const std::string &actor_id) const
{
    const std::shared_lock lock (_actor_executors_mutex);
    const auto found = _actor_executors.find (actor_id);
    return found == _actor_executors.end () ? actor_executor_ptr_t{} : found->second;
}

void spot_serial_executor_t::erase_actor_queue (const std::string &actor_id)
{
    if (!_state_lane || _state_lane->is_on_lane ()) {
        erase_actor_queue_on_lane (actor_id);
        return;
    }
    _state_lane->run ([this, &actor_id] { erase_actor_queue_on_lane (actor_id); }).get ();
}

void spot_serial_executor_t::erase_actor_queue_on_lane (const std::string &actor_id)
{
    assert_on_lane ();
    decltype (_actor_executors)::node_type removed;
    {
        const std::unique_lock lock (_actor_executors_mutex);
        removed = _actor_executors.extract (actor_id);
    }
}

void spot_serial_executor_t::replace_actor_queue (std::string actor_id, queue_ptr_t queue)
{
    if (!_state_lane || _state_lane->is_on_lane ()) {
        replace_actor_queue_on_lane (std::move (actor_id), std::move (queue));
        return;
    }
    _state_lane
      ->run ([this, actor_id = std::move (actor_id), queue = std::move (queue)] () mutable {
          replace_actor_queue_on_lane (std::move (actor_id), std::move (queue));
      })
      .get ();
}

void spot_serial_executor_t::cancel_timers ()
{
    const auto take_queues = [this] { return std::exchange (_timer_queues, {}); };
    const auto queues = !_state_lane || _state_lane->is_on_lane ()
                          ? take_queues ()
                          : _state_lane->run (take_queues).get ();
    for (const auto &[_, queue] : queues)
        if (queue)
            queue->cancel_pending ();
}

bool spot_serial_executor_t::execute_actor (const std::string &actor_id,
                                            std::string name,
                                            queue_t::async_work_t work,
                                            runtime::serial_work_options_t options,
                                            bool current_turn,
                                            std::function<void ()> rejected)
{
    const auto executor = current_turn ? actor_executor_ptr_t{} : find_actor_executor (actor_id);
    return execute_actor (executor, std::move (name), std::move (work), std::move (options),
                          current_turn, std::move (rejected));
}

bool spot_serial_executor_t::execute_actor (const actor_executor_ptr_t &executor,
                                            std::string name,
                                            queue_t::async_work_t work,
                                            runtime::serial_work_options_t options,
                                            bool current_turn,
                                            std::function<void ()> rejected)
{
    if (current_turn && _spot_queue) {
        options.transfer_owner_reservation = {};
        work ([] (std::function<void ()> finish) {
            if (finish)
                finish ();
        });
        return true;
    }
    if (!executor)
        return false;
    if (!uses_spot_execution_gate ())
        return executor->execute_actor (std::move (name), std::move (work), std::move (options));
    return executor->execute_actor (
      std::move (name),
      [gate = _spot_queue, work = std::move (work),
       rejected = std::move (rejected)] (auto complete) mutable {
          if (!gate || gate->closed ()) {
              if (rejected)
                  rejected ();
              complete ([] {});
              return;
          }
          work (std::move (complete));
      },
      std::move (options));
}

void spot_serial_executor_t::execute_actor_lifecycle (
  const actor_executor_ptr_t &executor,
  std::string name,
  queue_t::async_work_t work,
  std::function<void (const result_t<void> &)> rejected)
{
    const auto refuse = [rejected] (const queue_ptr_t &queue) {
        rejected (queue ? queue->refusal ()
                        : result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                   "serial execution queue is unavailable"));
    };
    runtime::serial_work_options_t options;
    options.lane = runtime::serial_work_lane_t::lifecycle;
    options.holds_application_while_waiting = true;
    options.completion = [rejected] (result_t<void> result) {
        if (!result)
            rejected (result);
    };
    const auto gate = uses_spot_execution_gate () ? _spot_queue : queue_ptr_t{};
    auto callback_name = name;
    const auto posted = execute_actor (
      executor, std::move (name),
      [gate, name = std::move (callback_name), work = std::move (work), rejected,
       refuse] (auto actor_complete) mutable {
          if (!gate) {
              work (std::move (actor_complete));
              return;
          }
          runtime::serial_work_options_t callback_options;
          callback_options.lane = runtime::serial_work_lane_t::lifecycle;
          callback_options.holds_application_while_waiting = true;
          callback_options.completion = [actor_complete, rejected] (result_t<void> result) {
              if (!result) {
                  rejected (result);
                  actor_complete ([] {});
              }
          };
          const auto submitted = [&] () -> result_t<void> {
              try {
                  if (gate->try_post_async (
                        std::move (name),
                        [work = std::move (work), actor_complete] (auto spot_complete) mutable {
                            work ([spot_complete, actor_complete] (std::function<void ()> finish) {
                                spot_complete ([finish = std::move (finish), actor_complete] {
                                    if (finish)
                                        finish ();
                                    actor_complete ([] {});
                                });
                            });
                        },
                        std::move (callback_options)))
                      return result_t<void>::success ();
              }
              catch (...) {
                  return detail::current_exception_result<void> ();
              }
              return gate->refusal ();
          }();
          if (!submitted) {
              rejected (submitted);
              actor_complete ([] {});
          }
      },
      std::move (options), false, [refuse, gate] { refuse (gate); });
    if (!posted)
        refuse (executor ? executor->queue () : nullptr);
}

result_t<spot_serial_executor_t::actor_queue_submission_t>
spot_serial_executor_t::execute_actor_cancellable (const std::string &actor_id,
                                                   std::string name,
                                                   queue_t::async_work_t work,
                                                   std::function<void ()> cancel,
                                                   runtime::serial_work_options_t options)
{
    const auto executor = find_actor_executor (actor_id);
    if (!executor)
        return result_t<actor_queue_submission_t>::failure (framework_error_kind_t::shutting_down,
                                                            "Actor handoff queue is unavailable");
    if (uses_spot_execution_gate ()) {
        work = [gate = _spot_queue, work = std::move (work)] (auto complete) mutable {
            // Replay is infrastructure that can deliver new Spot records. Its Actor
            // claim stays active, while those records need the shared Spot gate.
            if (auto turn = detail::capture_current_serial_turn ();
                turn && turn->belongs_to (gate.get ()))
                (void) turn->release ();
            work (std::move (complete));
        };
    }
    const auto submitted = executor->execute_actor (std::move (name), std::move (work),
                                                    std::move (cancel), std::move (options));
    if (!submitted)
        return result_t<actor_queue_submission_t>::failure (detail::failure_kind (submitted),
                                                            submitted.error () != nullptr
                                                              ? submitted.error ()->what ()
                                                              : "Actor handoff queue is closed");
    return result_t<actor_queue_submission_t>::success (
      actor_queue_submission_t{executor->queue (), submitted.value ()});
}

bool spot_serial_executor_t::execute_timer (const std::string &timer_name,
                                            std::string name,
                                            queue_t::async_work_t work,
                                            runtime::serial_work_options_t options)
{
    if (uses_spot_execution_gate ()) {
        options.transfer_owner_reservation = {};
        return _spot_queue
               && _spot_queue->try_post_async (std::move (name), std::move (work),
                                               std::move (options));
    }
    const auto queue = timer_queue (timer_name);
    return queue && queue->try_post_async (std::move (name), std::move (work), std::move (options));
}

void spot_serial_executor_t::close (std::vector<task_t<void>> *completions,
                                    queue_t::execution_status_t status)
{
    std::vector<queue_ptr_t> queues;
    if (!_state_lane || _state_lane->is_on_lane ())
        queues = close_on_lane ();
    else
        queues = _state_lane->run ([this] { return close_on_lane (); }).get ();
    for (const auto &queue : queues) {
        if (!queue)
            continue;
        if (completions)
            completions->push_back (queue->cancel_pending_async (status));
        else
            queue->cancel_pending (status);
    }
}

spot_serial_executor_t::queue_t::application_start_policy_t
spot_serial_executor_t::preparation_policy (const std::shared_ptr<preparation_t> &preparation)
{
    if (!preparation || !std::atomic_load (&preparation->admission))
        return {};
    return [weak_preparation =
              std::weak_ptr (preparation)] (const std::shared_ptr<const void> &message) noexcept {
        const auto preparation = weak_preparation.lock ();
        const auto admission = preparation ? std::atomic_load (&preparation->admission) : nullptr;
        if (!admission)
            return true;
        const auto first = std::get_if<preparation_t::first_record_t> (admission.get ());
        return first && first->message && first->message == message;
    };
}

void spot_serial_executor_t::update_preparation_policy (std::shared_ptr<preparation_t> preparation)
{
    _spot_queue->set_application_start_policy (preparation_policy (preparation));
    auto update = [self = shared_from_this (), preparation = std::move (preparation)] {
        for (const auto &[_, executor] : self->_actor_executors)
            executor->queue ()->set_application_start_policy (preparation_policy (preparation));
        for (const auto &[_, queue] : self->_timer_queues)
            queue->set_application_start_policy (preparation_policy (preparation));
    };
    if (!_state_lane || _state_lane->is_on_lane ())
        update ();
    else if (!_state_lane->try_post (std::move (update)))
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "Spot preparation owner lane is unavailable");
}

spot_serial_executor_t::actor_executor_ptr_t
spot_serial_executor_t::actor_executor_on_lane (const std::string &actor_id)
{
    assert_on_lane ();
    if (auto executor = find_actor_executor (actor_id))
        return executor;
    return _worker_executor ? replace_actor_queue_on_lane (actor_id, {}) : nullptr;
}

void spot_serial_executor_t::collect_callback_queues (
  const std::string &owner, std::vector<std::pair<std::string, queue_ptr_t>> &queues) const
{
    assert_on_lane ();
    const std::shared_lock lock (_actor_executors_mutex);
    for (const auto &[id, executor] : _actor_executors)
        queues.emplace_back (owner + " actor=" + id, executor->queue ());
    for (const auto &[name, queue] : _timer_queues)
        queues.emplace_back (owner + " timer=" + name, queue);
}

std::vector<spot_serial_executor_t::queue_ptr_t> spot_serial_executor_t::actor_queues () const
{
    const std::shared_lock lock (_actor_executors_mutex);
    std::vector<queue_ptr_t> queues;
    queues.reserve (_actor_executors.size ());
    for (const auto &[_, executor] : _actor_executors)
        queues.push_back (executor->queue ());
    return queues;
}

spot_serial_executor_t::actor_executor_ptr_t
spot_serial_executor_t::replace_actor_queue_on_lane (std::string actor_id, queue_ptr_t queue)
{
    assert_on_lane ();
    auto executor =
      std::make_shared<actor_executor_t> (_worker_executor, std::move (queue), _spot_queue);
    if (auto admission = _new_actor_admission ? _new_actor_admission () : _execution_admission)
        executor->queue ()->set_execution_policy (std::move (admission));
    executor->queue ()->set_application_start_policy (
      preparation_policy (std::atomic_load (&_preparation)));
    actor_executor_ptr_t previous;
    {
        const std::unique_lock lock (_actor_executors_mutex);
        auto &slot = _actor_executors[std::move (actor_id)];
        previous = std::exchange (slot, executor);
    }
    return executor;
}

spot_serial_executor_t::queue_ptr_t
spot_serial_executor_t::timer_queue_on_lane (const std::string &timer_name)
{
    assert_on_lane ();
    auto &queue = _timer_queues[timer_name];
    if (!queue && _worker_executor) {
        queue = std::make_shared<queue_t> (
          *_worker_executor, runtime::serial_execution_queue_options_t{},
          queue_t::error_handler_t{}, runtime::serial_lane_policy_t::actor_delivery ());
        queue->set_application_start_policy (preparation_policy (std::atomic_load (&_preparation)));
        if (_execution_admission)
            queue->set_execution_policy (
              [spot = _spot_queue] (const queue_t &) { return spot->execution_status (); });
    }
    return queue;
}

std::vector<spot_serial_executor_t::queue_ptr_t>
spot_serial_executor_t::timer_queues_on_lane () const
{
    assert_on_lane ();
    std::vector<queue_ptr_t> result;
    result.reserve (_timer_queues.size ());
    for (const auto &[_, queue] : _timer_queues)
        result.push_back (queue);
    return result;
}

std::vector<spot_serial_executor_t::queue_ptr_t> spot_serial_executor_t::close_on_lane ()
{
    assert_on_lane ();
    std::vector<queue_ptr_t> queues;
    queues.reserve (1 + _actor_executors.size () + _timer_queues.size ());
    decltype (_actor_executors) actors;
    {
        const std::unique_lock lock (_actor_executors_mutex);
        actors.swap (_actor_executors);
    }
    if (_spot_queue)
        queues.push_back (_spot_queue);
    for (const auto &[_, executor] : actors)
        queues.push_back (executor->queue ());
    for (const auto &[_, queue] : _timer_queues)
        queues.push_back (queue);
    _timer_queues.clear ();
    return queues;
}

task_t<void> spot_context_state_t::admitted_callbacks_terminal ()
{
    return state_sync ([this] {
        if (!admitted_callback_terminal)
            admitted_callback_terminal = std::make_shared<task_completion_source_t<void>> ();
        const auto terminal = admitted_callback_terminal;
        settle_admitted_callbacks_core ();
        return terminal->task ();
    });
}

void spot_context_state_t::detach_application_instance (
  bool notify_closing,
  spot_close_reason_t close_reason,
  std::chrono::system_clock::time_point deadline,
  std::stop_token cleanup_cancellation)
{
    auto lifetime_guard = shared_from_this ();
    state_sync ([this, close_reason] {
        admission_sealed = true;
        if (serial_queue)
            serial_queue->invalidate_execution_ready ();
        closed = close_reason;
    });

    auto owner = state_lane_owner ();
    if (!owner) {
        // Compatibility for an already-detached test/context. Production
        // contexts retain lane_owner from activation until destruction.
        auto instance = std::move (spot_instance);
        std::exception_ptr callback_error;
        if (notify_closing && lifecycle.on_closing && instance) {
            try {
                invoke_spot_closing (lifecycle.on_closing, instance.get (),
                                     spot_closing_context_t{close_reason, deadline},
                                     cleanup_cancellation)
                  .result ()
                  .value ();
            }
            catch (...) {
                callback_error = std::current_exception ();
            }
        }
        cancel_timers ();
        timer_handler_instances.clear ();
        instance.reset ();
        if (activation_scope) {
            activation_scope->close ();
            activation_scope.reset ();
        }
        node.reset ();
        channel_runtime.reset ();
        if (callback_error)
            std::rethrow_exception (callback_error);
        return;
    }

    const auto reservation =
      owner->lane
        .run ([this, &owner] {
            if (close_reservation != 0)
                return std::make_pair (close_reservation, false);
            return std::make_pair (reserve_close_core (*owner, close_reservation_kind_t::teardown),
                                   true);
        })
        .get ();
    std::exception_ptr detach_error;
    try {
        detach_application_instance_reserved (owner, reservation.first, notify_closing,
                                              close_reason, deadline, cleanup_cancellation);
    }
    catch (...) {
        detach_error = std::current_exception ();
    }
    if (reservation.second) {
        // A Close that merged into this teardown finds no incarnation left.
        auto merged = owner->lane
                        .run ([this, token = reservation.first] {
                            clear_close_reservation_core (token);
                            return std::exchange (merged_close_results, {});
                        })
                        .get ();
        for (auto &waiter : merged)
            waiter (result_t<bool>::success (false));
    }
    if (detach_error)
        std::rethrow_exception (detach_error);
}

std::shared_ptr<spot_serial_executor_t> spot_context_state_t::ensure_spot_serial_executor ()
{
    if (spot_serial_executor)
        return spot_serial_executor;
    auto owner = lane_owner.lock ();
    if (!owner)
        owner = node;
    const auto worker_executor = serial_executor ? serial_executor
                                 : owner         ? owner->worker_executor
                                                 : nullptr;
    if (!owner || !worker_executor)
        return spot_serial_executor;
    if (!owner->lane.is_on_lane ())
        return owner->lane
          .run ([this, owner] { return ensure_spot_serial_executor_on_lane (owner->lane); })
          .get ();
    return ensure_spot_serial_executor_on_lane (owner->lane);
}

std::pair<spot_serial_executor_t::queue_t::execution_admission_t,
          std::function<spot_serial_executor_t::queue_t::execution_admission_t ()>>
spot_execution_admission (const spot_node_builder_state_t *node, bool entry_spot)
{
    if (!node || !node->location_lifecycle)
        return {};
    const auto &runtime = node->location_lifecycle->execution_runtime ();
    // The Entry Spot lives as long as the host, so a discard does not end it.
    return {entry_spot ? runtime.host_execution_policy () : runtime.execution_policy (),
            runtime.execution_policy_factory ()};
}

std::shared_ptr<spot_serial_executor_t>
spot_context_state_t::ensure_spot_serial_executor_on_lane (runtime::state_lane_t &state_lane)
{
    assert (state_lane.is_on_lane ());
    if (spot_serial_executor)
        return spot_serial_executor;
    const auto lane_owner_state = lane_owner.lock ();
    const auto owner = lane_owner_state ? lane_owner_state : node;
    const auto worker_executor = serial_executor ? serial_executor
                                 : owner         ? owner->worker_executor
                                                 : nullptr;
    if (!worker_executor)
        return {};
    const auto policy = is_entry_spot () ? runtime::serial_lane_policy_t::entry_spot ()
                        : execution_mode == user_spot_execution_mode_t::spot_wide
                          ? runtime::serial_lane_policy_t::spot_wide ()
                          : runtime::serial_lane_policy_t::per_actor_spot ();
    auto [admission, new_actor_admission] =
      spot_execution_admission (owner.get (), is_entry_spot ());
    spot_serial_executor = std::make_shared<spot_serial_executor_t> (
      worker_executor, state_lane, policy, serial_queue, std::move (admission),
      std::move (new_actor_admission));
    serial_queue = spot_serial_executor->spot_queue ();
    return spot_serial_executor;
}

bool spot_context_state_t::accepts_route_fence (
  const runtime::protocol::spot_route_fence_t &target,
  const std::optional<location_owner_token_t> &owner_token) const noexcept
{
    return target.spot_id == spot_id
           && target.authority_owner_generation == authority_owner_generation && owner_token
           && owner_token->lease_generation == target.owner_lease_generation;
}

std::uint64_t spot_context_state_t::begin_idle_close_reservation ()
{
    auto owner = state_lane_owner ();
    if (!owner)
        return 0;
    return state_sync ([this, &owner] {
        if (node.get () != owner.get () || closed || actor_count != 0
            || !lifecycle_domain.allows_idle_eviction ()) {
            return std::uint64_t{0};
        }
        if (close_reservation != 0)
            return close_reservation_kind == close_reservation_kind_t::idle ? close_reservation
                                                                            : std::uint64_t{0};
        return reserve_close_core (*owner, close_reservation_kind_t::idle);
    });
}

void spot_context_state_t::cancel_idle_close_reservation (std::uint64_t token) noexcept
{
    try {
        if (auto owner = state_lane_owner ()) {
            const auto decision = state_sync ([this, token] {
                if (!closed && close_reservation == token
                    && close_reservation_kind == close_reservation_kind_t::idle) {
                    clear_close_reservation_core (token);
                    admission_sealed = false;
                    return std::exchange (closing_decision, nullptr);
                }
                return std::shared_ptr<task_completion_source_t<bool>>{};
            });
            if (decision)
                decision->complete (result_t<bool>::success (false));
        }
    }
    catch (...) {
    }
}

bool spot_context_state_t::idle_close_ready (std::uint64_t reservation)
{
    auto owner = state_lane_owner ();
    if (!owner)
        return false;
    const auto sealed = state_sync ([this, &owner, reservation] {
        if (!reservation || close_reservation != reservation
            || close_reservation_kind != close_reservation_kind_t::idle
            || node.get () != owner.get () || closed || actor_count != 0
            || !lifecycle_domain.allows_idle_eviction () || callback_depth != 0 || !admission_sealed
            || (worker_scheduler && worker_scheduler->has_running ())
            || !idle_age_allows_close_core (*owner))
            return false;
        begin_closing_decision_core ();
        return true;
    });
    return sealed && idle_quiescent ();
}

void spot_context_state_t::commit_idle_close (std::uint64_t reservation)
{
    auto owner = state_lane_owner ();
    if (!owner)
        return;
    const auto decision = state_sync ([this, reservation] {
        if (close_reservation != reservation
            || close_reservation_kind != close_reservation_kind_t::idle || closed)
            return std::shared_ptr<task_completion_source_t<bool>>{};
        closed = spot_close_reason_t::idle_evicted;
        return closing_decision;
    });
    if (!decision)
        return;
    decision->complete (result_t<bool>::success (true));
    close_application_then_release_location (owner, spot_close_reason_t::idle_evicted, reservation);
}

std::uint64_t spot_context_state_t::reserve_close_core (spot_node_builder_state_t &owner,
                                                        close_reservation_kind_t kind)
{
    auto token = next_close_reservation++;
    if (token == 0) {
        token = next_close_reservation++;
    }
    if (next_close_reservation == 0)
        next_close_reservation = 1;
    if (serial_queue)
        serial_queue->invalidate_execution_ready ();
    close_reservation = token;
    close_reservation_kind = kind;
    if (kind == close_reservation_kind_t::relocation_out)
        relocated_out = true;
    const auto found = owner.spot_contexts_by_id.find (std::string (spot_id));
    close_registered_context =
      found == owner.spot_contexts_by_id.end () ? nullptr : std::addressof (found->second);
    return token;
}

void spot_context_state_t::clear_close_reservation_core (std::uint64_t token) noexcept
{
    if (token == 0 || close_reservation != token)
        return;
    close_reservation = 0;
    close_reservation_kind = close_reservation_kind_t::none;
    close_registered_context = nullptr;
}

bool spot_context_state_t::idle_age_allows_close_core (const spot_node_builder_state_t &owner) const
{
    const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds> (
                          std::chrono::steady_clock::now ().time_since_epoch ())
                          .count ();
    const auto timeout_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds> (owner.instance_spot_idle_timeout)
        .count ();
    const auto last_ns = last_application_work_completed_ns.load (std::memory_order_relaxed);
    return last_ns > 0 && now_ns >= last_ns && now_ns - last_ns >= timeout_ns;
}

void spot_context_state_t::detach_application_instance_reserved (
  const std::shared_ptr<spot_node_builder_state_t> &owner,
  std::uint64_t token,
  bool notify_closing,
  spot_close_reason_t close_reason,
  std::chrono::system_clock::time_point deadline,
  std::stop_token cleanup_cancellation)
{
    auto work =
      owner->lane
        .run ([this, &owner, token] {
            if (close_reservation != token || node.get () != owner.get ())
                return application_detach_work_t{};
            return application_detach_work_t{std::move (spot_instance), lifecycle.on_closing};
        })
        .get ();

    std::exception_ptr callback_error;
    if ((notify_closing && work.on_closing && work.instance)
        || (worker_scheduler && worker_scheduler->has_running ())) {
        try {
            invoke_spot_closing (notify_closing ? work.on_closing : decltype (work.on_closing){},
                                 notify_closing ? work.instance.get () : nullptr,
                                 spot_closing_context_t{close_reason, deadline},
                                 cleanup_cancellation)
              .result ()
              .value ();
        }
        catch (...) {
            callback_error = std::current_exception ();
        }
    }

    // The reservation transfers the closed activation's teardown resources
    // to this coordinator. Timer/native callbacks remain outside state turns.
    cancel_timers ();
    auto scope = owner->lane
                   .run ([this, token] {
                       if (close_reservation != token)
                           return std::shared_ptr<service_scope_t>{};
                       timer_handler_instances.clear ();
                       return activation_scope;
                   })
                   .get ();
    work.instance.reset ();
    if (scope)
        scope->close ();
    owner->lane
      .run ([this, &owner, token, &scope] {
          if (close_reservation != token)
              return;
          if (activation_scope == scope)
              activation_scope.reset ();
          if (node.get () == owner.get ())
              node.reset ();
          channel_runtime.reset ();
      })
      .get ();

    if (callback_error)
        std::rethrow_exception (callback_error);
}

void spot_context_state_t::close_application_then_release_location (
  const std::shared_ptr<spot_node_builder_state_t> &owner,
  spot_close_reason_t reason,
  std::uint64_t token,
  std::chrono::system_clock::time_point deadline,
  std::stop_token cleanup_cancellation)
{
    std::exception_ptr closing_error;
    try {
        // The location remains published until OnClosing has completed, so
        // another node cannot create a competing incarnation while the
        // application is still preserving its final state.
        detach_application_instance_reserved (owner, token, true, reason, deadline,
                                              cleanup_cancellation);
    }
    catch (...) {
        closing_error = std::current_exception ();
    }
    const auto rid = std::string (spot_id);
    // An OnClosing failure is a diagnostic; cleanup continues and the Close
    // result does not change (Spot address messaging §7 step 3).
    if (closing_error)
        report_spot_close_diagnostic (owner, rid, "on_closing_failed", closing_error);

    auto *location_lifecycle =
      owner->lane
        .run ([this, &owner, token] {
            return close_reservation == token ? owner->location_lifecycle : nullptr;
        })
        .get ();
    try {
        if (location_lifecycle && !discarded_membership) {
            (void) location_lifecycle->release_spot (spot_location_key_t{rid});
        }
    }
    catch (...) {
        if (reason != spot_close_reason_t::explicit_close)
            owner->lane.run ([this, token] { clear_close_reservation_core (token); }).get ();
        throw;
    }

    owner->lane
      .run ([this, &owner, &rid, token, reason] {
          if (close_reservation != token)
              return;
          if (discarded_membership) {
              clear_close_reservation_core (token);
              return;
          }
          const auto context = owner->spot_contexts_by_id.find (rid);
          const auto exact_context =
            context != owner->spot_contexts_by_id.end ()
            && std::addressof (context->second) == close_registered_context;
          if (exact_context) {
              if (reason != spot_close_reason_t::explicit_close)
                  owner->spot_contexts_by_id.erase (context);
              owner->spot_names_by_id.erase (rid);
              owner->native_spots_by_id.erase (rid);
              for (auto iterator = owner->spot_ids_by_name.begin ();
                   iterator != owner->spot_ids_by_name.end (); ++iterator) {
                  if (iterator->second == rid) {
                      owner->spot_ids_by_name.erase (iterator);
                      break;
                  }
              }
          }
          // Explicit Close keeps its reservation through the authority release.
          // Its settlement clears the reservation and takes merged completions.
          if (reason != spot_close_reason_t::explicit_close)
              clear_close_reservation_core (token);
      })
      .get ();
}

bool retire_lost_entry_queue (spot_context_state_t &context, const std::string &key)
{
    if (!context.is_entry_spot () || !context.spot_serial_executor)
        return false;
    const auto old = context.spot_serial_executor->find_actor_executor (key);
    if (!old
        || old->queue ()->execution_status ()
             != runtime::serial_execution_queue_t::execution_status_t::ownership_lost)
        return false;
    context.spot_serial_executor->erase_actor_queue (key);
    return true;
}

task_t<void> spot_node_runtime_t::track_reserved_actor (actor_ref_t actor)
{
    auto state = _state;
    return state->lane.run_task ([state, actor = std::move (actor)] {
        const auto key = actor_key (actor);
        // Entry survives a claim and can retain a FIFO after its Actor has moved (§5.1).
        const auto entry = state->snapshot.entry_spot_name
                             ? state->spot_ids_by_name.find (*state->snapshot.entry_spot_name)
                             : state->spot_ids_by_name.end ();
        const auto context = entry != state->spot_ids_by_name.end ()
                               ? spot_node_runtime_t (state).find_context_core (entry->second)
                               : std::nullopt;
        if (context && retire_lost_entry_queue (*context->_state, key)) {
            const auto previous = state->actor_generations.find (key);
            const auto location = state->actor_spot_ids.find (key);
            if (previous != state->actor_generations.end ()
                && previous->second < actor.object_generation ()
                && location != state->actor_spot_ids.end () && location->second == entry->second) {
                const auto type = std::string (actor_ref_access_t::actor_type (actor));
                const auto id = std::string (actor.actor_id ().value ());
                const auto retired =
                  actor_ref_access_t::make (context->_state->node_rid, type, id, previous->second,
                                            context->_state->mesh_name);
                spot_node_runtime_t (state).erase_local_actor_on_lane (
                  retired, framework_error_kind_t::unavailable);
                state->actor_types_by_id.insert_or_assign (id, type);
                state->mesh_runtime_owned_native_actor_ids.insert (id);
            }
        }
        // A failed creation can be discarded before Entry Spot membership is published.
        record_actor_generation_unlocked (*state, key, actor.object_generation ());
        state->actor_cleanups.erase (key);
        state->core_actor_membership_epochs.try_emplace (std::string (actor.actor_id ().value ()),
                                                         1);
    });
}

void spot_node_builder_state_t::set_actor_instance (const std::string &key,
                                                    const actor_ref_t &actor,
                                                    std::shared_ptr<void> instance)
{
    assert (lane.is_on_lane ());
    assert (instance);

    // A re-registered Actor never leaves an older address in the index.
    erase_actor_instance (key);
    auto type = std::string (actor_ref_access_t::actor_type (actor));
    auto id = std::string (actor.actor_id ().value ());
    // Internal Actor packets may carry only the id. Publish the type with the
    // instance so the first bind can resolve before the Store snapshot arrives.
    actor_types_by_id.insert_or_assign (id, type);
    actor_creation_sequences.insert_or_assign (key, runtime::next_local_object_sequence ());
    actor_instance_index.insert_or_assign (instance.get (),
                                           std::pair{std::move (type), std::move (id)});
    actor_instances.emplace (key, std::move (instance));
}

void spot_node_builder_state_t::erase_actor_instance (const std::string &key)
{
    assert (lane.is_on_lane ());
    actor_creation_sequences.erase (key);
    const auto slot = actor_instances.find (key);
    if (slot == actor_instances.end ())
        return;
    actor_instance_index.erase (slot->second.get ());
    actor_instances.erase (slot);
}

std::shared_ptr<void> spot_node_runtime_t::install_actor_instance (const actor_ref_t &actor_ref,
                                                                   const std::string &key,
                                                                   std::shared_ptr<void> instance,
                                                                   bool refuse_destroyed) const
{
    return _state->lane
      .run ([&] {
          if (refuse_destroyed) {
              const auto generation = _state->actor_generations.find (key);
              if (_state->actor_disposed (key)
                  || (generation != _state->actor_generations.end ()
                      && generation->second != actor_ref.object_generation ()))
                  return std::shared_ptr<void>{};
          }
          const auto slot = _state->actor_instances.find (key);
          // A concurrent creator that won the race keeps its instance.
          if (slot != _state->actor_instances.end () && slot->second)
              return slot->second;
          _state->set_actor_instance (key, actor_ref, instance);
          return instance;
      })
      .get ();
}

} // namespace zlink::framework::detail

namespace zlink::framework::detail
{

spot_serial_executor_t::spot_serial_executor_t (
  std::shared_ptr<runtime::offload_executor_t> worker_executor,
  runtime::state_lane_t &state_lane,
  runtime::serial_lane_policy_t spot_policy,
  queue_ptr_t spot_queue,
  queue_t::execution_admission_t execution_admission,
  std::function<queue_t::execution_admission_t ()> new_actor_admission) :
    _worker_executor (std::move (worker_executor)),
    _state_lane (&state_lane),
    _spot_policy (std::move (spot_policy)),
    _execution_admission (std::move (execution_admission)),
    _new_actor_admission (std::move (new_actor_admission))
{
    _spot_queue = std::move (spot_queue);
    if (!_spot_queue && _worker_executor) {
        _spot_queue =
          std::make_shared<queue_t> (_worker_executor, runtime::serial_execution_queue_options_t{},
                                     queue_t::error_handler_t{}, _spot_policy);
    }
    if (_spot_queue && _execution_admission)
        _spot_queue->set_execution_policy (_execution_admission);
}

} // namespace zlink::framework::detail

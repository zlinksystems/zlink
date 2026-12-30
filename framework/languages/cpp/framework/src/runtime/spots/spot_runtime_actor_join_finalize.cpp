/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_internal.hpp"
#include "runtime/messaging/application_failure.hpp"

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
// The terminal crosses the delivery fence and becomes the commit reply.
std::string commit_failure_message (const framework_exception_t &error)
{
    return std::string (runtime::messaging::remote_failure_message (error));
}

template <typename T> std::string commit_failure_message (const result_t<T> &result)
{
    if (result)
        return {};
    if (const auto *error = result.error ())
        return commit_failure_message (*error);
    return std::string (runtime::messaging::remote_application_failure_message);
}

class remote_actor_commit_turn_state_t
{
  public:
    enum class phase_t
    {
        queued,
        active,
        committing,
        terminal
    };

    struct outcome_t
    {
        bool success = false;
        framework_error_kind_t error_kind = framework_error_kind_t::internal_failure;
        std::string error;
    };

    bool begin_active ()
    {
        std::lock_guard lock (_mutex);
        if (_phase == phase_t::terminal)
            return false;
        _phase = phase_t::active;
        return true;
    }

    bool try_begin_commit (std::chrono::steady_clock::time_point deadline)
    {
        std::lock_guard lock (_mutex);
        if (_phase == phase_t::terminal || _stop_requested)
            return false;
        if (std::chrono::steady_clock::now () >= deadline) {
            _cancel_kind = framework_error_kind_t::deadline_exceeded;
            return false;
        }
        _phase = phase_t::committing;
        return true;
    }

    void track_submission (const std::shared_ptr<runtime::serial_execution_queue_t> &queue,
                           runtime::serial_submission_id_t id)
    {
        bool stopped;
        {
            std::lock_guard lock (_mutex);
            _queue = queue;
            _submission = id;
            stopped = _stop_requested;
        }
        if (stopped)
            (void) queue->cancel_submission (id);
    }

    void request_stop (framework_error_kind_t kind = framework_error_kind_t::shutting_down)
    {
        std::function<void (outcome_t)> terminal;
        std::shared_ptr<runtime::serial_execution_queue_t> queue;
        runtime::serial_submission_id_t submission = 0;
        outcome_t outcome;
        {
            std::lock_guard lock (_mutex);
            if (_phase == phase_t::committing || _phase == phase_t::terminal || _stop_requested)
                return;
            _stop_requested = true;
            _cancel_kind = kind;
            if (kind == framework_error_kind_t::deadline_exceeded) {
                queue = _queue.lock ();
                submission = _submission;
            }
            if (_phase == phase_t::queued) {
                _phase = phase_t::terminal;
                outcome = cancel_outcome_unlocked ();
                terminal = std::move (_terminal);
            }
        }
        if (queue)
            (void) queue->cancel_submission (submission);
        if (terminal)
            terminal (std::move (outcome));
    }

    void settle (outcome_t value)
    {
        std::function<void (outcome_t)> terminal;
        outcome_t outcome;
        {
            std::lock_guard lock (_mutex);
            if (_phase == phase_t::terminal)
                return;
            _phase = phase_t::terminal;
            _outcome = std::move (value);
            outcome = _outcome;
            terminal = std::move (_terminal);
        }
        if (terminal)
            terminal (std::move (outcome));
    }

    void on_terminal (std::function<void (outcome_t)> terminal)
    {
        outcome_t outcome;
        bool invoke = false;
        {
            std::lock_guard lock (_mutex);
            if (_phase == phase_t::terminal) {
                outcome = _outcome;
                invoke = true;
            } else {
                _terminal = std::move (terminal);
            }
        }
        if (invoke && terminal)
            terminal (std::move (outcome));
    }

    outcome_t cancel_outcome () const
    {
        std::lock_guard lock (_mutex);
        return cancel_outcome_unlocked ();
    }

    bool terminal () const
    {
        std::lock_guard lock (_mutex);
        return _phase == phase_t::terminal;
    }

  private:
    outcome_t cancel_outcome_unlocked () const
    {
        return outcome_t{false, _cancel_kind,
                         _cancel_kind == framework_error_kind_t::deadline_exceeded
                           ? "remote Actor handoff replay exceeded the Join deadline"
                           : "remote Actor handoff replay was cancelled"};
    }

    mutable std::mutex _mutex;
    phase_t _phase = phase_t::queued;
    bool _stop_requested = false;
    framework_error_kind_t _cancel_kind = framework_error_kind_t::shutting_down;
    std::weak_ptr<runtime::serial_execution_queue_t> _queue;
    runtime::serial_submission_id_t _submission = 0;
    outcome_t _outcome;
    std::function<void (outcome_t)> _terminal;
};

class remote_actor_commit_deadline_t final
{
  public:
    static std::shared_ptr<remote_actor_commit_deadline_t>
    start (std::chrono::steady_clock::time_point deadline,
           std::shared_ptr<runtime::offload_executor_t> executor,
           std::shared_ptr<runtime::runtime_failure_collector_t> failures,
           std::function<void ()> expired)
    {
        auto owner = std::shared_ptr<remote_actor_commit_deadline_t> (
          new remote_actor_commit_deadline_t (std::move (failures), std::move (expired)));
        std::weak_ptr<remote_actor_commit_deadline_t> weak_owner = owner;
        std::weak_ptr<runtime::offload_executor_t> weak_executor = executor;
        const auto now = std::chrono::steady_clock::now ();
        owner->_timer.start (deadline > now ? deadline - now : std::chrono::nanoseconds (1), 1,
                             [weak_owner, weak_executor] (std::uint64_t) {
                                 auto fire = [weak_owner] {
                                     if (auto active = weak_owner.lock ())
                                         active->fire ();
                                 };
                                 if (auto active_executor = weak_executor.lock ();
                                     active_executor && active_executor->try_submit_internal (fire))
                                     return;
                                 std::thread (std::move (fire)).detach ();
                             });
        return owner;
    }

    ~remote_actor_commit_deadline_t () noexcept { cancel (); }

    void cancel () noexcept
    {
        bool stop = false;
        {
            std::lock_guard lock (_mutex);
            if (_cancelled)
                return;
            _cancelled = true;
            _expired = {};
            stop = !_firing;
        }
        if (!stop)
            return;
        try {
            _timer.stop ();
        }
        catch (...) {
            _failures->report (std::current_exception ());
        }
    }

  private:
    explicit remote_actor_commit_deadline_t (
      std::shared_ptr<runtime::runtime_failure_collector_t> failures,
      std::function<void ()> expired) :
        _failures (std::move (failures)), _timer (_failures), _expired (std::move (expired))
    {
    }

    void fire () noexcept
    {
        std::function<void ()> expired;
        {
            std::lock_guard lock (_mutex);
            if (_cancelled || _firing)
                return;
            _firing = true;
            expired = std::move (_expired);
        }
        if (expired) {
            try {
                expired ();
            }
            catch (...) {
                _failures->report (std::current_exception ());
            }
        }
        {
            std::lock_guard lock (_mutex);
            _firing = false;
            _cancelled = true;
        }
    }

    std::mutex _mutex;
    std::shared_ptr<runtime::runtime_failure_collector_t> _failures;
    detail::core_timer_drain_loop_t _timer;
    std::function<void ()> _expired;
    bool _cancelled = false;
    bool _firing = false;
};

std::shared_ptr<runtime::offload_executor_t>
framework_deadline_executor_core (const std::shared_ptr<detail::spot_node_builder_state_t> &node)
{
    if (node && node->deadline_executor)
        return node->deadline_executor;
    auto executor = std::make_shared<runtime::offload_executor_t> (1, "zlink-spot-deadline");
    if (node)
        node->deadline_executor = executor;
    return executor;
}

std::shared_ptr<runtime::offload_executor_t>
framework_deadline_executor (const std::shared_ptr<detail::spot_node_builder_state_t> &node)
{
    return node->lane.run ([&] { return framework_deadline_executor_core (node); }).get ();
}

} // namespace

namespace detail
{

void spot_node_runtime_t::finalize_remote_actor_to_spot_async (
  std::string transfer_id,
  const actor_ref_t &actor_ref,
  spot_id_t target_spot_id,
  service_provider_t &services,
  actor_gateway_runtime_t *actor_gateway,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  std::function<void (result_t<actor_join_reply_t>)> completion,
  std::function<task_t<void> ()> submit_source_leave)
{
    if (!completion)
        return;
    struct completion_state_t
    {
        std::mutex mutex;
        bool settled = false;
        std::function<void (result_t<actor_join_reply_t>)> callback;
    };
    auto completion_state = std::make_shared<completion_state_t> ();
    completion_state->callback = std::move (completion);
    auto complete_result = [completion_state] (result_t<actor_join_reply_t> result) mutable {
        std::function<void (result_t<actor_join_reply_t>)> callback;
        {
            std::lock_guard lock (completion_state->mutex);
            if (completion_state->settled)
                return;
            completion_state->settled = true;
            callback = std::move (completion_state->callback);
        }
        if (callback)
            callback (std::move (result));
    };
    auto pending =
      _state->actor_transfer_coordinator->pending_commit (transfer_id, actor_ref, target_spot_id);
    if (!pending) {
        complete_result (result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::protocol_error,
          "remote actor finalize has no matching prepared commit"));
        return;
    }
    if (pending->completion_operation_id_high == 0 && pending->completion_operation_id_low == 0) {
        fail_handoff_backlog (_state,
                              _state->actor_transfer_coordinator->fail_commit (transfer_id, true));
        complete_result (result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::protocol_error,
          "remote Actor Join completion OperationId is invalid"));
        return;
    }
    const auto key = actor_key (actor_ref);
    struct finalize_plan_t
    {
        std::shared_ptr<spot_context_state_t> target_state;
        std::shared_ptr<void> actor_instance;
        std::shared_ptr<spot_serial_executor_t> executor;
        const void *actor_queue_identity = nullptr;
        std::shared_ptr<runtime::offload_executor_t> deadline_executor;
        std::function<task_t<void> (void *, void *)> joined_callback;
        std::string node_rid;
        std::chrono::milliseconds request_timeout{
          std::chrono::duration_cast<std::chrono::milliseconds> (std::chrono::seconds (30))};
        bool dependencies_available = false;
        bool lifecycle_available = true;
    };
    const auto plan =
      _state->lane
        .run ([&] {
            finalize_plan_t result;
            result.node_rid = detail::effective_spot_node_rid (_state->snapshot);
            if (_state->channel_runtime)
                result.request_timeout = _state->channel_runtime->default_request_timeout;
            const auto context = _state->spot_contexts_by_id.find (std::string (target_spot_id));
            const auto factory = _state->actor_factories.find (
              std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)));
            const auto actor = _state->actor_instances.find (key);
            if (context == _state->spot_contexts_by_id.end () || !context->second._state
                || !context->second._state->spot_instance
                || factory == _state->actor_factories.end ()
                || actor == _state->actor_instances.end () || !actor->second) {
                return result;
            }
            result.target_state = context->second._state;
            result.actor_instance = actor->second;
            if (actor_gateway != nullptr) {
                const auto admission =
                  result.target_state->actor_admissions.find (factory->second.actor_type);
                if (admission == result.target_state->actor_admissions.end ()) {
                    result.lifecycle_available = false;
                    return result;
                }
                result.joined_callback = admission->second.on_actor_joined;
            }
            result.executor = result.target_state->ensure_spot_serial_executor ();
            if (!result.executor)
                return result;
            result.actor_queue_identity = result.executor->actor_queue_identity (key);
            if (!result.actor_queue_identity)
                return result;
            result.deadline_executor = framework_deadline_executor_core (_state);
            result.dependencies_available = true;
            return result;
        })
        .get ();
    if (!plan.dependencies_available) {
        fail_handoff_backlog (_state,
                              _state->actor_transfer_coordinator->fail_commit (transfer_id, true));
        complete_result (result_t<actor_join_reply_t>::failure (
          plan.lifecycle_available ? framework_error_kind_t::not_found
                                   : framework_error_kind_t::not_found,
          plan.lifecycle_available ? "prepared remote actor commit dependencies are unavailable"
                                   : "target spot actor lifecycle is not registered"));
        return;
    }
    if (!deadline)
        deadline = std::chrono::steady_clock::now () + plan.request_timeout;
    const auto committed = ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid_t::from_string (plan.node_rid),
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)),
      std::string (actor_ref.actor_id ().value ()), actor_ref.object_generation (),
      actor_ref.mesh_name ().empty () && plan.target_state ? plan.target_state->mesh_name
                                                           : std::string (actor_ref.mesh_name ()));
    const auto actor_instance = plan.actor_instance;
    const auto target_state = plan.target_state;
    const auto executor = plan.executor;
    std::optional<actor_gateway_runtime_t> actor_gateway_owner;
    if (actor_gateway != nullptr)
        actor_gateway_owner.emplace (*actor_gateway);
    auto joined_callback = plan.joined_callback;
    std::shared_ptr<join_completion_delivery_fence_scope_t> delivery_scope;
    auto fail_delivery_setup = [node = _state, transfer_id, complete_result] (
                                 framework_error_kind_t kind, std::string error) mutable noexcept {
        try {
            fail_handoff_backlog (
              node, node->actor_transfer_coordinator->fail_commit (transfer_id, true));
        }
        catch (...) {
        }
        try {
            complete_result (result_t<actor_join_reply_t>::failure (kind, error));
        }
        catch (...) {
        }
    };
    if (actor_gateway_owner) {
        try {
            const auto updated = actor_gateway_owner->update_actor_ref (committed);
            if (!updated) {
                fail_delivery_setup (detail::failure_kind (updated),
                                     commit_failure_message (updated));
                return;
            }
            if (joined_callback) {
                delivery_scope = join_completion_delivery_fence_scope_t::begin (
                  *actor_gateway_owner, committed, [fail_delivery_setup] () mutable noexcept {
                      fail_delivery_setup (framework_error_kind_t::unavailable,
                                           "remote Actor Join delivery scope was abandoned");
                  });
            }
        }
        catch (const framework_exception_t &error) {
            fail_delivery_setup (error.kind (), commit_failure_message (error));
            return;
        }
        catch (const std::exception &) {
            fail_delivery_setup (
              framework_error_kind_t::internal_failure,
              std::string (runtime::messaging::remote_application_failure_message));
            return;
        }
        catch (...) {
            fail_delivery_setup (framework_error_kind_t::internal_failure,
                                 "Actor Join delivery fence initialization failed");
            return;
        }
    }
    const auto actor_queue_identity = plan.actor_queue_identity;
    std::weak_ptr<spot_node_builder_state_t> node_owner = _state;
    std::weak_ptr<spot_context_state_t> target_state_owner = target_state;
    std::weak_ptr<void> actor_instance_owner = actor_instance;
    auto services_owner = services;

    auto commit_state = std::make_shared<remote_actor_commit_turn_state_t> ();
    struct deadline_state_t
    {
        std::mutex mutex;
        std::shared_ptr<remote_actor_commit_deadline_t> timer;
    };
    auto deadline_state = std::make_shared<deadline_state_t> ();
    auto deadline_executor = plan.deadline_executor;
    std::weak_ptr<spot_node_builder_state_t> terminal_node = _state;
    auto finish_terminal =
      [terminal_node, transfer_id, committed, deadline_state,
       complete_result] (remote_actor_commit_turn_state_t::outcome_t outcome) mutable noexcept {
          try {
              std::shared_ptr<remote_actor_commit_deadline_t> timer;
              {
                  std::lock_guard lock (deadline_state->mutex);
                  timer = std::move (deadline_state->timer);
              }
              if (timer)
                  timer->cancel ();
              auto node = terminal_node.lock ();
              if (!outcome.success && node)
                  fail_handoff_backlog (
                    node, node->actor_transfer_coordinator->fail_commit (transfer_id, true));
              if (outcome.success) {
                  complete_result (result_t<actor_join_reply_t>::success (
                    actor_join_reply_t{0, committed, zlink::message_t{}}));
              } else {
                  complete_result (result_t<actor_join_reply_t>::failure (
                    outcome.error_kind,
                    outcome.error.empty () ? "remote Actor handoff replay failed" : outcome.error));
              }
          }
          catch (...) {
              try {
                  complete_result (result_t<actor_join_reply_t>::failure (
                    framework_error_kind_t::internal_failure,
                    "remote Actor handoff terminal settlement failed"));
              }
              catch (...) {
              }
          }
      };
    commit_state->on_terminal (
      [delivery_scope,
       finish_terminal] (remote_actor_commit_turn_state_t::outcome_t outcome) mutable noexcept {
          try {
              if (!delivery_scope) {
                  finish_terminal (std::move (outcome));
                  return;
              }
              auto fence_result =
                outcome.success ? result_t<void>::success ()
                                : result_t<void>::failure (outcome.error_kind,
                                                           outcome.error.empty ()
                                                             ? "remote Actor handoff replay failed"
                                                             : outcome.error);
              delivery_scope->settle (
                std::move (fence_result), [finish_terminal, outcome = std::move (outcome)] (
                                            result_t<void> settled) mutable noexcept {
                    try {
                        if (!settled) {
                            outcome = remote_actor_commit_turn_state_t::outcome_t{
                              false, detail::failure_kind (settled),
                              commit_failure_message (settled)};
                        }
                        finish_terminal (std::move (outcome));
                    }
                    catch (...) {
                        finish_terminal (remote_actor_commit_turn_state_t::outcome_t{
                          false, framework_error_kind_t::internal_failure,
                          "bound Session delivery settlement failed"});
                    }
                });
          }
          catch (...) {
              finish_terminal (remote_actor_commit_turn_state_t::outcome_t{
                false, framework_error_kind_t::internal_failure,
                "remote Actor handoff delivery settlement failed"});
          }
      });
    if (deadline) {
        std::weak_ptr<remote_actor_commit_turn_state_t> weak_commit = commit_state;
        auto timer = remote_actor_commit_deadline_t::start (
          *deadline, deadline_executor, _state->runtime_failures (), [weak_commit] {
              if (auto commit = weak_commit.lock ())
                  commit->request_stop (framework_error_kind_t::deadline_exceeded);
          });
        bool terminal = false;
        {
            std::lock_guard lock (deadline_state->mutex);
            deadline_state->timer = timer;
            terminal = commit_state->terminal ();
        }
        if (terminal) {
            timer->cancel ();
            std::lock_guard lock (deadline_state->mutex);
            deadline_state->timer.reset ();
        }
    }
    const auto completion_operation_high = pending->completion_operation_id_high;
    const auto completion_operation_low = pending->completion_operation_id_low;
    const auto admission_reply = pending->admission_reply;
    auto submitted = executor->execute_actor_cancellable (
      key, "remote-actor-commit-replay",
      [node_owner, pending = std::move (pending), actor_ref, committed, key, target_spot_id,
       target_state_owner, actor_instance_owner, actor_queue_identity, executor,
       services_owner = std::move (services_owner), transfer_id, deadline,
       completion_operation_high, completion_operation_low, admission_reply, commit_state,
       delivery_scope, joined_callback = std::move (joined_callback),
       submit_source_leave = std::move (submit_source_leave)] (auto actor_complete) mutable {
          auto settle_turn =
            [commit_state, actor_complete] (
              remote_actor_commit_turn_state_t::outcome_t outcome) mutable noexcept {
                try {
                    actor_complete (
                      [commit_state, outcome = std::move (outcome)] () mutable noexcept {
                          try {
                              commit_state->settle (std::move (outcome));
                          }
                          catch (...) {
                          }
                      });
                }
                catch (...) {
                    try {
                        commit_state->settle (remote_actor_commit_turn_state_t::outcome_t{
                          false, framework_error_kind_t::internal_failure,
                          "remote Actor commit turn settlement failed"});
                    }
                    catch (...) {
                    }
                }
            };
          if (!commit_state->begin_active ()) {
              actor_complete ([] {});
              return;
          }

          auto node = node_owner.lock ();
          auto target_state = target_state_owner.lock ();
          auto actor_instance = actor_instance_owner.lock ();
          if (!node || !target_state || !actor_instance) {
              settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                false, framework_error_kind_t::shutting_down,
                "remote Actor handoff owner was released before activation"});
              return;
          }
          auto replay_services = std::move (services_owner);

          runtime::actor_execution_scope_t actor_scope (key, std::string (target_spot_id));
          auto fail_precommit = [node, transfer_id, settle_turn] (framework_error_kind_t kind,
                                                                  std::string error) mutable {
              fail_handoff_backlog (
                node, node->actor_transfer_coordinator->fail_commit (transfer_id, true));
              settle_turn (
                remote_actor_commit_turn_state_t::outcome_t{false, kind, std::move (error)});
          };
          try {
              const auto owns_actor_turn = [&] {
                  const auto context =
                    node->spot_contexts_by_id.find (std::string (target_spot_id));
                  const auto actor = node->actor_instances.find (key);
                  const auto generation = node->actor_generations.find (key);
                  return context != node->spot_contexts_by_id.end ()
                         && context->second._state == target_state && target_state->spot_instance
                         && actor != node->actor_instances.end () && actor->second == actor_instance
                         && generation != node->actor_generations.end ()
                         && generation->second == committed.object_generation ()
                         && executor->actor_queue_matches (key, actor_queue_identity);
              };
              const auto [owned, update_actor_ref] =
                node->lane
                  .run (
                    [&] { return std::pair{owns_actor_turn (), node->update_actor_registry_ref}; })
                  .get ();
              if (!owned
                  || !node->actor_transfer_coordinator->pending_commit (transfer_id, actor_ref,
                                                                        target_spot_id)) {
                  fail_precommit (framework_error_kind_t::invalid_operation,
                                  "remote Actor handoff owner fence changed before activation");
                  return;
              }
              if (!commit_state->try_begin_commit (*deadline)) {
                  const auto cancelled = commit_state->cancel_outcome ();
                  fail_precommit (cancelled.error_kind, cancelled.error);
                  return;
              }
              const auto location_updated =
                update_actor_location_after_move (node, committed, *target_state, false);
              if (!location_updated) {
                  fail_precommit (detail::failure_kind (location_updated),
                                  commit_failure_message (location_updated));
                  return;
              }
              if (update_actor_ref) {
                  const auto updated = update_actor_ref (committed);
                  if (!updated) {
                      fail_precommit (detail::failure_kind (updated),
                                      commit_failure_message (updated));
                      return;
                  }
              }
              if (!node->lane.run (owns_actor_turn).get ()
                  || !node->actor_transfer_coordinator->mark_target_committed (
                    transfer_id, actor_ref, target_spot_id)) {
                  fail_precommit (framework_error_kind_t::invalid_operation,
                                  "remote Actor commit fence changed before lifecycle completion");
                  return;
              }
              spot_node_runtime_t (node).submit_session_relocation_route (*pending);
              const auto accepted_turn = detail::capture_current_serial_turn ();
              auto continue_after_joined = [node, actor_ref, committed, key, target_spot_id,
                                            accepted_turn, executor,
                                            services = std::move (replay_services), transfer_id,
                                            completion_operation_high, completion_operation_low,
                                            admission_reply, delivery_scope,
                                            settle_turn] () mutable noexcept {
                  try {
                      // Join completion remains a continuation of the accepted Actor turn
                      // after OnJoined returns through the Spot lifecycle gate.
                      detail::serial_turn_scope_t turn_scope (accepted_turn);
                      runtime::actor_execution_scope_t actor_scope (key,
                                                                    std::string (target_spot_id));
                      actor_join_completion_t completion (
                        actor_join_accepted_t{completion_operation_high, completion_operation_low,
                                              committed, admission_reply});
                      std::function<void (result_t<void>, std::function<void (result_t<void>)>)>
                        settle_delivery;
                      if (delivery_scope) {
                          settle_delivery =
                            [delivery_scope] (
                              result_t<void> result,
                              std::function<void (result_t<void>)> settled) mutable {
                                delivery_scope->settle (std::move (result), std::move (settled));
                            };
                      }
                      spot_node_runtime_t (node).deliver_actor_join_completion_async (
                        committed, std::move (completion),
                        [node, actor_ref, committed, key, target_spot_id, executor,
                         services = std::move (services), transfer_id,
                         settle_turn] (result_t<void> delivered) mutable noexcept {
                            try {
                                runtime::actor_execution_scope_t actor_scope (
                                  key, std::string (target_spot_id));
                                const auto confirm_execution_ready = [&] {
                                    if (node->location_lifecycle) {
                                        if (const auto actor = executor->find_actor_executor (key))
                                            actor->queue ()->confirm_execution_ready (
                                              node->location_lifecycle->execution_runtime ()
                                                .execution_clock () ());
                                    }
                                };
                                if (node->actor_transfer_coordinator->phase (key)
                                    == actor_move_phase_t::remote_join_completion_sealed) {
                                    settle_turn (
                                      remote_actor_commit_turn_state_t::outcome_t{.success = true});
                                    return;
                                }
                                if (!delivered) {
                                    // Like fail_commit below: coordinator lane work never waits on
                                    // this lane, so the synchronous result cannot deadlock.
                                    auto sealed = node->actor_transfer_coordinator
                                                    ->seal_failed_join_completion (key, transfer_id)
                                                    .result ()
                                                    .value ();
                                    report_spot_dispatch_error (
                                      node, dispatch_error_surface_t::actor_relocation,
                                      dispatch_message_kind_t::control,
                                      dispatch_error_reason_t::handler_exception,
                                      sealed ? dispatch_error_action_t::drop
                                             : dispatch_error_action_t::reply_error,
                                      "OnJoinCompleted", {}, {},
                                      std::string (committed.actor_id ().value ()),
                                      delivered.exception (), transfer_id);
                                    if (sealed) {
                                        fail_handoff_backlog (node, std::move (*sealed),
                                                              &committed);
                                        confirm_execution_ready ();
                                        settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                                          .success = true});
                                        return;
                                    }
                                    fail_handoff_backlog (
                                      node, node->actor_transfer_coordinator->fail_commit (
                                              transfer_id, true));
                                    settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                                      false, detail::failure_kind (delivered),
                                      commit_failure_message (delivered)});
                                    return;
                                }
                                auto replay = node->actor_transfer_coordinator
                                                ->complete_commit_and_take_backlog (
                                                  transfer_id, actor_ref, target_spot_id);
                                if (!replay) {
                                    fail_handoff_backlog (
                                      node, node->actor_transfer_coordinator->fail_commit (
                                              transfer_id, true));
                                    settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                                      false, framework_error_kind_t::invalid_operation,
                                      "remote Actor commit fence changed before replay "
                                      "publication"});
                                    return;
                                }
                                confirm_execution_ready ();
                                auto replay_owner = std::make_shared<spot_node_runtime_t> (node);
                                auto replay_task = replay_owner->replay_actor_handoff_batch (
                                  committed, std::move (*replay), services, transfer_id, true, {});
                                detail::observe_task_completion (
                                  replay_task,
                                  [settle_turn, replay_owner, node, committed,
                                   transfer_id] (const result_t<void> &result) mutable {
                                      if (!result)
                                          report_spot_dispatch_error (
                                            node, dispatch_error_surface_t::actor_relocation,
                                            dispatch_message_kind_t::control,
                                            dispatch_error_reason_t::handler_exception,
                                            dispatch_error_action_t::reply_error, "Replay", {}, {},
                                            std::string (committed.actor_id ().value ()),
                                            result.exception (), transfer_id);
                                      settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                                        static_cast<bool> (result),
                                        result ? framework_error_kind_t::internal_failure
                                               : detail::failure_kind (result),
                                        commit_failure_message (result)});
                                  });
                            }
                            catch (const framework_exception_t &error) {
                                try {
                                    fail_handoff_backlog (
                                      node, node->actor_transfer_coordinator->fail_commit (
                                              transfer_id, true));
                                }
                                catch (...) {
                                }
                                settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                                  false, error.kind (), commit_failure_message (error)});
                            }
                            catch (const std::exception &) {
                                try {
                                    fail_handoff_backlog (
                                      node, node->actor_transfer_coordinator->fail_commit (
                                              transfer_id, true));
                                }
                                catch (...) {
                                }
                                settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                                  false, framework_error_kind_t::internal_failure,
                                  std::string (
                                    runtime::messaging::remote_application_failure_message)});
                            }
                            catch (...) {
                                try {
                                    fail_handoff_backlog (
                                      node, node->actor_transfer_coordinator->fail_commit (
                                              transfer_id, true));
                                }
                                catch (...) {
                                }
                                settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                                  false, framework_error_kind_t::internal_failure,
                                  "remote Actor Join completion settlement failed"});
                            }
                        },
                        std::move (settle_delivery));
                  }
                  catch (const framework_exception_t &error) {
                      try {
                          fail_handoff_backlog (
                            node,
                            node->actor_transfer_coordinator->fail_commit (transfer_id, true));
                      }
                      catch (...) {
                      }
                      settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                        false, error.kind (), commit_failure_message (error)});
                  }
                  catch (const std::exception &) {
                      try {
                          fail_handoff_backlog (
                            node,
                            node->actor_transfer_coordinator->fail_commit (transfer_id, true));
                      }
                      catch (...) {
                      }
                      settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                        false, framework_error_kind_t::internal_failure,
                        std::string (runtime::messaging::remote_application_failure_message)});
                  }
                  catch (...) {
                      try {
                          fail_handoff_backlog (
                            node,
                            node->actor_transfer_coordinator->fail_commit (transfer_id, true));
                      }
                      catch (...) {
                      }
                      settle_turn (remote_actor_commit_turn_state_t::outcome_t{
                        false, framework_error_kind_t::internal_failure,
                        "remote Actor Join completion delivery failed"});
                  }
              };

              auto report_source_leave_failure = [node, actor_ref,
                                                  transfer_id] (const result_t<void> &submitted) {
                  if (submitted)
                      return;
                  report_spot_dispatch_trace (
                    node, message_flow_outcome_t::completed, dispatch_error_surface_t::spot_actor,
                    dispatch_message_kind_t::control, "spot_actor_leave_submit", {}, {},
                    actor_ref.actor_id ().value (), transfer_id, message_flow_result_t::failed,
                    std::nullopt, "leave_submit_failed", submitted.exception ());
              };
              auto finish_join_callback = [node, committed, target_spot_id, transfer_id, deadline,
                                           submit_source_leave = std::move (submit_source_leave),
                                           report_source_leave_failure,
                                           continue_after_joined =
                                             std::move (continue_after_joined)] (
                                            result_t<void> result) mutable {
                  // Target placement is committed. Callback failure is reported
                  // before source leave and Accepted completion continue.
                  if (!result)
                      report_actor_join_failure (node, committed, target_spot_id, transfer_id,
                                                 result);
                  if (submit_source_leave) {
                      try {
                          auto submitted_leave =
                            runtime::observe_until (submit_source_leave (), *deadline);
                          detail::observe_task_terminal (
                            submitted_leave, [report_source_leave_failure, continue_after_joined] (
                                               const result_t<result_t<void>> &terminal) mutable {
                                report_source_leave_failure (
                                  terminal ? terminal.value ()
                                           : detail::result_access_t::failure<void> (
                                               terminal.exception ()));
                                continue_after_joined ();
                            });
                          return;
                      }
                      catch (...) {
                          report_source_leave_failure (detail::current_exception_result<void> ());
                      }
                  }
                  continue_after_joined ();
              };
              if (joined_callback) {
                  target_state->run_serial_task_async (
                    "spot-actor-transfer-joined",
                    [target_state, actor_instance, joined_callback = std::move (joined_callback)] {
                        return joined_callback (target_state->spot_instance.get (),
                                                actor_instance.get ());
                    },
                    std::move (finish_join_callback));
              } else {
                  finish_join_callback (result_t<void>::success ());
              }
          }
          catch (const framework_exception_t &error) {
              fail_precommit (error.kind (), commit_failure_message (error));
          }
          catch (const std::exception &) {
              fail_precommit (framework_error_kind_t::internal_failure,
                              std::string (runtime::messaging::remote_application_failure_message));
          }
          catch (...) {
              fail_precommit (framework_error_kind_t::internal_failure,
                              "remote Actor handoff owner failed during activation");
          }
      },
      [commit_state] { commit_state->request_stop (); },
      runtime::serial_work_options_t{runtime::serial_work_lane_t::application});
    if (!submitted) {
        commit_state->settle (remote_actor_commit_turn_state_t::outcome_t{
          false, detail::failure_kind (submitted), commit_failure_message (submitted)});
        return;
    }
    commit_state->track_submission (submitted.value ().queue, submitted.value ().id);
}

} // namespace detail

} // namespace zlink::framework

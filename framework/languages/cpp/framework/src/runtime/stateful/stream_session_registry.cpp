/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/stateful/stream_session_registry.hpp"

#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/execution/task_result.hpp"

#include <zlink/Contracts/Errors/errors.hpp>

#include <iterator>
#include <limits>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime::stateful
{

namespace
{

bool admit_ingress_unlocked (stream_ingress_drain_t &drain,
                             std::uint64_t binding_generation,
                             std::uint64_t sequence)
{
    if (!drain.accepts_ingress)
        return false;
    return drain.active.try_emplace (std::make_pair (binding_generation, sequence)).second;
}

struct retired_ingress_t
{
    std::vector<task_completion_source_t<void>> active;
    std::vector<std::shared_ptr<task_completion_source_t<void>>> outbound_ready;
    std::vector<std::function<void ()>> outbound_callbacks;
};

void retire_ingress_unlocked (stream_ingress_drain_t &drain, retired_ingress_t &retired)
{
    drain.accepts_ingress = false;
    drain.accepts_completion = false;
    for (auto &[_, completion] : drain.active)
        retired.active.emplace_back (std::move (completion));
    drain.active.clear ();
    for (auto &push : drain.deferred_pushes)
        push (nullptr, retired.outbound_callbacks);
    drain.deferred_pushes.clear ();
    if (drain.outbound_order) {
        std::lock_guard lock (drain.outbound_order->mutex);
        drain.outbound_order->retired = true;
        for (auto &entry : drain.outbound_order->queue) {
            if (entry.ready)
                retired.outbound_ready.emplace_back (std::move (entry.ready));
            if (entry.on_ready)
                retired.outbound_callbacks.emplace_back (std::move (entry.on_ready));
        }
        drain.outbound_order->queue.clear ();
    }
}

// Completing the drain can resume a close that enters the registry again.
void settle_retired_ingress (retired_ingress_t retired)
{
    for (auto &completion : retired.active)
        completion.complete (result_t<void>::failure (framework_error_kind_t::unavailable,
                                                      "Session binding is no longer current"));
    for (auto &ready : retired.outbound_ready)
        ready->complete (result_t<void>::success ());
    for (auto &callback : retired.outbound_callbacks)
        callback ();
}

std::exception_ptr
invoke_route_terminal (const stream_session_registry_t::route_terminal_commit_t &hook,
                       const stream_route_admission_t &admission)
{
    try {
        if (hook)
            (void) hook (admission);
        return {};
    }
    catch (...) {
        return std::current_exception ();
    }
}

void settle_held_relays (std::vector<stream_held_relay_t> held, message_flow_reason_t reason)
{
    for (auto &record : held) {
        auto callback = std::make_shared<stream_relay_delivery_t> (std::move (record.deliver));
        auto pending =
          std::make_shared<task_t<void>> ((*callback) (std::nullopt, reason, std::nullopt));
        detail::observe_task_completion (
          *pending, [callback, pending, reason] (const result_t<void> &result) {
              if (!result)
                  (void) (*callback) (std::nullopt, reason, result);
          });
    }
}

} // namespace

stream_session_registry_t::stream_session_registry_t (authority_resolver_t resolver,
                                                      std::function<void ()> activity_handler) :
    _resolver (std::move (resolver)), _activity_handler (std::move (activity_handler))
{
    if (!_resolver) {
        throw std::invalid_argument ("stream session authority resolver is empty");
    }
}

stream_session_registry_t::~stream_session_registry_t () noexcept = default;

stream_session_registry_t::close_step_t stream_session_registry_t::close_step_unlocked (
  const protocol::bound_session_close_t &request,
  const protocol::retired_bound_session_route_fence_t &owner,
  bool wait_for_active_ingress,
  const std::shared_ptr<stream_ingress_drain_t> &claimed,
  close_phase_t phase)
{
    const auto &session = request.session;
    const auto session_rid =
      connection_key (zlink::routing_id_t::from (session.session_routing_id));
    const auto found = _connections.find (session_rid);
    const auto indexed = _actor_bindings.find (request.actor_id);
    if (!protocol::same_session_owner_identity (session, owner) || found == _connections.end ()
        || indexed == _actor_bindings.end ()
        || indexed->second.connection != found->second.connection
        || indexed->second.binding_generation != session.retired_binding_generation
        || !found->second.physical_close)
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Session binding is no longer current");
    const auto aggregate = found->second.bindings.find (request.actor_id);
    if (aggregate == found->second.bindings.end ()
        || aggregate->second.binding.actor.object_generation != request.object_generation
        || found->second.closing
        || (claimed
              ? aggregate->second.ingress_drain != claimed || aggregate->second.pending_closes == 0
              : !aggregate->second.ingress_drain->accepts_ingress
                  && aggregate->second.pending_closes == 0))
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Session binding is no longer current");

    // Seal admission before waiting. Only requests already in the drain can need a reply turn.
    close_step_t step;
    step.drain = aggregate->second.ingress_drain;
    if (wait_for_active_ingress && !step.drain->active.empty ()) {
        step.active = std::make_shared<task_t<void>> (step.drain->active.begin ()->second.task ());
    } else if (phase == close_phase_t::reserve) {
        // Take the turn in the same lane operation, including when a pending bind publishes.
        step.turn = reserve_outbound_state (step.drain->outbound_order, {}, true);
    } else if (phase == close_phase_t::ready) {
        step.close = std::make_shared<task_t<void>> (found->second.physical_close ());
    }
    if (!step.active && phase != close_phase_t::ready)
        ++step.drain->close_turns;
    if (!claimed)
        ++aggregate->second.pending_closes;
    step.drain->accepts_ingress = false;
    return step;
}

task_t<void>
stream_session_registry_t::close_current (protocol::bound_session_close_t request,
                                          protocol::retired_bound_session_route_fence_t owner,
                                          std::function<bool ()> request_pending,
                                          std::optional<task_t<void>> outbound_ready,
                                          std::shared_ptr<void> outbound_ticket)
{
    auto terminal = co_await admit_close_current (
      std::move (request), std::move (owner), std::move (request_pending),
      std::move (outbound_ready), std::move (outbound_ticket));
    co_await *terminal;
}

task_t<std::shared_ptr<task_t<void>>>
stream_session_registry_t::admit_close_current (protocol::bound_session_close_t request,
                                                protocol::retired_bound_session_route_fence_t owner,
                                                std::function<bool ()> request_pending,
                                                std::optional<task_t<void>> outbound_ready,
                                                std::shared_ptr<void> outbound_ticket,
                                                bool wait_for_active_ingress)
{
    const auto session_rid =
      connection_key (zlink::routing_id_t::from (request.session.session_routing_id));
    const auto phase = outbound_ticket ? close_phase_t::preassigned : close_phase_t::reserve;
    auto step = co_await request_close_step (request, owner, session_rid, request_pending,
                                             wait_for_active_ingress, {}, phase);
    co_return std::make_shared<task_t<void>> (finish_close_current (
      std::move (request), std::move (owner), session_rid, std::move (request_pending),
      std::move (step), std::move (outbound_ready), std::move (outbound_ticket),
      wait_for_active_ingress));
}

bool stream_session_registry_t::try_unbind_current_unlocked (
  const std::string &session_rid,
  const protocol::bound_session_unbound_t &request,
  std::optional<stream_binding_t> &removed,
  std::shared_ptr<stream_ingress_drain_t> &retired_drain,
  std::vector<stream_held_relay_t> &discarded)
{
    const auto conn = _connections.find (session_rid);
    const auto idx = _actor_bindings.find (request.actor_id);
    if (conn == _connections.end () || idx == _actor_bindings.end ()
        || idx->second.connection != conn->second.connection
        || idx->second.binding_generation != request.session.retired_binding_generation)
        return false;
    const auto agg = conn->second.bindings.find (request.actor_id);
    if (agg == conn->second.bindings.end ()
        || agg->second.binding.actor.object_generation != request.object_generation)
        return false;
    removed = agg->second.binding;
    retired_drain = agg->second.ingress_drain;
    for (auto &settle : take_held_relays_unlocked (agg->second))
        discarded.push_back (std::move (settle));
    conn->second.bindings.erase (agg);
    _actor_bindings.erase (idx);
    notify_changed ();
    return true;
}

task_t<void> stream_session_registry_t::admit_unbound_current (
  protocol::bound_session_unbound_t request,
  protocol::retired_bound_session_route_fence_t owner,
  std::function<task_t<void> (const stream_binding_t &)> on_unbound,
  std::optional<task_t<void>> outbound_ready,
  std::shared_ptr<void> outbound_ticket)
{
    if (!outbound_ready && !outbound_ticket) {
        auto state = co_await _lane.run_task (
          [this, actor_id = request.actor_id, object_generation = request.object_generation,
           binding_generation = request.session.retired_binding_generation] ()
            -> std::shared_ptr<stream_outbound_order_state_t> {
              auto *aggregate = current_aggregate_unlocked (actor_id);
              if (!aggregate || aggregate->binding.actor.kind != object_kind_t::actor
                  || aggregate->binding.actor.object_generation != object_generation
                  || aggregate->binding.binding_generation != binding_generation)
                  return nullptr;
              return aggregate->ingress_drain->outbound_order;
          });
        auto reserved = reserve_outbound_state (std::move (state), {}, true);
        if (reserved.ready)
            outbound_ready.emplace (reserved.ready->task ());
        outbound_ticket = std::move (reserved.ticket);
    }
    if (outbound_ready && !outbound_ready->await_ready ())
        co_await *outbound_ready;

    const auto session_rid =
      connection_key (zlink::routing_id_t::from (request.session.session_routing_id));
    struct unbound_outcome_t
    {
        std::optional<stream_binding_t> removed;
        retired_ingress_t retired;
        std::vector<stream_held_relay_t> discarded;
        std::shared_ptr<task_completion_source_t<std::optional<stream_binding_t>>> pending;
    };
    auto outcome = co_await _lane.run_task (
      [this, request = std::move (request), owner = std::move (owner),
       session_rid = std::move (session_rid)] () mutable -> std::shared_ptr<unbound_outcome_t> {
          auto result = std::make_shared<unbound_outcome_t> ();
          const auto &session = request.session;
          if (!protocol::same_session_owner_identity (session, owner))
              return result;
          const auto found = _connections.find (session_rid);
          if (found == _connections.end ())
              return result;
          std::shared_ptr<stream_ingress_drain_t> retired_drain;
          if (try_unbind_current_unlocked (session_rid, request, result->removed, retired_drain,
                                           result->discarded)) {
              if (retired_drain)
                  retire_ingress_unlocked (*retired_drain, result->retired);
              return result;
          }
          const auto pending = _pending_bindings.find (
            std::make_pair (request.actor_id, session.retired_binding_generation));
          if (pending != _pending_bindings.end ()
              && pending->second.connection == found->second.connection
              && pending->second.object_generation == request.object_generation) {
              auto completion =
                std::make_shared<task_completion_source_t<std::optional<stream_binding_t>>> ();
              pending->second.operations.emplace_back (pending_submission_t::operation_record_t{
                [this, request, session_rid,
                 completion] (const stream_binding_t *binding,
                              pending_submission_t::completion_list_t &completions) {
                    if (binding == nullptr) {
                        completions.emplace_back ([completion] {
                            completion->complete (
                              result_t<std::optional<stream_binding_t>>::success (std::nullopt));
                        });
                        return;
                    }
                    std::optional<stream_binding_t> removed;
                    retired_ingress_t retired;
                    std::shared_ptr<stream_ingress_drain_t> retired_drain;
                    std::vector<stream_held_relay_t> discarded;
                    if (try_unbind_current_unlocked (session_rid, request, removed, retired_drain,
                                                     discarded)
                        && retired_drain) {
                        retire_ingress_unlocked (*retired_drain, retired);
                    }
                    auto retired_ptr = std::make_shared<retired_ingress_t> (std::move (retired));
                    completions.emplace_back ([completion, removed = std::move (removed),
                                               retired_ptr = std::move (retired_ptr),
                                               discarded = std::move (discarded)] () mutable {
                        settle_retired_ingress (std::move (*retired_ptr));
                        settle_held_relays (std::move (discarded),
                                            message_flow_reason_t::target_closed);
                        completion->complete (
                          result_t<std::optional<stream_binding_t>>::success (std::move (removed)));
                    });
                },
                std::nullopt});
              notify_changed ();
              result->pending = std::move (completion);
          }
          return result;
      });
    settle_retired_ingress (std::move (outcome->retired));
    settle_held_relays (std::move (outcome->discarded), message_flow_reason_t::target_closed);
    std::optional<stream_binding_t> removed = std::move (outcome->removed);
    if (outcome->pending) {
        const auto awaited = co_await await_result (outcome->pending->task ());
        if (awaited)
            removed = std::move (awaited.value ());
    }
    if (removed && on_unbound)
        (void) co_await await_result (on_unbound (*removed));
    outbound_ticket.reset ();
}

task_t<stream_session_registry_t::close_step_t>
stream_session_registry_t::request_close_step (protocol::bound_session_close_t request,
                                               protocol::retired_bound_session_route_fence_t owner,
                                               std::string session_rid,
                                               std::function<bool ()> request_pending,
                                               bool wait_for_active_ingress,
                                               std::shared_ptr<stream_ingress_drain_t> claimed,
                                               close_phase_t phase)
{
    co_return co_await _lane.run_task ([this, request = std::move (request),
                                        owner = std::move (owner),
                                        session_rid = std::move (session_rid),
                                        request_pending = std::move (request_pending),
                                        wait_for_active_ingress, claimed, phase] () mutable {
        if (!request_pending ()) {
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Session close request is no longer pending");
        }
        const auto &session = request.session;
        const auto found = _connections.find (session_rid);
        const auto indexed = _actor_bindings.find (request.actor_id);
        if (!protocol::same_session_owner_identity (session, owner) || found == _connections.end ()
            || indexed == _actor_bindings.end ()
            || indexed->second.connection != found->second.connection
            || indexed->second.binding_generation != session.retired_binding_generation
            || !found->second.physical_close) {
            const auto pending = _pending_bindings.find (
              std::make_pair (request.actor_id, session.retired_binding_generation));
            if (!claimed && protocol::same_session_owner_identity (session, owner)
                && found != _connections.end () && found->second.physical_close
                && pending != _pending_bindings.end ()
                && pending->second.connection == found->second.connection
                && pending->second.object_generation == request.object_generation) {
                auto completion = std::make_shared<
                  task_completion_source_t<std::shared_ptr<pending_close_result_t>>> ();
                pending->second.operations.emplace_back (pending_submission_t::operation_record_t{
                  [this, request, owner, completion, request_pending, phase,
                   wait_for_active_ingress] (const stream_binding_t *binding,
                                             pending_submission_t::completion_list_t &completions) {
                      auto result = std::make_shared<pending_close_result_t> ();
                      if (binding == nullptr) {
                          try {
                              throw framework_exception_t (framework_error_kind_t::unavailable,
                                                           "Session binding is no longer current");
                          }
                          catch (...) {
                              result->failure = std::current_exception ();
                          }
                      } else if (!request_pending ()) {
                          result->failure = std::make_exception_ptr (
                            framework_exception_t (framework_error_kind_t::unavailable,
                                                   "Session close request is no longer pending"));
                      } else {
                          try {
                              result->step = close_step_unlocked (
                                request, owner, wait_for_active_ingress, {}, phase);
                          }
                          catch (...) {
                              result->failure = std::current_exception ();
                          }
                      }
                      completions.emplace_back ([completion, result] {
                          completion->complete (
                            result_t<std::shared_ptr<pending_close_result_t>>::success (result));
                      });
                  },
                  std::nullopt});
                notify_changed ();
                close_step_t step;
                step.pending = std::move (completion);
                return step;
            }
        }
        return close_step_unlocked (request, owner, wait_for_active_ingress, claimed, phase);
    });
}

task_t<void> stream_session_registry_t::finish_close_current (
  protocol::bound_session_close_t request,
  protocol::retired_bound_session_route_fence_t owner,
  std::string session_rid,
  std::function<bool ()> request_pending,
  close_step_t step,
  std::optional<task_t<void>> outbound_ready,
  std::shared_ptr<void> outbound_ticket,
  bool wait_for_active_ingress)
{
    if (step.pending) {
        auto pending = co_await step.pending->task ();
        if (pending->failure)
            std::rethrow_exception (pending->failure);
        step = *pending->step;
    }
    const auto drain = step.drain;
    bool owns_turn = !step.active;
    const auto settle = [&] (bool closed) {
        pending_submission_t::completion_list_t completions;
        _lane.run_sync ([this, &request, &session_rid, &drain, closed, owns_turn, &completions] {
            const auto found = _connections.find (session_rid);
            if (found == _connections.end () || found->second.closing)
                return;
            const auto aggregate = found->second.bindings.find (request.actor_id);
            if (aggregate != found->second.bindings.end ()
                && aggregate->second.binding.binding_generation
                     == request.session.retired_binding_generation
                && aggregate->second.ingress_drain == drain && drain->accepts_completion
                && aggregate->second.pending_closes != 0) {
                // A successful physical close permanently seals this binding. A failed one
                // only withdraws its own claim, leaving later closes in submission order.
                if (closed)
                    aggregate->second.pending_closes = 0;
                else if (--aggregate->second.pending_closes == 0)
                    drain->accepts_ingress = true;
                if (owns_turn && drain->close_turns != 0)
                    --drain->close_turns;
                if (closed || drain->close_turns == 0) {
                    drain->close_turns = 0;
                    auto pushes = std::move (drain->deferred_pushes);
                    for (auto &push : pushes)
                        push (&aggregate->second.binding, completions);
                }
            }
        });
        for (auto &complete : completions)
            complete ();
    };
    try {
        if (step.active) {
            // A preassigned turn must not block a reply needed to complete ingress.
            outbound_ticket.reset ();
            outbound_ready.reset ();
            do {
                co_await *step.active;
                step = co_await request_close_step (request, owner, session_rid, request_pending,
                                                    wait_for_active_ingress, drain);
            } while (step.active);
            owns_turn = true;
        }

        if (step.turn.ticket) {
            outbound_ticket = std::move (step.turn.ticket);
            if (step.turn.ready)
                outbound_ready.emplace (step.turn.ready->task ());
        }
        if (outbound_ready)
            co_await *outbound_ready;
        step = co_await request_close_step (request, owner, session_rid, request_pending,
                                            wait_for_active_ingress, drain, close_phase_t::ready);
        co_await *step.close;
    }
    catch (...) {
        settle (false);
        outbound_ticket.reset ();
        throw;
    }
    settle (true);
    outbound_ticket.reset ();
}

stream_connection_t
stream_session_registry_t::open (std::string connection_id,
                                 std::function<void ()> close_connection,
                                 std::optional<zlink::routing_id_t> owner_node_rid,
                                 std::uint64_t owner_node_generation,
                                 std::function<task_t<void> ()> physical_close)
{
    if (connection_id.empty ()) {
        throw std::invalid_argument ("stream connection id is empty");
    }
    auto diagnostic_id = std::make_shared<const std::string> (connection_id);
    retired_ingress_t retired;
    std::vector<std::function<void ()>> pending_resume;
    auto [connection, displaced] = _lane.run_sync (
      [this, connection_id = std::move (connection_id), diagnostic_id = std::move (diagnostic_id),
       &pending_resume, &retired, close_connection = std::move (close_connection),
       physical_close = std::move (physical_close), owner_node_rid = std::move (owner_node_rid),
       owner_node_generation] () mutable {
          std::vector<stream_held_relay_t> displaced;
          const auto generation = ++_last_connection_generation[connection_id];
          stream_connection_t connection{std::move (connection_id), generation,
                                         std::move (owner_node_rid), owner_node_generation};
          const auto previous = _connections.find (connection.connection_id);
          if (previous != _connections.end ()) {
              for (auto &[actor_id, aggregate] : previous->second.bindings) {
                  retire_ingress_unlocked (*aggregate.ingress_drain, retired);
                  const auto indexed = _actor_bindings.find (actor_id);
                  if (indexed != _actor_bindings.end ()
                      && indexed->second.connection == aggregate.binding.connection
                      && indexed->second.binding_generation == aggregate.binding.binding_generation)
                      _actor_bindings.erase (indexed);
                  for (auto &settle : take_held_relays_unlocked (aggregate))
                      displaced.push_back (std::move (settle));
              }
              for (auto pending = _pending_bindings.begin ();
                   pending != _pending_bindings.end ();) {
                  if (pending->second.connection == previous->second.connection) {
                      for (auto &operation : pending->second.operations)
                          operation.invoke (nullptr, pending_resume);
                      pending = _pending_bindings.erase (pending);
                  } else
                      ++pending;
              }
          }
          _connections[connection.connection_id] = connection_state_t{connection,
                                                                      {},
                                                                      std::move (close_connection),
                                                                      std::move (physical_close),
                                                                      std::move (diagnostic_id)};
          notify_changed ();
          return std::make_pair (std::move (connection), std::move (displaced));
      });
    settle_retired_ingress (std::move (retired));
    settle_held_relays (std::move (displaced), message_flow_reason_t::stale_target);
    for (auto &resume : pending_resume)
        resume ();
    return connection;
}

stream_close_result_t stream_session_registry_t::close (const stream_connection_t &connection)
{
    retired_ingress_t retired;
    std::vector<std::function<void ()>> pending_resume;
    auto [result, discarded] = _lane.run_sync ([this, &connection, &pending_resume, &retired] {
        std::vector<stream_held_relay_t> discarded;
        stream_close_result_t result;
        const auto current = _connections.find (connection.connection_id);
        if (current == _connections.end () || current->second.connection != connection) {
            return std::make_pair (std::move (result), std::move (discarded));
        }
        result.bindings.reserve (current->second.bindings.size ());
        for (const auto &[_, aggregate] : current->second.bindings)
            result.bindings.push_back (aggregate.binding);
        for (auto &[actor_id, aggregate] : current->second.bindings) {
            retire_ingress_unlocked (*aggregate.ingress_drain, retired);
            const auto indexed = _actor_bindings.find (actor_id);
            if (indexed != _actor_bindings.end ()
                && indexed->second.connection == aggregate.binding.connection
                && indexed->second.binding_generation == aggregate.binding.binding_generation)
                _actor_bindings.erase (indexed);
            for (auto &settle : take_held_relays_unlocked (aggregate))
                discarded.push_back (std::move (settle));
        }
        for (auto pending = _pending_bindings.begin (); pending != _pending_bindings.end ();) {
            if (pending->second.connection == connection) {
                for (auto &operation : pending->second.operations)
                    operation.invoke (nullptr, pending_resume);
                pending = _pending_bindings.erase (pending);
            } else
                ++pending;
        }
        _connections.erase (current);
        notify_changed ();
        result.closed = true;
        return std::make_pair (std::move (result), std::move (discarded));
    });
    settle_retired_ingress (std::move (retired));
    settle_held_relays (std::move (discarded), message_flow_reason_t::target_closed);
    for (auto &resume : pending_resume)
        resume ();
    return result;
}

std::vector<stream_binding_t>
stream_session_registry_t::bindings (const stream_connection_t &connection) const
{
    return _lane.run_sync ([this, &connection] {
        const auto current = _connections.find (connection.connection_id);
        if (current == _connections.end () || current->second.closing
            || current->second.connection != connection) {
            return std::vector<stream_binding_t>{};
        }
        std::vector<stream_binding_t> result;
        result.reserve (current->second.bindings.size ());
        for (const auto &[_, aggregate] : current->second.bindings)
            result.push_back (aggregate.binding);
        return result;
    });
}

std::pair<stateful_error_t, stream_binding_t>
stream_session_registry_t::bind (const stream_connection_t &connection,
                                 const object_ref_t &actor,
                                 std::uint64_t target_node_generation,
                                 std::uint64_t owner_lease_generation)
{
    const auto authority = _resolver (actor.key);
    if (!authority || !exact_actor (*authority, actor)) {
        return {authority ? stateful_error_t::generation_stale : stateful_error_t::not_found, {}};
    }

    return bind_verified (connection, actor, target_node_generation, owner_lease_generation, {}, 0);
}

std::pair<stateful_error_t, stream_binding_t>
stream_session_registry_t::bind_remote (const stream_connection_t &connection,
                                        const object_ref_t &verified_actor,
                                        std::uint64_t target_node_generation,
                                        std::uint64_t owner_lease_generation,
                                        binding_publish_t publish,
                                        std::uint64_t binding_generation)
{
    if (verified_actor.kind != object_kind_t::actor || verified_actor.key.empty ()
        || verified_actor.object_generation == 0 || verified_actor.authority_owner_generation == 0
        || verified_actor.node_id.empty () || target_node_generation == 0
        || owner_lease_generation == 0) {
        return {stateful_error_t::invalid, {}};
    }
    return bind_verified (connection, verified_actor, target_node_generation,
                          owner_lease_generation, std::move (publish), binding_generation);
}

stateful_error_t stream_session_registry_t::begin_bind (const stream_connection_t &connection,
                                                        const std::string &actor_id,
                                                        std::uint64_t object_generation,
                                                        std::uint64_t binding_generation)
{
    if (actor_id.empty () || object_generation == 0 || binding_generation == 0)
        return stateful_error_t::invalid;
    return _lane.run_sync ([this, &connection, &actor_id, object_generation, binding_generation] {
        const auto current = _connections.find (connection.connection_id);
        if (current == _connections.end () || current->second.closing
            || current->second.connection != connection)
            return stateful_error_t::conflict;
        const auto key = std::make_pair (actor_id, binding_generation);
        const auto inserted =
          _pending_bindings
            .try_emplace (key, pending_submission_t{connection, object_generation, {}})
            .second;
        return inserted ? stateful_error_t::none : stateful_error_t::conflict;
    });
}

void stream_session_registry_t::cancel_bind (const stream_connection_t &connection,
                                             const std::string &actor_id,
                                             std::uint64_t binding_generation)
{
    auto resume = _lane.run_sync ([this, &connection, &actor_id, binding_generation] {
        std::vector<std::function<void ()>> resume;
        const auto key = std::make_pair (actor_id, binding_generation);
        const auto pending = _pending_bindings.find (key);
        if (pending == _pending_bindings.end ())
            return resume;
        const auto current = _connections.find (connection.connection_id);
        if (current == _connections.end () || current->second.connection != connection)
            return resume;
        for (auto &operation : pending->second.operations)
            operation.invoke (nullptr, resume);
        _pending_bindings.erase (pending);
        notify_changed ();
        return resume;
    });
    for (auto &resume_submission : resume)
        resume_submission ();
}

std::pair<stateful_error_t, stream_binding_t>
stream_session_registry_t::bind_verified (const stream_connection_t &connection,
                                          const object_ref_t &actor,
                                          std::uint64_t target_node_generation,
                                          std::uint64_t owner_lease_generation,
                                          binding_publish_t publish,
                                          std::uint64_t binding_generation)
{
    std::vector<std::function<void ()>> resume;
    auto [result, displaced] =
      _lane.run_sync ([this, &connection, &actor, target_node_generation, owner_lease_generation,
                       &resume, publish = std::move (publish), binding_generation] {
          std::vector<stream_held_relay_t> displaced;
          if (_all_sealed)
              return std::make_pair (std::pair{stateful_error_t::moving, stream_binding_t{}},
                                     std::move (displaced));
          const auto current = _connections.find (connection.connection_id);
          if (current == _connections.end () || current->second.closing
              || current->second.connection != connection) {
              return std::make_pair (std::pair{stateful_error_t::conflict, stream_binding_t{}},
                                     std::move (displaced));
          }
          auto &state = current->second;
          const auto actor_id = actor.key;
          if (const auto existing = state.bindings.find (actor_id);
              existing != state.bindings.end () && existing->second.barrier_token)
              return std::make_pair (std::pair{stateful_error_t::moving, stream_binding_t{}},
                                     std::move (displaced));
          if (binding_generation != 0) {
              const auto *current_binding = current_aggregate_unlocked (actor_id);
              if (current_binding != nullptr
                  && binding_generation < current_binding->binding.binding_generation) {
                  return std::make_pair (std::pair{stateful_error_t::conflict, stream_binding_t{}},
                                         std::move (displaced));
              }
          }
          if (binding_generation == std::numeric_limits<std::uint64_t>::max ()
              || (binding_generation == 0
                  && (_next_binding_generation == 0
                      || _next_binding_generation == std::numeric_limits<std::uint64_t>::max ()))) {
              return std::make_pair (std::pair{stateful_error_t::conflict, stream_binding_t{}},
                                     std::move (displaced));
          }
          // Binding generation is owner-lifecycle local, not connection local.
          // A reconnect therefore cannot alias the previous physical Session just
          // because both connections would otherwise start at generation one.
          const auto issued_generation =
            binding_generation != 0 ? binding_generation : _next_binding_generation++;
          if (_next_binding_generation <= issued_generation)
              _next_binding_generation = issued_generation + 1;
          stream_binding_t binding{connection, issued_generation, actor, target_node_generation,
                                   owner_lease_generation};
          // Spec 20 section 7 makes route replacement, held submission, and release
          // one serial span. The drain therefore belongs to that span, not to one
          // binding generation: an admitted frame retains its exact completion fence
          // while a reconnect installs the successor binding.
          std::shared_ptr<stream_ingress_drain_t> inherited_ingress_drain;
          std::optional<std::pair<stream_connection_t, session_binding_aggregate_t>>
            previous_aggregate;
          const auto discard_binding = [&] (connection_state_t &owner) {
              const auto found = owner.bindings.find (actor_id);
              if (found == owner.bindings.end ())
                  return;
              if (!inherited_ingress_drain) {
                  inherited_ingress_drain = found->second.ingress_drain;
                  previous_aggregate.emplace (owner.connection, found->second);
              }
              for (auto &settle : take_held_relays_unlocked (found->second))
                  displaced.push_back (std::move (settle));
              owner.bindings.erase (found);
          };
          const auto previous = _actor_bindings.find (actor_id);
          if (previous != _actor_bindings.end ()) {
              const auto previous_connection =
                _connections.find (previous->second.connection.connection_id);
              if (previous_connection != _connections.end ()
                  && previous_connection->second.connection == previous->second.connection) {
                  discard_binding (previous_connection->second);
              }
          }
          discard_binding (state);
          session_binding_aggregate_t aggregate;
          aggregate.binding = binding;
          if (inherited_ingress_drain)
              aggregate.ingress_drain = std::move (inherited_ingress_drain);
          state.bindings[actor_id] = std::move (aggregate);
          _actor_bindings[actor_id] =
            actor_binding_locator_t{binding.connection, binding.binding_generation};
          const auto rollback = [&] {
              state.bindings.erase (actor_id);
              _actor_bindings.erase (actor_id);
              if (previous_aggregate) {
                  auto &previous_owner = _connections.at (previous_aggregate->first.connection_id);
                  const auto previous_binding = previous_aggregate->second.binding;
                  previous_owner.bindings[actor_id] = std::move (previous_aggregate->second);
                  _actor_bindings[actor_id] = actor_binding_locator_t{
                    previous_binding.connection, previous_binding.binding_generation};
              }
              displaced.clear ();
          };
          if (publish) {
              stateful_error_t published;
              try {
                  published = publish (binding);
              }
              catch (...) {
                  rollback ();
                  throw;
              }
              if (published != stateful_error_t::none) {
                  rollback ();
                  return std::make_pair (std::pair{published, stream_binding_t{}},
                                         std::move (displaced));
              }
          }
          // In-flight requests survive relocation, but the old Close and its pushes
          // belong to the retired binding. Only discard them after publication succeeds.
          auto &drain = *state.bindings.at (actor_id).ingress_drain;
          drain.close_turns = 0;
          for (auto &push : drain.deferred_pushes)
              push (nullptr, resume);
          drain.deferred_pushes.clear ();
          drain.accepts_ingress = true;
          const auto pending =
            _pending_bindings.find (std::make_pair (actor_id, binding.binding_generation));
          if (pending != _pending_bindings.end ()) {
              for (auto &operation : pending->second.operations)
                  operation.invoke (&binding, resume);
              _pending_bindings.erase (pending);
          }
          notify_changed ();
          return std::make_pair (std::pair{stateful_error_t::none, std::move (binding)},
                                 std::move (displaced));
      });
    settle_held_relays (std::move (displaced), message_flow_reason_t::stale_target);
    for (auto &resume_submission : resume)
        resume_submission ();
    return result;
}

std::pair<stateful_error_t, std::optional<stream_binding_t>>
stream_session_registry_t::unbind (const stream_binding_t &binding)
{
    retired_ingress_t retired;
    auto [result, discarded] = _lane.run_sync ([this, &binding, &retired] {
        std::vector<stream_held_relay_t> discarded;
        const auto current = _connections.find (binding.connection.connection_id);
        if (current == _connections.end () || current->second.connection != binding.connection
            || !current->second.bindings.contains (binding.actor.key)
            || current->second.bindings.at (binding.actor.key).binding.binding_generation
                 != binding.binding_generation
            || current->second.bindings.at (binding.actor.key).binding.actor.object_generation
                 != binding.actor.object_generation) {
            return std::make_pair (
              std::make_pair (stateful_error_t::conflict, std::optional<stream_binding_t>{}),
              std::move (discarded));
        }
        auto &aggregate = current->second.bindings.at (binding.actor.key);
        auto removed = aggregate.binding;
        retire_ingress_unlocked (*aggregate.ingress_drain, retired);
        for (auto &settle : take_held_relays_unlocked (aggregate))
            discarded.push_back (std::move (settle));
        current->second.bindings.erase (binding.actor.key);
        const auto indexed = _actor_bindings.find (binding.actor.key);
        if (indexed != _actor_bindings.end () && indexed->second.connection == binding.connection
            && indexed->second.binding_generation == binding.binding_generation)
            _actor_bindings.erase (indexed);
        notify_changed ();
        return std::make_pair (
          std::make_pair (stateful_error_t::none, std::make_optional (std::move (removed))),
          std::move (discarded));
    });
    settle_retired_ingress (std::move (retired));
    settle_held_relays (std::move (discarded), message_flow_reason_t::target_closed);
    return result;
}

stateful_error_t stream_session_registry_t::restore (const stream_binding_t &binding)
{
    return _lane.run_sync ([this, &binding] {
        if (_all_sealed) {
            return stateful_error_t::moving;
        }
        const auto current = _connections.find (binding.connection.connection_id);
        if (current == _connections.end () || current->second.closing
            || current->second.connection != binding.connection) {
            return stateful_error_t::conflict;
        }

        const auto indexed = _actor_bindings.find (binding.actor.key);
        if (indexed != _actor_bindings.end ()
            && (indexed->second.connection != binding.connection
                || indexed->second.binding_generation != binding.binding_generation)) {
            return stateful_error_t::conflict;
        }
        const auto local = current->second.bindings.find (binding.actor.key);
        if (local != current->second.bindings.end ()
            && (local->second.binding != binding || local->second.barrier_token)) {
            return stateful_error_t::conflict;
        }

        session_binding_aggregate_t aggregate;
        aggregate.binding = binding;
        current->second.bindings[binding.actor.key] = std::move (aggregate);
        _actor_bindings[binding.actor.key] =
          actor_binding_locator_t{binding.connection, binding.binding_generation};
        if (_next_binding_generation <= binding.binding_generation
            && binding.binding_generation != std::numeric_limits<std::uint64_t>::max ()) {
            _next_binding_generation = binding.binding_generation + 1;
        }
        return stateful_error_t::none;
    });
}

std::pair<stateful_error_t, std::optional<stream_dispatch_t>>
stream_session_registry_t::admit_inbound (const stream_binding_t &binding)
{
    return _lane.run_sync (
      [this, &binding] () -> std::pair<stateful_error_t, std::optional<stream_dispatch_t>> {
          if (_all_sealed)
              return {stateful_error_t::moving, std::nullopt};
          const auto current = _connections.find (binding.connection.connection_id);
          if (current == _connections.end () || current->second.closing
              || current->second.connection != binding.connection
              || !current->second.bindings.contains (binding.actor.key)
              || current->second.bindings.at (binding.actor.key).binding != binding) {
              return {stateful_error_t::conflict, std::nullopt};
          }
          auto &aggregate = current->second.bindings.at (binding.actor.key);
          if (aggregate.barrier_token)
              return {stateful_error_t::moving, std::nullopt};
          if (aggregate.next_inbound_sequence == std::numeric_limits<std::uint64_t>::max ()) {
              return {stateful_error_t::conflict, std::nullopt};
          }
          const auto sequence = aggregate.next_inbound_sequence;
          if (!admit_ingress_unlocked (*aggregate.ingress_drain, binding.binding_generation,
                                       sequence))
              return {stateful_error_t::conflict, std::nullopt};
          ++aggregate.next_inbound_sequence;
          return {stateful_error_t::none,
                  stream_dispatch_t{binding, sequence, aggregate.ingress_drain}};
      });
}

std::pair<stateful_error_t, std::optional<stream_dispatch_t>>
stream_session_registry_t::admit_inbound (const std::string &connection_id,
                                          std::uint64_t binding_generation,
                                          const std::string &actor_id,
                                          std::uint64_t expected_sequence,
                                          std::chrono::milliseconds timeout,
                                          std::function<stream_relay_delivery_t ()> retain)
{
    if (connection_id.empty () || binding_generation == 0 || actor_id.empty ()
        || expected_sequence == 0 || timeout < std::chrono::milliseconds::zero ()) {
        return {stateful_error_t::invalid, std::nullopt};
    }
    using result_t = std::pair<stateful_error_t, std::optional<stream_dispatch_t>>;
    const auto attempt = [this, &connection_id, binding_generation, &actor_id, expected_sequence,
                          &retain] {
        return _lane.run_sync (
          [this, &connection_id, binding_generation, &actor_id, expected_sequence, &retain] {
              std::optional<result_t> result;
              const auto connection = _connections.find (connection_id);
              const auto aggregate = current_aggregate_unlocked (actor_id);
              if (connection == _connections.end () || aggregate == nullptr
                  || aggregate->binding.connection != connection->second.connection
                  || aggregate->binding.binding_generation != binding_generation
                  || !aggregate->ingress_drain->accepts_ingress) {
                  result.emplace (stateful_error_t::conflict, std::nullopt);
              } else if (!_all_sealed && aggregate->barrier_token && retain
                         && aggregate->next_inbound_sequence == expected_sequence
                         && aggregate->next_inbound_sequence
                              != std::numeric_limits<std::uint64_t>::max ()) {
                  const auto sequence = aggregate->next_inbound_sequence;
                  stream_held_relay_t held{
                    stream_dispatch_t{aggregate->binding, sequence, aggregate->ingress_drain},
                    retain ()};
                  aggregate->held_relays.push_back (std::move (held));
                  ++aggregate->next_inbound_sequence;
                  result.emplace (stateful_error_t::none, std::nullopt);
              } else if (!_all_sealed && !aggregate->barrier_token) {
                  if (aggregate->next_inbound_sequence > expected_sequence
                      || aggregate->next_inbound_sequence
                           == std::numeric_limits<std::uint64_t>::max ()) {
                      result.emplace (stateful_error_t::conflict, std::nullopt);
                  } else if (aggregate->next_inbound_sequence == expected_sequence) {
                      const auto sequence = aggregate->next_inbound_sequence;
                      if (!admit_ingress_unlocked (*aggregate->ingress_drain, binding_generation,
                                                   sequence)) {
                          result.emplace (stateful_error_t::conflict, std::nullopt);
                      } else {
                          ++aggregate->next_inbound_sequence;
                          notify_changed ();
                          result.emplace (stateful_error_t::none,
                                          stream_dispatch_t{aggregate->binding, sequence,
                                                            aggregate->ingress_drain});
                      }
                  }
              }
              return std::make_pair (std::move (result),
                                     _changed_generation.load (std::memory_order_acquire));
          });
    };

    auto [result, observed_generation] = attempt ();
    if (result)
        return std::move (*result);
    if (timeout == std::chrono::milliseconds::zero ())
        return {stateful_error_t::moving, std::nullopt};
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    for (;;) {
        std::unique_lock lock (_changed_mutex);
        if (!_changed.wait_until (lock, deadline, [&] {
                return _changed_generation.load (std::memory_order_acquire) != observed_generation;
            })) {
            return {stateful_error_t::moving, std::nullopt};
        }
        lock.unlock ();
        std::tie (result, observed_generation) = attempt ();
        if (result)
            return std::move (*result);
    }
}

stateful_error_t stream_session_registry_t::complete_inbound (const stream_dispatch_t &dispatch)
{
    auto [result, completion] = _lane.run_sync ([this, &dispatch] {
        if (!dispatch.drain || !dispatch.drain->accepts_completion)
            return std::make_pair (stateful_error_t::conflict,
                                   std::optional<task_completion_source_t<void>>{});
        const auto active = dispatch.drain->active.find (
          {dispatch.binding.binding_generation, dispatch.inbound_sequence});
        if (active == dispatch.drain->active.end ())
            return std::make_pair (stateful_error_t::not_found,
                                   std::optional<task_completion_source_t<void>>{});
        std::optional<task_completion_source_t<void>> completion;
        completion.emplace (std::move (active->second));
        dispatch.drain->active.erase (active);
        notify_changed ();
        return std::make_pair (stateful_error_t::none, std::move (completion));
    });
    if (completion)
        completion->complete (result_t<void>::success ());
    return result;
}

std::pair<stateful_error_t, stream_barrier_t>
stream_session_registry_t::try_seal_actor (const object_ref_t &actor)
{
    if (actor.kind != object_kind_t::actor)
        return {stateful_error_t::invalid, {}};
    return _lane.run_sync ([this, &actor] () -> std::pair<stateful_error_t, stream_barrier_t> {
        auto *affected = current_aggregate_unlocked (actor.key);
        if (affected != nullptr && exact_actor (affected->binding.actor, actor)) {
            if (affected->barrier_token)
                return {stateful_error_t::moving, {}};
            if (!affected->ingress_drain->active.empty ())
                return {stateful_error_t::backpressured, {}};
        } else {
            affected = nullptr;
        }
        if (_next_barrier_token == 0)
            return {stateful_error_t::conflict, {}};
        const auto token = _next_barrier_token++;
        if (affected != nullptr)
            affected->barrier_token = token;
        _barriers.emplace (token, actor);
        return {stateful_error_t::none, stream_barrier_t{token, actor}};
    });
}

stateful_error_t stream_session_registry_t::abort_barrier (const stream_barrier_t &barrier)
{
    const auto result = _lane.run_sync ([this, &barrier] {
        const auto found = _barriers.find (barrier.token);
        if (found == _barriers.end () || !exact_actor (found->second, barrier.actor))
            return stateful_error_t::not_found;
        _barriers.erase (found);
        return stateful_error_t::none;
    });
    if (result == stateful_error_t::none)
        start_held_relay_drain (barrier.actor.key);
    return result;
}

stateful_error_t stream_session_registry_t::commit_barrier (const stream_barrier_t &barrier,
                                                            const object_ref_t &target)
{
    const auto result = _lane.run_sync ([this, &barrier, &target] {
        const auto found = _barriers.find (barrier.token);
        if (found == _barriers.end () || !exact_actor (found->second, barrier.actor)
            || target.kind != object_kind_t::actor || target.key != barrier.actor.key
            || target.object_generation != barrier.actor.object_generation
            || target.authority_owner_generation <= barrier.actor.authority_owner_generation)
            return stateful_error_t::conflict;
        if (auto *aggregate = current_aggregate_unlocked (barrier.actor.key)) {
            if (!aggregate->barrier_token || *aggregate->barrier_token != barrier.token
                || !exact_actor (aggregate->binding.actor, barrier.actor))
                return stateful_error_t::conflict;
            aggregate->binding.actor = target;
        }
        _barriers.erase (found);
        return stateful_error_t::none;
    });
    if (result == stateful_error_t::none)
        start_held_relay_drain (barrier.actor.key);
    return result;
}

stream_route_seal_admission_t
stream_session_registry_t::seal_remote_route (const std::string &connection_id,
                                              std::uint64_t binding_generation,
                                              const std::string &actor_id,
                                              std::uint64_t object_generation,
                                              std::uint64_t expected_owner_lease_generation)
{
    return _lane.run_sync ([this, &connection_id, binding_generation, &actor_id, object_generation,
                            expected_owner_lease_generation] {
        return seal_remote_route_unlocked (connection_id, binding_generation, actor_id,
                                           object_generation, expected_owner_lease_generation);
    });
}

task_t<stream_route_seal_admission_t>
stream_session_registry_t::seal_remote_route (const std::string &connection_id,
                                              std::uint64_t binding_generation,
                                              const std::string &actor_id,
                                              std::uint64_t object_generation,
                                              std::uint64_t expected_owner_lease_generation,
                                              protocol::relocation_id_t relocation)
{
    using completion_t = task_completion_source_t<stream_route_seal_admission_t>;
    std::shared_ptr<completion_t> pending;
    const auto admitted = co_await _lane.run_task ([&] {
        if (current_aggregate_unlocked (actor_id) != nullptr)
            return std::optional (seal_remote_route_unlocked (connection_id, binding_generation,
                                                              actor_id, object_generation,
                                                              expected_owner_lease_generation));
        const auto key = std::make_pair (actor_id, binding_generation);
        const auto binding = _pending_bindings.find (key);
        const auto connection = _connections.find (connection_id);
        if (binding == _pending_bindings.end () || connection == _connections.end ()
            || binding->second.object_generation != object_generation
            || binding->second.connection != connection->second.connection)
            return std::optional (
              stream_route_seal_admission_t{stateful_error_t::none,
                                            std::nullopt,
                                            {},
                                            0,
                                            protocol::pb::SESSION_SEAL_RESULT_BINDING_ABSENT});
        pending = std::make_shared<completion_t> ();
        binding->second.operations.emplace_back (pending_submission_t::operation_record_t{
          [this, connection_id, binding_generation, actor_id, object_generation,
           expected_owner_lease_generation,
           pending] (const stream_binding_t *resolved,
                     pending_submission_t::completion_list_t &completions) {
              auto result = std::make_shared<result_t<stream_route_seal_admission_t>> (
                result_t<stream_route_seal_admission_t>::success (stream_route_seal_admission_t{}));
              try {
                  *result = result_t<stream_route_seal_admission_t>::success (
                    resolved == nullptr
                      ? stream_route_seal_admission_t{stateful_error_t::none,
                                                      std::nullopt,
                                                      {},
                                                      0,
                                                      protocol::pb::
                                                        SESSION_SEAL_RESULT_BINDING_ABSENT}
                      : seal_remote_route_unlocked (connection_id, binding_generation, actor_id,
                                                    object_generation,
                                                    expected_owner_lease_generation));
              }
              catch (...) {
                  *result = detail::result_access_t::failure<stream_route_seal_admission_t> (
                    std::current_exception ());
              }
              completions.emplace_back ([pending, result] {
                  if (*result)
                      pending->complete (result_t<stream_route_seal_admission_t>::success (
                        std::move (*result).value ()));
                  else
                      pending->complete (
                        detail::result_access_t::failure<stream_route_seal_admission_t> (
                          result->exception ()));
              });
          },
          relocation});
        notify_changed ();
        return std::optional<stream_route_seal_admission_t>{};
    });
    if (admitted)
        co_return *admitted;
    co_return co_await pending->task ();
}

void stream_session_registry_t::abort_remote_route_seal (const std::string &connection_id,
                                                         std::uint64_t binding_generation,
                                                         const std::string &actor_id,
                                                         std::uint64_t object_generation,
                                                         protocol::relocation_id_t relocation)
{
    std::vector<std::function<void ()>> completions;
    _lane.run_sync ([&] {
        const auto pending = _pending_bindings.find (std::make_pair (actor_id, binding_generation));
        if (pending == _pending_bindings.end ()
            || pending->second.object_generation != object_generation)
            return;
        const auto connection = _connections.find (connection_id);
        if (connection == _connections.end ()
            || connection->second.connection != pending->second.connection)
            return;
        auto &operations = pending->second.operations;
        for (auto operation = operations.begin (); operation != operations.end (); ++operation) {
            if (operation->relocation && *operation->relocation == relocation) {
                operation->invoke (nullptr, completions);
                operations.erase (operation);
                notify_changed ();
                break;
            }
        }
    });
    for (auto &complete : completions)
        complete ();
}

stream_route_seal_admission_t stream_session_registry_t::seal_remote_route_unlocked (
  const std::string &connection_id,
  std::uint64_t binding_generation,
  const std::string &actor_id,
  std::uint64_t object_generation,
  std::uint64_t expected_owner_lease_generation)
{
    auto *aggregate = current_aggregate_unlocked (actor_id);
    if (aggregate == nullptr)
        return {stateful_error_t::none,
                std::nullopt,
                {},
                0,
                protocol::pb::SESSION_SEAL_RESULT_BINDING_ABSENT};
    const auto connection = _connections.find (connection_id);
    if (connection == _connections.end ()
        || aggregate->binding.connection != connection->second.connection
        || aggregate->binding.binding_generation != binding_generation)
        return {stateful_error_t::not_found, std::nullopt, {}, 0};
    const auto last_sequence = aggregate->next_inbound_sequence - 1;
    const auto active = !aggregate->ingress_drain->active.empty ();
    /* Session-Actor binding §8.1: authority and lease fences belong to the
       transport and the target owner CAS. */
    if (aggregate->binding.actor.kind != object_kind_t::actor
        || aggregate->binding.actor.key != actor_id
        || aggregate->binding.actor.object_generation != object_generation
        || expected_owner_lease_generation < aggregate->binding.owner_lease_generation
        || aggregate->barrier_token || _next_barrier_token == 0)
        return {stateful_error_t::conflict, aggregate->binding, {}, last_sequence};
    const auto token = _next_barrier_token++;
    const stream_barrier_t barrier{token, aggregate->binding.actor};
    aggregate->barrier_token = token;
    _barriers.emplace (token, aggregate->binding.actor);
    return {active ? stateful_error_t::backpressured : stateful_error_t::none, aggregate->binding,
            barrier, last_sequence};
}

bool stream_session_registry_t::remote_route_seal_ready (const stream_barrier_t &barrier) const
{
    return _lane.run_sync ([this, &barrier] {
        const auto found = _barriers.find (barrier.token);
        if (found == _barriers.end () || !exact_actor (found->second, barrier.actor))
            return false;
        const auto *aggregate = current_aggregate_unlocked (barrier.actor.key);
        if (aggregate == nullptr)
            return true;
        return aggregate->ingress_drain->active.empty ();
    });
}

bool stream_session_registry_t::close_remote_route_seal (const stream_barrier_t &barrier)
{
    retired_ingress_t retired;
    auto [closed, discarded, close_connection] = _lane.run_sync (
      [this, &barrier,
       &retired] () -> std::tuple<bool, std::vector<stream_held_relay_t>, std::function<void ()>> {
          const auto found = _barriers.find (barrier.token);
          if (found == _barriers.end () || !exact_actor (found->second, barrier.actor))
              return {false, {}, {}};
          auto *aggregate = current_aggregate_unlocked (barrier.actor.key);
          if (aggregate == nullptr || !aggregate->barrier_token
              || *aggregate->barrier_token != barrier.token)
              return {false, {}, {}};
          const auto connection = aggregate->binding.connection;
          const auto connection_found = _connections.find (connection.connection_id);
          if (connection_found == _connections.end ()
              || connection_found->second.connection != connection)
              return {false, {}, {}};
          // Fence new work now. Ordinary close owns the sole disconnect snapshot.
          auto &state = connection_found->second;
          state.closing = true;
          auto close_connection = std::move (state.close_connection);
          std::vector<stream_held_relay_t> discarded;
          for (auto &[actor_id, binding] : state.bindings) {
              retire_ingress_unlocked (*binding.ingress_drain, retired);
              if (binding.barrier_token)
                  _barriers.erase (*binding.barrier_token);
              const auto indexed = _actor_bindings.find (actor_id);
              if (indexed != _actor_bindings.end () && indexed->second.connection == connection)
                  _actor_bindings.erase (indexed);
              for (auto &settle : take_held_relays_unlocked (binding))
                  discarded.push_back (std::move (settle));
          }
          notify_changed ();
          return {true, std::move (discarded), std::move (close_connection)};
      });
    if (!closed)
        return false;
    settle_retired_ingress (std::move (retired));
    settle_held_relays (std::move (discarded), message_flow_reason_t::target_closed);
    if (close_connection)
        close_connection ();
    return true;
}

bool stream_session_registry_t::remote_route_sealed (const std::string &actor_id) const
{
    return _lane.run_sync ([this, &actor_id] {
        const auto *aggregate = current_aggregate_unlocked (actor_id);
        return aggregate != nullptr && aggregate->barrier_token.has_value ();
    });
}

task_t<result_t<void>>
stream_session_registry_t::submit_outbound (const std::string &actor_id,
                                            std::uint64_t object_generation,
                                            std::uint64_t binding_generation,
                                            const dispatch_options_t &dispatch,
                                            const void *context,
                                            outbound_submit_t submit,
                                            stream_push_diagnostics_t push_diagnostics,
                                            bool report_transport_drop,
                                            bool wait_for_close)
{
    std::shared_ptr<task_completion_source_t<pending_push_result_t>> pending_completion;
    bool queued = false;
    detail::message_flow_tracer_t tracer (dispatch);
    const bool trace_drop = tracer.enabled_for (message_flow_outcome_t::dropped);
    const bool trace_transport_drop = trace_drop && report_transport_drop;
    std::shared_ptr<const std::string> matched_session;
    std::optional<message_flow_reason_t> reason = message_flow_reason_t::stale_target;
    std::optional<dispatch_error_reason_t> error_reason;
    auto terminal = result_t<void>::success ();
    try {
        auto submitted = _lane.run_sync ([&] () -> std::optional<task_t<void>> {
            const auto *aggregate = current_aggregate_unlocked (actor_id);
            const bool current = aggregate && aggregate->binding.actor.kind == object_kind_t::actor
                                 && aggregate->binding.binding_generation == binding_generation
                                 && aggregate->binding.actor.object_generation == object_generation;
            if (!current || (wait_for_close && aggregate->ingress_drain->close_turns != 0)) {
                const auto pending =
                  _pending_bindings.find (std::make_pair (actor_id, binding_generation));
                if (!current
                    && (pending == _pending_bindings.end ()
                        || pending->second.object_generation != object_generation))
                    return std::nullopt;
                pending_completion =
                  std::make_shared<task_completion_source_t<pending_push_result_t>> ();
                auto *diagnostics = &push_diagnostics;
                pending_submission_t::operation_t deliver =
                  [this, actor_id, context, submit, diagnostics, trace_transport_drop,
                   pending_completion] (const stream_binding_t *binding,
                                        pending_submission_t::completion_list_t &completions) {
                      auto result = std::make_shared<pending_push_result_t> ();
                      if (binding == nullptr) {
                          result->stale = true;
                      } else {
                          if (trace_transport_drop) {
                              const auto found =
                                _connections.find (binding->connection.connection_id);
                              if (found != _connections.end ()
                                  && found->second.connection == binding->connection)
                                  result->matched_session = found->second.diagnostic_id;
                          }
                          try {
                              result->submitted = std::make_shared<task_t<void>> (
                                submit (context, *binding, diagnostics));
                          }
                          catch (...) {
                              result->failure = std::current_exception ();
                          }
                      }
                      completions.emplace_back ([pending_completion, result] () mutable {
                          pending_completion->complete (
                            result_t<pending_push_result_t>::success (std::move (*result)));
                      });
                  };
                if (current) {
                    aggregate->ingress_drain->deferred_pushes.emplace_back (std::move (deliver));
                } else {
                    pending->second.operations.emplace_back (
                      pending_submission_t::operation_record_t{
                        [this, actor_id, wait_for_close, deliver = std::move (deliver)] (
                          const stream_binding_t *binding,
                          pending_submission_t::completion_list_t &completions) mutable {
                            if (binding && wait_for_close) {
                                const auto *bound = current_aggregate_unlocked (actor_id);
                                if (bound
                                    && bound->binding.binding_generation
                                         == binding->binding_generation
                                    && bound->ingress_drain->close_turns != 0) {
                                    bound->ingress_drain->deferred_pushes.emplace_back (
                                      std::move (deliver));
                                    return;
                                }
                            }
                            deliver (binding, completions);
                        },
                        std::nullopt});
                    notify_changed ();
                }
                queued = true;
                return std::nullopt;
            }
            if (trace_transport_drop)
                matched_session =
                  _connections.at (aggregate->binding.connection.connection_id).diagnostic_id;
            return submit (context, aggregate->binding, &push_diagnostics);
        });
        if (queued) {
            auto pending = co_await pending_completion->task ();
            if (pending.failure)
                std::rethrow_exception (pending.failure);
            if (pending.stale) {
                terminal =
                  result_t<void>::failure (framework_error_kind_t::unavailable,
                                           "Actor bound Session fence is no longer current");
            } else {
                matched_session = std::move (pending.matched_session);
                co_await *pending.submitted;
                co_return result_t<void>::success ();
            }
        } else if (submitted) {
            co_await *submitted;
            co_return result_t<void>::success ();
        } else {
            terminal = result_t<void>::failure (framework_error_kind_t::unavailable,
                                                "Actor bound Session fence is no longer current");
        }
    }
    catch (const zlink::submit_error_t &error) {
        if (error.result () != zlink::submit_result_t::not_supported)
            throw;
        // The Core writer only propagates this refusal for local unreliable pushes (§5).
        co_return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                           "Bound STREAM Session has no unreliable push route");
    }
    catch (const framework_exception_t &error) {
        if (push_diagnostics.drop_reason)
            reason = push_diagnostics.drop_reason;
        else if (error.kind () == framework_error_kind_t::shutting_down)
            reason = message_flow_reason_t::shutdown;
        else if (error.kind () == framework_error_kind_t::unavailable)
            reason = message_flow_reason_t::target_closed;
        else if (detail_boundary_state (error) == detail::boundary_error_t::message_size) {
            reason.reset ();
            error_reason = dispatch_error_reason_t::encode_error;
        } else
            throw;
        terminal = detail::current_exception_result<void> ();
        if (!trace_transport_drop)
            co_return terminal;
    }
    if (!trace_drop)
        co_return terminal;
    const flow_context_t::scope_t no_ambient_flow (std::nullopt);
    tracer.trace (message_flow_outcome_t::dropped, [&] {
        const auto source_node_rid = push_diagnostics.source_node_rid;
        return message_flow_event_t{
          .outcome = message_flow_outcome_t::dropped,
          .surface = dispatch_error_surface_t::stream_session,
          .message_kind = dispatch_message_kind_t::send,
          .source_rid = source_node_rid.empty ()
                          ? std::nullopt
                          : std::optional (zlink::routing_id_t::from (source_node_rid.data (),
                                                                      source_node_rid.size ())
                                             .to_string ()),
          .actor_id = actor_id,
          .error_reason = error_reason,
          .error_action = dispatch_error_action_t::drop,
          .detail_stage = "session_owner_push",
          .detail_result = tracer.enabled (message_flow_log_mode_t::detailed) && terminal.error ()
                             ? std::optional<std::string> (terminal.error ()->what ())
                             : std::nullopt,
          .reason = reason,
          .stream_session_id = matched_session ? std::optional (*matched_session) : std::nullopt};
    });
    co_return terminal;
}

void stream_session_registry_t::drop_held_relays (message_flow_reason_t reason)
{
    auto held = _lane.run_sync ([this] {
        std::vector<stream_held_relay_t> held;
        for (auto &[_, connection] : _connections)
            for (auto &[__, aggregate] : connection.bindings)
                for (auto &record : take_held_relays_unlocked (aggregate))
                    held.push_back (std::move (record));
        return held;
    });
    settle_held_relays (std::move (held), reason);
}

void stream_session_registry_t::start_held_relay_drain (std::string actor_id)
{
    auto [lifetime, barrier_token] =
      _lane.run_sync ([this, &actor_id] () -> std::pair<stream_relay_delivery_t, std::uint64_t> {
          auto *aggregate = current_aggregate_unlocked (actor_id);
          if (!aggregate || !aggregate->barrier_token)
              return {};
          if (aggregate->held_relays.empty ()) {
              aggregate->barrier_token.reset ();
              notify_changed ();
              return {};
          }
          return {aggregate->held_relays.front ().deliver, *aggregate->barrier_token};
      });
    if (!lifetime)
        return;
    auto pending =
      std::make_shared<task_t<void>> (runtime::handler_coroutine_executor ().submit<void> (
        [this, lifetime, actor_id, barrier_token] () -> boost::asio::awaitable<result_t<void>> {
            co_return co_await runtime::await_task_result (
              drain_held_relays (actor_id, barrier_token));
        }));
    detail::observe_task_completion (
      *pending, [this, pending, lifetime, actor_id, barrier_token] (const result_t<void> &result) {
          if (!result) {
              auto discarded = _lane.run_sync ([this, &actor_id, barrier_token] {
                  auto *aggregate = current_aggregate_unlocked (actor_id);
                  if (!aggregate || aggregate->barrier_token != barrier_token)
                      return std::vector<stream_held_relay_t>{};
                  auto held = take_held_relays_unlocked (*aggregate);
                  aggregate->barrier_token.reset ();
                  notify_changed ();
                  return held;
              });
              settle_held_relays (std::move (discarded),
                                  detail::message_flow_reason_from_error (result.error ()));
          }
      });
}

task_t<void> stream_session_registry_t::drain_held_relays (std::string actor_id,
                                                           std::uint64_t barrier_token)
{
    // The last callback retains the owner until the final lane turn releases the seal.
    std::shared_ptr<stream_held_relay_t> held;
    for (;;) {
        auto next = co_await _lane.run_task (
          [this, &actor_id, barrier_token] () -> std::optional<stream_held_relay_t> {
              auto *aggregate = current_aggregate_unlocked (actor_id);
              if (!aggregate || aggregate->barrier_token != barrier_token)
                  return std::nullopt;
              if (aggregate->held_relays.empty ()) {
                  aggregate->barrier_token.reset ();
                  notify_changed ();
                  return std::nullopt;
              }
              auto next = std::move (aggregate->held_relays.front ());
              aggregate->held_relays.pop_front ();
              next.dispatch.binding = aggregate->binding;
              aggregate->ingress_drain->active.try_emplace (std::make_pair (
                aggregate->binding.binding_generation, next.dispatch.inbound_sequence));
              return next;
          });
        if (!next)
            co_return;
        held = std::make_shared<stream_held_relay_t> (std::move (*next));
        const auto result = co_await runtime::await_result (
          held->deliver (held->dispatch, message_flow_reason_t::stale_target, std::nullopt));
        if (!result) {
            (void) held->deliver (std::nullopt,
                                  detail::message_flow_reason_from_error (result.error ()), result);
            result.value ();
        }
    }
}

stream_route_admission_t
stream_session_registry_t::commit_remote_route (const std::string &connection_id,
                                                std::uint64_t binding_generation,
                                                const std::string &actor_id,
                                                std::uint64_t object_generation,
                                                object_ref_t target,
                                                std::uint64_t target_node_generation,
                                                std::uint64_t target_owner_lease_generation,
                                                route_terminal_commit_t commit_terminal)
{
    std::exception_ptr hook_error;
    auto admission = _lane.run_sync (
      [this, &connection_id, binding_generation, &actor_id, object_generation,
       target = std::move (target), target_node_generation, target_owner_lease_generation,
       &commit_terminal, &hook_error] () mutable -> stream_route_admission_t {
          const auto connection = _connections.find (connection_id);
          auto *aggregate = current_aggregate_unlocked (actor_id);
          if (connection == _connections.end () || aggregate == nullptr
              || aggregate->binding.connection != connection->second.connection
              || aggregate->binding.binding_generation != binding_generation) {
              return {stateful_error_t::not_found, std::nullopt, 0};
          }
          const auto last_sequence = aggregate->next_inbound_sequence - 1;
          if (aggregate->binding.actor.kind != object_kind_t::actor
              || aggregate->binding.actor.object_generation != object_generation
              || !aggregate->barrier_token || !_barriers.contains (*aggregate->barrier_token)
              || !exact_actor (_barriers.at (*aggregate->barrier_token), aggregate->binding.actor)
              || target.kind != object_kind_t::actor || target.key != actor_id
              || target.object_generation != object_generation || target_node_generation == 0
              || target_owner_lease_generation == 0 || !aggregate->ingress_drain->active.empty ()) {
              return {stateful_error_t::conflict, aggregate->binding, last_sequence};
          }
          auto next = aggregate->binding;
          next.actor = std::move (target);
          next.target_node_generation = target_node_generation;
          next.owner_lease_generation = target_owner_lease_generation;
          aggregate->binding = next;
          _barriers.erase (*aggregate->barrier_token);
          stream_route_admission_t admission{stateful_error_t::none, next, last_sequence};
          notify_changed ();
          /* The registry binding and its Actor-gateway projection are one
             * publication boundary. In particular, a boundSessionSend(36)
             * must not observe the target route committed above before the
             * gateway has advanced to that same route.
             *
             * This internal callback must not re-enter this registry. It is
             * non-veto: projection failure neither rolls back nor hides the
             * committed binding once this lane turn completes. */
          hook_error = invoke_route_terminal (commit_terminal, admission);
          return admission;
      });
    return finish_remote_route (actor_id, std::move (admission), hook_error);
}

stream_route_admission_t
stream_session_registry_t::acknowledge_remote_abort (const std::string &connection_id,
                                                     std::uint64_t binding_generation,
                                                     const std::string &actor_id,
                                                     std::uint64_t object_generation,
                                                     route_terminal_commit_t commit_terminal)
{
    std::exception_ptr hook_error;
    auto admission = _lane.run_sync ([this, &connection_id, binding_generation, &actor_id,
                                      object_generation, &commit_terminal,
                                      &hook_error] () -> stream_route_admission_t {
        const auto connection = _connections.find (connection_id);
        auto *aggregate = current_aggregate_unlocked (actor_id);
        if (connection == _connections.end () || aggregate == nullptr
            || aggregate->binding.connection != connection->second.connection
            || aggregate->binding.binding_generation != binding_generation) {
            return {stateful_error_t::not_found, std::nullopt, 0};
        }
        const auto last_sequence = aggregate->next_inbound_sequence - 1;
        if (aggregate->binding.actor.kind != object_kind_t::actor
            || aggregate->binding.actor.object_generation != object_generation
            || !aggregate->barrier_token || !_barriers.contains (*aggregate->barrier_token)
            || !exact_actor (_barriers.at (*aggregate->barrier_token), aggregate->binding.actor)) {
            return {stateful_error_t::conflict, aggregate->binding, last_sequence};
        }
        _barriers.erase (*aggregate->barrier_token);
        stream_route_admission_t admission{stateful_error_t::none, aggregate->binding,
                                           last_sequence};
        notify_changed ();
        hook_error = invoke_route_terminal (commit_terminal, admission);
        return admission;
    });
    return finish_remote_route (actor_id, std::move (admission), hook_error);
}

stream_route_admission_t stream_session_registry_t::finish_remote_route (
  const std::string &actor_id, stream_route_admission_t admission, std::exception_ptr hook_error)
{
    if (admission.error == stateful_error_t::none)
        start_held_relay_drain (actor_id);
    if (hook_error)
        std::rethrow_exception (hook_error);
    return admission;
}

std::optional<stream_binding_t>
stream_session_registry_t::current_binding (const std::string &actor_id) const
{
    return _lane.run_sync ([this, &actor_id] {
        const auto *aggregate = current_aggregate_unlocked (actor_id);
        return aggregate == nullptr ? std::nullopt : std::make_optional (aggregate->binding);
    });
}

bool stream_session_registry_t::try_seal_all ()
{
    return _lane.run_sync ([this] {
        if (_all_sealed)
            return true;
        for (const auto &[_, state] : _connections) {
            for (const auto &[__, aggregate] : state.bindings)
                if (!aggregate.ingress_drain->active.empty ())
                    return false;
        }
        _all_sealed = true;
        return true;
    });
}

void stream_session_registry_t::release_all () noexcept
{
    _lane.run_sync ([this] {
        _all_sealed = false;
        notify_changed ();
    });
}

void stream_session_registry_t::force_close_all () noexcept
{
    retired_ingress_t retired;
    auto closed = _lane.run_sync ([this, &retired] {
        decltype (_connections) closed;
        _all_sealed = true;
        _barriers.clear ();
        _actor_bindings.clear ();
        for (auto &[_, connection] : _connections) {
            for (auto &[__, aggregate] : connection.bindings) {
                retire_ingress_unlocked (*aggregate.ingress_drain, retired);
            }
        }
        closed.swap (_connections);
        decltype (_pending_bindings) pending;
        pending.swap (_pending_bindings);
        notify_changed ();
        return std::make_pair (std::move (closed), std::move (pending));
    });
    settle_retired_ingress (std::move (retired));
    std::vector<std::function<void ()>> pending_completions;
    for (auto &[_, pending] : closed.second)
        for (auto &operation : pending.operations)
            operation.invoke (nullptr, pending_completions);
    for (auto &complete : pending_completions)
        complete ();
    for (auto &[_, connection] : closed.first)
        for (auto &[__, aggregate] : connection.bindings)
            settle_held_relays (take_held_relays_unlocked (aggregate),
                                message_flow_reason_t::shutdown);
}

bool stream_session_registry_t::is_current (const stream_binding_t &binding) const
{
    return _lane.run_sync ([this, &binding] {
        const auto current = _connections.find (binding.connection.connection_id);
        return current != _connections.end () && !current->second.closing
               && current->second.connection == binding.connection
               && current->second.bindings.contains (binding.actor.key)
               && current->second.bindings.at (binding.actor.key).binding == binding;
    });
}

stream_session_registry_t::session_binding_aggregate_t *
stream_session_registry_t::current_aggregate_unlocked (const std::string &actor_id)
{
    const auto indexed = _actor_bindings.find (actor_id);
    if (indexed == _actor_bindings.end ())
        return nullptr;
    const auto connection = _connections.find (indexed->second.connection.connection_id);
    if (connection == _connections.end ()
        || connection->second.connection != indexed->second.connection)
        return nullptr;
    const auto aggregate = connection->second.bindings.find (actor_id);
    if (aggregate == connection->second.bindings.end ()
        || aggregate->second.binding.binding_generation != indexed->second.binding_generation)
        return nullptr;
    return &aggregate->second;
}

const stream_session_registry_t::session_binding_aggregate_t *
stream_session_registry_t::current_aggregate_unlocked (const std::string &actor_id) const
{
    const auto indexed = _actor_bindings.find (actor_id);
    if (indexed == _actor_bindings.end ())
        return nullptr;
    const auto connection = _connections.find (indexed->second.connection.connection_id);
    if (connection == _connections.end ()
        || connection->second.connection != indexed->second.connection)
        return nullptr;
    const auto aggregate = connection->second.bindings.find (actor_id);
    if (aggregate == connection->second.bindings.end ()
        || aggregate->second.binding.binding_generation != indexed->second.binding_generation)
        return nullptr;
    return &aggregate->second;
}

void stream_session_registry_t::notify_changed () noexcept
{
    {
        std::lock_guard lock (_changed_mutex);
        _changed_generation.fetch_add (1, std::memory_order_release);
    }
    _changed.notify_all ();
    if (!_barriers.empty () && _activity_handler)
        _activity_handler ();
}

std::vector<stream_held_relay_t>
stream_session_registry_t::take_held_relays_unlocked (session_binding_aggregate_t &aggregate)
{
    std::vector<stream_held_relay_t> taken (
      std::make_move_iterator (aggregate.held_relays.begin ()),
      std::make_move_iterator (aggregate.held_relays.end ()));
    aggregate.held_relays.clear ();
    return taken;
}

bool stream_session_registry_t::exact_actor (const object_ref_t &left, const object_ref_t &right)
{
    return left.kind == object_kind_t::actor && right.kind == object_kind_t::actor && left == right;
}

stream_session_registry_t::outbound_reservation_t
stream_session_registry_t::reserve_outbound_state (
  std::shared_ptr<stream_outbound_order_state_t> state,
  std::function<void ()> on_ready,
  bool create_ready_task)
{
    if (!state)
        return {};
    outbound_reservation_t result;
    std::uint64_t token = 0;
    {
        std::lock_guard lock (state->mutex);
        if (state->retired)
            return {};
        token = state->next_token++;
        result.immediate = state->queue.empty ();
        if (!result.immediate && create_ready_task)
            result.ready = std::make_shared<task_completion_source_t<void>> ();
        state->queue.push_back (stream_outbound_order_entry_t{
          token, result.ready, result.immediate ? nullptr : std::move (on_ready)});
    }
    result.ticket = std::make_shared<outbound_turn_t> (state, token);
    return result;
}

void outbound_turn_t::reset () noexcept
{
    const auto token = std::exchange (_token, 0);
    if (!token)
        return;
    auto locked = std::exchange (_state, {}).lock ();
    if (!locked)
        return;
    bool should_drain = false;
    {
        std::lock_guard lock (locked->mutex);
        auto &queue = locked->queue;
        const auto it = std::find_if (queue.begin (), queue.end (),
                                      [token] (const auto &entry) { return entry.token == token; });
        if (it == queue.end ())
            return;
        const bool was_front = (it == queue.begin ());
        queue.erase (it);
        if (was_front && !queue.empty ()) {
            auto next_ready = std::move (queue.front ().ready);
            auto next_callback = std::move (queue.front ().on_ready);
            if (next_ready || next_callback) {
                locked->ready_notifications.emplace_back (std::move (next_ready),
                                                          std::move (next_callback));
                if (!locked->draining) {
                    locked->draining = true;
                    should_drain = true;
                }
            }
        }
    }
    if (!should_drain)
        return;
    struct drain_guard_t
    {
        std::shared_ptr<stream_outbound_order_state_t> state;
        bool active = true;
        ~drain_guard_t ()
        {
            if (!active)
                return;
            std::lock_guard lock (state->mutex);
            state->draining = false;
        }
    } guard{locked};
    for (;;) {
        std::shared_ptr<task_completion_source_t<void>> next_ready;
        std::function<void ()> next_callback;
        {
            std::lock_guard lock (locked->mutex);
            if (locked->ready_notifications.empty ()) {
                locked->draining = false;
                guard.active = false;
                return;
            }
            next_ready = std::move (locked->ready_notifications.front ().first);
            next_callback = std::move (locked->ready_notifications.front ().second);
            locked->ready_notifications.pop_front ();
        }
        if (next_ready) {
            try {
                next_ready->complete (result_t<void>::success ());
            }
            catch (...) {
            }
        }
        if (next_callback) {
            try {
                next_callback ();
            }
            catch (...) {
            }
        }
    }
}

stream_session_registry_t::outbound_reservation_t
stream_session_registry_t::reserve_outbound_entry (const std::string &actor_id,
                                                   std::uint64_t object_generation,
                                                   std::uint64_t binding_generation,
                                                   std::function<void ()> on_ready,
                                                   bool create_ready_task)
{
    auto state = outbound_state (actor_id, object_generation, binding_generation);
    return reserve_outbound_state (std::move (state), std::move (on_ready), create_ready_task);
}

std::shared_ptr<stream_outbound_order_state_t> stream_session_registry_t::outbound_state (
  const std::string &actor_id, std::uint64_t object_generation, std::uint64_t binding_generation)
{
    return _lane.run_sync ([&] () -> std::shared_ptr<stream_outbound_order_state_t> {
        auto *aggregate = current_aggregate_unlocked (actor_id);
        if (!aggregate || aggregate->binding.actor.kind != object_kind_t::actor
            || aggregate->binding.actor.object_generation != object_generation
            || aggregate->binding.binding_generation != binding_generation)
            return nullptr;
        return aggregate->ingress_drain->outbound_order;
    });
}

std::pair<bool, outbound_turn_t>
stream_session_registry_t::reserve_reply_turn (const std::string &actor_id,
                                               std::uint64_t object_generation,
                                               std::uint64_t binding_generation,
                                               const deferred_reply_t &defer)
{
    auto state = outbound_state (actor_id, object_generation, binding_generation);
    if (!state)
        return {true, outbound_turn_t{}};
    std::lock_guard lock (state->mutex);
    if (state->retired)
        return {true, outbound_turn_t{}};
    const auto token = state->next_token++;
    const bool immediate = state->queue.empty ();
    state->queue.push_back ({token, {}, immediate ? nullptr : defer (state, token)});
    return {immediate, immediate ? outbound_turn_t{state, token} : outbound_turn_t{}};
}

std::pair<task_t<void>, std::shared_ptr<void>> stream_session_registry_t::reserve_outbound_slot (
  const std::string &actor_id, std::uint64_t object_generation, std::uint64_t binding_generation)
{
    auto reserved =
      reserve_outbound_entry (actor_id, object_generation, binding_generation, {}, true);
    return {reserved.ready ? reserved.ready->task () : task_t<void> (result_t<void>::success ()),
            std::move (reserved.ticket)};
}

std::pair<bool, std::shared_ptr<void>>
stream_session_registry_t::reserve_outbound_turn (const std::string &actor_id,
                                                  std::uint64_t object_generation,
                                                  std::uint64_t binding_generation,
                                                  std::function<void ()> on_ready)
{
    auto reserved = reserve_outbound_entry (actor_id, object_generation, binding_generation,
                                            std::move (on_ready), false);
    return {reserved.immediate, std::move (reserved.ticket)};
}

} // namespace zlink::framework::runtime::stateful

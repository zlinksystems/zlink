/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/timers/async_delay.hpp"

#include "runtime/protocol/actor_join_recovery_codec.hpp"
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
#include "runtime/protocol/actor_join_recovery_codec.hpp"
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

std::tuple<std::uint64_t, std::uint64_t, std::string>
public_host_runtime_detail::session_relocation_key (
  const protocol::session_relocation_route_t &route)
{
    return std::tuple{route.relocation.high, route.relocation.low, route.actor.actor_id};
}

using public_host_runtime_detail::is_stateful_application;
using public_host_runtime_detail::local_application_query;
using public_host_runtime_detail::stateful_failure_pair;
using public_host_runtime_detail::trace_mesh_host_enabled;
using ::zlink::framework::detail::mesh_trace_enabled;

namespace
{
using public_host_runtime_detail::session_relocation_key;

template <typename Peer> bool peer_route_ready (const Peer &peer, std::uint64_t generation)
{
    return peer && peer->ready && peer->descriptor.lifecycle_generation == generation;
}

bool same_relocation_source_fence (
  const protocol::request_source_fence_t &source,
  const protocol::relocation_coordinator_fence_t &coordinator) noexcept
{
    return source.owner_id == coordinator.owner_id
           && source.lease_generation == coordinator.lease_generation
           && source.node_routing_id == coordinator.node_routing_id
           && source.node_generation == coordinator.node_generation;
}

auto session_relocation_key (const protocol::session_relocation_seal_t &seal)
{
    return std::tuple{seal.relocation.high, seal.relocation.low, seal.actor.actor_id};
}

} // namespace

void public_host_runtime_t::forward_relocation_application (
  const stateful::object_ref_t &owner,
  const stateful::turn_record_t &record,
  const std::vector<std::uint8_t> &target_routing_id,
  std::uint64_t target_generation,
  std::uint64_t target_lease_generation,
  std::chrono::milliseconds window,
  std::optional<std::uint64_t> target_authority_generation)
{
    if (!_stateful_dispatch)
        return;
    auto pending = std::make_shared<task_t<bool>> (_stateful_dispatch->forward_accepted (
      owner, record, target_routing_id, target_generation, target_lease_generation, window,
      target_authority_generation));
    detail::observe_task_completion (
      *pending, [host = shared_from_this (), pending] (const result_t<bool> &) {});
}

void public_host_runtime_t::configure_message_follow_handler (
  std::function<void (const protocol::message_follow_notice_t &)> handler)
{
    _lifecycle_configuration_lane.run_sync ([&] {
        _message_follow_handler = std::move (handler);
        if (_stateful_dispatch)
            _stateful_dispatch->set_local_message_follow_handler (_message_follow_handler);
    });
}

void public_host_runtime_t::configure_actor_join_relocation (
  actor_join_relocation_prepare_validator_t prepare_validator,
  actor_join_recovery_consumer_t recovery_consumer,
  actor_relocation_authority_resolver_t authority_spot_resolver,
  actor_join_recovery_rollback_t recovery_rollback,
  actor_join_committed_authority_adopter_t authority_adopter,
  std::function<task_t<void> ()> discard_unclaimed_admissions)
{
    if (!prepare_validator || !recovery_consumer || !authority_spot_resolver || !authority_adopter)
        throw std::invalid_argument ("Actor Join relocation callbacks must not be empty");
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started)
            throw std::logic_error ("Actor Join relocation must be configured before start");
        _actor_join_relocation_prepare_validator = std::move (prepare_validator);
        _actor_join_recovery_consumer = std::move (recovery_consumer);
        _actor_relocation_authority_resolver = std::move (authority_spot_resolver);
        _actor_join_recovery_rollback = std::move (recovery_rollback);
        _actor_join_committed_authority_adopter = std::move (authority_adopter);
        _discard_unclaimed_actor_join_admissions = std::move (discard_unclaimed_admissions);
    });
}

void public_host_runtime_t::configure_late_session_route_update (
  std::function<void (const protocol::session_relocation_route_t &)> reporter)
{
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started)
            throw std::logic_error ("late Session route reporter must be configured before start");
        _late_session_route_update_reporter = std::move (reporter);
    });
}

task_t<bool>
public_host_runtime_t::send_message_follow (const std::vector<std::uint8_t> &target_routing_id,
                                            const protocol::message_follow_notice_t &notice)
{
    co_return co_await _transport->send_message_follow (target_routing_id, notice);
}

stateful::raw_relocation_replay_coordinator_t &public_host_runtime_t::relocation_wire () noexcept
{
    return *_relocation_wire;
}

void public_host_runtime_t::configure_session_route_owner (
  std::function<std::optional<location_owner_token_t> ()> owner_resolver)
{
    if (!owner_resolver)
        throw std::invalid_argument ("Session route owner resolver is required");
    _lifecycle_configuration_lane.run_sync (
      [&] { _session_route_owner_resolver = std::move (owner_resolver); });
}

task_t<std::pair<bool, std::optional<protocol::session_relocation_sealed_t>>>
public_host_runtime_t::admit_session_relocation_seal (
  const protocol::session_relocation_seal_t &seal,
  const location_owner_token_t &session_owner,
  std::vector<std::uint8_t> response_routing_id,
  session_seal_local_completion_t local_completion,
  const std::function<void (const std::vector<std::uint8_t> &)> &reconcile)
{
    // Session-Actor binding §4: compare with this host's current identity exactly.
    const auto local = status ();
    if (session_owner.lease_generation <= 0
        || !protocol::same_session_owner_identity (
          {seal.session_owner_node_routing_id,
           seal.session_owner_node_generation,
           seal.session_owner_id,
           seal.session_owner_lease_generation,
           {},
           0},
          {local.routing_id ().to_bytes (),
           local.lifecycle_generation (),
           session_owner.owner_id,
           static_cast<std::uint64_t> (session_owner.lease_generation),
           {},
           0})) {
        co_return std::pair{false, std::optional<protocol::session_relocation_sealed_t>{}};
    }

    flush_pending_session_relocation_seals ();
    const auto relocation_key = session_relocation_key (seal);
    struct existing_session_seal_result_t
    {
        bool accepted;
        std::optional<protocol::session_relocation_sealed_t> immediate;
        bool late_consumed;
    };
    const auto existing_result = _relocation_session_terminal_lane.run_sync (
      [&] () -> std::optional<existing_session_seal_result_t> {
          const auto cached = _session_seal_terminals.find (relocation_key);
          if (cached != _session_seal_terminals.end ()) {
              if (cached->second.seal != seal)
                  return existing_session_seal_result_t{false, std::nullopt, false};
              if (cached->second.consumed)
                  return existing_session_seal_result_t{true, std::nullopt, true};
              if (!response_routing_id.empty ())
                  cached->second.response_routing_id = std::move (response_routing_id);
              if (cached->second.ready)
                  return existing_session_seal_result_t{true, cached->second.sealed, false};
              if (local_completion)
                  cached->second.local_completions.push_back (std::move (local_completion));
              return existing_session_seal_result_t{true, std::nullopt, false};
          }
          return std::nullopt;
      });
    if (existing_result) {
        if (existing_result->late_consumed) {
            const auto &logger = detail::dispatch_options_access_t::logger (_options.mesh.dispatch);
            if (logger)
                detail::diagnostic_event_sink_t::log_if_configured (
                  logger, log_level_t::warn, "late_session_relocation_seal", {});
        }
        co_return std::pair{existing_result->accepted, std::move (existing_result->immediate)};
    }

    const auto session_id = stateful::stream_session_registry_t::connection_key (
      zlink::routing_id_t::from (seal.session_routing_id));
    const auto admission = co_await _sessions.seal_remote_route (
      session_id, seal.binding_generation, seal.actor.actor_id, seal.actor.object_generation,
      seal.actor.owner_lease_generation, seal.relocation);
    if (admission.error != stateful::stateful_error_t::none
        && admission.error != stateful::stateful_error_t::backpressured) {
        co_return std::pair{false, std::optional<protocol::session_relocation_sealed_t>{}};
    }

    const protocol::session_relocation_sealed_t ack{seal.relocation,
                                                    seal.coordinator,
                                                    seal.actor,
                                                    seal.session_owner_node_routing_id,
                                                    seal.session_owner_node_generation,
                                                    seal.session_owner_id,
                                                    seal.session_owner_lease_generation,
                                                    seal.session_routing_id,
                                                    seal.binding_generation,
                                                    admission.seal_result};
    const auto ready = admission.seal_result == protocol::pb::SESSION_SEAL_RESULT_BINDING_ABSENT
                       || _sessions.remote_route_seal_ready (admission.barrier);
    bool inserted = false;
    std::optional<protocol::session_relocation_sealed_t> immediate;
    _relocation_session_terminal_lane.run_sync ([&] {
        session_seal_terminal_record_t record{seal,
                                              ack,
                                              admission.barrier,
                                              std::chrono::steady_clock::now ()
                                                + _options.session_relocation_seal_timeout,
                                              false,
                                              ready,
                                              response_routing_id,
                                              {}};
        if (local_completion && !ready)
            record.local_completions.push_back (local_completion);
        // A binding retains only its last closed record. The new seal owns its successor.
        for (auto it = _session_seal_terminals.begin (); it != _session_seal_terminals.end ();) {
            if (it->second.consumed && it->second.seal.actor.actor_id == seal.actor.actor_id)
                it = _session_seal_terminals.erase (it);
            else
                ++it;
        }
        const auto [stored, was_inserted] =
          _session_seal_terminals.emplace (relocation_key, std::move (record));
        lower_relocation_next_due_on_lane (relocation_due_now);
        inserted = was_inserted;
        if (inserted)
            _transport->signal_activity ();
        if (!inserted) {
            if (stored->second.seal != seal) {
                immediate.reset ();
            } else if (stored->second.ready) {
                if (!response_routing_id.empty ())
                    stored->second.response_routing_id = response_routing_id;
                immediate = stored->second.sealed;
            } else {
                if (!response_routing_id.empty ())
                    stored->second.response_routing_id = response_routing_id;
                if (local_completion)
                    stored->second.local_completions.push_back (local_completion);
            }
        } else if (ready) {
            immediate = ack;
        }
    });
    if (!inserted) {
        (void) _sessions.abort_barrier (admission.barrier);
        const auto stored_matches = _relocation_session_terminal_lane.run_sync ([&] {
            const auto stored = _session_seal_terminals.find (relocation_key);
            return stored != _session_seal_terminals.end () && stored->second.seal == seal;
        });
        if (!stored_matches)
            co_return std::pair{false, std::optional<protocol::session_relocation_sealed_t>{}};
    }
    request_peer_reconcile (seal.target_node_routing_id, seal.target_node_generation, reconcile);
    co_return std::pair{true, std::move (immediate)};
}

task_t<bool>
public_host_runtime_t::seal_session_remote (zlink::routing_id_t session_owner_node,
                                            protocol::session_relocation_seal_t seal,
                                            std::chrono::milliseconds timeout,
                                            std::chrono::steady_clock::time_point,
                                            session_relocation_seal_completion_t completion,
                                            foundation::operation_scope_t scope)
{
    if (!completion)
        throw std::invalid_argument ("Session relocation seal requires a completion callback");
    const auto relocation_key = session_relocation_key (seal);
    std::optional<session_relocation_seal_result_t> cached_result;
    const auto journal_admitted = co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto cached = _session_journal_terminals.find (relocation_key);
        if (cached != _session_journal_terminals.end ()) {
            if (cached->second.first != seal)
                return false;
            cached_result = cached->second.second;
        }
        return true;
    });
    if (!journal_admitted)
        co_return false;
    if (cached_result) {
        completion (foundation::operation_terminal_t::completed, std::move (cached_result));
        co_return true;
    }
    const auto expected = seal;
    const auto weak_host = weak_from_this ();
    auto response = std::make_shared<std::function<void (
      foundation::operation_terminal_t, std::optional<protocol::session_relocation_sealed_t>)>> (
      [weak_host, expected, relocation_key, completion = std::move (completion)] (
        foundation::operation_terminal_t terminal,
        std::optional<protocol::session_relocation_sealed_t> reply) mutable {
          if (terminal != foundation::operation_terminal_t::completed) {
              completion (terminal, std::nullopt);
              return;
          }
          try {
              const auto host = weak_host.lock ();
              if (!host || !reply) {
                  completion (foundation::operation_terminal_t::transport_failed, std::nullopt);
                  return;
              }
              const auto &sealed = *reply;
              if (sealed.relocation != expected.relocation
                  || sealed.coordinator != expected.coordinator || sealed.actor != expected.actor
                  || sealed.session_owner_node_routing_id != expected.session_owner_node_routing_id
                  || sealed.session_owner_node_generation != expected.session_owner_node_generation
                  || sealed.session_owner_id != expected.session_owner_id
                  || sealed.session_owner_lease_generation
                       != expected.session_owner_lease_generation
                  || sealed.session_routing_id != expected.session_routing_id
                  || sealed.binding_generation != expected.binding_generation) {
                  completion (foundation::operation_terminal_t::transport_failed, std::nullopt);
                  return;
              }
              if (sealed.seal_result == protocol::pb::SESSION_SEAL_RESULT_BINDING_ABSENT) {
                  completion (terminal, session_relocation_seal_result_t{sealed});
                  return;
              }
              const session_relocation_seal_result_t result{sealed};
              std::optional<session_relocation_seal_result_t> existing_result;
              bool conflicting_terminal = false;
              host->_relocation_session_terminal_lane.run_sync ([&] {
                  const auto [stored, inserted] = host->_session_journal_terminals.emplace (
                    relocation_key, std::pair{expected, result});
                  if (!inserted) {
                      conflicting_terminal = stored->second.first != expected;
                      if (!conflicting_terminal)
                          existing_result = stored->second.second;
                  }
              });
              if (conflicting_terminal) {
                  completion (foundation::operation_terminal_t::transport_failed, std::nullopt);
                  return;
              }
              if (existing_result) {
                  completion (terminal, std::move (existing_result));
                  return;
              }
              completion (terminal, result);
          }
          catch (...) {
              completion (foundation::operation_terminal_t::transport_failed, std::nullopt);
          }
      });

    const auto local = status ();
    if (local.routing_id ().to_bytes () == session_owner_node.to_bytes ()) {
        std::function<std::optional<location_owner_token_t> ()> owner_resolver;
        std::function<void (const std::vector<std::uint8_t> &)> reconcile;
        co_await _lifecycle_configuration_lane.run_task (
          [&] { owner_resolver = _session_route_owner_resolver; });
        reconcile = _transport->peer_reconcile ();
        if (local.lifecycle_generation () != seal.session_owner_node_generation || !owner_resolver)
            co_return false;
        const auto owner = owner_resolver ();
        if (!owner)
            co_return false;
        const auto local_completion = [response] (auto terminal, auto sealed) {
            (*response) (terminal, std::move (sealed));
        };
        auto [accepted, immediate] =
          co_await admit_session_relocation_seal (seal, *owner, {}, local_completion, reconcile);
        if (!accepted)
            co_return false;
        if (immediate)
            local_completion (foundation::operation_terminal_t::completed, std::move (*immediate));
        co_return true;
    }
    co_return co_await _transport->request_session_relocation_seal (
      session_owner_node.to_bytes (), std::move (seal), timeout,
      foundation::completion_sink_t::with_reply (
        [response] (foundation::operation_terminal_t terminal,
                    foundation::completion_payload_t payload) {
            const auto *sealed = payload.sealed ();
            (*response) (terminal,
                         sealed ? std::optional{protocol::read_session_relocation_sealed (**sealed)}
                                : std::nullopt);
        }),
      scope);
}

task_t<stateful::relocation_prepare_result_t>
public_host_runtime_t::prepare_relocation_remote (const zlink::routing_id_t &target_node,
                                                  protocol::relocation_prepare_t prepare,
                                                  std::chrono::milliseconds timeout,
                                                  foundation::operation_scope_t scope)
{
    if (timeout <= std::chrono::milliseconds::zero ())
        co_return stateful::relocation_prepare_result_t{
          stateful::relocation_reason_t::restore_failed, std::nullopt,
          framework_error_kind_t::deadline_exceeded};
    const auto response = co_await _transport->request_relocation_prepare (target_node.to_bytes (),
                                                                           prepare, timeout, scope);
    if (response.shutting_down)
        co_return stateful::relocation_prepare_result_t{
          stateful::relocation_reason_t::restore_failed,
          static_cast<protocol::pb::FrameworkErrorCode> (
            messaging::request_failure_mapper_t{}.target_failure_code (
              framework_error_kind_t::shutting_down))};
    if (response.failed) {
        // Exact-identity fencing already ran in request_relocation_prepare
        // — this is not a timeout, it is the target's own explicit,
        // matching-identity rejection. Map and surface its failure_code
        // instead of letting it collapse into the same "no result" a
        // timeout produces.
        const auto kind = classify_relocation_failure_code (response.failed->failure_code);
        trace_mesh_host ("relocation-prepare-failed",
                         "wire_failure_code=" + std::to_string (response.failed->failure_code)
                           + " kind=" + std::to_string (static_cast<int> (kind)));
        co_return stateful::relocation_prepare_result_t{
          classify_relocation_failure_reason (response.failed->failure_code),
          static_cast<protocol::pb::FrameworkErrorCode> (response.failed->failure_code)};
    }
    if (!response.ready)
        co_return stateful::relocation_prepare_result_t{
          stateful::relocation_reason_t::restore_failed, std::nullopt, response.failure_kind};
    const auto &ready = *response.ready;
    if (ready.relocation != prepare.relocation
        || ready.target_attempt_generation != prepare.target_attempt_generation
        || ready.coordinator != prepare.coordinator || ready.target != prepare.target
        || ready.object != prepare.object
        || ready.sender_role != protocol::pb::RELOCATION_ROLE_TARGET)
        co_return stateful::relocation_prepare_result_t{
          stateful::relocation_reason_t::restore_failed};
    co_return stateful::relocation_prepare_result_t{stateful::relocation_reason_t::none};
}

task_t<bool>
public_host_runtime_t::cutover_relocation_remote (const zlink::routing_id_t &target_node,
                                                  protocol::relocation_cutover_t cutover)
{
    co_return co_await _transport->send_relocation_control (target_node.to_bytes (), cutover);
}

task_t<void>
public_host_runtime_t::clear_session_journal_terminal (protocol::relocation_id_t relocation,
                                                       std::string actor_id)
{
    const session_relocation_key_t key{relocation.high, relocation.low, std::move (actor_id)};
    co_await _relocation_session_terminal_lane.run_task (
      [&] { _session_journal_terminals.erase (key); });
}

task_t<bool>
public_host_runtime_t::route_session_remote (const zlink::routing_id_t &session_owner_node,
                                             protocol::session_relocation_route_t route)
{
    const bool is_abort = route.route.action == protocol::session_relocation_route_action_t::abort;
    const auto abort_relocation = route.relocation;
    const auto abort_actor_id = is_abort ? route.actor.actor_id : std::string{};
    bool sent = false;
    std::exception_ptr failure;
    try {
        sent = co_await _transport->send_session_relocation_route (session_owner_node.to_bytes (),
                                                                   route);
    }
    catch (...) {
        failure = std::current_exception ();
    }
    if (is_abort)
        co_await clear_session_journal_terminal (abort_relocation, abort_actor_id);
    if (failure)
        std::rethrow_exception (failure);
    co_return sent;
}

spot_handle_t public_host_runtime_t::bind_relocation_spot (stateful::object_ref_t object)
{
    return spot_handle_t (shared_from_this (), std::move (object));
}

task_t<void>
public_host_runtime_t::await_relocation_publication (const authority_snapshot_t &authority,
                                                     std::chrono::steady_clock::time_point deadline)
{
    const auto previous = finishing_relocation (authority);
    if (!previous)
        co_return;
    const auto relocation = protocol::actor_join_relocation_id (previous->id);
    const auto terminal = co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (
          {relocation.high, relocation.low, previous->attempt_generation});
        return found == _relocation_target_attempts.end ()
                 ? std::shared_ptr<task_completion_source_t<void>>{}
                 : found->second.terminal;
    });
    if (!terminal)
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Previous relocation target is unavailable");
    (co_await observe_until (terminal->task (), deadline)).value ();
}


bool public_host_runtime_t::relocation_target_wire_ready (
  const relocation_target_attempt_t &attempt) noexcept
{
    return attempt.next_finalize_at != std::chrono::steady_clock::time_point{};
}

bool public_host_runtime_t::relocation_target_terminal (const relocation_target_attempt_t &attempt)
{
    return attempt.terminal && attempt.terminal->task ().await_ready ();
}

bool public_host_runtime_t::relocation_target_holds_publication (
  const relocation_target_attempt_t &attempt)
{
    return attempt.authority_committed_at != std::chrono::steady_clock::time_point{}
           && !relocation_target_terminal (attempt);
}

task_t<bool> public_host_runtime_t::has_finishing_relocation_target ()
{
    co_return co_await _relocation_session_terminal_lane.run_task ([this] {
        return std::any_of (
          _relocation_target_attempts.begin (), _relocation_target_attempts.end (),
          [] (const auto &entry) { return relocation_target_holds_publication (entry.second); });
    });
}

task_t<void> public_host_runtime_t::await_finishing_relocation_targets (
  std::chrono::steady_clock::time_point deadline_at)
{
    for (;;) {
        std::vector<task_t<void>> terminals;
        std::function<void ()> on_waiting;
        co_await _relocation_session_terminal_lane.run_task ([this, &terminals, &on_waiting] {
            for (const auto &[key, attempt] : _relocation_target_attempts) {
                (void) key;
                if (relocation_target_holds_publication (attempt))
                    terminals.push_back (attempt.terminal->task ());
            }
            if (!terminals.empty ())
                on_waiting = _finishing_relocation_target_wait_observer;
        });
        if (terminals.empty ())
            co_return;
        if (on_waiting)
            on_waiting ();
        for (auto &terminal : terminals) {
            if (deadline_at == std::chrono::steady_clock::time_point::max ()) {
                co_await terminal;
            } else {
                const auto waited =
                  co_await runtime::observe_until (std::move (terminal), deadline_at);
                if (!waited)
                    waited.value ();
            }
        }
    }
}

void public_host_runtime_t::fail_pending_actor_ingress (const actor_ref_t &actor)
{
    if (!_stateful_dispatch)
        return;
    const auto owner =
      _objects.find (stateful::object_kind_t::actor, std::string (actor.actor_id ().value ()));
    if (owner && owner->object_generation == actor.object_generation ()
        && owner->node_id == actor.node_rid ().value ())
        (void) _stateful_dispatch->fail_pending_unavailable (*owner);
}

bool public_host_runtime_t::has_pending_relocation_requests (const actor_ref_t &actor)
{
    using stateful::object_kind_t;
    return _relocation_session_terminal_lane.run_sync ([&] {
        return std::any_of (
          _relocation_target_attempts.begin (), _relocation_target_attempts.end (),
          [&] (const auto &entry) {
              const auto &attempt = entry.second;
              return relocation_target_holds_publication (attempt)
                     && std::any_of (attempt.targets.begin (), attempt.targets.end (),
                                     [&] (const auto &target) {
                                         return target.kind == object_kind_t::actor
                                                && target.key == actor.actor_id ().value ()
                                                && target.object_generation
                                                     == actor.object_generation ()
                                                && target.node_id == actor.node_rid ().value ();
                                     })
                     && std::any_of (attempt.captured_requests.begin (),
                                     attempt.captured_requests.end (), [&] (const auto &request) {
                                         return request.kind == object_kind_t::actor
                                                && request.key == actor.actor_id ().value ()
                                                && !request.delivery->task ().await_ready ();
                                     });
          });
    });
}

task_t<bool> public_host_runtime_t::await_previous_relocation_target (
  protocol::relocation_id_t relocation,
  std::uint64_t attempt_generation,
  const stateful::object_ref_t &object,
  std::chrono::steady_clock::time_point deadline)
{
    const auto terminal = co_await _relocation_session_terminal_lane.run_task ([&] {
        const bool exact = relocation.high != 0 || relocation.low != 0;
        const auto found =
          exact ? _relocation_target_attempts.find (
                    {relocation.high, relocation.low, attempt_generation})
                : std::find_if (_relocation_target_attempts.begin (),
                                _relocation_target_attempts.end (), [&] (const auto &entry) {
                                    const auto &attempt = entry.second;
                                    return relocation_target_holds_publication (attempt)
                                           && std::find (attempt.targets.begin (),
                                                         attempt.targets.end (), object)
                                                != attempt.targets.end ();
                                });
        if (found == _relocation_target_attempts.end ()
            || std::find (found->second.targets.begin (), found->second.targets.end (), object)
                 == found->second.targets.end ())
            return std::shared_ptr<task_completion_source_t<void>>{};
        return found->second.terminal;
    });
    // The caller rereads a published slot even if publication was cleared before lookup.
    if (!terminal)
        co_return false;
    auto target_terminal = terminal->task ();
    if (target_terminal.await_ready ())
        co_return true;

    using foundation::operation_terminal_t;
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    auto waiter = completion->task ();
    const auto transport = _transport;
    const auto operation = co_await transport->register_local_operation_async (
      deadline,
      [completion] (operation_terminal_t result, result_t<zlink::message_t>) {
          if (result == operation_terminal_t::completed)
              completion->complete (result_t<void>::success ());
          else
              completion->complete (
                result_t<void>::failure (result == operation_terminal_t::timed_out
                                           ? framework_error_kind_t::deadline_exceeded
                                           : framework_error_kind_t::shutting_down,
                                         "Waiting for the previous relocation target ended"));
      },
      {}, mesh_request_surface_t::none, true);
    if (!operation)
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "Relocation wait cannot register on a stopped host");
    detail::observe_task_completion (target_terminal, [weak = std::weak_ptr (transport),
                                                       id = *operation] (const result_t<void> &) {
        if (const auto owner = weak.lock ())
            (void) owner->complete_local_operation (id);
    });
    co_await waiter;
    co_return true;
}

std::optional<public_host_runtime_t::relocation_target_attempt_t>
public_host_runtime_t::take_relocation_target_discard (relocation_target_attempt_t &attempt)
{
    if (attempt.targets.empty ())
        return std::nullopt;
    auto terminal = attempt.terminal;
    auto discarded = std::move (attempt);
    // Keep the same request identity and completion while cleanup runs.
    attempt = relocation_target_attempt_t{};
    attempt.participants = std::move (discarded.participants);
    attempt.prepare = discarded.prepare;
    attempt.pending = discarded.pending;
    attempt.restore_identity = discarded.restore_identity;
    attempt.terminal = std::move (terminal);
    return discarded;
}

task_t<void> public_host_runtime_t::discard_unverified_relocation_targets (
  std::vector<relocation_attempt_key_t> observed)
{
    if (observed.empty ()
        && !_options.mesh.shutdown_admission_seal->load (std::memory_order_acquire))
        co_return;
    std::vector<relocation_target_attempt_t> discarded;
    co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto sealed = _options.mesh.shutdown_admission_seal->load (std::memory_order_acquire);
        for (auto &[key, attempt] : _relocation_target_attempts) {
            if (attempt.phase != relocation_target_phase_t::waiting_cutover)
                continue;
            // Before Ready the assembly owns rollback, including any pending prepared write.
            if (attempt.pending && !relocation_target_wire_ready (attempt))
                continue;
            if (sealed || std::find (observed.begin (), observed.end (), key) != observed.end ())
                if (auto staging = take_relocation_target_discard (attempt))
                    discarded.push_back (std::move (*staging));
        }
    });
    co_await discard_relocation_target_attempts (std::move (discarded));
}

void public_host_runtime_t::cancel_actor_join_relocation (std::string handoff_id)
{
    const auto cancel = [] (std::shared_ptr<public_host_runtime_t> host,
                            std::string handoff_id) -> task_t<void> {
        std::vector<pending_relocation_assembly_t> assemblies;
        std::vector<std::shared_ptr<std::stop_source>> cancellations;
        const auto matches = [&] (const auto &prepare) {
            return prepare.object.kind == protocol::relocation_object_kind_t::actor
                   && protocol::actor_join_handoff_id (prepare.relocation) == handoff_id;
        };
        co_await host->_relocation_session_terminal_lane.run_task ([&] {
            for (auto found = host->_relocation_assemblies.begin ();
                 found != host->_relocation_assemblies.end ();) {
                if (!matches (found->second.prepare)) {
                    ++found;
                    continue;
                }
                assemblies.push_back (std::move (found->second));
                found = host->_relocation_assemblies.erase (found);
            }
            for (const auto &[key, attempt] : host->_relocation_target_attempts)
                if (attempt.pending && matches (attempt.prepare))
                    cancellations.push_back (attempt.pending->cancellation);
        });
        for (const auto &cancellation : cancellations)
            cancellation->request_stop ();
        for (const auto &assembly : assemblies)
            host->reply_relocation_assembly_failure (
              assembly, static_cast<protocol::pb::FrameworkErrorCode> (
                          messaging::request_failure_mapper_t{}.target_failure_code (
                            framework_error_kind_t::unavailable)));
    };
    auto cancelled = cancel (shared_from_this (), std::move (handoff_id));
    detail::observe_task_completion (
      cancelled, [self = shared_from_this ()] (const result_t<void> &outcome) {
          self->_options.mesh.runtime_failures->capture ([&] { outcome.value (); });
      });
}

task_t<void> public_host_runtime_t::seal_relocation_targets (
  std::optional<std::chrono::steady_clock::time_point> deadline)
{
    // A forced teardown can release the MeshNode while a target terminal settles.
    const auto lifetime = weak_from_this ().lock ();
    std::vector<std::shared_ptr<std::stop_source>> cancellations;
    std::vector<pending_relocation_assembly_t> assemblies;
    std::vector<task_t<void>> terminals;
    co_await _relocation_session_terminal_lane.run_task (
      [this, &cancellations, &assemblies, &terminals] {
          _options.mesh.shutdown_admission_seal->store (true, std::memory_order_release);
          lower_relocation_next_due_on_lane (relocation_due_now);
          for (const auto &[key, attempt] : _relocation_target_attempts) {
              if (attempt.terminal)
                  terminals.push_back (attempt.terminal->task ());
              if (attempt.pending)
                  cancellations.push_back (attempt.pending->cancellation);
          }
          for (auto &[key, assembly] : _relocation_assemblies)
              assemblies.push_back (std::move (assembly));
          _relocation_assemblies.clear ();
      });
    for (const auto &cancellation : cancellations)
        cancellation->request_stop ();
    for (const auto &assembly : assemblies)
        reply_relocation_assembly_failure (
          assembly, static_cast<protocol::pb::FrameworkErrorCode> (
                      messaging::request_failure_mapper_t{}.target_failure_code (
                        framework_error_kind_t::shutting_down)));
    auto activations = co_await _lifecycle_configuration_lane.run_task ([this] {
        // Each terminal erases its own entry. A first request must still see a pending creator.
        return _instance_spot_activation_admissions;
    });
    for (const auto &[spot_id, operation] : activations)
        operation->admission.complete (result_t<instance_activation_admission_t>::failure (
          framework_error_kind_t::shutting_down, "Instance Spot activation target stopped"));
    co_await discard_unverified_relocation_targets ();
    std::exception_ptr stage_failure;
    for (auto &terminal : terminals) {
        try {
            co_await terminal;
        }
        catch (...) {
            if (!stage_failure)
                stage_failure = std::current_exception ();
        }
    }
    std::vector<task_t<void>> discards;
    {
        std::lock_guard lock (_actor_discard_mutex);
        for (const auto &done : _actor_discards)
            discards.push_back (done->task ());
    }
    const auto stop = _delay_owner ? _delay_owner->relocation_stop_token () : std::stop_token{};
    for (auto &discard : discards)
        (void) co_await observe_until (std::move (discard),
                                       std::chrono::steady_clock::time_point::max (), stop);
    std::vector<task_t<void>> ready_replies;
    std::optional<std::chrono::steady_clock::time_point> effective_deadline = deadline;
    {
        std::lock_guard lock (_relocation_ready_reply_mutex);
        _relocation_ready_replies_sealed = true;
        if (!effective_deadline)
            effective_deadline = _relocation_ready_reply_deadline;
        for (const auto &done : _relocation_ready_replies)
            ready_replies.push_back (done->task ());
    }
    const auto ready_reply_deadline =
      effective_deadline.value_or (std::chrono::steady_clock::time_point::max ());
    for (auto &reply : ready_replies)
        (void) co_await observe_until (std::move (reply), ready_reply_deadline, stop);
    if (_discard_unclaimed_actor_join_admissions)
        co_await _discard_unclaimed_actor_join_admissions ();
    if (stage_failure)
        std::rethrow_exception (stage_failure);
    for (const auto &[spot_id, operation] : activations)
        co_await operation->terminal.task ();
}

void public_host_runtime_t::register_actor_discard (relocation_target_attempt_t &attempt)
{
    if (!attempt.prepared_actor)
        return;
    auto done = std::make_shared<task_completion_source_t<void>> ();
    {
        std::lock_guard lock (_actor_discard_mutex);
        _actor_discards.insert (done);
    }
    const auto stop = _delay_owner ? _delay_owner->relocation_stop_token () : std::stop_token{};
    auto settling =
      settle_actor_discard (std::move (attempt.prepared_actor), attempt.terminal->task (), stop);
    detail::observe_task_terminal (
      settling, [self = shared_from_this (), done, stop] (const auto &result) {
          if (!result && !stop.stop_requested ())
              self->_options.mesh.runtime_failures->report (result.exception ());
          {
              std::lock_guard lock (self->_actor_discard_mutex);
              self->_actor_discards.erase (done);
          }
          done->complete (result_t<void>::success ());
      });
}

task_t<void> public_host_runtime_t::settle_actor_discard (
  std::shared_ptr<prepared_actor_t> prepared, task_t<void> released, std::stop_token stop)
{
    (void) co_await await_result (std::move (released));
    const auto &[fence, version] = *prepared;
    while (!stop.stop_requested ()) {
        try {
            const auto result =
              co_await _relocation_authority->abort_prepared_actor (fence, version, stop);
            if (result != stateful::relocation_authority_t::unsettled)
                co_return;
            if (stop.stop_requested ())
                co_return;
            const auto live = _relocation_authority->owner_lease_live (fence.target_owner, stop);
            if (live && !*live)
                co_return;
        }
        catch (const framework_exception_t &error) {
            if (!detail::is_transient_error (error.kind ()))
                throw;
        }
        if (stop.stop_requested () || !_delay_owner)
            co_return;
        co_await detail::delay (*_delay_owner, dispatch_limits::management_retry_interval, stop,
                                true);
    }
}

task_t<void> public_host_runtime_t::discard_relocation_target_attempts (
  std::vector<relocation_target_attempt_t> attempts, std::optional<framework_exception_t> failure)
{
    for (auto &attempt : attempts) {
        co_await _spot_actor_index_lane.run_task ([&] {
            for (const auto &target : attempt.targets) {
                if (target.kind != stateful::object_kind_t::actor)
                    continue;
                const auto current = _actors.find (target.key);
                if (current != _actors.end () && current->second.second == target)
                    _actors.erase (current);
            }
        });
        if (attempt.authority_fence && _aggregate_relocation_authority) {
            try {
                _aggregate_relocation_authority->abort (*attempt.authority_fence);
            }
            catch (...) {
                _options.mesh.runtime_failures->report (std::current_exception ());
            }
        }
        for (const auto &object : attempt.wire_objects) {
            try {
                (void) _relocation_wire->unregister_target (
                  attempt.prepare.relocation, attempt.prepare.target_attempt_generation, object);
            }
            catch (...) {
                _options.mesh.runtime_failures->report (std::current_exception ());
            }
        }
        try {
            if (attempt.targets.size () == 1)
                (void) co_await _objects.abort_relocation_restore_async (attempt.targets.front (),
                                                                         attempt.restore_identity);
            else
                (void) co_await _objects.abort_relocation_restore_aggregate_async (
                  attempt.targets, attempt.restore_identity);
        }
        catch (...) {
            _options.mesh.runtime_failures->report (std::current_exception ());
        }
        if (_stateful_dispatch)
            for (const auto &target : attempt.targets) {
                try {
                    (void) _stateful_dispatch->discard_pending (target);
                }
                catch (...) {
                    _options.mesh.runtime_failures->report (std::current_exception ());
                }
            }
        const relocation_attempt_key_t key{attempt.prepare.relocation.high,
                                           attempt.prepare.relocation.low,
                                           attempt.prepare.target_attempt_generation};
        if (attempt.pending && !attempt.pending->ready->task ().await_ready ()) {
            const auto stopped = framework_exception_t (
              framework_error_kind_t::shutting_down, "Relocation target stopped before readiness");
            const auto &cause = failure ? *failure : stopped;
            trace_mesh_host ("relocation-assembly-failed", cause.what ());
            reply_relocation_assembly_failure (
              *attempt.pending, static_cast<protocol::pb::FrameworkErrorCode> (
                                  messaging::request_failure_mapper_t{}.target_failure_code (
                                    cause.kind (), detail::failure_code (cause))));
        }
        const auto hidden =
          co_await _objects.has_hidden_restore (attempt.targets, attempt.restore_identity);
        register_actor_discard (attempt);
        co_await _relocation_session_terminal_lane.run_task ([&] {
            const auto found = _relocation_target_attempts.find (key);
            if (found == _relocation_target_attempts.end ()
                || found->second.terminal != attempt.terminal)
                return;
            if (hidden) {
                // A failed handover leaves the original attempt responsible for the keys.
                for (const auto &participant : found->second.participants)
                    _relocation_participants.insert_or_assign (participant, key);
                return;
            }
            release_participants_on_lane (key, found->second);
            _relocation_target_attempts.erase (found);
        });
        if (hidden)
            attempt.terminal->complete (result_t<void>::failure (
              framework_error_kind_t::unavailable, "Relocation rollback left hidden participants"));
        else
            attempt.terminal->complete (result_t<void>::success ());
    }
}

stateful::relocation_authority_fence_t
public_host_runtime_t::relocation_target_fence (const relocation_target_attempt_t &attempt)
{
    return stateful::relocation_authority_fence_t::from_prepare (
      stateful::relocation_primary (attempt.sources), attempt.prepare);
}

public_host_runtime_t::relocation_target_settlement_t
public_host_runtime_t::observe_relocation_target (
  const stateful::relocation_authority_fence_t &fence, bool contended) const noexcept
{
    if (!_relocation_authority)
        return relocation_target_settlement_t::retry;
    auto outcome = relocation_target_settlement_t::retry;
    try {
        const auto observed = contended
                                ? _relocation_authority->observe_contended_relocation (fence)
                                : _relocation_authority->observe_relocation (fence);
        if (observed == stateful::relocation_authority_t::target_committed)
            return relocation_target_settlement_t::committed;
        if (observed == stateful::relocation_authority_t::source_preserved)
            return relocation_target_settlement_t::discard;
        if (observed == stateful::relocation_authority_t::source_lease_expired)
            outcome = relocation_target_settlement_t::authority_missing;
    }
    catch (...) {
        // An indeterminate read does not preclude independent lease loss.
    }
    try {
        const auto live = _relocation_authority->owner_lease_live (fence.target_owner);
        if (live && !*live)
            return relocation_target_settlement_t::discard;
    }
    catch (...) {
        // Keep the authority evidence when the lease is unknown.
    }
    return outcome;
}

task_t<void> public_host_runtime_t::poll_relocation_target_attempts ()
{
    co_await discard_unverified_relocation_targets ();
    /* 28/52: command 44 (session_relocation_route) is a one-way send,
     * submitted exactly once per route -- there is no periodic re-select
     * and resend of an incomplete route here. Attempts with a verified
     * cutover submit their target CAS; the others only read the authority
     * that ends their staging (01 §10). */
    std::vector<relocation_attempt_key_t> pending;
    std::vector<std::tuple<relocation_attempt_key_t, stateful::relocation_authority_fence_t, bool>>
      unverified;
    std::size_t cutover_warnings = 0;
    const auto now = std::chrono::steady_clock::now ();
    co_await _relocation_session_terminal_lane.run_task ([&] {
        for (auto &[key, attempt] : _relocation_target_attempts) {
            if (relocation_target_terminal (attempt) || !relocation_target_wire_ready (attempt)
                || attempt.next_finalize_at > now)
                continue;
            if (attempt.phase != relocation_target_phase_t::waiting_cutover) {
                pending.push_back (key);
                continue;
            }
            /* RelocationCutoverWaitTimeout is a Warning threshold only
               * (28 §4.4): it never starts the CAS or dispatch. */
            if (!attempt.cutover_warned && now >= attempt.warning_at) {
                attempt.cutover_warned = true;
                ++cutover_warnings;
                if (_relocation_metrics && !attempt.sources.empty ())
                    _relocation_metrics->timeout (attempt.sources.front ().kind);
            }
            const auto retry = now + dispatch_limits::management_retry_interval;
            set_relocation_finalize_at_on_lane (
              attempt, attempt.cutover_warned ? retry : std::min (retry, attempt.warning_at));
            unverified.emplace_back (key, relocation_target_fence (attempt), attempt.waiters != 0);
        }
    });
    for (std::size_t index = 0; index != cutover_warnings; ++index) {
        trace_mesh_host ("relocation-cutover-timeout", "warning=cutover_timeout");
        if (_relocation_target_metrics.cutover_timeout)
            _relocation_target_metrics.cutover_timeout ();
    }
    std::vector<relocation_attempt_key_t> observed;
    for (const auto &[key, fence, contended] : unverified) {
        const auto result = observe_relocation_target (fence, contended);
        if (result == relocation_target_settlement_t::discard)
            observed.push_back (key);
        else if (result == relocation_target_settlement_t::authority_missing
                 || result == relocation_target_settlement_t::committed) {
            co_await _relocation_session_terminal_lane.run_task ([&] {
                const auto found = _relocation_target_attempts.find (key);
                if (found == _relocation_target_attempts.end () || !found->second.waiters
                    || found->second.phase != relocation_target_phase_t::waiting_cutover
                    || !relocation_target_wire_ready (found->second))
                    return;
                if (result == relocation_target_settlement_t::authority_missing) {
                    observed.push_back (key);
                    return;
                }
                // This path may adopt an existing publication, never submit NewOwner.
                found->second.adoption_only = true;
                found->second.phase = relocation_target_phase_t::cutover_received;
                set_relocation_finalize_at_on_lane (found->second,
                                                    std::chrono::steady_clock::now ());
                pending.push_back (key);
            });
        }
    }
    co_await discard_unverified_relocation_targets (observed);
    for (const auto &key : pending)
        start_relocation_target_finalize (key);
}

void public_host_runtime_t::start_relocation_target_finalize (relocation_attempt_key_t key)
{
    auto pending = try_finalize_relocation_target (key);
    detail::observe_task_terminal (pending, [host = shared_from_this (), key] (const auto &result) {
        if (!result)
            host->_options.mesh.runtime_failures->report (result.exception ());
        if (!result || !result.value ()) {
            host->_relocation_session_terminal_lane.run_sync ([&] {
                const auto found = host->_relocation_target_attempts.find (key);
                if (found != host->_relocation_target_attempts.end ()
                    && !relocation_target_terminal (found->second))
                    host->set_relocation_finalize_at_on_lane (
                      found->second, std::chrono::steady_clock::now ()
                                       + dispatch_limits::management_retry_interval);
            });
        }
        host->signal_dispatch_activity ();
    });
}

void public_host_runtime_t::flush_pending_session_relocation_seals ()
{
    std::vector<session_relocation_key_t> pending;
    std::vector<session_relocation_key_t> expired;
    const auto now = std::chrono::steady_clock::now ();
    const auto consumed = _relocation_session_terminal_lane.run_sync ([&] {
        std::map<session_relocation_key_t, protocol::session_relocation_seal_t> records;
        for (const auto &[key, record] : _session_seal_terminals)
            if (record.consumed
                && record.sealed.seal_result == protocol::pb::SESSION_SEAL_RESULT_SEALED)
                records.emplace (key, record.seal);
        return records;
    });
    // Read each registry fact outside the terminal turn. Only the captured
    // records may be pruned with it; a successor record needs its own observation.
    std::map<std::string, std::optional<stateful::stream_binding_t>> current_bindings;
    for (const auto &[key, seal] : consumed) {
        const auto [current, inserted] = current_bindings.try_emplace (seal.actor.actor_id);
        if (inserted)
            current->second = _sessions.current_binding (seal.actor.actor_id);
    }
    _relocation_session_terminal_lane.run_sync ([&] {
        for (auto it = _session_seal_terminals.begin (); it != _session_seal_terminals.end ();) {
            const auto &[key, record] = *it;
            if (record.sealed.seal_result == protocol::pb::SESSION_SEAL_RESULT_BINDING_ABSENT) {
                if (record.expires_at <= now) {
                    it = _session_seal_terminals.erase (it);
                    continue;
                }
            } else if (record.consumed) {
                const auto captured = consumed.find (key);
                if (captured != consumed.end () && captured->second == record.seal) {
                    const auto &current = current_bindings.at (record.seal.actor.actor_id);
                    if (!current || current->binding_generation != record.seal.binding_generation
                        || current->connection.connection_id
                             != stateful::stream_session_registry_t::connection_key (
                               zlink::routing_id_t::from (record.seal.session_routing_id))) {
                        it = _session_seal_terminals.erase (it);
                        continue;
                    }
                }
            } else if (record.expires_at <= now)
                expired.push_back (key);
            else if (!record.ready)
                pending.push_back (key);
            ++it;
        }
    });
    for (const auto &key : expired) {
        stateful::stream_barrier_t barrier;
        std::vector<session_seal_local_completion_t> local_completions;
        const auto expired_current = _relocation_session_terminal_lane.run_sync ([&] {
            const auto found = _session_seal_terminals.find (key);
            if (found == _session_seal_terminals.end () || found->second.consumed
                || found->second.expires_at > now)
                return false;
            barrier = found->second.barrier;
            local_completions = std::move (found->second.local_completions);
            found->second.consumed = true;
            return true;
        });
        if (!expired_current)
            continue;
        (void) _sessions.close_remote_route_seal (barrier);
        for (auto &complete : local_completions) {
            complete (foundation::operation_terminal_t::timed_out, std::nullopt);
        }
    }
    for (const auto &key : pending) {
        stateful::stream_barrier_t barrier;
        const auto pending_current = _relocation_session_terminal_lane.run_sync ([&] {
            const auto found = _session_seal_terminals.find (key);
            if (found == _session_seal_terminals.end () || found->second.consumed
                || found->second.ready)
                return false;
            barrier = found->second.barrier;
            return true;
        });
        if (!pending_current)
            continue;
        if (!_sessions.remote_route_seal_ready (barrier))
            continue;
        protocol::session_relocation_sealed_t sealed;
        std::vector<std::uint8_t> target;
        std::vector<session_seal_local_completion_t> local_completions;
        const auto completed = _relocation_session_terminal_lane.run_sync ([&] {
            const auto found = _session_seal_terminals.find (key);
            if (found == _session_seal_terminals.end () || found->second.consumed)
                return false;
            found->second.ready = true;
            sealed = found->second.sealed;
            target = found->second.response_routing_id;
            local_completions = std::move (found->second.local_completions);
            return true;
        });
        if (!completed)
            continue;
        if (!target.empty ())
            (void) _transport->send_session_relocation_sealed (target, sealed);
        for (auto &complete : local_completions) {
            complete (foundation::operation_terminal_t::completed, sealed);
        }
    }
}

void public_host_runtime_t::submit_session_route_commit (
  const protocol::session_relocation_route_t &route, std::function<void (bool)> settled)
{
    // Binding submission consumes the frame on this turn. Observe its terminal
    // independently so a pending send cannot delay another binding or lifecycle.
    auto finish = [self = shared_from_this (), actor = route.actor.actor_id,
                   settled = std::move (settled)] (const result_t<bool> &result) {
        const bool sent = result && result.value ();
        if (!sent) {
            trace_mesh_host ("send_failed", actor);
            const auto &logger =
              detail::dispatch_options_access_t::logger (self->_options.mesh.dispatch);
            if (logger)
                detail::diagnostic_event_sink_t::log_if_configured (logger, log_level_t::warn,
                                                                    "send_failed", {});
        }
        if (settled)
            settled (sent);
    };
    try {
        auto pending =
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
          session_route_submit_probe
            ? session_route_submit_probe (route)
            :
#endif
            route_session_remote (zlink::routing_id_t::from (route.session_owner_node_routing_id),
                                  route);
        detail::observe_task_completion (pending, finish);
    }
    catch (...) {
        finish (detail::current_exception_result<bool> ());
    }
}

void public_host_runtime_t::submit_relocation_session_routes (relocation_attempt_key_t key)
{
    struct due_route_t
    {
        std::size_t index;
        protocol::session_relocation_route_t route;
    };
    const auto due = _relocation_session_terminal_lane.run_sync ([&] {
        std::vector<due_route_t> routes;
        const auto found = _relocation_target_attempts.find (key);
        if (found == _relocation_target_attempts.end ()
            || found->second.authority_committed_at == std::chrono::steady_clock::time_point{})
            return routes;
        for (std::size_t index = 0; index != found->second.session_routes.size (); ++index) {
            auto &state = found->second.session_routes[index];
            if (state.send_attempted)
                continue;
            routes.push_back ({index, state.route});
            state.send_attempted = true;
        }
        return routes;
    });
    for (const auto &pending : due) {
        submit_session_route_commit (pending.route, [this, key, pending] (bool sent) {
            _relocation_session_terminal_lane.run_sync ([&] {
                const auto found = _relocation_target_attempts.find (key);
                if (found == _relocation_target_attempts.end ()
                    || pending.index >= found->second.session_routes.size ())
                    return;
                auto &state = found->second.session_routes[pending.index];
                if (state.route != pending.route)
                    return;
                state.completed = sent;
                state.send_failed = !sent;
                _session_journal_terminals.erase (session_relocation_key (state.route));
            });
        });
    }
}

void public_host_runtime_t::observe_relocation_ready (
  std::shared_ptr<task_completion_source_t<void>> ready,
  mesh::service_mailbox_record_t request,
  protocol::relocation_prepare_t prepare)
{
    auto ready_task = ready->task ();
    detail::observe_task_completion (
      ready_task, [self = shared_from_this (),
                   request = std::make_shared<mesh::service_mailbox_record_t> (std::move (request)),
                   prepare = std::move (prepare)] (const result_t<void> &result) {
          auto done = std::make_shared<task_completion_source_t<void>> ();
          {
              std::lock_guard lock (self->_relocation_ready_reply_mutex);
              if (self->_relocation_ready_replies_sealed)
                  return;
              self->_relocation_ready_replies.insert (done);
          }
          const auto complete_reply = [self, done] () noexcept {
              {
                  std::lock_guard lock (self->_relocation_ready_reply_mutex);
                  self->_relocation_ready_replies.erase (done);
              }
              done->complete (result_t<void>::success ());
          };
          const auto failed = [self, request, prepare] (const framework_exception_t &error) {
              (void) self->_transport->reply_relocation_failed (
                *request,
                protocol::relocation_failed_t{
                  prepare.relocation, prepare.target_attempt_generation, prepare.coordinator,
                  prepare.target, prepare.object, protocol::pb::RELOCATION_ROLE_TARGET,
                  messaging::request_failure_mapper_t{}.target_failure_code (
                    error.kind (), detail::failure_code (error))});
          };
          if (!result) {
              try {
                  failed (result.error () ? *result.error ()
                                          : framework_exception_t (
                                              framework_error_kind_t::internal_failure,
                                              "Relocation readiness failed without a cause"));
              }
              catch (...) {
                  self->_options.mesh.runtime_failures->report (std::current_exception ());
              }
              complete_reply ();
              return;
          }
          std::shared_ptr<task_t<bool>> submitted;
          try {
              submitted = std::make_shared<task_t<bool>> (
                self->submit_relocation_ready_reply (prepare, *request));
          }
          catch (...) {
              self->_options.mesh.runtime_failures->report (std::current_exception ());
              complete_reply ();
              return;
          }
          detail::observe_task_completion (*submitted, [self, submitted, failed, complete_reply] (
                                                         const result_t<bool> &sent) {
              if (!sent) {
                  const bool sealed_shutdown =
                    sent.error () && sent.error ()->kind () == framework_error_kind_t::shutting_down
                    && self->_options.mesh.shutdown_admission_seal->load (
                      std::memory_order_acquire);
                  if (sealed_shutdown) {
                      try {
                          failed (*sent.error ());
                      }
                      catch (...) {
                          self->_options.mesh.runtime_failures->report (std::current_exception ());
                      }
                  } else {
                      self->_options.mesh.runtime_failures->report (sent.exception ());
                  }
              }
              complete_reply ();
          });
      });
}

void public_host_runtime_t::request_peer_reconcile (
  const std::vector<std::uint8_t> &target,
  std::uint64_t generation,
  const std::function<void (const std::vector<std::uint8_t> &)> &reconcile)
{
    const auto local = _transport->topology ().local_descriptor ();
    if (target == local.node_routing_id && generation == local.lifecycle_generation)
        return;
    if (!peer_route_ready (_transport->topology ().peer (target), generation) && reconcile)
        reconcile (target);
}

task_t<void> public_host_runtime_t::await_relocation_session_routes (
  std::shared_ptr<const pending_relocation_assembly_t> pending,
  const std::vector<protocol::session_relocation_route_t> &routes)
{
    const auto local = _transport->topology ().local_descriptor ();
    const auto reconcile = _transport->peer_reconcile ();
    using route_identity_t = std::pair<std::vector<std::uint8_t>, std::uint64_t>;
    std::map<route_identity_t, mesh::service_topology_registry_t::peer_observer_t> observers;
    for (const auto &route : routes) {
        if (route.session_owner_node_routing_id == local.node_routing_id
            && route.session_owner_node_generation == local.lifecycle_generation)
            continue;
        const route_identity_t identity{route.session_owner_node_routing_id,
                                        route.session_owner_node_generation};
        if (observers.contains (identity))
            continue;
        auto observer = _transport->topology ().observe_peer (identity.first);
        request_peer_reconcile (identity.first, identity.second, reconcile);
        observers.emplace (identity, std::move (observer));
    }
    auto control = std::make_shared<task_completion_source_t<void>> ();
    auto controlled = control->task ();
    std::stop_callback stopped (
      pending->cancellation->get_token (), [weak = std::weak_ptr{control}] {
          if (const auto signal = weak.lock ())
              signal->complete (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                         "Relocation target stopped"));
      });
    struct deadline_registration_t
    {
        std::shared_ptr<detail::deadline_state_t> state =
          std::make_shared<detail::deadline_state_t> ();
        ~deadline_registration_t ()
        {
            state->cancelled.store (true, std::memory_order_release);
            detail::deadline_scheduler_t::instance ().wake ();
        }
    } deadline;
    const auto at = messaging::request_deadline_from_unix_ms (pending->prepare.deadline_unix_ms);
    detail::deadline_scheduler_t::instance ().schedule (
      at, deadline.state, [weak = std::weak_ptr{control}] {
          if (const auto signal = weak.lock ())
              signal->complete (result_t<void>::failure (framework_error_kind_t::deadline_exceeded,
                                                         "Relocation source deadline expired"));
      });
    for (;;) {
        auto wake = std::make_shared<task_completion_source_t<void>> ();
        auto notified = wake->task ();
        const auto notify = [weak = std::weak_ptr{wake}] (const result_t<void> &result) {
            if (const auto signal = weak.lock ())
                signal->complete (result);
        };
        struct subscriptions_t
        {
            std::stop_source owner;
            ~subscriptions_t () { owner.request_stop (); }
        } subscriptions;
        bool all_ready = true;
        {
            detail::ambient_context_scope_t scope (nullptr, nullptr,
                                                   subscriptions.owner.get_token (), false, true);
            detail::observe_task_completion (controlled, notify);
            for (const auto &[identity, observer] : observers) {
                auto observation = observer ();
                if (peer_route_ready (observation.peer, identity.second))
                    continue;
                all_ready = false;
                detail::observe_task_completion (observation.changed, notify);
            }
        }
        if (controlled.await_ready ())
            co_await controlled;
        if (std::chrono::steady_clock::now () >= at)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         "Relocation source deadline expired");
        if (all_ready)
            co_return;
        co_await notified;
    }
}


task_t<bool> public_host_runtime_t::activate_relocation_assembly (
  const relocation_attempt_key_t &key,
  std::shared_ptr<const pending_relocation_assembly_t> pending,
  std::shared_ptr<relocation_assembly_staging_t> staging)
{
    std::optional<task_t<bool>> register_indexes;
    co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (_options.mesh.shutdown_admission_seal->load (std::memory_order_acquire)
            || found == _relocation_target_attempts.end () || found->second.pending != pending
            || relocation_target_terminal (found->second))
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "Relocation target stopped before activation");
        auto &attempt = found->second;
        attempt.restore_identity = staging->restore_identity;
        attempt.sources = std::move (staging->sources);
        attempt.targets = std::move (staging->targets);
        attempt.replies = std::move (staging->replies);
        attempt.wire_objects = std::move (staging->wire_objects);
        attempt.spot_restore = std::move (staging->spot_restore);
        for (auto &route : staging->session_routes) {
            attempt.session_routes.emplace_back ();
            attempt.session_routes.back ().route = std::move (route);
        }
        // The attempt owns cleanup before any raw identity is registered.
        // Submit on this turn so a later discard queues its index removal
        // after registration. The index turn reads only its owned inputs.
        register_indexes.emplace (_spot_actor_index_lane.run_task (
          [this, targets = attempt.targets, wire_objects = attempt.wire_objects] {
              // Relocation §4.3/§4.5: prepare raw identities before Ready CAS.
              // The recovering gate still prevents application execution.
              // Validate the whole unit before inserting any Actor.
              for (const auto &target : targets) {
                  if (target.kind != stateful::object_kind_t::actor)
                      continue;
                  const auto current = _actors.find (target.key);
                  if (current != _actors.end () && current->second.second != target)
                      return false;
              }
              for (std::size_t index = 0; index != targets.size (); ++index) {
                  const auto &target = targets[index];
                  if (target.kind == stateful::object_kind_t::actor)
                      _actors.try_emplace (target.key, wire_objects[index].stable_type, target);
              }
              return true;
          }));
    });
    if (!co_await *register_indexes)
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "Relocation target Actor identity is already registered");
    const auto submitted =
      co_await submit_relocation_ready_reply (pending->prepare, pending->request);
    // Duplicates await the shared Restore, independent of each request's reply leg.
    pending->ready->complete (result_t<void>::success ());
    co_return submitted;
}

task_t<void> public_host_runtime_t::reply_relocation_assembly_failure (
  relocation_attempt_key_t key,
  std::shared_ptr<const pending_relocation_assembly_t> pending,
  protocol::pb::FrameworkErrorCode code)
{
    const auto terminal = co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found == _relocation_target_attempts.end () || found->second.pending != pending)
            return std::shared_ptr<task_completion_source_t<void>>{};
        return found->second.terminal;
    });
    if (!pending->ready->task ().await_ready ())
        reply_relocation_assembly_failure (*pending, code);
    co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found != _relocation_target_attempts.end () && found->second.pending == pending
            && !relocation_target_terminal (found->second)) {
            register_actor_discard (found->second);
            release_participants_on_lane (key, found->second);
            _relocation_target_attempts.erase (found);
        }
    });
    if (terminal)
        terminal->complete (result_t<void>::success ());
}

bool public_host_runtime_t::register_relocation_target_queue (
  const protocol::relocation_prepare_t &prepare,
  const stateful::object_ref_t &target,
  const protocol::relocation_object_t &wire_object,
  std::uint64_t participant_id)
{
    try {
        const relocation_attempt_key_t attempt_key{prepare.relocation.high, prepare.relocation.low,
                                                   prepare.target_attempt_generation};
        return _relocation_wire->register_target (
          {prepare.relocation, prepare.target_attempt_generation, prepare.coordinator,
           prepare.source_node_routing_id, prepare.source_node_generation, wire_object,
           [this, target, attempt_key, participant_id] (protocol::relocation_data_t &data) {
               /* 28 §4.4: a pre-boundary relay record waits in the attempt's
                * boundary batch as its own accepted record; the verified
                * cutover alone stages the batch. A record after that
                * cutover can only be the source's retransmission of the
                * batch the target already took, so it is not staged again. */
               return _relocation_session_terminal_lane.run_sync ([&] {
                   const auto found = _relocation_target_attempts.find (attempt_key);
                   if (found == _relocation_target_attempts.end ()
                       || !relocation_target_wire_ready (found->second))
                       return false;
                   if (found->second.phase == relocation_target_phase_t::waiting_cutover)
                       found->second.boundary_batch.emplace_back (target, std::move (data),
                                                                  participant_id);
                   return true;
               });
           },
           [] (const protocol::relocation_data_t &) {}});
    }
    catch (...) {
        _options.mesh.runtime_failures->report (std::current_exception ());
        return false;
    }
}

bool public_host_runtime_t::relocation_management_due (
  std::chrono::steady_clock::time_point now) const noexcept
{
    return now.time_since_epoch ().count ()
           >= _relocation_next_due.load (std::memory_order_acquire);
}

void public_host_runtime_t::publish_relocation_next_due_on_lane () const
{
    auto next = relocation_never_due;
    const auto include = [&next] (std::chrono::steady_clock::time_point deadline) {
        next = std::min (next, deadline.time_since_epoch ().count ());
    };
    for (const auto &[key, assembly] : _relocation_assemblies)
        include (assembly.expires_at);
    for (const auto &[key, attempt] : _relocation_target_attempts) {
        if (!relocation_target_terminal (attempt) && relocation_target_wire_ready (attempt))
            include (attempt.next_finalize_at);
    }
    for (const auto &[key, seal] : _session_seal_terminals) {
        if (seal.consumed)
            continue;
        if (!seal.ready) {
            next = relocation_due_now;
            break;
        }
        include (seal.expires_at);
    }
    _relocation_next_due.store (next, std::memory_order_release);
}

void public_host_runtime_t::configure_relocation_gate (
  relocation_gate_t gate,
  native_spot_target_t target,
  mesh::service_mailbox_t::application_dispatch_t resume)
{
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started || _closing)
            throw std::logic_error ("relocation gate must be configured before start");
        _relocation_gate = std::move (gate);
        _native_spot_target = std::move (target);
        _relocation_resume = std::move (resume);
    });
}

task_t<std::optional<std::vector<std::vector<stateful::turn_record_t>>>>
public_host_runtime_t::cut_relocation_source (
  std::vector<stateful::object_ref_t> participants,
  std::shared_ptr<stateful::relocation_seal_binding_t> binding)
{
    const auto [locate, resume] = co_await _lifecycle_configuration_lane.run_task (
      [this] { return std::pair{_relocation_gate, _relocation_resume}; });
    // Aggregate units contain one SpotWide Spot and its Actors. Actor FIFOs use
    // that Spot's shared gate; their own suffixes are captured by the Actor owner.
    const auto principal =
      std::find_if (participants.begin (), participants.end (), [] (const auto &owner) {
          return owner.kind != stateful::object_kind_t::actor;
      });
    const auto gate_index = static_cast<std::size_t> (principal - participants.begin ());
    std::shared_ptr<runtime::serial_execution_queue_t> gate;
    if (locate && principal != participants.end ())
        gate = co_await locate (*principal);
    if (gate) {
        struct finish_relocation_t
        {
            static task_t<void> run (public_host_runtime_t *self,
                                     std::weak_ptr<runtime::serial_execution_queue_t> weak_gate,
                                     std::weak_ptr<stateful::relocation_seal_binding_t> weak,
                                     stateful::object_ref_t owner,
                                     std::decay_t<decltype (resume)> resume,
                                     bool restored)
            {
                const auto binding = weak.lock ();
                const auto gate = weak_gate.lock ();
                if (!binding || !gate)
                    co_return;
                if (restored && resume) {
                    (void) co_await self->dispatch_stateful_owner (owner, resume, gate, binding);
                } else if (!restored) {
                    (void) co_await gate->commit_relocation_source (binding);
                }
            }
        };
        binding->finish = [this, weak_gate = std::weak_ptr (gate), weak = std::weak_ptr (binding),
                           owner = *principal, resume] (bool restored) -> task_t<void> {
            return finish_relocation_t::run (this, weak_gate, weak, owner, resume, restored);
        };
    } else if (resume && !participants.empty ()) {
        struct notify_restored_t
        {
            static task_t<void> run (std::weak_ptr<public_host_runtime_t> weak_host,
                                     std::vector<stateful::object_ref_t> owners,
                                     bool restored)
            {
                if (!restored)
                    co_return;
                const auto host = weak_host.lock ();
                if (!host)
                    co_return;
                for (const auto &owner : owners)
                    (void) co_await host->notify_stateful_owner (owner);
            }
        };
        binding->finish = [weak_host = weak_from_this (),
                           owners = participants] (bool restored) -> task_t<void> {
            return notify_restored_t::run (weak_host, owners, restored);
        };
    }
    std::vector<std::string> owners;
    owners.reserve (participants.size ());
    for (const auto &participant : participants)
        owners.push_back (mesh::service_mailbox_t::application_owner (
          participant.kind == stateful::object_kind_t::actor ? owner_kind_t::actor
                                                             : owner_kind_t::spot,
          participant.key));
    // The cut takes only originals the stateful ingress places in a source FIFO.
    const auto admits = [] (const mesh::service_mailbox_record_t &original) {
        if (original.application) {
            const auto &record = original.application->record;
            return !record.application_record && is_stateful_application (record.kind);
        }
        if (original.parts ().size () != 2)
            return false;
        try {
            const auto kind = original.application_kind ();
            return kind && is_stateful_application (*kind);
        }
        catch (...) {
            return false;
        }
    };
    std::optional<std::vector<std::vector<mesh::service_mailbox_record_t>>> taken;
    const auto bind = [&binding] { binding->bound.store (true, std::memory_order_release); };
    // Producer order: the mailbox, then the owner's own producer boundary inside step.
    const auto cut = [&] (const std::function<void ()> &step) {
        taken = _transport->mailbox ().cut_owners (owners, admits, step);
        return taken.has_value ();
    };
    std::vector<std::shared_ptr<runtime::serial_application_record_t>> suffix;
    if (gate)
        suffix = co_await gate->take_application_suffix (bind, cut, binding);
    else
        (void) cut (bind);
    if (!taken)
        co_return std::nullopt;
    // Originals accepted before the cut enter their source FIFOs in mailbox order, ahead of
    // the ingress held after it; each keeps its reply route and mailbox credit.
    for (std::size_t index = 0; index != participants.size (); ++index)
        for (auto &original : (*taken)[index])
            co_await ingest_cut_original (participants[index], std::move (original));
    // The owner's exported suffix keeps its accepted owner, like the Actor suffix.
    std::vector<std::vector<stateful::turn_record_t>> exported (participants.size ());
    for (auto &record : suffix) {
        stateful::turn_record_t turn;
        if (record->invocation ())
            turn.application_payload_bytes = record->invocation ()->first.size ();
        else if (record->payload ()) {
            turn = std::move (*record->payload ());
            record->payload ().reset ();
        }
        turn.accepted_owner = std::move (record);
        exported[gate_index].push_back (std::move (turn));
    }
    co_return exported;
}

task_t<void> public_host_runtime_t::ingest_cut_original (stateful::object_ref_t owner,
                                                         mesh::service_mailbox_record_t original)
{
    if (!original.application) {
        auto retained = co_await _objects.retained_relocation_source (owner);
        (void) co_await _stateful_dispatch->ingest_claimed (std::move (owner), std::move (original),
                                                            std::move (retained));
        co_return;
    }
    std::optional<mesh::service_mailbox_record_t> taken;
    std::optional<messaging::request_wire_failure_t> failure;
    taken.emplace (std::move (original));
    try {
        auto query = local_application_query (*taken->application);
        auto application = taken->application.retain ();
        auto source = taken->source_original;
        (void) co_await accept_local_application (std::move (*taken), std::move (query),
                                                  std::move (application), std::move (source),
                                                  taken);
        co_return;
    }
    catch (const protocol::service_wire_error_t &) {
        failure = messaging::request_wire_failure_t{
          static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR),
          static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR)};
    }
    catch (const framework_exception_t &error) {
        if (error.kind () == framework_error_kind_t::internal_failure)
            _options.mesh.runtime_failures->report (std::current_exception ());
        failure = messaging::request_failure_mapper_t{}.target_failure_reply (error);
    }
    catch (...) {
        _options.mesh.runtime_failures->report (std::current_exception ());
        failure = messaging::request_failure_mapper_t{}.target_failure_reply (
          framework_error_kind_t::internal_failure);
    }
    // A rejected original is answered once from the record this ingress still owns.
    if (!taken)
        co_return;
    const auto credit = std::exchange (taken->transferred, {});
    if (failure && !taken->source_routing_id.empty () && taken->correlation)
        (void) _transport->reply_failure (*taken, failure->terminal_result, failure->failure_code);
    if (credit)
        (void) credit ();
}

} // namespace zlink::framework::runtime::host

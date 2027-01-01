/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"

#include "actor_transfer_coordinator.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/host/host_relocation_test_probe.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"


#include <algorithm>
#include <limits>

namespace zlink::framework::detail
{

namespace
{
bool owns_target_slot (const auto &move, const std::string &transfer_id)
{
    return (move.phase == actor_move_phase_t::target_committing
            || move.phase == actor_move_phase_t::target_committed)
           && move.transfer_id == transfer_id;
}

bool matches_target (const pending_actor_admission_t &admission,
                     const actor_ref_t &source,
                     const spot_id_t &target)
{
    return admission.source_actor.actor_id () == source.actor_id ()
           && actor_ref_access_t::actor_type (admission.source_actor)
                == actor_ref_access_t::actor_type (source)
           && admission.source_actor.object_generation () == source.object_generation ()
           && admission.source_actor.node_rid ().value () == source.node_rid ().value ()
           && admission.target_spot_id == target;
}
} // namespace

void actor_transfer_coordinator_t::set_activity_handler (std::function<void ()> handler)
{
    _lane.run ([&] { _activity_handler = std::move (handler); }).get ();
}

std::chrono::steady_clock::rep actor_transfer_coordinator_t::next_due_on_lane () const
{
    auto next = never_due;
    const auto include = [&] (std::chrono::steady_clock::time_point deadline) {
        next = std::min (next, deadline.time_since_epoch ().count ());
    };
    for (const auto &[transfer, entry] : _admissions) {
        const auto &admission = entry.admission;
        const auto moving = _moves.find (admission.actor_key);
        if (moving == _moves.end () || !owns_target_slot (moving->second, transfer))
            include (admission.deadline);
    }
    for (const auto &[key, admission] : _completed_admissions)
        include (admission.deadline);
    for (const auto &[key, move] : _moves) {
        if (move.phase == actor_move_phase_t::reconcile && move.next_reconcile_at)
            include (*move.next_reconcile_at);
    }
    for (const auto &[key, routes] : _message_follow_routes) {
        for (const auto &route : routes)
            include (route.remove_at);
    }
    _next_due.store (next, std::memory_order_release);
    return next;
}

bool actor_transfer_coordinator_t::due (std::chrono::steady_clock::time_point now) const noexcept
{
    return now.time_since_epoch ().count () >= _next_due.load (std::memory_order_acquire);
}

std::optional<std::chrono::steady_clock::time_point>
actor_transfer_coordinator_t::next_activity () const
{
    // Every added deadline resets the bound, so never_due means none exists.
    // Otherwise the exact instant is read on the lane: a phase change can
    // remove the earliest deadline without moving the published bound.
    if (_next_due.load (std::memory_order_acquire) == never_due)
        return std::nullopt;
    const auto next = _lane.run ([this] { return next_due_on_lane (); }).get ();
    if (next == never_due)
        return std::nullopt;
    if (next == due_now)
        return std::chrono::steady_clock::now ();
    return std::chrono::steady_clock::time_point (std::chrono::steady_clock::duration (next));
}

bool pending_actor_admission_t::matches_prepare (const actor_ref_t &actor,
                                                 const spot_id_t &source_spot,
                                                 const spot_id_t &target_spot,
                                                 std::uint64_t operation_high,
                                                 std::uint64_t operation_low) const
{
    return matches_target (*this, actor, target_spot) && source_spot_id == source_spot
           && completion_operation_id_high == operation_high
           && completion_operation_id_low == operation_low;
}

bool actor_transfer_coordinator_t::is_source_move (const move_state_t &move) noexcept
{
    return move.phase == actor_move_phase_t::source_reserved
           || move.phase == actor_move_phase_t::source_remote
           || (move.phase == actor_move_phase_t::reconcile && move.reconcile_context);
}

std::shared_ptr<lane_completion_waiter_t>
actor_transfer_coordinator_t::close_completion_on_lane (move_state_t &move)
{
    if (!move.close_completion)
        move.close_completion = std::make_shared<lane_completion_waiter_t> ();
    return move.close_completion;
}

task_t<void> actor_transfer_coordinator_t::wait_for_source_completion (
  std::string actor_key,
  std::function<task_t<std::shared_ptr<lane_completion_waiter_t>> ()> retired_source)
{
    auto completion = co_await _lane.run_task ([this, &actor_key] {
        const auto found = _moves.find (actor_key);
        if (found == _moves.end () || !is_source_move (found->second))
            return std::shared_ptr<lane_completion_waiter_t>{};
        return close_completion_on_lane (found->second);
    });
    if (!completion && retired_source)
        completion = co_await retired_source ();
    retired_source = {};
    if (completion)
        co_await completion->task ();
}

std::shared_ptr<lane_completion_waiter_t>
actor_transfer_coordinator_t::close_admission_completion_on_lane (admission_entry_t &entry)
{
    if (!entry.close_completion)
        entry.close_completion = std::make_shared<lane_completion_waiter_t> ();
    return entry.close_completion;
}

void actor_transfer_coordinator_t::complete_admission_on_lane (admission_entry_t &entry)
{
    if (entry.close_completion)
        entry.close_completion->complete ();
}

task_t<void> actor_transfer_coordinator_t::wait_for_source_completions (
  std::chrono::steady_clock::time_point deadline_at)
{
    // Host maintenance waits for every move this node started (including a
    // local Join until its completion ordering ends, Spot-Actor membership §4)
    // and every already-admitted incoming target Join before snapshotting
    // inventory (host relocation §7.1).
    const auto completions = co_await _lane.run_task ([this] {
        std::vector<std::shared_ptr<lane_completion_waiter_t>> result;
        for (auto &[key, move] : _moves) {
            if (move.phase == actor_move_phase_t::local
                || move.phase == actor_move_phase_t::local_completion_failed
                || move.phase == actor_move_phase_t::target_committing
                || move.phase == actor_move_phase_t::target_committed || is_source_move (move))
                result.push_back (close_completion_on_lane (move));
        }
        for (auto &[transfer_id, entry] : _admissions)
            result.push_back (close_admission_completion_on_lane (entry));
        return result;
    });
    if (deadline_at == std::chrono::steady_clock::time_point::max ()) {
        for (const auto &completion : completions)
            co_await completion->task ();
        co_return;
    }
    for (const auto &completion : completions) {
        auto task = completion->task ();
        if (task.await_ready ()) {
            co_await task;
            continue;
        }
        const auto waited = co_await runtime::observe_until (std::move (task), deadline_at);
        if (!waited)
            waited.value ();
    }
}

std::shared_ptr<lane_completion_waiter_t>
actor_transfer_coordinator_t::source_cleanup_completion (const std::string &actor_key,
                                                         const std::string &transfer_id)
{
    return _lane
      .run ([&] {
          const auto found = _moves.find (actor_key);
          if (found != _moves.end () && is_source_move (found->second)
              && (found->second.transfer_id == transfer_id
                  || (found->second.reconcile_context
                      && found->second.reconcile_context->transfer_id == transfer_id)))
              return close_completion_on_lane (found->second);
          return std::shared_ptr<lane_completion_waiter_t>{};
      })
      .get ();
}

void actor_transfer_coordinator_t::erase_move_on_lane (
  const std::string &actor_key, const lane_completion_waiter_t *source_cleanup)
{
    auto move = _moves.extract (actor_key);
    if (!move || !move.mapped ().close_completion
        || move.mapped ().close_completion.get () == source_cleanup)
        return;
    move.mapped ().close_completion->complete ();
}

task_t<bool> actor_transfer_coordinator_t::try_seal_maintenance_inventory (
  std::chrono::steady_clock::time_point deadline_at)
{
    const auto sealed = co_await _lane.run_task ([this] {
        if (_source_claims_sealed)
            return false;
        _source_claims_sealed = true;
        return true;
    });
    if (!sealed)
        co_return false;
    std::exception_ptr failure;
    try {
        co_await wait_for_source_completions (deadline_at);
        // Admission to relocation needs time remaining. Shutdown must still
        // close Spots when the last accepted move has already finished.
        if (std::chrono::steady_clock::now () >= deadline_at)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         "Actor maintenance inventory drain timed out");
        co_return true;
    }
    catch (...) {
        failure = std::current_exception ();
    }
    co_await end_maintenance_inventory ();
    std::rethrow_exception (failure);
}

task_t<void> actor_transfer_coordinator_t::end_maintenance_inventory ()
{
    return _lane.run_task ([this] { _source_claims_sealed = false; });
}

result_t<void> actor_transfer_coordinator_t::try_claim_source_on_lane (const std::string &actor_key,
                                                                       move_state_t move)
{
    assert (_lane.is_on_lane ());
    if (_source_draining)
        return result_t<void>::failure (framework_error_kind_t::shutting_down,
                                        "Actor transfer coordinator is draining");
    if (_source_claims_sealed)
        return result_t<void>::failure (framework_error_kind_t::unavailable,
                                        "Actor maintenance inventory is sealed");
    if (!_moves.emplace (actor_key, std::move (move)).second)
        return result_t<void>::failure (framework_error_kind_t::unavailable,
                                        "Actor join is already reserved or moving");
    return result_t<void>::success ();
}

result_t<void> actor_transfer_coordinator_t::try_reserve_source (
  const std::string &actor_key,
  std::string transfer_id,
  bool pending_relocation_request,
  std::function<std::optional<framework_error_kind_t> ()> relocation_rejection)
{
    return _lane
      .run ([&, this] {
          if (relocation_rejection) {
              if (const auto rejected = relocation_rejection ())
                  return result_t<void>::failure (
                    *rejected, *rejected == framework_error_kind_t::shutting_down
                                 ? "spot node is draining and rejects new actor joins"
                                 : "spot node is relocating and rejects new actor joins");
          }
          return try_claim_source_on_lane (
            actor_key, {.phase = actor_move_phase_t::source_reserved,
                        .transfer_id = std::move (transfer_id),
                        .pending_relocation_request_at_reservation = pending_relocation_request});
      })
      .get ();
}

result_t<void> actor_transfer_coordinator_t::try_begin_local (const std::string &actor_key)
{
    return _lane
      .run ([&, this] {
          if (auto found = _moves.find (actor_key);
              found != _moves.end ()
              && found->second.phase == actor_move_phase_t::source_reserved) {
              found->second.phase = actor_move_phase_t::local;
              return result_t<void>::success ();
          }
          return try_claim_source_on_lane (actor_key, {actor_move_phase_t::local, std::string{}});
      })
      .get ();
}

task_t<actor_transfer_coordinator_t::backlog_result_t>
actor_transfer_coordinator_t::seal_failed_join_completion (std::string actor_key,
                                                           std::string committed_handoff_id)
{
    return _lane.run_task ([this, actor_key = std::move (actor_key),
                            handoff_id = std::move (committed_handoff_id)] () -> backlog_result_t {
        const auto moving = _moves.find (actor_key);
        if (moving == _moves.end ())
            return {};
        auto &move = moving->second;
        if (handoff_id.empty ()) {
            if (move.phase == actor_move_phase_t::local) {
                move.join_completion_sealed_at = std::chrono::steady_clock::now ();
                move.phase = actor_move_phase_t::local_completion_failed;
                return std::make_shared<std::vector<handoff_packet_t>> ();
            }
            return {};
        }
        return seal_remote_join_on_lane (actor_key, handoff_id);
    });
}

actor_transfer_coordinator_t::backlog_result_t
actor_transfer_coordinator_t::seal_remote_join_on_lane (const std::string &actor_key,
                                                        const std::string &handoff_id)
{
    assert (_lane.is_on_lane ());
    auto &move = _moves.at (actor_key);
    const auto admission = _admissions.find (handoff_id);
    if (!owns_target_slot (move, handoff_id) || admission == _admissions.end ()
        || admission->second.admission.actor_key != actor_key)
        return {};
    auto terminal_backlog = std::make_shared<std::vector<handoff_packet_t>> ();
    _completed_admissions.emplace (handoff_id, admission->second.admission);
    complete_admission_on_lane (admission->second);
    _admissions.erase (admission);
    if (auto queued = _backlogs.extract (actor_key))
        *terminal_backlog = std::move (queued.mapped ());
    move.transfer_id.clear ();
    move.phase = actor_move_phase_t::remote_join_completion_sealed;
    if (move.close_completion)
        move.close_completion->complete ();
    wake_management_on_lane ();
    return terminal_backlog;
}

actor_transfer_coordinator_t::backlog_result_t
actor_transfer_coordinator_t::seal_committed_target (const std::string &actor_key)
{
    return _lane
      .run ([&] () -> backlog_result_t {
          const auto found = _moves.find (actor_key);
          if (found != _moves.end ()
              && found->second.phase == actor_move_phase_t::remote_join_completion_sealed)
              return std::make_shared<std::vector<handoff_packet_t>> ();
          if (found == _moves.end () || found->second.phase != actor_move_phase_t::target_committed)
              return {};
          return seal_remote_join_on_lane (actor_key, found->second.transfer_id);
      })
      .get ();
}

task_t<void> actor_transfer_coordinator_t::retire_remote_join_seal_async (std::string actor_key)
{
    return _lane.run_task ([this, actor_key = std::move (actor_key)] {
        const auto moving = _moves.find (actor_key);
        if (moving != _moves.end ()
            && moving->second.phase == actor_move_phase_t::remote_join_completion_sealed)
            erase_move_on_lane (actor_key);
    });
}

result_t<void> actor_transfer_coordinator_t::try_begin_source_remote (
  const std::string &actor_key, std::string transfer_id, std::uint64_t previous_owner_generation)
{
    return _lane
      .run ([&, this] {
          const auto started_at = std::chrono::steady_clock::now ();
          if (auto found = _moves.find (actor_key);
              found != _moves.end ()
              && found->second.phase == actor_move_phase_t::source_reserved) {
              found->second.phase = actor_move_phase_t::source_remote;
              found->second.transfer_id = std::move (transfer_id);
              found->second.transfer_started_at = started_at;
              found->second.previous_owner_generation = previous_owner_generation;
              return result_t<void>::success ();
          }
          return try_claim_source_on_lane (
            actor_key, {.phase = actor_move_phase_t::source_remote,
                        .transfer_id = std::move (transfer_id),
                        .transfer_started_at = started_at,
                        .previous_owner_generation = previous_owner_generation});
      })
      .get ();
}

std::vector<handoff_packet_t>
actor_transfer_coordinator_t::cancel_move (const std::string &actor_key,
                                           std::string expected_source_transfer,
                                           const lane_completion_waiter_t *source_cleanup)
{
    return _lane
      .run ([&, this] {
          if (_activity_handler && !source_cleanup)
              _activity_handler ();
          if (!expected_source_transfer.empty ()
              && !matches_source_reservation_on_lane (actor_key, expected_source_transfer))
              return std::vector<handoff_packet_t>{};
          if (source_cleanup) {
              const auto found = _moves.find (actor_key);
              if (found == _moves.end () || found->second.close_completion.get () != source_cleanup)
                  return std::vector<handoff_packet_t>{};
          }
          erase_move_on_lane (actor_key, source_cleanup);
          auto discarded = _backlogs.extract (actor_key);
          return discarded ? std::move (discarded.mapped ()) : std::vector<handoff_packet_t>{};
      })
      .get ();
}

void actor_transfer_coordinator_t::seal_source_admission ()
{
    _lane.run ([this] { _source_draining = true; }).get ();
}

bool actor_transfer_coordinator_t::matches_source_reservation_on_lane (
  const std::string &actor_key, const std::string &transfer_id) const
{
    const auto found = _moves.find (actor_key);
    return found != _moves.end () && found->second.phase == actor_move_phase_t::source_reserved
           && found->second.transfer_id == transfer_id;
}


void actor_transfer_coordinator_t::mark_reconcile (
  const std::string &actor_key,
  std::chrono::steady_clock::duration bound,
  std::optional<reconcile_target_context_t> context)
{
    return _lane
      .run ([&, this] {
          if (_activity_handler)
              _activity_handler ();
          const auto deadline = std::chrono::steady_clock::now () + bound;
          auto found = _moves.find (actor_key);
          if (found == _moves.end ()) {
              auto move = move_state_t{actor_move_phase_t::reconcile, std::string{}};
              move.next_reconcile_at = deadline;
              move.reconcile_context = std::move (context);
              _moves.emplace (actor_key, std::move (move));
              wake_management_on_lane ();
              return;
          }
          found->second.phase = actor_move_phase_t::reconcile;
          found->second.next_reconcile_at = deadline;
          wake_management_on_lane ();
          found->second.reconcile_context = std::move (context);
      })
      .get ();
}

std::vector<expired_reconcile_t>
actor_transfer_coordinator_t::take_due_reconciles (std::chrono::steady_clock::time_point now)
{
    return _lane
      .run ([&, this] {
          std::vector<expired_reconcile_t> expired;
          for (auto &[key, move] : _moves) {
              if (move.phase == actor_move_phase_t::reconcile && move.next_reconcile_at
                  && *move.next_reconcile_at <= now) {
                  expired.push_back ({key, move.reconcile_context});
                  move.next_reconcile_at =
                    now + runtime::dispatch_limits::management_retry_interval;
              }
          }
          (void) next_due_on_lane ();
          return expired;
      })
      .get ();
}

std::optional<std::chrono::steady_clock::duration>
actor_transfer_coordinator_t::complete_move (const std::string &actor_key)
{
    return _lane
      .run ([&, this] () -> std::optional<std::chrono::steady_clock::duration> {
          if (_activity_handler)
              _activity_handler ();
          const auto found = _moves.find (actor_key);
          if (found == _moves.end ()) {
              return std::nullopt;
          }
          std::optional<std::chrono::steady_clock::duration> elapsed;
          if (found->second.transfer_started_at) {
              elapsed = std::chrono::steady_clock::now () - *found->second.transfer_started_at;
          }
          erase_move_on_lane (found->first);
          return elapsed;
      })
      .get ();
}

actor_move_completion_t actor_transfer_coordinator_t::finish_move_replay (
  const std::string &actor_key,
  std::function<void (std::vector<handoff_packet_t>)> accept_prefix,
  std::string expected_source_transfer,
  const lane_completion_waiter_t *source_cleanup)
{
    return _lane
      .run ([&, this] {
          if (_activity_handler)
              _activity_handler ();
          if (!expected_source_transfer.empty ()
              && !matches_source_reservation_on_lane (actor_key, expected_source_transfer))
              return actor_move_completion_t{std::nullopt, {}, true};
          const auto found = _moves.find (actor_key);
          if (found == _moves.end ()
              || (source_cleanup && found->second.close_completion.get () != source_cleanup))
              return actor_move_completion_t{std::nullopt, {}, true};
          std::vector<handoff_packet_t> backlog;
          if (const auto queued = _backlogs.find (actor_key); queued != _backlogs.end ()) {
              backlog = std::move (queued->second);
              _backlogs.erase (queued);
          }
          if (accept_prefix)
              accept_prefix (std::move (backlog));
          else if (!backlog.empty ())
              return actor_move_completion_t{std::nullopt, std::move (backlog), false};
          std::optional<std::chrono::steady_clock::duration> elapsed;
          if (found->second.transfer_started_at) {
              elapsed = std::chrono::steady_clock::now () - *found->second.transfer_started_at;
          }
          erase_move_on_lane (found->first, source_cleanup);
          return actor_move_completion_t{std::move (elapsed), {}, true};
      })
      .get ();
}

handoff_append_result_t
actor_transfer_coordinator_t::try_append_backlog (const std::string &actor_key,
                                                  handoff_packet_t packet)
{
    return _lane.run ([&, this] { return try_append_backlog_unlocked (actor_key, packet); }).get ();
}

handoff_append_result_t
actor_transfer_coordinator_t::try_append_backlog_unlocked (const std::string &actor_key,
                                                           handoff_packet_t &packet)
{
    const auto *move = blocking_move_on_lane (actor_key);
    std::vector<handoff_packet_t> *backlog = nullptr;
    if (!move) {
        const auto approval = std::ranges::find_if (_admissions, [&] (const auto &entry) {
            return entry.second.admission.actor_key == actor_key;
        });
        if (approval == _admissions.end ())
            return handoff_append_result_t::not_moving;
        backlog = &approval->second.backlog;
    }
    if (move && move->phase == actor_move_phase_t::remote_join_completion_sealed)
        return handoff_append_result_t::join_completion_failed;
    if (move && move->phase == actor_move_phase_t::local_completion_failed) {
        // A native record can reach the Actor after its FIFO already admitted it.
        const auto *record =
          packet.application_record ? packet.application_record->identity () : nullptr;
        if (!record || record->actor_admitted_at == std::chrono::steady_clock::time_point::min ()
            || record->actor_admitted_at > move->join_completion_sealed_at)
            return handoff_append_result_t::join_completion_failed;
    }
    if (!backlog)
        backlog = &_backlogs[actor_key];
    if (packet.is_request) {
        const auto request_id = packet.metadata.find (actor_request_id_key);
        if (request_id != packet.metadata.end () && !request_id->second.empty ()) {
            const auto duplicate = std::find_if (
              backlog->begin (), backlog->end (), [&request_id] (const handoff_packet_t &queued) {
                  const auto queued_id = queued.metadata.find (actor_request_id_key);
                  return queued.is_request && queued_id != queued.metadata.end ()
                         && queued_id->second == request_id->second;
              });
            if (duplicate != backlog->end ()) {
                return handoff_append_result_t::duplicate_request;
            }
        }
    }
    backlog->push_back (std::move (packet));
    if (backlog->back ().application_record)
        backlog->back ().application_record->take_over ();
    return handoff_append_result_t::appended;
}

void actor_transfer_coordinator_t::prepend_source_suffix (const std::string &actor_key,
                                                          std::vector<handoff_packet_t> suffix)
{
    if (suffix.empty ())
        return;
    _lane
      .run_checked ([&, this] {
          auto &backlog = _backlogs[actor_key];
          backlog.insert (backlog.begin (), std::make_move_iterator (suffix.begin ()),
                          std::make_move_iterator (suffix.end ()));
      })
      .get ();
}

bool actor_transfer_coordinator_t::stage_commit_backlog (const std::string &transfer_id,
                                                         std::vector<handoff_packet_t> backlog)
{
    return _lane
      .run ([&, this] {
          const auto admission = _admissions.find (transfer_id);
          if (admission == _admissions.end ())
              return false;
          const auto moving = _moves.find (admission->second.admission.actor_key);
          if (moving == _moves.end ()
              || moving->second.phase != actor_move_phase_t::target_committing
              || moving->second.transfer_id != transfer_id) {
              return false;
          }

          const auto request_id =
            [] (const handoff_packet_t &packet) -> std::optional<std::string_view> {
              if (!packet.is_request)
                  return std::nullopt;
              const auto found = packet.metadata.find (actor_request_id_key);
              if (found == packet.metadata.end () || found->second.empty ())
                  return std::nullopt;
              return found->second;
          };
          const auto existing = _backlogs.find (admission->second.admission.actor_key);
          for (std::size_t index = 0; index < backlog.size (); ++index) {
              const auto id = request_id (backlog[index]);
              if (!id)
                  continue;
              if (existing != _backlogs.end ()
                  && std::any_of (
                    existing->second.begin (), existing->second.end (),
                    [&] (const handoff_packet_t &packet) { return request_id (packet) == id; })) {
                  return false;
              }
              if (std::any_of (
                    backlog.begin (), backlog.begin () + index,
                    [&] (const handoff_packet_t &packet) { return request_id (packet) == id; })) {
                  return false;
              }
          }

          auto &target = _backlogs[admission->second.admission.actor_key];
          target.reserve (target.size () + backlog.size ());
          target.insert (target.begin (), std::make_move_iterator (backlog.begin ()),
                         std::make_move_iterator (backlog.end ()));
          return true;
      })
      .get ();
}

std::vector<handoff_packet_t>
actor_transfer_coordinator_t::take_backlog (const std::string &actor_key)
{
    return _lane
      .run_checked ([&, this] () -> std::vector<handoff_packet_t> {
          const auto found = _backlogs.find (actor_key);
          if (found == _backlogs.end ()) {
              return {};
          }
          auto backlog = std::move (found->second);
          _backlogs.erase (found);
          return backlog;
      })
      .get ();
}

void actor_transfer_coordinator_t::activate_message_follow (
  const std::string &actor_key,
  runtime::protocol::actor_route_fence_t source_fence,
  actor_ref_t target_actor,
  spot_route_t target_route,
  runtime::protocol::actor_route_fence_t target_fence,
  std::chrono::steady_clock::time_point remove_at,
  std::string transfer_id)
{
    return _lane
      .run ([&, this] {
          if (_activity_handler)
              _activity_handler ();
          auto &routes = _message_follow_routes[actor_key];
          wake_management_on_lane ();
          const auto existing =
            std::find_if (routes.begin (), routes.end (),
                          [&] (const auto &route) { return route.source_fence == source_fence; });
          if (existing == routes.end ()) {
              message_follow_suppression_key_t suppression_key{source_fence, target_fence};
              _message_follow_suppression.retain (suppression_key);
              routes.push_back (message_follow_route_t{
                std::move (source_fence), std::move (target_actor), std::move (target_route),
                std::move (target_fence), remove_at, std::move (transfer_id), 0, 0,
                std::move (suppression_key)});
              return;
          }
          const message_follow_suppression_key_t replacement_key{source_fence, target_fence};
          if (existing->suppression_key != replacement_key) {
              _message_follow_suppression.erase (existing->suppression_key);
              _message_follow_suppression.retain (replacement_key);
              existing->suppression_key = replacement_key;
          }
          existing->target_actor = std::move (target_actor);
          existing->target_route = std::move (target_route);
          existing->target_fence = std::move (target_fence);
          existing->remove_at = std::max (existing->remove_at, remove_at);
          existing->transfer_id = std::move (transfer_id);
      })
      .get ();
}

bool actor_transfer_coordinator_t::matches_message_follow_source (
  const std::string &actor_key, const runtime::protocol::actor_route_fence_t &source_fence) const
{
    return _lane.run_sync ([&, this] {
        return matches_message_follow_source_unlocked (actor_key, source_fence,
                                                       std::chrono::steady_clock::now ());
    });
}

bool actor_transfer_coordinator_t::matches_message_follow_source_unlocked (
  const std::string &actor_key,
  const runtime::protocol::actor_route_fence_t &source_fence,
  std::chrono::steady_clock::time_point now) const
{
    const auto found = _message_follow_routes.find (actor_key);
    if (found == _message_follow_routes.end ())
        return false;
    return std::ranges::any_of (found->second, [&] (const auto &route) {
        return route.remove_at > now && route.source_fence == source_fence;
    });
}

actor_transfer_dispatch_state_snapshot_t actor_transfer_coordinator_t::project_dispatch_state (
  const std::string &actor_key, const runtime::protocol::actor_route_fence_t *source_fence) const
{
    return _lane.run_sync ([&, this] {
        return project_dispatch_state_unlocked (actor_key, source_fence,
                                                std::chrono::steady_clock::now ());
    });
}

actor_transfer_dispatch_state_snapshot_t
actor_transfer_coordinator_t::project_dispatch_state_unlocked (
  const std::string &actor_key,
  const runtime::protocol::actor_route_fence_t *source_fence,
  std::chrono::steady_clock::time_point now) const
{
    actor_transfer_dispatch_state_snapshot_t snapshot;
    snapshot.matches_message_follow_source =
      source_fence != nullptr
      && matches_message_follow_source_unlocked (actor_key, *source_fence, now);
    snapshot.transfer_in_progress = _moves.contains (actor_key);
    return snapshot;
}

actor_transfer_packet_admission_t actor_transfer_coordinator_t::admit_dispatch_packet (
  const std::string &actor_key,
  const runtime::protocol::actor_route_fence_t *source_fence,
  bool targets_current_authority,
  handoff_packet_t packet,
  std::function<bool ()> submit,
  const runtime::protocol::actor_route_fence_t *prepared_authority,
  std::uint64_t prepared_generation)
{
    return _lane
      .run ([&, this] {
          const auto now = std::chrono::steady_clock::now ();
          const auto projected = project_dispatch_state_unlocked (actor_key, source_fence, now);
          const auto fresh_source =
            prepared_authority == nullptr && prepared_generation != 0
              ? message_follow_source_for_generation_unlocked (actor_key, prepared_generation, now)
              : std::optional<runtime::protocol::actor_route_fence_t>{};
          const auto prepared_source = prepared_authority != nullptr ? prepared_authority
                                       : fresh_source                ? &*fresh_source
                                                                     : nullptr;
          const bool prepared_source_committed =
            prepared_authority != nullptr
              ? matches_message_follow_source_unlocked (actor_key, *prepared_authority, now)
              : fresh_source.has_value ();
          const bool targets_committed_source =
            prepared_source_committed
            || (!targets_current_authority && projected.matches_message_follow_source);
          const auto append_result = targets_committed_source
                                       ? handoff_append_result_t::not_moving
                                       : try_append_backlog_unlocked (actor_key, packet);
          const auto submitted = append_result == handoff_append_result_t::not_moving
                                     && !targets_committed_source && submit
                                   ? std::make_optional (submit ())
                                   : std::optional<bool>{};
          return actor_transfer_packet_admission_t{
            projected.matches_message_follow_source, submitted,
            targets_committed_source
              ? std::make_optional (prepared_source_committed ? *prepared_source : *source_fence)
              : std::optional<runtime::protocol::actor_route_fence_t>{},
            append_result,
            append_result == handoff_append_result_t::appended || submitted
              ? std::optional<handoff_packet_t>{}
              : std::make_optional (std::move (packet))};
      })
      .get ();
}

std::optional<actor_message_follow_target_t> actor_transfer_coordinator_t::message_follow_target (
  const std::string &actor_key, const runtime::protocol::actor_route_fence_t &source_fence) const
{
    return _lane.run ([&] { return message_follow_target_on_lane (actor_key, source_fence); })
      .get ();
}


std::optional<actor_message_follow_target_t>
actor_transfer_coordinator_t::message_follow_target_on_lane (
  const std::string &actor_key, const runtime::protocol::actor_route_fence_t &source_fence) const
{
    assert (_lane.is_on_lane ());
    const auto found = _message_follow_routes.find (actor_key);
    if (found == _message_follow_routes.end ())
        return std::nullopt;
    const auto route =
      std::find_if (found->second.begin (), found->second.end (),
                    [&] (const auto &candidate) { return candidate.source_fence == source_fence; });
    if (route == found->second.end () || route->remove_at <= std::chrono::steady_clock::now ()) {
        return std::nullopt;
    }
    return actor_message_follow_target_t{route->target_actor, route->target_route,
                                         route->source_fence, route->target_fence};
}

bool actor_transfer_coordinator_t::message_follow_targets_node (
  const std::string &actor_key, const zlink::routing_id_t &node) const
{
    return _lane.run ([&] { return message_follow_targets_node_on_lane (actor_key, node, {}); })
      .get ();
}

task_t<bool> actor_transfer_coordinator_t::message_follow_targets_node_async (
  std::string actor_key,
  zlink::routing_id_t node,
  runtime::protocol::actor_route_fence_t source_fence) const
{
    return _lane.run_task ([this, actor_key = std::move (actor_key), node = std::move (node),
                            source_fence = std::move (source_fence)] {
        return message_follow_targets_node_on_lane (actor_key, node, source_fence);
    });
}

bool actor_transfer_coordinator_t::message_follow_targets_node_on_lane (
  const std::string &actor_key,
  const zlink::routing_id_t &node,
  const runtime::protocol::actor_route_fence_t &source_fence) const
{
    assert (_lane.is_on_lane ());
    const auto targets_node = [&] (const spot_route_t &route) {
        return zlink::routing_id_t::from (std::string (route.node_rid.value ())).to_bytes ()
               == node.to_bytes ();
    };
    if (!source_fence.actor_id.empty ()) {
        const auto target = message_follow_target_on_lane (actor_key, source_fence);
        return target && targets_node (target->route);
    }
    const auto found = _message_follow_routes.find (actor_key);
    if (found == _message_follow_routes.end ())
        return false;
    const auto now = std::chrono::steady_clock::now ();
    return std::ranges::any_of (found->second, [&] (const auto &route) {
        return route.remove_at > now && targets_node (route.target_route);
    });
}

bool actor_transfer_coordinator_t::has_message_follow_route (const std::string &actor_key) const
{
    return _lane.run_sync ([&] { return has_message_follow_route_on_lane (actor_key); });
}


bool actor_transfer_coordinator_t::has_message_follow_route_on_lane (
  const std::string &actor_key) const
{
    assert (_lane.is_on_lane ());
    const auto found = _message_follow_routes.find (actor_key);
    if (found == _message_follow_routes.end ())
        return false;
    const auto now = std::chrono::steady_clock::now ();
    return std::ranges::any_of (found->second,
                                [&] (const auto &route) { return route.remove_at > now; });
}

std::optional<runtime::protocol::actor_route_fence_t>
actor_transfer_coordinator_t::message_follow_source_for_generation (const std::string &actor_key,
                                                                    std::uint64_t generation) const
{
    return _lane.run_sync ([&, this] {
        return message_follow_source_for_generation_unlocked (actor_key, generation,
                                                              std::chrono::steady_clock::now ());
    });
}

std::optional<runtime::protocol::actor_route_fence_t>
actor_transfer_coordinator_t::message_follow_source_for_generation_unlocked (
  const std::string &actor_key,
  std::uint64_t generation,
  std::chrono::steady_clock::time_point now) const
{
    const auto found = _message_follow_routes.find (actor_key);
    if (found == _message_follow_routes.end ())
        return std::nullopt;
    const auto route =
      std::find_if (found->second.begin (), found->second.end (), [&] (const auto &candidate) {
          return candidate.remove_at > now
                 && candidate.source_fence.object_generation == generation;
      });
    if (route == found->second.end ())
        return std::nullopt;
    return route->source_fence;
}

result_t<std::optional<actor_message_follow_target_t>>
actor_transfer_coordinator_t::try_acquire_message_follow (
  const std::string &actor_key,
  std::uint64_t generation,
  std::size_t payload_bytes,
  std::size_t hop_count,
  const runtime::protocol::actor_route_fence_t &source_fence)
{
    constexpr std::size_t max_hops =
      zlink::framework::runtime::protocol::service_wire::BOUNDS.messageFollowHopCount;
    return _lane
      .run ([&, this] {
          const auto found = _message_follow_routes.find (actor_key);
          if (found == _message_follow_routes.end ()) {
              return result_t<std::optional<actor_message_follow_target_t>>::success (std::nullopt);
          }
          if (source_fence.object_generation != generation) {
              return result_t<std::optional<actor_message_follow_target_t>>::failure (
                framework_error_kind_t::invalid_operation,
                "Actor Message Follow generation does not match the committed source");
          }
          const auto route = std::find_if (
            found->second.begin (), found->second.end (),
            [&] (const auto &candidate) { return candidate.source_fence == source_fence; });
          if (route == found->second.end ()) {
              return result_t<std::optional<actor_message_follow_target_t>>::failure (
                framework_error_kind_t::unavailable,
                "Actor Message Follow source fence does not match the committed route");
          }
          if (route->remove_at <= std::chrono::steady_clock::now ()) {
              return result_t<std::optional<actor_message_follow_target_t>>::failure (
                framework_error_kind_t::unavailable, "Actor Message Follow route has expired");
          }
          if (hop_count >= max_hops) {
              return result_t<std::optional<actor_message_follow_target_t>>::failure (
                framework_error_kind_t::unavailable, "Actor Message Follow hop bound was exceeded");
          }
          constexpr auto size_max = std::numeric_limits<std::size_t>::max ();
          if (route->in_flight_messages == size_max
              || payload_bytes > size_max - route->in_flight_bytes) {
              return result_t<std::optional<actor_message_follow_target_t>>::failure (
                framework_error_kind_t::internal_failure,
                "Actor Message Follow in-flight accounting overflowed");
          }
          ++route->in_flight_messages;
          route->in_flight_bytes += payload_bytes;
          return result_t<std::optional<actor_message_follow_target_t>>::success (
            actor_message_follow_target_t{route->target_actor, route->target_route,
                                          route->source_fence, route->target_fence});
      })
      .get ();
}

void actor_transfer_coordinator_t::release_message_follow (
  const std::string &actor_key,
  const runtime::protocol::actor_route_fence_t &source_fence,
  std::size_t payload_bytes)
{
    return _lane
      .run ([&, this] {
          const auto found = _message_follow_routes.find (actor_key);
          if (found == _message_follow_routes.end ())
              return;
          const auto route = std::find_if (
            found->second.begin (), found->second.end (),
            [&] (const auto &candidate) { return candidate.source_fence == source_fence; });
          if (route == found->second.end ())
              return;
          if (route->in_flight_messages != 0)
              --route->in_flight_messages;
          route->in_flight_bytes =
            payload_bytes >= route->in_flight_bytes ? 0 : route->in_flight_bytes - payload_bytes;
      })
      .get ();
}

bool actor_transfer_coordinator_t::try_begin_message_follow_notification (
  const std::string &actor_key,
  const runtime::protocol::actor_route_fence_t &source_fence,
  const runtime::protocol::actor_route_fence_t &target_fence)
{
    return _lane
      .run ([&, this] {
          const auto found = _message_follow_routes.find (actor_key);
          if (found == _message_follow_routes.end ())
              return false;
          const auto route = std::find_if (
            found->second.begin (), found->second.end (),
            [&] (const auto &candidate) { return candidate.source_fence == source_fence; });
          if (route == found->second.end () || route->target_fence != target_fence
              || route->remove_at <= std::chrono::steady_clock::now ())
              return false;
          return _message_follow_suppression.try_begin (route->suppression_key);
      })
      .get ();
}

bool actor_transfer_coordinator_t::complete_message_follow_notification (
  const std::string &actor_key,
  const runtime::protocol::actor_route_fence_t &source_fence,
  const runtime::protocol::actor_route_fence_t &target_fence,
  bool transport_accepted)
{
    return _lane
      .run ([&, this] {
          const auto found = _message_follow_routes.find (actor_key);
          if (found == _message_follow_routes.end ())
              return false;
          const auto route = std::find_if (found->second.begin (), found->second.end (),
                                           [&] (const auto &candidate) {
                                               return candidate.source_fence == source_fence
                                                      && candidate.target_fence == target_fence;
                                           });
          if (route == found->second.end ())
              return false;
          return transport_accepted ? _message_follow_suppression.mark_sent (route->suppression_key)
                                    : _message_follow_suppression.abort (route->suppression_key);
      })
      .get ();
}

std::vector<removed_actor_message_follow_t>
actor_transfer_coordinator_t::remove_expired_message_follow (
  std::chrono::steady_clock::time_point now)
{
    return _lane
      .run ([&, this] {
          std::vector<removed_actor_message_follow_t> removed;
          for (auto found = _message_follow_routes.begin ();
               found != _message_follow_routes.end ();) {
              auto &routes = found->second;
              for (auto route = routes.begin (); route != routes.end ();) {
                  if (route->remove_at > now) {
                      ++route;
                      continue;
                  }
                  removed.push_back (removed_actor_message_follow_t{
                    found->first, route->source_fence, route->transfer_id, route->target_route,
                    route->target_actor.object_generation ()});
                  _message_follow_suppression.erase (route->suppression_key);
                  route = routes.erase (route);
              }
              if (routes.empty ()) {
                  found = _message_follow_routes.erase (found);
              } else {
                  ++found;
              }
          }
          (void) next_due_on_lane ();
          return removed;
      })
      .get ();
}

std::optional<removed_actor_message_follow_t> actor_transfer_coordinator_t::remove_message_follow (
  const std::string &actor_key,
  const runtime::protocol::actor_route_fence_t &source_fence,
  const runtime::protocol::actor_route_fence_t &target_fence)
{
    return _lane
      .run ([&] { return remove_message_follow_on_lane (actor_key, source_fence, target_fence); })
      .get ();
}

std::optional<removed_actor_message_follow_t>
actor_transfer_coordinator_t::remove_message_follow_on_lane (
  const std::string &actor_key,
  const runtime::protocol::actor_route_fence_t &source_fence,
  const runtime::protocol::actor_route_fence_t &target_fence)
{
    assert (_lane.is_on_lane ());
    const auto found = _message_follow_routes.find (actor_key);
    if (found == _message_follow_routes.end ())
        return std::nullopt;
    auto &routes = found->second;
    const auto route = std::find_if (routes.begin (), routes.end (), [&] (const auto &candidate) {
        return candidate.source_fence == source_fence && candidate.target_fence == target_fence;
    });
    if (route == routes.end ())
        return std::nullopt;
    removed_actor_message_follow_t removed{actor_key, route->source_fence, route->transfer_id,
                                           route->target_route,
                                           route->target_actor.object_generation ()};
    _message_follow_suppression.erase (route->suppression_key);
    routes.erase (route);
    if (routes.empty ())
        _message_follow_routes.erase (found);
    return removed;
}

const actor_transfer_coordinator_t::move_state_t *
actor_transfer_coordinator_t::blocking_move_on_lane (const std::string &actor_key) const
{
    const auto found = _moves.find (actor_key);
    if (found == _moves.end () || found->second.phase == actor_move_phase_t::source_reserved)
        return nullptr;
    return &found->second;
}

bool actor_transfer_coordinator_t::blocks_dispatch (const std::string &actor_key) const
{
    return _lane.run_checked ([&, this] { return has_blocking_transfer_on_lane (actor_key); })
      .get ();
}

bool actor_transfer_coordinator_t::has_blocking_transfer_on_lane (
  const std::string &actor_key) const
{
    const auto *move = blocking_move_on_lane (actor_key);
    return move && move->phase != actor_move_phase_t::remote_join_completion_sealed;
}

task_t<void>
actor_transfer_coordinator_t::mark_initial_entry_committed (const std::string &actor_key,
                                                            std::uint64_t generation)
{
    co_await _lane.run_task ([&] {
        const auto found = _moves.find (actor_key);
        if (found != _moves.end () && found->second.phase == actor_move_phase_t::local)
            found->second.initial_entry_generation = generation;
    });
}

task_t<bool> actor_transfer_coordinator_t::blocks_destroy_async (std::string actor_key,
                                                                 std::uint64_t generation)
{
    // Only the committed creation may wait for Entry replay. Recheck the
    // current move after replay or cancellation releases the close waiter.
    const auto [blocked, completion] = co_await _lane.run_task ([this, &actor_key, generation] {
        std::shared_ptr<lane_completion_waiter_t> waiter;
        const auto found = _moves.find (actor_key);
        if (found != _moves.end () && found->second.phase == actor_move_phase_t::local
            && found->second.initial_entry_generation == generation)
            waiter = close_completion_on_lane (found->second);
        return std::pair{has_blocking_transfer_on_lane (actor_key), std::move (waiter)};
    });
    if (!completion)
        co_return blocked;
    co_await completion->task ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (runtime::before_destroy_transfer_recheck)
        runtime::before_destroy_transfer_recheck ();
#endif
    co_return co_await blocks_dispatch_async (actor_key);
}

task_t<bool> actor_transfer_coordinator_t::blocks_dispatch_async (std::string actor_key) const
{
    return _lane.run_task ([this, actor_key = std::move (actor_key)] {
        return has_blocking_transfer_on_lane (actor_key);
    });
}


std::optional<actor_move_phase_t>
actor_transfer_coordinator_t::phase (const std::string &actor_key) const
{
    return _lane
      .run ([&, this] {
          const auto found = _moves.find (actor_key);
          return found == _moves.end () ? std::nullopt : std::make_optional (found->second.phase);
      })
      .get ();
}

std::optional<std::string>
actor_transfer_coordinator_t::transfer_id (const std::string &actor_key) const
{
    return _lane
      .run ([&, this] {
          const auto found = _moves.find (actor_key);
          return found == _moves.end () || found->second.transfer_id.empty ()
                   ? std::nullopt
                   : std::make_optional (found->second.transfer_id);
      })
      .get ();
}

std::optional<std::string>
actor_transfer_coordinator_t::reserved_source_transfer_id (const std::string &actor_key) const
{
    return _lane
      .run ([&, this] () -> std::optional<std::string> {
          const auto found = _moves.find (actor_key);
          if (found == _moves.end () || found->second.phase != actor_move_phase_t::source_reserved
              || found->second.transfer_id.empty ())
              return std::nullopt;
          return found->second.transfer_id;
      })
      .get ();
}

bool actor_transfer_coordinator_t::reserved_with_pending_relocation_request (
  const std::string &actor_key) const
{
    return _lane
      .run ([&] {
          const auto found = _moves.find (actor_key);
          return found != _moves.end ()
                 && found->second.phase == actor_move_phase_t::source_reserved
                 && found->second.pending_relocation_request_at_reservation;
      })
      .get ();
}

bool actor_transfer_coordinator_t::matches_remote_source_transfer (
  const std::string &actor_key, const std::string &transfer_id) const
{
    return _lane
      .run ([&] { return matches_remote_source_transfer_on_lane (actor_key, transfer_id); })
      .get ();
}

task_t<std::optional<actor_transfer_coordinator_t::remote_source_transfer_t>>
actor_transfer_coordinator_t::remote_source_transfer_async (std::string actor_key) const
{
    return _lane.run_task ([this, actor_key = std::move (actor_key)] {
        const auto found = _moves.find (actor_key);
        return found != _moves.end () && is_remote_source_transfer (found->second)
                   && !found->second.transfer_id.empty ()
                   && found->second.previous_owner_generation != 0
                 ? std::make_optional (remote_source_transfer_t{
                     found->second.transfer_id, found->second.previous_owner_generation})
                 : std::nullopt;
    });
}

task_t<bool>
actor_transfer_coordinator_t::matches_remote_source_transfer_async (std::string actor_key,
                                                                    std::string transfer_id) const
{
    return _lane.run_task (
      [this, actor_key = std::move (actor_key), transfer_id = std::move (transfer_id)] {
          return matches_remote_source_transfer_on_lane (actor_key, transfer_id);
      });
}

bool actor_transfer_coordinator_t::matches_remote_source_transfer_on_lane (
  const std::string &actor_key, const std::string &transfer_id) const
{
    assert (_lane.is_on_lane ());
    const auto found = _moves.find (actor_key);
    return found != _moves.end () && is_remote_source_transfer (found->second)
           && found->second.transfer_id == transfer_id;
}

result_t<void>
actor_transfer_coordinator_t::try_add_admission (std::string transfer_id,
                                                 pending_actor_admission_t admission,
                                                 std::string *displaced_transfer,
                                                 std::vector<handoff_packet_t> *discarded_backlog,
                                                 const std::atomic_bool *admission_seal,
                                                 admission_rejection_t relocation_rejection)
{
    return _lane
      .run ([&, this] () -> result_t<void> {
          if (admission_seal && admission_seal->load (std::memory_order_acquire))
              return result_t<void>::failure (
                framework_error_kind_t::shutting_down,
                "spot node is draining and rejects new actor admission");
          if (relocation_rejection) {
              if (const auto rejected = relocation_rejection ())
                  return result_t<void>::failure (
                    *rejected, *rejected == framework_error_kind_t::shutting_down
                                 ? "spot node is draining and rejects new actor admission"
                                 : "spot node is relocating and rejects new actor admission");
          }
          if (_source_claims_sealed)
              return result_t<void>::failure (
                framework_error_kind_t::unavailable,
                "spot node is relocating and rejects new actor admission");
          if (!try_add_admission_on_lane (std::move (transfer_id), std::move (admission),
                                          displaced_transfer, discarded_backlog))
              return result_t<void>::failure (
                framework_error_kind_t::unavailable,
                "remote actor admission conflicts with the current membership");
          return result_t<void>::success ();
      })
      .get ();
}

task_t<result_t<void>> actor_transfer_coordinator_t::try_add_admission_async (
  std::string transfer_id,
  pending_actor_admission_t admission,
  std::string &displaced_transfer,
  std::vector<handoff_packet_t> &discarded_backlog,
  const std::atomic_bool *admission_seal,
  admission_rejection_t relocation_rejection)
{
    return _lane.run_task (
      [this, transfer_id = std::move (transfer_id), admission = std::move (admission),
       &displaced_transfer, &discarded_backlog, admission_seal,
       relocation_rejection = std::move (relocation_rejection)] () mutable -> result_t<void> {
          if (admission_seal && admission_seal->load (std::memory_order_acquire))
              return result_t<void>::failure (
                framework_error_kind_t::shutting_down,
                "spot node is draining and rejects new actor admission");
          if (relocation_rejection) {
              if (const auto rejected = relocation_rejection ())
                  return result_t<void>::failure (
                    *rejected, *rejected == framework_error_kind_t::shutting_down
                                 ? "spot node is draining and rejects new actor admission"
                                 : "spot node is relocating and rejects new actor admission");
          }
          if (_source_claims_sealed)
              return result_t<void>::failure (
                framework_error_kind_t::unavailable,
                "spot node is relocating and rejects new actor admission");
          if (!try_add_admission_on_lane (std::move (transfer_id), std::move (admission),
                                          &displaced_transfer, &discarded_backlog))
              return result_t<void>::failure (
                framework_error_kind_t::unavailable,
                "remote actor admission conflicts with the current membership");
          return result_t<void>::success ();
      });
}

bool actor_transfer_coordinator_t::try_add_admission_on_lane (
  std::string transfer_id,
  pending_actor_admission_t admission,
  std::string *displaced_transfer,
  std::vector<handoff_packet_t> *discarded_backlog)
{
    assert (_lane.is_on_lane ());
    if (_activity_handler)
        _activity_handler ();
    if (_admissions.contains (transfer_id) || _completed_admissions.contains (transfer_id))
        return false;
    const auto previous = std::ranges::find_if (_admissions, [&] (const auto &entry) {
        return entry.second.admission.actor_key == admission.actor_key;
    });
    if (previous != _admissions.end ()) {
        const auto moving = _moves.find (admission.actor_key);
        if (moving != _moves.end () && moving->second.phase == actor_move_phase_t::target_committed)
            return false;
        const auto previous_transfer = previous->first;
        auto discarded = fail_commit_on_lane (previous_transfer, false);
        if (displaced_transfer)
            *displaced_transfer = previous_transfer;
        if (discarded_backlog && discarded)
            *discarded_backlog = std::move (*discarded);
    }
    _admissions.emplace (std::move (transfer_id), admission_entry_t{std::move (admission), {}, {}});
    wake_management_on_lane ();
    return true;
}

bool actor_transfer_coordinator_t::is_current (const std::string &actor_key,
                                               const std::string &transfer_id) const
{
    return _lane
      .run ([&, this] {
          const auto admitted = _admissions.find (transfer_id);
          return admitted != _admissions.end ()
                 && admitted->second.admission.actor_key == actor_key;
      })
      .get ();
}

std::optional<pending_actor_admission_t>
actor_transfer_coordinator_t::admission (const std::string &transfer_id) const
{
    return _lane.run ([&] { return admission_on_lane (transfer_id); }).get ();
}

task_t<std::optional<pending_actor_admission_t>>
actor_transfer_coordinator_t::admission_async (std::string transfer_id) const
{
    return _lane.run_task (
      [this, transfer_id = std::move (transfer_id)] { return admission_on_lane (transfer_id); });
}

std::optional<pending_actor_admission_t>
actor_transfer_coordinator_t::admission_on_lane (const std::string &transfer_id) const
{
    assert (_lane.is_on_lane ());
    const auto found = _admissions.find (transfer_id);
    return found == _admissions.end () ? std::nullopt
                                       : std::make_optional (found->second.admission);
}

std::optional<pending_actor_admission_t>
actor_transfer_coordinator_t::begin_commit (const std::string &transfer_id,
                                            const actor_ref_t &source_actor,
                                            const spot_id_t &target_spot_id,
                                            std::vector<handoff_packet_t> &discarded_backlog)
{
    auto result =
      _lane
        .run ([&] {
            return begin_commit_on_lane (transfer_id, source_actor, target_spot_id,
                                         std::chrono::steady_clock::time_point::max (), {});
        })
        .get ();
    auto &[admission, discarded] = result;
    if (discarded)
        discarded_backlog = std::move (*discarded);
    return std::move (admission);
}

task_t<result_t<void>> actor_transfer_coordinator_t::take_join_preparation_async (
  std::string transfer_id,
  std::string reservation_token,
  std::chrono::steady_clock::time_point received_at,
  std::chrono::steady_clock::time_point deadline)
{
    return _lane.run_task ([this, transfer_id = std::move (transfer_id),
                            reservation_token = std::move (reservation_token), received_at,
                            deadline] {
        const auto found = _admissions.find (transfer_id);
        if (found == _admissions.end ()
            || found->second.admission.reservation_token != reservation_token
            || found->second.admission.deadline <= received_at)
            return result_t<void>::failure (framework_error_kind_t::unavailable,
                                            "Actor Join preparation is unavailable");
        if (deadline <= std::chrono::steady_clock::now ())
            return result_t<void>::failure (framework_error_kind_t::deadline_exceeded,
                                            "Actor Join Restore deadline elapsed");
        // The existing assembly slot now owns the preparation. A returning
        // Actor can still be using its previous source move slot on this node.
        found->second.admission.deadline = deadline;
        wake_management_on_lane ();
        return result_t<void>::success ();
    });
}

task_t<bool>
actor_transfer_coordinator_t::begin_commit_async (std::string transfer_id,
                                                  actor_ref_t source_actor,
                                                  spot_id_t target_spot_id,
                                                  std::chrono::steady_clock::time_point deadline,
                                                  std::stop_token cancellation)
{
    return _lane.run_task ([this, transfer_id = std::move (transfer_id),
                            source_actor = std::move (source_actor),
                            target_spot_id = std::move (target_spot_id), deadline, cancellation] {
        return begin_commit_on_lane (transfer_id, source_actor, target_spot_id, deadline,
                                     cancellation)
          .first.has_value ();
    });
}

actor_transfer_coordinator_t::begin_commit_result_t
actor_transfer_coordinator_t::begin_commit_on_lane (const std::string &transfer_id,
                                                    const actor_ref_t &source_actor,
                                                    const spot_id_t &target_spot_id,
                                                    std::chrono::steady_clock::time_point deadline,
                                                    std::stop_token cancellation)
{
    assert (_lane.is_on_lane ());
    const auto found = _admissions.find (transfer_id);
    if (found == _admissions.end () || cancellation.stop_requested ()
        || std::min (deadline, found->second.admission.deadline)
             <= std::chrono::steady_clock::now ())
        return {};
    const auto &admission = found->second.admission;
    if (!matches_target (admission, source_actor, target_spot_id)
        || _moves.contains (admission.actor_key))
        return {};
    auto result = begin_commit_result_t{admission, {}};
    auto *backlog = found->second.backlog.empty () ? nullptr : &_backlogs[admission.actor_key];
    _moves.emplace (admission.actor_key,
                    move_state_t{actor_move_phase_t::target_committing, transfer_id});
    if (backlog) {
        assert (backlog->empty ());
        backlog->swap (found->second.backlog);
    }
    return result;
}

std::optional<pending_actor_admission_t>
actor_transfer_coordinator_t::pending_commit (const std::string &transfer_id,
                                              const actor_ref_t &source_actor,
                                              const spot_id_t &target_spot_id) const
{
    return _lane
      .run ([&, this] () -> std::optional<pending_actor_admission_t> {
          const auto found = _admissions.find (transfer_id);
          if (found == _admissions.end ()) {
              return std::nullopt;
          }
          const auto moving = _moves.find (found->second.admission.actor_key);
          if (moving == _moves.end ()
              || moving->second.phase != actor_move_phase_t::target_committing
              || moving->second.transfer_id != transfer_id
              || !matches_target (found->second.admission, source_actor, target_spot_id)) {
              return std::nullopt;
          }
          return found->second.admission;
      })
      .get ();
}

std::optional<pending_actor_admission_t>
actor_transfer_coordinator_t::completed_commit (const std::string &transfer_id,
                                                const actor_ref_t &source_actor,
                                                const spot_id_t &target_spot_id) const
{
    return _lane
      .run ([&, this] () -> std::optional<pending_actor_admission_t> {
          const auto found = _completed_admissions.find (transfer_id);
          if (found == _completed_admissions.end ()
              || found->second.deadline <= std::chrono::steady_clock::now ()
              || !matches_target (found->second, source_actor, target_spot_id))
              return std::nullopt;
          return found->second;
      })
      .get ();
}

std::optional<std::vector<handoff_packet_t>>
actor_transfer_coordinator_t::complete_commit_and_take_backlog (const std::string &transfer_id,
                                                                const actor_ref_t &source_actor,
                                                                const spot_id_t &target_spot_id)
{
    const auto backlog = _lane
                           .run ([&] {
                               return complete_commit_and_take_backlog_on_lane (
                                 transfer_id, source_actor, target_spot_id);
                           })
                           .get ();
    if (!backlog)
        return std::nullopt;
    return std::move (*backlog);
}

bool actor_transfer_coordinator_t::mark_target_committed (const std::string &transfer_id,
                                                          const actor_ref_t &source_actor,
                                                          const spot_id_t &target_spot_id)
{
    return _lane
      .run ([&, this] {
          const auto admission = _admissions.find (transfer_id);
          if (admission == _admissions.end ())
              return false;
          const auto moving = _moves.find (admission->second.admission.actor_key);
          if (moving == _moves.end () || !owns_target_slot (moving->second, transfer_id)
              || !matches_target (admission->second.admission, source_actor, target_spot_id)) {
              return false;
          }
          moving->second.phase = actor_move_phase_t::target_committed;
          return true;
      })
      .get ();
}

actor_transfer_coordinator_t::backlog_result_t
actor_transfer_coordinator_t::complete_commit_and_take_backlog_on_lane (
  const std::string &transfer_id, const actor_ref_t &source_actor, const spot_id_t &target_spot_id)
{
    assert (_lane.is_on_lane ());
    const auto found = _admissions.find (transfer_id);
    if (found == _admissions.end ())
        return {};
    const auto moving = _moves.find (found->second.admission.actor_key);
    if (moving == _moves.end () || !owns_target_slot (moving->second, transfer_id)
        || !matches_target (found->second.admission, source_actor, target_spot_id)) {
        return {};
    }

    auto backlog = std::make_shared<std::vector<handoff_packet_t>> ();
    if (const auto queued = _backlogs.find (found->second.admission.actor_key);
        queued != _backlogs.end ()) {
        *backlog = std::move (queued->second);
        _backlogs.erase (queued);
    }
    erase_move_on_lane (moving->first);
    _completed_admissions.insert_or_assign (transfer_id, found->second.admission);
    wake_management_on_lane ();
    complete_admission_on_lane (found->second);
    _admissions.erase (found);
    return backlog;
}

bool actor_transfer_coordinator_t::stage_session_relocation_route (
  const std::string &transfer_id,
  std::vector<std::uint8_t> route,
  std::string actor_type,
  std::uint64_t target_owner_lease_generation)
{
    if (route.empty () || actor_type.empty () || target_owner_lease_generation == 0)
        return false;
    return _lane
      .run ([&, this] {
          auto *admission = session_relocation_admission_on_lane (transfer_id);
          if (!admission)
              return false;
          if (!admission->session_relocation_route.empty ()) {
              return admission->session_relocation_route == route
                     && admission->session_relocation_actor_type == actor_type
                     && admission->session_relocation_target_owner_lease_generation
                          == target_owner_lease_generation;
          }
          admission->session_relocation_route = std::move (route);
          admission->session_relocation_actor_type = std::move (actor_type);
          admission->session_relocation_target_owner_lease_generation =
            target_owner_lease_generation;
          return true;
      })
      .get ();
}

bool actor_transfer_coordinator_t::commit_session_relocation_route_authority (
  const std::string &transfer_id,
  std::uint64_t previous_authority_owner_generation,
  std::uint64_t target_authority_owner_generation)
{
    if (previous_authority_owner_generation == 0
        || target_authority_owner_generation <= previous_authority_owner_generation)
        return false;
    return _lane
      .run ([&, this] {
          auto *admission = session_relocation_admission_on_lane (transfer_id);
          if (!admission)
              return false;
          if (admission->session_relocation_route.empty ())
              return false;
          if (admission->session_relocation_committed_target_authority_owner_generation != 0) {
              return admission->session_relocation_committed_previous_authority_owner_generation
                       == previous_authority_owner_generation
                     && admission->session_relocation_committed_target_authority_owner_generation
                          == target_authority_owner_generation;
          }
          admission->session_relocation_committed_previous_authority_owner_generation =
            previous_authority_owner_generation;
          admission->session_relocation_committed_target_authority_owner_generation =
            target_authority_owner_generation;
          return true;
      })
      .get ();
}

pending_actor_admission_t *
actor_transfer_coordinator_t::session_relocation_admission_on_lane (const std::string &transfer_id)
{
    assert (_lane.is_on_lane ());
    if (const auto found = _admissions.find (transfer_id); found != _admissions.end ())
        return &found->second.admission;
    if (const auto found = _completed_admissions.find (transfer_id);
        found != _completed_admissions.end ())
        return &found->second;
    return nullptr;
}

std::vector<handoff_packet_t>
actor_transfer_coordinator_t::fail_commit (const std::string &transfer_id, bool reconcile)
{
    const auto backlog =
      _lane.run ([&] { return fail_commit_on_lane (transfer_id, reconcile); }).get ();
    return backlog ? std::move (*backlog) : std::vector<handoff_packet_t>{};
}

task_t<actor_transfer_coordinator_t::backlog_result_t>
actor_transfer_coordinator_t::fail_commit_async (std::string transfer_id, bool reconcile)
{
    return _lane.run_task (
      [this, transfer_id = std::move (transfer_id), reconcile] () -> backlog_result_t {
          return fail_commit_on_lane (transfer_id, reconcile);
      });
}

actor_transfer_coordinator_t::backlog_result_t
actor_transfer_coordinator_t::fail_commit_on_lane (const std::string &transfer_id, bool reconcile)
{
    assert (_lane.is_on_lane ());
    if (_activity_handler)
        _activity_handler ();
    const auto found = _admissions.find (transfer_id);
    if (found == _admissions.end ()) {
        return {};
    }
    const auto actor_key = found->second.admission.actor_key;
    const auto moving = _moves.find (actor_key);
    std::vector<handoff_packet_t> discarded;
    if (moving == _moves.end () || !owns_target_slot (moving->second, transfer_id)) {
        discarded = std::move (found->second.backlog);
    } else if (moving->second.phase == actor_move_phase_t::target_committed) {
        return seal_remote_join_on_lane (actor_key, transfer_id);
    } else if (reconcile) {
        moving->second.phase = actor_move_phase_t::reconcile;
    } else {
        erase_move_on_lane (actor_key);
        if (auto queued = _backlogs.extract (actor_key))
            discarded = std::move (queued.mapped ());
    }
    complete_admission_on_lane (found->second);
    _admissions.erase (found);
    wake_management_on_lane ();
    return discarded.empty ()
             ? backlog_result_t{}
             : std::make_shared<std::vector<handoff_packet_t>> (std::move (discarded));
}

void actor_transfer_coordinator_t::complete_commit (const std::string &transfer_id)
{
    return _lane
      .run ([&, this] {
          if (_activity_handler)
              _activity_handler ();
          const auto found = _admissions.find (transfer_id);
          if (found == _admissions.end ())
              return;
          const auto moving = _moves.find (found->second.admission.actor_key);
          if (moving == _moves.end () || !owns_target_slot (moving->second, transfer_id))
              return;
          erase_move_on_lane (moving->first);
          _completed_admissions.insert_or_assign (transfer_id, found->second.admission);
          wake_management_on_lane ();
          complete_admission_on_lane (found->second);
          _admissions.erase (found);
      })
      .get ();
}

task_t<actor_transfer_cleanup_snapshot_t>
actor_transfer_coordinator_t::cleanup_expired_async (std::chrono::steady_clock::time_point now,
                                                     std::vector<std::string> blocked_candidates,
                                                     pending_restore_t has_pending_restore)
{
    return _lane.run_task ([this, now, blocked_candidates = std::move (blocked_candidates),
                            has_pending_restore = std::move (has_pending_restore)] {
        return cleanup_expired_on_lane (now, blocked_candidates, has_pending_restore);
    });
}

task_t<std::vector<discarded_actor_admission_t>>
actor_transfer_coordinator_t::discard_unclaimed_admissions_async ()
{
    return _lane.run_task ([this] {
        auto discarded = take_unclaimed_admissions_on_lane (std::nullopt);
        (void) next_due_on_lane ();
        return discarded;
    });
}

std::vector<discarded_actor_admission_t>
actor_transfer_coordinator_t::take_unclaimed_admissions_on_lane (
  std::optional<std::chrono::steady_clock::time_point> now,
  const pending_restore_t &has_pending_restore)
{
    std::vector<discarded_actor_admission_t> discarded;
    for (auto found = _admissions.begin (); found != _admissions.end ();) {
        const auto &admission = found->second.admission;
        const auto moving = _moves.find (admission.actor_key);
        const bool claimed =
          moving != _moves.end () && owns_target_slot (moving->second, found->first);
        if (claimed
            || (now
                && (admission.deadline > *now
                    || (admission.canonical_application_join && has_pending_restore
                        && has_pending_restore (found->first, admission))))) {
            ++found;
            continue;
        }
        auto extracted = _admissions.extract (found++);
        complete_admission_on_lane (extracted.mapped ());
        discarded.push_back ({std::move (extracted.key ()),
                              std::move (extracted.mapped ().admission),
                              std::move (extracted.mapped ().backlog)});
    }
    return discarded;
}

actor_transfer_cleanup_snapshot_t actor_transfer_coordinator_t::cleanup_expired_on_lane (
  std::chrono::steady_clock::time_point now,
  const std::vector<std::string> &blocked_candidates,
  const pending_restore_t &has_pending_restore)
{
    actor_transfer_cleanup_snapshot_t snapshot;
    snapshot.expired_admissions = take_unclaimed_admissions_on_lane (now, has_pending_restore);
    for (auto found = _completed_admissions.begin (); found != _completed_admissions.end ();) {
        if (found->second.deadline <= now)
            found = _completed_admissions.erase (found);
        else
            ++found;
    }
    for (const auto &key : blocked_candidates) {
        if (_moves.contains (key))
            snapshot.blocked_dispatch_keys.push_back (key);
    }
    std::ranges::sort (snapshot.blocked_dispatch_keys);
    (void) next_due_on_lane ();
    return snapshot;
}

task_t<bool> actor_transfer_coordinator_t::has_active_work_async () const
{
    return _lane.run_task ([this] {
        if (!_admissions.empty ())
            return true;
        for (const auto &[key, move] : _moves) {
            if (move.phase == actor_move_phase_t::local
                || move.phase == actor_move_phase_t::local_completion_failed
                || move.phase == actor_move_phase_t::target_committing
                || move.phase == actor_move_phase_t::target_committed || is_source_move (move))
                return true;
        }
        return false;
    });
}

std::size_t actor_transfer_coordinator_t::pending_count () const
{
    return _lane.run ([&, this] { return _admissions.size (); }).get ();
}

std::string actor_transfer_coordinator_t::next_transfer_id (const std::string &node_rid)
{
    return _lane.run ([&, this] { return node_rid + ":" + std::to_string (_next_transfer_id++); })
      .get ();
}

} // namespace zlink::framework::detail

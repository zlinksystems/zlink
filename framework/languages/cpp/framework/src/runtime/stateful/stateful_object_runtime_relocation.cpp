/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "service_wire_validator.generated.hpp"

#include <zlink/framework/contracts/placement.hpp>

#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <limits>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime::stateful
{

namespace
{
constexpr std::size_t max_restored_timers = 4096;
constexpr auto max_application_state_bytes =
  protocol::service_wire::BOUNDS.relocationParticipantStateBytes;
} // namespace

task_t<aggregate_relocation_seal_attempt_t>
stateful_object_runtime_t::try_seal_relocation_aggregate (
  const std::vector<object_ref_t> &participants,
  std::stop_token cancellation,
  const std::function<task_t<bool> ()> &seal_sessions,
  std::function<task_t<bool> (const std::vector<object_ref_t> &)> begin_capture)
{
    struct seal_plan_t
    {
        stateful_error_t error = stateful_error_t::conflict;
        std::uint64_t token = 0;
        std::vector<object_key_t> keys;
        std::vector<object_ref_t> sources;
        std::shared_ptr<relocation_seal_binding_t> binding;
        relocation_state_capture_t capture;
        relocation_source_cut_t cut;
    };
    if (participants.empty ())
        co_return result_t<aggregate_relocation_seal_attempt_t>::success (
          {stateful_error_t::invalid, {}});

    // Keep the submitted participants owned across the Session wait. Reuse
    // this one source buffer when the owner lane validates the seal below.
    seal_plan_t plan;
    plan.sources = participants;

    // Relocation flow §4.1: the Session owner seals its binding before the
    // source stops application dispatch. Keep serving while that seal is pending.
    if (seal_sessions) {
        bool fenced = false;
        try {
            fenced = co_await seal_sessions ();
        }
        catch (...) {
        }
        if (!fenced) {
            co_return result_t<aggregate_relocation_seal_attempt_t>::success (
              {stateful_error_t::conflict, {}});
        }
    }

    co_await _lane.run_task ([&, this] {
        if (_next_relocation_token == 0)
            return;
        plan.keys.reserve (plan.sources.size ());
        for (auto &participant : plan.sources) {
            const auto key = key_for (participant);
            if (std::find (plan.keys.begin (), plan.keys.end (), key) != plan.keys.end ()) {
                plan.error = stateful_error_t::invalid;
                return;
            }
            stateful_error_t error = stateful_error_t::none;
            auto *object = find_record_locked (participant, error);
            if (object == nullptr || state_on_lane (*object) != object_state_t::ready) {
                plan.error = object == nullptr ? error : stateful_error_t::moving;
                return;
            }
            plan.keys.push_back (key);
            participant = object->reference;
        }
        plan.token = _next_relocation_token++;
        try {
            relocation_seal_state_t seal{plan.keys, plan.sources, {}};
            seal.binding = std::make_shared<relocation_seal_binding_t> ();
            seal.boundary_application.resize (plan.keys.size ());
            plan.binding = seal.binding;
            _relocation_seals.emplace (plan.token, std::move (seal));
        }
        catch (...) {
            plan.token = 0;
            return;
        }
        // The prepared attempt reserves the participants; ingress keeps entering the
        // source FIFOs until the actual execution owner binds it.
        for (const auto &key : plan.keys) {
            auto &object = _objects.find (key)->second;
            if (auto gate = object.execution_gate.lock ())
                gate->invalidate_execution_ready ();
            object.barrier_generation = plan.token;
        }
        plan.capture = _relocation_state_capture;
        plan.cut = _relocation_cut;
        plan.error = stateful_error_t::none;
    });
    if (plan.error != stateful_error_t::none)
        co_return result_t<aggregate_relocation_seal_attempt_t>::success ({plan.error, {}});

    // Every failure after the attempt exists aborts the whole aggregate through its one token.
    bool capture_started = false;
    const auto conflict = [this, &plan,
                           &capture_started] () -> task_t<aggregate_relocation_seal_attempt_t> {
        // Once a durable Preparing write was attempted, the coordinator
        // must Preserve it before reopening source execution.
        if (capture_started)
            co_return result_t<aggregate_relocation_seal_attempt_t>::success (
              {stateful_error_t::conflict, {plan.token, {}}});
        (void) co_await abort_relocation_before_cutover (plan.token);
        co_return result_t<aggregate_relocation_seal_attempt_t>::success (
          {stateful_error_t::conflict, {}});
    };
    // An exported native suffix was accepted before the source ingress behind it in the
    // source FIFO; abort therefore restores the same owner.
    const auto adopt_suffix = [this, &plan] (std::size_t index,
                                             std::vector<turn_record_t> &pending) {
        return _lane.run_task ([this, &plan, &pending, index] {
            if (pending.empty ())
                return;
            auto &object = _objects.at (plan.keys[index]);
            auto &queue = object.queue.application;
            for (const auto &turn : pending)
                object.queue.application_bytes += retained_bytes (turn);
            if (object.reference.kind != object_kind_t::actor) {
                // The actual Spot FIFO precedes the mailbox suffix taken at the same cut.
                // Ordinary native messages have no raw sequence to reconstruct this order.
                queue.insert (queue.begin (), std::make_move_iterator (pending.begin ()),
                              std::make_move_iterator (pending.end ()));
                pending.clear ();
                return;
            }
            std::stable_sort (pending.begin (), pending.end (),
                              [] (const turn_record_t &left, const turn_record_t &right) {
                                  return left.sequence < right.sequence;
                              });
            const auto boundary = queue.size ();
            queue.insert (queue.end (), std::make_move_iterator (pending.begin ()),
                          std::make_move_iterator (pending.end ()));
            std::inplace_merge (queue.begin (), queue.begin () + boundary, queue.end (),
                                [] (const turn_record_t &left, const turn_record_t &right) {
                                    return left.sequence < right.sequence;
                                });
            pending.clear ();
        });
    };
    // Relocation flow §4.2 cut S: the actual execution owner binds the attempt in the step
    // that takes the participants' accepted, unstarted originals.
    if (plan.cut) {
        std::optional<std::vector<std::vector<turn_record_t>>> exported;
        std::exception_ptr cut_error;
        try {
            exported = co_await plan.cut (plan.sources, plan.binding, cancellation);
        }
        catch (...) {
            cut_error = std::current_exception ();
        }
        if (cut_error) {
            (void) co_await conflict ();
            std::rethrow_exception (cut_error);
        }
        if (!exported || !plan.binding->bound.load (std::memory_order_acquire))
            co_return co_await conflict ();
        for (std::size_t index = 0; index != exported->size () && index != plan.keys.size ();
             ++index)
            co_await adopt_suffix (index, (*exported)[index]);
    } else {
        plan.binding->bound.store (true, std::memory_order_release);
    }
    while (true) {
        // The wait registers in the same lane turn that observes an active turn, so the
        // next quiescence change cannot be missed. The caller is not held meanwhile.
        const auto [owned, waiter] = co_await _lane.run_task (
          [this, &plan] () -> std::pair<bool, std::shared_ptr<detail::lane_completion_waiter_t>> {
              for (std::size_t index = 0; index != plan.keys.size (); ++index) {
                  const auto found = _objects.find (plan.keys[index]);
                  if (found == _objects.end () || !sealed_by_on_lane (found->second, plan.token)
                      || !same_exact_ref (found->second.reference, plan.sources[index]))
                      return {false, nullptr};
                  if (found->second.queue.application_active
                      || found->second.queue.infrastructure_active
                      || found->second.queue.yielded_continuation) {
                      auto changed = std::make_shared<detail::lane_completion_waiter_t> ();
                      _quiescence_waiters.push_back (changed);
                      return {true, std::move (changed)};
                  }
              }
              return {true, nullptr};
          });
        if (!owned)
            co_return co_await conflict ();
        if (!waiter)
            break;
        co_await waiter->task ();
    }

    // The source execution seal is bound and quiescent. Record Preparing
    // before invoking application capture or moving the frozen work.
    if (begin_capture) {
        capture_started = true;
        const auto preparing = co_await runtime::await_result (begin_capture (plan.sources));
        if (!preparing || !preparing.value ())
            co_return co_await conflict ();
    }

    std::vector<frozen_object_state_t> application_states (plan.sources.size ());
    if (plan.capture) {
        for (std::size_t index = 0; index != plan.sources.size (); ++index) {
            bool captured = false;
            try {
                const auto stable_type = co_await _lane.run_task ([this, &plan, index] {
                    const auto found = _objects.find (plan.keys[index]);
                    return found == _objects.end () ? std::string{} : found->second.stable_type;
                });
                application_states[index] =
                  co_await plan.capture (plan.sources[index], stable_type, cancellation);
                captured = true;
            }
            catch (...) {
            }
            if (!captured)
                co_return co_await conflict ();
            // The native source queue receives the exported Actor suffix
            // before seal validation. Abort therefore restores this same owner.
            co_await adopt_suffix (index, application_states[index].pending_application);
            if (application_states[index].application_state.size () > max_application_state_bytes)
                co_return co_await conflict ();
        }
    }

    auto result = co_await _lane.run_task ([this, &plan, &application_states] {
        std::vector<frozen_object_state_t> frozen_participants;
        try {
            frozen_participants.reserve (plan.keys.size ());
            for (std::size_t index = 0; index != plan.keys.size (); ++index) {
                const auto found = _objects.find (plan.keys[index]);
                if (found == _objects.end () || !sealed_by_on_lane (found->second, plan.token)
                    || !same_exact_ref (found->second.reference, plan.sources[index]))
                    throw std::runtime_error ("relocation capture lost ownership");
                auto &object = found->second;
                frozen_object_state_t frozen{
                  .owner = object.reference,
                  .stable_type = object.stable_type,
                  .application_state = std::move (application_states[index].application_state),
                  .pending_application = {},
                  .timers = {}};
                frozen.timers.reserve (object.timers.size ());
                for (const auto &[_, timer] : object.timers)
                    frozen.timers.push_back (timer);
                frozen.pending_application.reserve (object.queue.application.size ());
                for (const auto &pending : object.queue.application) {
                    auto saved = pending;
                    if (!saved.application_record && !saved.frozen_record && saved.accepted_owner) {
                        const auto &materialized = saved.accepted_owner->payload ();
                        if (materialized) {
                            saved = *materialized;
                            saved.accepted_owner = pending.accepted_owner;
                        }
                    }
                    if (saved.application_record) {
                        saved.frozen_record =
                          protocol::freeze_saved_record (*saved.application_record);
                        // A failed conversion must abort while the source still owns its FIFO.
                        if (const auto error =
                              protocol::service_wire::validate (saved.frozen_record->record))
                            throw protocol::service_wire_error_t (std::string (error->rule));
                        saved.application_record.reset ();
                    }
                    frozen.pending_application.push_back (std::move (saved));
                }
                frozen_participants.push_back (std::move (frozen));
            }
            _relocation_seals.at (plan.token).frozen = frozen_participants;
            for (const auto &key : plan.keys) {
                auto &queue = _objects.find (key)->second.queue;
                queue.application.clear ();
                queue.application_bytes = 0;
            }
            return aggregate_relocation_seal_attempt_t{
              stateful_error_t::none,
              aggregate_relocation_seal_t{plan.token, std::move (frozen_participants)}};
        }
        catch (...) {
            return aggregate_relocation_seal_attempt_t{stateful_error_t::conflict, {}};
        }
    });
    if (result.error != stateful_error_t::none)
        co_return co_await conflict ();
    co_return result_t<aggregate_relocation_seal_attempt_t>::success (std::move (result));
}

std::pair<stateful_error_t, relocation_ingress_batch_t>
stateful_object_runtime_t::begin_relocation_boundary (
  std::uint64_t token,
  std::function<void (const object_ref_t &, const turn_record_t &)> deliver,
  protocol::request_source_fence_t source_fence)
{
    return _lane
      .run ([&, this] () -> std::pair<stateful_error_t, relocation_ingress_batch_t> {
          auto seal = _relocation_seals.find (token);
          if (seal == _relocation_seals.end ())
              return {stateful_error_t::not_found, {}};
          if (seal->second.ingress_phase != relocation_ingress_phase_t::holding)
              return {stateful_error_t::conflict, {}};
          if (seal->second.frozen.size () != seal->second.keys.size ())
              return {stateful_error_t::conflict, {}};

          relocation_ingress_batch_t batch;
          batch.token = token;
          try {
              batch.participants.reserve (seal->second.keys.size ());
              for (std::size_t index = 0; index != seal->second.keys.size (); ++index) {
                  const auto object = _objects.find (seal->second.keys[index]);
                  if (object == _objects.end () || !sealed_by_on_lane (object->second, token)
                      || !same_exact_ref (object->second.reference, seal->second.sources[index])) {
                      return {stateful_error_t::conflict, {}};
                  }
                  relocation_ingress_batch_t::participant_t participant{object->second.reference,
                                                                        {}};
                  participant.records = seal->second.boundary_application[index];
                  batch.participants.push_back (std::move (participant));
              }
          }
          catch (...) {
              return {stateful_error_t::backpressured, {}};
          }

          seal->second.deliver = std::move (deliver);
          seal->second.source_fence = std::move (source_fence);
          seal->second.ingress_phase = relocation_ingress_phase_t::post_boundary;
          return {stateful_error_t::none, std::move (batch)};
      })
      .get ();
}

task_t<stateful_error_t>
stateful_object_runtime_t::abort_relocation_before_cutover (std::uint64_t token)
{
    std::function<task_t<void> (bool)> finish;
    const auto error = co_await _lane.run_task ([this, token, &finish] () -> stateful_error_t {
        const auto seal = _relocation_seals.find (token);
        if (seal == _relocation_seals.end ()) {
            return stateful_error_t::not_found;
        }
        if (seal->second.ingress_phase == relocation_ingress_phase_t::follow_only)
            return stateful_error_t::conflict;
        for (std::size_t index = 0; index != seal->second.keys.size (); ++index) {
            const auto object = _objects.find (seal->second.keys[index]);
            if (object == _objects.end () || !sealed_by_on_lane (object->second, token)
                || !same_exact_ref (object->second.reference, seal->second.sources[index]))
                return stateful_error_t::conflict;
        }
        for (std::size_t index = 0; index != seal->second.keys.size (); ++index) {
            auto &record = _objects.find (seal->second.keys[index])->second;
            if (index < seal->second.frozen.size ()) {
                for (auto &pending : seal->second.frozen[index].pending_application) {
                    record.queue.application_bytes += retained_bytes (pending);
                    record.queue.application.push_back (std::move (pending));
                }
            }
            if (index < seal->second.boundary_application.size ()) {
                for (auto &pending : seal->second.boundary_application[index]) {
                    record.queue.application_bytes += retained_bytes (pending);
                    record.queue.application.push_back (std::move (pending));
                }
            }
            move_held_application_locked (record);
            record.barrier_generation = 0;
        }
        seal->second.binding->bound.store (false, std::memory_order_release);
        finish = std::move (seal->second.binding->finish);
        clear_message_follow_keys_on_lane (seal->second);
        _relocation_seals.erase (seal);
        notify_quiescence ();
        return stateful_error_t::none;
    });
    if (finish)
        co_await finish (true);
    co_return error;
}

task_t<stateful_error_t> stateful_object_runtime_t::finalize_relocation_cutover (
  std::uint64_t token,
  std::optional<std::function<void (const object_ref_t &, const turn_record_t &)>> deliver)
{
    std::function<task_t<void> (bool)> finish;
    const auto result = co_await _lane.run_task ([&, this] () -> stateful_error_t {
        const auto seal = _relocation_seals.find (token);
        if (seal == _relocation_seals.end ())
            return stateful_error_t::not_found;
        if (seal->second.ingress_phase != relocation_ingress_phase_t::post_boundary)
            return stateful_error_t::conflict;
        for (std::size_t index = 0; index != seal->second.keys.size (); ++index) {
            const auto object = _objects.find (seal->second.keys[index]);
            if (object == _objects.end () || !sealed_by_on_lane (object->second, token)
                || !same_exact_ref (object->second.reference, seal->second.sources[index])) {
                return stateful_error_t::conflict;
            }
        }
        if (deliver)
            seal->second.deliver = std::move (*deliver);
        finish = std::move (seal->second.binding->finish);
        finalize_relocation_source_on_lane (seal->second);
        return stateful_error_t::none;
    });
    if (finish)
        co_await finish (false);
    co_return result;
}

void stateful_object_runtime_t::finalize_relocation_source_on_lane (relocation_seal_state_t &seal)
{
    for (const auto &key : seal.keys) {
        auto &object = _objects.at (key);
        record_actor_population (object, -1);
        for (auto &candidate : _candidates) {
            if (candidate.mesh_name == object.reference.mesh_name
                && candidate.node_id == object.reference.node_id) {
                assert (candidate.active_count != 0);
                --candidate.active_count;
                break;
            }
        }
        object.membership.clear ();
        object.timers.clear ();
    }
    seal.ingress_phase = relocation_ingress_phase_t::follow_only;
    seal.frozen.clear ();
    seal.boundary_application.clear ();
    notify_quiescence ();
}

bool stateful_object_runtime_t::message_follow_key_matches_object (
  const detail::message_follow_suppression_key_t &key, const object_ref_t &reference) noexcept
{
    if (const auto *spot = std::get_if<protocol::spot_route_fence_t> (&key.source)) {
        return (reference.kind == object_kind_t::user_spot
                || reference.kind == object_kind_t::instance_spot)
               && spot->spot_id == reference.key
               && spot->object_generation == reference.object_generation
               && spot->authority_owner_generation == reference.authority_owner_generation;
    }
    const auto &actor = std::get<protocol::actor_route_fence_t> (key.source);
    return reference.kind == object_kind_t::actor && actor.actor_id == reference.key
           && actor.object_generation == reference.object_generation
           && actor.authority_owner_generation == reference.authority_owner_generation;
}

void stateful_object_runtime_t::clear_message_follow_keys_on_lane (
  relocation_seal_state_t &seal) noexcept
{
    for (const auto &key : seal.message_follow_keys)
        _message_follow_suppression.erase (key);
    seal.message_follow_keys.clear ();
}

void stateful_object_runtime_t::release_object_relocation_seal_on_lane (
  const object_ref_t &reference, std::uint64_t token) noexcept
{
    if (token == 0)
        return;
    const auto seal = _relocation_seals.find (token);
    if (seal == _relocation_seals.end ())
        return;
    const bool still_referenced =
      std::any_of (seal->second.keys.begin (), seal->second.keys.end (), [&] (const auto &key) {
          const auto object = _objects.find (key);
          return object != _objects.end () && object->second.barrier_generation == token;
      });
    if (!still_referenced) {
        clear_message_follow_keys_on_lane (seal->second);
        _relocation_seals.erase (seal);
        return;
    }
    std::erase_if (seal->second.message_follow_keys, [&] (const auto &key) {
        if (!message_follow_key_matches_object (key, reference))
            return false;
        _message_follow_suppression.erase (key);
        return true;
    });
}

void stateful_object_runtime_t::expire_message_follow_notifications (std::uint64_t token) noexcept
{
    if (token == 0)
        return;
    try {
        _lane.run_sync ([this, token] {
            const auto seal = _relocation_seals.find (token);
            if (seal == _relocation_seals.end ()
                || seal->second.ingress_phase != relocation_ingress_phase_t::follow_only)
                return;
            seal->second.message_follow_expired = true;
            clear_message_follow_keys_on_lane (seal->second);
        });
    }
    catch (...) {
    }
}

std::function<void ()>
stateful_object_runtime_t::message_follow_expiry_callback (std::uint64_t token) const noexcept
{
    if (token == 0)
        return {};
    return [cleanup = _message_follow_cleanup, token] () noexcept {
        std::lock_guard lock (cleanup->mutex);
        if (!cleanup->owner)
            return;
        cleanup->owner->expire_message_follow_notifications (token);
    };
}

std::size_t stateful_object_runtime_t::message_follow_suppression_size () const
{
    return _lane.run ([this] { return _message_follow_suppression.size (); }).get ();
}

task_t<bool> stateful_object_runtime_t::try_begin_message_follow_notification (
  const object_ref_t &owner,
  const protocol::spot_route_fence_t &source,
  const protocol::spot_route_fence_t &target)
{
    co_return co_await _lane.run_task ([this, owner, source, target] {
        const auto object = _objects.find (key_for (owner));
        if (object == _objects.end () || !finalized_relocation_source_on_lane (object->second))
            return false;
        auto &seal = _relocation_seals.at (object->second.barrier_generation);
        if (seal.message_follow_expired)
            return false;
        if (match_relocation_follow_source (
              object->second.reference, seal.source_fence, source.object_generation,
              source.authority_owner_generation, source.target_node_routing_id,
              source.target_node_generation, source.owner_lease_generation)
            != stateful_error_t::none)
            return false;
        if (target.spot_id != source.spot_id || target.object_generation != source.object_generation
            || target.authority_owner_generation <= source.authority_owner_generation)
            return false;
        detail::message_follow_suppression_key_t key{source, target};
        if (std::find (seal.message_follow_keys.begin (), seal.message_follow_keys.end (), key)
            == seal.message_follow_keys.end ()) {
            _message_follow_suppression.retain (key);
            seal.message_follow_keys.push_back (key);
        }
        return _message_follow_suppression.try_begin (key);
    });
}

task_t<bool> stateful_object_runtime_t::complete_message_follow_notification (
  const object_ref_t &owner,
  const protocol::spot_route_fence_t &source,
  const protocol::spot_route_fence_t &target,
  bool transport_accepted)
{
    co_return co_await _lane.run_task ([this, owner, source, target, transport_accepted] {
        const auto object = _objects.find (key_for (owner));
        if (object == _objects.end () || !finalized_relocation_source_on_lane (object->second))
            return false;
        const auto &seal = _relocation_seals.at (object->second.barrier_generation);
        if (seal.message_follow_expired)
            return false;
        const detail::message_follow_suppression_key_t key{source, target};
        if (std::find (seal.message_follow_keys.begin (), seal.message_follow_keys.end (), key)
            == seal.message_follow_keys.end ())
            return false;
        return transport_accepted ? _message_follow_suppression.mark_sent (key)
                                  : _message_follow_suppression.abort (key);
    });
}

task_t<stateful_error_t>
stateful_object_runtime_t::restore_relocation (frozen_object_state_t frozen,
                                               object_ref_t target,
                                               relocation_restore_identity_t identity,
                                               std::stop_token cancellation,
                                               std::optional<object_ref_t> target_spot)
{
    for (auto &pending : frozen.pending_application)
        pending.accepted_owner.reset ();
    try {
        struct restore_plan_t
        {
            stateful_error_t error = stateful_error_t::conflict;
            std::uint64_t reservation = 0;
            std::optional<std::uint64_t> previous_generation;
            relocation_state_materialize_t materialize;
            relocation_state_restore_t restore;
            relocation_state_abort_t abort;
        };

        auto plan =
          _lane
            .run ([&, this] {
                restore_plan_t plan;
                if (!valid_text (frozen.stable_type) || frozen.owner.kind != target.kind
                    || frozen.owner.key != target.key
                    || frozen.owner.object_generation != target.object_generation
                    || frozen.owner.mesh_name != target.mesh_name
                    || target.authority_owner_generation < frozen.owner.authority_owner_generation
                    || !valid_text (target.mesh_name) || !valid_text (target.node_id)
                    || identity.reference.empty ()
                    || frozen.application_state.size () > max_application_state_bytes
                    || frozen.timers.size () > max_restored_timers) {
                    plan.error = stateful_error_t::invalid;
                    return plan;
                }
                if (target_spot
                    && (target.kind != object_kind_t::actor
                        || target_spot->kind != object_kind_t::user_spot
                        || target_spot->key.empty () || target_spot->object_generation == 0
                        || target_spot->mesh_name != target.mesh_name
                        || target_spot->node_id != target.node_id)) {
                    plan.error = stateful_error_t::invalid;
                    return plan;
                }
                std::uint64_t previous_sequence = 0;
                for (const auto &pending : frozen.pending_application) {
                    if (pending.sequence == 0 || pending.sequence <= previous_sequence) {
                        plan.error = stateful_error_t::invalid;
                        return plan;
                    }
                    previous_sequence = pending.sequence;
                }
                std::uint64_t previous_timer = 0;
                for (const auto &timer : frozen.timers) {
                    if (timer.timer_id == 0 || timer.timer_id <= previous_timer
                        || timer.due_after_milliseconds == 0 || timer.next_tick_sequence == 0) {
                        plan.error = stateful_error_t::invalid;
                        return plan;
                    }
                    previous_timer = timer.timer_id;
                }
                const auto key = key_for (target);
                bool replacing_remnant = false;
                {
                    const auto existing = _objects.find (key);
                    if (existing != _objects.end ()
                        && !_relocation_restore_reservations.contains (key)
                        && replaceable_relocation_remnant (existing->second, target)) {
                        /* Return relocation (28 §2/§8): drop the leftover `moving`
             * record this node kept after it handed the object away. The
             * restore owns the object from here; on failure the node forgets
             * it hosted this object at all so the next attempt is admitted
             * independently (15 §4.2). */
                        erase_object_on_lane (existing);
                        replacing_remnant = true;
                    }
                    const auto existing_live =
                      replacing_remnant ? _objects.end () : _objects.find (key);
                    if (existing_live != _objects.end ()) {
                        const auto &record = existing_live->second;
                        if (_relocation_restore_reservations.contains (key)
                            || !same_exact_ref (record.reference, target)
                            || record.state != object_state_t::recovering
                            || record.restore_identity
                                 != std::optional<relocation_restore_identity_t>{identity}
                            || record.stable_type != frozen.stable_type
                            || record.membership != (target_spot ? target_spot->key : std::string{})
                            || record.queue.application.size ()
                                 != frozen.pending_application.size ()
                            || record.timers.size () != frozen.timers.size ()) {
                            plan.error = stateful_error_t::conflict;
                            return plan;
                        }
                        auto pending = record.queue.application.begin ();
                        for (const auto &expected : frozen.pending_application) {
                            if (*pending++ != expected) {
                                plan.error = stateful_error_t::conflict;
                                return plan;
                            }
                        }
                        auto timer = record.timers.begin ();
                        for (const auto &expected : frozen.timers) {
                            if (timer == record.timers.end () || timer->second != expected) {
                                plan.error = stateful_error_t::conflict;
                                return plan;
                            }
                            ++timer;
                        }
                        plan.error = stateful_error_t::already_exists;
                        return plan;
                    }
                    const auto last = _last_generation.find (key);
                    if (last != _last_generation.end () && !replacing_remnant) {
                        if (last->second >= target.object_generation) {
                            plan.error = stateful_error_t::generation_stale;
                            return plan;
                        }
                        plan.previous_generation = last->second;
                    }
                    if (_relocation_restore_reservations.contains (key)
                        || _next_relocation_restore_reservation == 0) {
                        plan.error = stateful_error_t::conflict;
                        return plan;
                    }

                    object_record_t record;
                    record.reference = target;
                    record.stable_type = frozen.stable_type;
                    record.state = object_state_t::recovering;
                    record.restore_identity = identity;
                    if (target_spot)
                        record.membership = target_spot->key;
                    for (const auto &pending : frozen.pending_application) {
                        record.queue.application_bytes += retained_bytes (pending);
                        record.queue.application.push_back (pending);
                    }
                    for (const auto &timer : frozen.timers)
                        record.timers.emplace (timer.timer_id, timer);
                    auto next_objects = _objects;
                    auto next_generations = _last_generation;
                    next_generations[key] = target.object_generation;
                    next_objects.emplace (key, std::move (record));
                    plan.reservation = _next_relocation_restore_reservation++;
                    _relocation_restore_reservations.emplace (key, plan.reservation);
                    _objects.swap (next_objects);
                    _last_generation.swap (next_generations);
                }
                plan.materialize = _relocation_state_materialize;
                plan.restore = _relocation_state_restore;
                plan.abort = _relocation_state_abort;
                plan.error = stateful_error_t::none;
                return plan;
            })
            .get ();
        if (plan.error != stateful_error_t::none)
            co_return plan.error;

        bool restored = true;
        if (plan.materialize) {
            try {
                restored = co_await plan.materialize (frozen, target, target_spot, cancellation);
            }
            catch (...) {
                restored = false;
            }
        } else if ((target.kind == object_kind_t::user_spot
                    || target.kind == object_kind_t::instance_spot)
                   && plan.restore) {
            try {
                restored = co_await plan.restore (frozen, target, cancellation);
            }
            catch (...) {
                restored = false;
            }
        }
        if (!restored && plan.abort) {
            try {
                const std::vector<object_ref_t> aborted_targets{target};
                co_await plan.abort (aborted_targets);
            }
            catch (...) {
            }
        }

        co_return _lane
          .run ([this, &target, &plan, restored] {
              const auto key = key_for (target);
              const auto owned = _relocation_restore_reservations.find (key);
              if (owned == _relocation_restore_reservations.end ()
                  || owned->second != plan.reservation)
                  return stateful_error_t::conflict;
              _relocation_restore_reservations.erase (owned);
              if (!restored) {
                  erase_object_on_lane (key);
                  if (plan.previous_generation)
                      _last_generation[key] = *plan.previous_generation;
                  else
                      _last_generation.erase (key);
                  return stateful_error_t::conflict;
              }
              return stateful_error_t::none;
          })
          .get ();
    }
    catch (...) {
        co_return stateful_error_t::backpressured;
    }
}

stateful_error_t stateful_object_runtime_t::commit_relocation_restore (
  const object_ref_t &target,
  const relocation_restore_identity_t &identity,
  const std::function<void (bool)> &before_actor_join_completion,
  const std::function<void ()> &actor_join_dispatch_open)
{
    return commit_restored_objects ({target}, identity, before_actor_join_completion,
                                    actor_join_dispatch_open);
}

stateful_error_t stateful_object_runtime_t::commit_relocation_restore_aggregate (
  const std::vector<object_ref_t> &targets,
  const relocation_restore_identity_t &identity,
  const std::function<void (bool)> &before_lifecycle)
{
    if (targets.size () < 2)
        return stateful_error_t::invalid;
    return commit_restored_objects (targets, identity, before_lifecycle, {});
}

stateful_error_t stateful_object_runtime_t::commit_restored_objects (
  const std::vector<object_ref_t> &targets,
  const relocation_restore_identity_t &identity,
  const std::function<void (bool)> &before_lifecycle,
  const std::function<void ()> &actor_join_dispatch_open)
{
    relocation_state_commit_t commit;
    const auto preflight = _lane.run_sync ([&, this] {
        std::vector<object_record_t *> records;
        std::size_t already_ready = 0;
        for (const auto &target : targets) {
            stateful_error_t error = stateful_error_t::none;
            auto *record = find_record_locked (target, error);
            if (!record)
                return error;
            if (record->state == object_state_t::ready && !record->restore_identity) {
                if (record->committed_restore_identity != identity)
                    return stateful_error_t::conflict;
                ++already_ready;
                continue;
            }
            records.push_back (record);
            if (record->state != object_state_t::recovering
                || (record->restore_identity != identity
                    && record->committed_restore_identity != identity))
                return stateful_error_t::conflict;
        }
        if (already_ready != 0)
            return already_ready == targets.size () ? stateful_error_t::already_exists
                                                    : stateful_error_t::conflict;
        // Install the saved, boundary and temporary prefix in one owner turn.
        // New admissions append to the regular FIFO while recovering still blocks claims.
        for (auto *record : records) {
            move_held_application_locked (*record);
            if (record->restore_identity)
                record->committed_restore_identity = std::move (record->restore_identity);
            record->restore_identity.reset ();
        }
        commit = _relocation_state_commit;
        return stateful_error_t::none;
    });
    if (preflight != stateful_error_t::none)
        return preflight;
    if (commit) {
        try {
            if (!commit (targets, before_lifecycle, actor_join_dispatch_open))
                return stateful_error_t::conflict;
        }
        catch (const framework_exception_t &) {
            throw;
        }
        catch (...) {
            return stateful_error_t::conflict;
        }
    } else if (before_lifecycle) {
        before_lifecycle (false);
    }
    return _lane.run_sync ([&, this] {
        std::vector<object_record_t *> records;
        records.reserve (targets.size ());
        for (const auto &target : targets) {
            stateful_error_t error = stateful_error_t::none;
            auto *record = find_record_locked (target, error);
            if (!record)
                return error;
            if (record->state != object_state_t::recovering
                || record->committed_restore_identity
                     != std::optional<relocation_restore_identity_t>{identity})
                return stateful_error_t::conflict;
            records.push_back (record);
        }
        for (auto *record : records)
            activate_object_on_lane (*record);
        notify_quiescence ();
        return stateful_error_t::none;
    });
}

task_t<bool>
stateful_object_runtime_t::has_hidden_restore (const std::vector<object_ref_t> &targets,
                                               const relocation_restore_identity_t &identity)
{
    co_return co_await _lane.run_task ([&] {
        return std::any_of (targets.begin (), targets.end (), [&] (const auto &target) {
            const auto found = _objects.find (key_for (target));
            return found != _objects.end () && found->second.state == object_state_t::recovering
                   && (found->second.restore_identity == identity
                       || found->second.committed_restore_identity == identity);
        });
    });
}

task_t<stateful_error_t>
stateful_object_runtime_t::abort_relocation_restore_async (object_ref_t target,
                                                           relocation_restore_identity_t identity)
{
    relocation_state_abort_t abort;
    const auto preflight = co_await _lane.run_task ([&, this] {
        const auto found = _objects.find (key_for (target));
        if (found == _objects.end ())
            return stateful_error_t::already_exists;
        if (!same_exact_ref (found->second.reference, target)
            || found->second.state != object_state_t::recovering
            || (found->second.restore_identity != identity
                && found->second.committed_restore_identity != identity))
            return stateful_error_t::conflict;
        abort = _relocation_state_abort;
        return stateful_error_t::none;
    });
    if (preflight != stateful_error_t::none)
        co_return preflight;
    if (abort) {
        try {
            const std::vector<object_ref_t> aborted_targets{target};
            co_await abort (aborted_targets);
        }
        catch (...) {
        }
    }
    co_return co_await _lane.run_task ([&, this] {
        const auto key = key_for (target);
        const auto found = _objects.find (key);
        if (found == _objects.end ())
            return stateful_error_t::already_exists;
        if (!same_exact_ref (found->second.reference, target)
            || found->second.state != object_state_t::recovering
            || (found->second.restore_identity != identity
                && found->second.committed_restore_identity != identity))
            return stateful_error_t::conflict;
        erase_object_on_lane (found);
        const auto generation = _last_generation.find (key);
        if (generation != _last_generation.end () && generation->second == target.object_generation)
            _last_generation.erase (generation);
        notify_quiescence ();
        return stateful_error_t::none;
    });
}

task_t<stateful_error_t> stateful_object_runtime_t::abort_relocation_restore_aggregate_async (
  std::vector<object_ref_t> targets, relocation_restore_identity_t identity)
{
    relocation_state_abort_t abort;
    const auto preflight = co_await _lane.run_task ([&, this] {
        if (targets.size () < 2)
            return stateful_error_t::invalid;
        for (const auto &target : targets) {
            const auto found = _objects.find (key_for (target));
            if (found == _objects.end () || !same_exact_ref (found->second.reference, target)
                || found->second.state != object_state_t::recovering
                || (found->second.restore_identity != identity
                    && found->second.committed_restore_identity != identity))
                return stateful_error_t::conflict;
        }
        abort = _relocation_state_abort;
        return stateful_error_t::none;
    });
    if (preflight != stateful_error_t::none)
        co_return preflight;
    if (abort) {
        try {
            co_await abort (targets);
        }
        catch (...) {
        }
    }
    co_return co_await _lane.run_task ([&, this] {
        std::vector<object_key_t> keys;
        keys.reserve (targets.size ());
        for (const auto &target : targets) {
            const auto key = key_for (target);
            const auto found = _objects.find (key);
            if (found == _objects.end () || !same_exact_ref (found->second.reference, target)
                || found->second.state != object_state_t::recovering
                || (found->second.restore_identity != identity
                    && found->second.committed_restore_identity != identity))
                return stateful_error_t::conflict;
            keys.push_back (key);
        }
        for (const auto &key : keys) {
            const auto generation = _last_generation.find (key);
            if (generation != _last_generation.end ())
                _last_generation.erase (generation);
            erase_object_on_lane (key);
        }
        notify_quiescence ();
        return stateful_error_t::none;
    });
}

task_t<stateful_error_t>
stateful_object_runtime_t::restore_relocation_aggregate (std::vector<frozen_object_state_t> frozen,
                                                         std::vector<object_ref_t> targets,
                                                         relocation_restore_identity_t identity,
                                                         std::stop_token cancellation)
{
    for (auto &object : frozen)
        for (auto &pending : object.pending_application)
            pending.accepted_owner.reset ();
    try {
        std::vector<object_key_t> keys;
        std::vector<std::optional<std::uint64_t>> previous_generations;
        std::vector<object_key_t> remnant_keys;
        std::uint64_t reservation = 0;
        relocation_state_materialize_t materialize;
        relocation_state_restore_t restore;
        relocation_state_abort_t abort;
        auto staged =
          _lane
            .run ([&, this] {
                if (frozen.size () < 2 || frozen.size () != targets.size ()
                    || identity.reference.empty ())
                    return stateful_error_t::invalid;

                std::sort (
                  frozen.begin (), frozen.end (),
                  [] (const frozen_object_state_t &left, const frozen_object_state_t &right) {
                      return key_for (left.owner) < key_for (right.owner);
                  });
                std::sort (targets.begin (), targets.end (),
                           [] (const object_ref_t &left, const object_ref_t &right) {
                               return key_for (left) < key_for (right);
                           });

                std::optional<std::string> user_spot_key;
                std::size_t actor_count = 0;
                for (std::size_t index = 0; index != frozen.size (); ++index) {
                    const auto &source = frozen[index];
                    const auto &target = targets[index];
                    if (!valid_text (source.stable_type) || source.owner.kind != target.kind
                        || source.owner.key != target.key
                        || source.owner.object_generation != target.object_generation
                        || source.owner.mesh_name != target.mesh_name
                        || target.authority_owner_generation
                             < source.owner.authority_owner_generation
                        || !valid_text (target.mesh_name) || !valid_text (target.node_id)
                        || source.application_state.size () > max_application_state_bytes
                        || source.timers.size () > max_restored_timers
                        || (index != 0 && key_for (targets[index - 1]) == key_for (target))) {
                        return stateful_error_t::invalid;
                    }
                    std::uint64_t previous_sequence = 0;
                    for (const auto &pending : source.pending_application) {
                        if (pending.sequence == 0 || pending.sequence <= previous_sequence) {
                            return stateful_error_t::invalid;
                        }
                        previous_sequence = pending.sequence;
                    }
                    std::uint64_t previous_timer = 0;
                    for (const auto &timer : source.timers) {
                        if (timer.timer_id == 0 || timer.timer_id <= previous_timer
                            || timer.due_after_milliseconds == 0 || timer.next_tick_sequence == 0) {
                            return stateful_error_t::invalid;
                        }
                        previous_timer = timer.timer_id;
                    }
                    if (target.kind == object_kind_t::user_spot) {
                        if (user_spot_key)
                            return stateful_error_t::invalid;
                        user_spot_key = target.key;
                    } else if (target.kind == object_kind_t::actor)
                        ++actor_count;
                    else
                        return stateful_error_t::invalid;
                }
                if (!user_spot_key || actor_count + 1 != targets.size ())
                    return stateful_error_t::invalid;
                keys.reserve (targets.size ());
                previous_generations.reserve (targets.size ());
                {
                    std::size_t exact_existing = 0;
                    for (std::size_t index = 0; index != targets.size (); ++index) {
                        const auto &target = targets[index];
                        const auto &source = frozen[index];
                        const auto key = key_for (target);
                        keys.push_back (key);
                        if (_relocation_restore_reservations.contains (key))
                            return stateful_error_t::conflict;
                        auto existing = _objects.find (key);
                        if (existing != _objects.end ()
                            && replaceable_relocation_remnant (existing->second, target)) {
                            /* Return relocation (28 §2/§8) — see restore_relocation. The
                 * remnant is only dropped at the swap below so a rejection
                 * later in this scan leaves the node untouched. */
                            remnant_keys.push_back (key);
                            existing = _objects.end ();
                        }
                        if (existing != _objects.end ()) {
                            const auto &record = existing->second;
                            const auto expected_membership =
                              target.kind == object_kind_t::actor ? *user_spot_key : std::string{};
                            if (!same_exact_ref (record.reference, target)
                                || record.state != object_state_t::recovering
                                || record.restore_identity
                                     != std::optional<relocation_restore_identity_t>{identity}
                                || record.stable_type != source.stable_type
                                || record.membership != expected_membership
                                || record.queue.application.size ()
                                     != source.pending_application.size ()
                                || record.timers.size () != source.timers.size ()) {
                                return stateful_error_t::conflict;
                            }
                            auto pending = record.queue.application.begin ();
                            for (const auto &expected : source.pending_application) {
                                if (*pending++ != expected)
                                    return stateful_error_t::conflict;
                            }
                            auto timer = record.timers.begin ();
                            for (const auto &expected : source.timers) {
                                if (timer == record.timers.end () || timer->second != expected)
                                    return stateful_error_t::conflict;
                                ++timer;
                            }
                            ++exact_existing;
                            previous_generations.push_back (std::nullopt);
                        } else if (!remnant_keys.empty () && remnant_keys.back () == key) {
                            /* The remnant already carries this object generation; the
                 * high-water mark is a raise-only allocator, never a veto on
                 * a Store-validated restore. On failure the node forgets it
                 * hosted the object so the next attempt starts clean. */
                            previous_generations.push_back (std::nullopt);
                        } else {
                            const auto last = _last_generation.find (key);
                            if (last != _last_generation.end ()
                                && last->second >= target.object_generation) {
                                return stateful_error_t::generation_stale;
                            }
                            previous_generations.push_back (
                              last == _last_generation.end ()
                                ? std::optional<std::uint64_t>{}
                                : std::optional<std::uint64_t>{last->second});
                        }
                    }
                    if (exact_existing != 0)
                        return exact_existing == targets.size () ? stateful_error_t::already_exists
                                                                 : stateful_error_t::conflict;
                    if (_next_relocation_restore_reservation == 0)
                        return stateful_error_t::conflict;
                    reservation = _next_relocation_restore_reservation++;

                    auto next_objects = _objects;
                    auto next_generations = _last_generation;
                    auto next_reservations = _relocation_restore_reservations;
                    for (const auto &remnant : remnant_keys)
                        next_objects.erase (remnant);
                    for (std::size_t index = 0; index != targets.size (); ++index) {
                        object_record_t record;
                        record.reference = targets[index];
                        record.stable_type = frozen[index].stable_type;
                        record.state = object_state_t::recovering;
                        record.restore_identity = identity;
                        if (record.reference.kind == object_kind_t::actor && user_spot_key)
                            record.membership = *user_spot_key;
                        for (const auto &pending : frozen[index].pending_application) {
                            record.queue.application_bytes += retained_bytes (pending);
                            record.queue.application.push_back (pending);
                        }
                        for (const auto &timer : frozen[index].timers)
                            record.timers.emplace (timer.timer_id, timer);
                        next_generations[keys[index]] = record.reference.object_generation;
                        next_objects.emplace (keys[index], std::move (record));
                        next_reservations.emplace (keys[index], reservation);
                    }
                    _objects.swap (next_objects);
                    _last_generation.swap (next_generations);
                    _relocation_restore_reservations.swap (next_reservations);
                    for (const auto &remnant : remnant_keys) {
                        if (const auto old = next_objects.find (remnant);
                            old != next_objects.end ())
                            release_object_relocation_seal_on_lane (old->second.reference,
                                                                    old->second.barrier_generation);
                    }
                }
                materialize = _relocation_state_materialize;
                restore = _relocation_state_restore;
                abort = _relocation_state_abort;
                return stateful_error_t::none;
            })
            .get ();
        if (staged != stateful_error_t::none)
            co_return staged;

        bool restored = true;
        if (materialize) {
            const auto spot_index = static_cast<std::size_t> (std::distance (
              targets.begin (),
              std::find_if (targets.begin (), targets.end (), [] (const object_ref_t &target) {
                  return target.kind == object_kind_t::user_spot;
              })));
            try {
                // SpotWide application ownership requires the Spot factory and
                // adapter to exist before any member Actor is constructed.
                restored = co_await materialize (frozen[spot_index], targets[spot_index],
                                                 std::nullopt, cancellation);
                for (std::size_t index = 0; restored && index != frozen.size (); ++index) {
                    if (index == spot_index)
                        continue;
                    restored = co_await materialize (frozen[index], targets[index],
                                                     targets[spot_index], cancellation);
                }
            }
            catch (...) {
                restored = false;
            }
        } else if (restore) {
            for (std::size_t index = 0; index != frozen.size (); ++index) {
                if (targets[index].kind != object_kind_t::user_spot
                    && targets[index].kind != object_kind_t::instance_spot)
                    continue;
                try {
                    restored = co_await restore (frozen[index], targets[index], cancellation);
                }
                catch (...) {
                    restored = false;
                }
                if (!restored)
                    break;
            }
        }

        if (!restored && abort) {
            try {
                co_await abort (targets);
            }
            catch (...) {
            }
        }
        co_return _lane
          .run ([&, this] {
              const auto owns_all =
                std::all_of (keys.begin (), keys.end (), [&] (const object_key_t &key) {
                    const auto found = _relocation_restore_reservations.find (key);
                    return found != _relocation_restore_reservations.end ()
                           && found->second == reservation;
                });
              if (!owns_all)
                  return stateful_error_t::conflict;
              for (std::size_t index = 0; index != keys.size (); ++index) {
                  _relocation_restore_reservations.erase (keys[index]);
                  if (restored)
                      continue;
                  erase_object_on_lane (keys[index]);
                  if (previous_generations[index])
                      _last_generation[keys[index]] = *previous_generations[index];
                  else
                      _last_generation.erase (keys[index]);
              }
              if (!restored)
                  return stateful_error_t::conflict;
              return stateful_error_t::none;
          })
          .get ();
    }
    catch (...) {
        co_return stateful_error_t::backpressured;
    }
}

} // namespace zlink::framework::runtime::stateful

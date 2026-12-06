/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/authority_key_codec.hpp"

#include <zlink/framework/contracts/placement.hpp>

#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <service_wire_constants.hpp>
#include <limits>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime::stateful
{
namespace
{

constexpr std::uint64_t stable_hash_offset_basis = 1469598103934665603ull;
constexpr std::uint64_t stable_hash_prime = 1099511628211ull;

constexpr std::size_t max_restored_timers = 4096;
constexpr std::size_t max_application_state_bytes = 64u * 1024u * 1024u;

std::uint64_t stable_hash (const std::string &value)
{
    std::uint64_t hash = stable_hash_offset_basis;
    for (const auto byte : value) {
        hash ^= static_cast<unsigned char> (byte);
        hash *= stable_hash_prime;
    }
    return hash;
}

} // namespace

bool stateful_object_runtime_t::object_key_t::operator< (const object_key_t &other) const noexcept
{
    return std::tie (kind, key) < std::tie (other.kind, other.key);
}

stateful_object_runtime_t::stateful_object_runtime_t () = default;

stateful_object_runtime_t::~stateful_object_runtime_t ()
{
    retire_population_metrics_async ().get ();
    _lane.close ();
}

std::future<void> stateful_object_runtime_t::retire_population_metrics_async ()
{
    // Object teardown can follow the last completion owner. Its existing lane
    // keeps metric retirement ordered until the object storage is released.
    return _lane.run ([this] {
        if (!_actor_metric)
            return;
        // Lifecycle teardown may visit retained objects. Observable collection
        // never enumerates this population, and closed handles cannot keep a
        // stopped host in the process's current Actor count.
        for (const auto &[key, object] : _objects)
            record_actor_population (object, -1);
        _actor_metric.reset ();
    });
}

std::size_t stateful_object_runtime_t::retained_bytes (const turn_record_t &record) noexcept
{
    constexpr auto fixed = dispatch_limits::fixed_work_byte_cost;
    const auto payload_bytes = record.application_payload_bytes.value_or (record.payload.size ());
    if (payload_bytes > std::numeric_limits<std::size_t>::max () - fixed)
        return std::numeric_limits<std::size_t>::max ();
    return fixed + payload_bytes;
}

void stateful_object_runtime_t::move_held_application_locked (object_record_t &object)
{
    auto &queue = object.queue;
    while (!queue.held_application.empty ()) {
        queue.application.push_back (std::move (queue.held_application.front ()));
        queue.held_application.pop_front ();
    }
    queue.held_application_bytes = 0;
}

void stateful_object_runtime_t::notify_quiescence ()
{
    if (_quiescence_waiters.empty ())
        return;
    // Resume a waiting seal off this lane; it re-checks the participants in its own turn.
    for (auto &waiter : std::exchange (_quiescence_waiters, {}))
        waiter->complete ();
}

void stateful_object_runtime_t::configure_relocation_state (relocation_state_capture_t capture,
                                                            relocation_state_restore_t restore)
{
    if (!capture || !restore)
        throw std::invalid_argument ("Relocation state callbacks must not be empty");
    return _lane
      .run ([&, this] () -> void {
          _relocation_state_capture = std::move (capture);
          _relocation_state_restore = std::move (restore);
      })
      .get ();
}

void stateful_object_runtime_t::configure_relocation_materialization (
  relocation_state_materialize_t materialize,
  relocation_state_commit_t commit,
  relocation_state_abort_t abort)
{
    if (!materialize || !commit || !abort)
        throw std::invalid_argument ("Relocation materialization callbacks must not be empty");
    return _lane
      .run ([&, this] () -> void {
          _relocation_state_materialize = std::move (materialize);
          _relocation_state_commit = std::move (commit);
          _relocation_state_abort = std::move (abort);
      })
      .get ();
}

void stateful_object_runtime_t::configure_relocation_cut (relocation_source_cut_t cut)
{
    if (!cut)
        throw std::invalid_argument ("Relocation cut callback must not be empty");
    return _lane.run ([&, this] () -> void { _relocation_cut = std::move (cut); }).get ();
}

void stateful_object_runtime_t::replace_placement_candidates (
  std::vector<placement_candidate_t> candidates)
{
    if (std::any_of (candidates.begin (), candidates.end (),
                     [] (const placement_candidate_t &candidate) {
                         return candidate.weight < 0 || candidate.weight > 10000;
                     }))
        throw std::invalid_argument ("placement weight must be in range 0..10000");
    return _lane.run ([&, this] () -> void { _candidates = std::move (candidates); }).get ();
}

create_result_t stateful_object_runtime_t::begin_create (const create_request_t &request)
{
    return begin_create_async (request).result ().value ();
}

task_t<create_result_t> stateful_object_runtime_t::begin_create_async (create_request_t request)
{
    return _lane.run_task ([this, request = std::move (request)] () -> create_result_t {
        if (!valid_text (request.key) || !valid_text (request.stable_type)
            || request.creation_request.size () > protocol::creationIntentBytes) {
            return {create_status_t::failed, stateful_error_t::invalid, 0, {}, false};
        }
        if (_maintenance_inventory_active) {
            return {create_status_t::failed, stateful_error_t::moving, 0, {}, false};
        }
        if (request.kind == object_kind_t::instance_spot && !request.instance_intent) {
            return {create_status_t::failed,
                    stateful_error_t::instance_manager_create_forbidden,
                    0,
                    {},
                    false};
        }
        if (request.kind != object_kind_t::instance_spot && request.instance_intent) {
            return {create_status_t::failed, stateful_error_t::invalid, 0, {}, false};
        }

        const object_key_t key{request.kind, request.key};
        const auto existing = _objects.find (key);
        if (existing != _objects.end ()) {
            const auto &record = existing->second;
            if (record.stable_type != request.stable_type) {
                return {create_status_t::failed, stateful_error_t::type_mismatch, 0, {}, false};
            }
            if (record.state == object_state_t::creating) {
                return {create_status_t::joined, stateful_error_t::none, record.attempt,
                        record.reference, false};
            }
            if (state_on_lane (record) == object_state_t::moving
                || record.state == object_state_t::recovering) {
                return {create_status_t::failed, stateful_error_t::moving, 0, {}, false};
            }
            if (request.exclusive) {
                return {create_status_t::failed, stateful_error_t::already_exists, 0, {}, false};
            }
            return {create_status_t::existing, stateful_error_t::none, 0, record.reference, false};
        }

        auto candidate = select_candidate_locked (request);
        if (!candidate) {
            return {create_status_t::failed, stateful_error_t::backpressured, 0, {}, false};
        }
        const auto generation = ++_last_generation[key];
        const auto attempt = _next_attempt++;
        if (generation == 0 || generation > std::numeric_limits<std::int64_t>::max ()
            || attempt == 0) {
            return {create_status_t::failed, stateful_error_t::invalid, 0, {}, false};
        }
        object_record_t record;
        record.reference = {request.kind,         request.key,       generation, 1,
                            candidate->mesh_name, candidate->node_id};
        record.stable_type = request.stable_type;
        record.attempt = attempt;
        if (request.kind == object_kind_t::actor) {
            record.membership = "entry:" + candidate->node_id;
        }
        _objects.emplace (key, record);
        _attempts.emplace (attempt, key);
        for (auto &entry : _candidates) {
            if (entry.mesh_name == candidate->mesh_name && entry.node_id == candidate->node_id) {
                ++entry.pending_count;
                break;
            }
        }
        return {create_status_t::reserved, stateful_error_t::none, attempt, record.reference, true};
    });
}

task_t<create_result_t> stateful_object_runtime_t::begin_reserved_object_async (
  object_ref_t reserved, std::string stable_type, std::vector<std::uint8_t> creation_request)
{
    return _lane.run_task ([this, reserved = std::move (reserved),
                            stable_type = std::move (stable_type),
                            creation_request = std::move (creation_request)] () -> create_result_t {
        if ((reserved.kind != object_kind_t::actor && reserved.kind != object_kind_t::user_spot
             && reserved.kind != object_kind_t::instance_spot)
            || !valid_text (reserved.key) || !valid_text (stable_type)
            || reserved.object_generation == 0 || reserved.authority_owner_generation == 0
            || !valid_text (reserved.mesh_name) || !valid_text (reserved.node_id)
            || creation_request.size () > protocol::creationIntentBytes) {
            return {create_status_t::failed, stateful_error_t::invalid, 0, {}, false};
        }
        if (_maintenance_inventory_active) {
            return {create_status_t::failed, stateful_error_t::moving, 0, {}, false};
        }
        const object_key_t key{reserved.kind, reserved.key};
        const auto existing = _objects.find (key);
        if (existing != _objects.end ()) {
            if (existing->second.stable_type != stable_type) {
                return {create_status_t::failed, stateful_error_t::type_mismatch, 0, {}, false};
            }
            if (existing->second.reference.object_generation != reserved.object_generation
                || existing->second.reference.authority_owner_generation
                     != reserved.authority_owner_generation) {
                return {create_status_t::failed, stateful_error_t::generation_stale, 0, {}, false};
            }
            if (existing->second.state == object_state_t::creating) {
                return {create_status_t::joined, stateful_error_t::none, existing->second.attempt,
                        existing->second.reference, false};
            }
            if (state_on_lane (existing->second) == object_state_t::moving
                || existing->second.state == object_state_t::recovering) {
                return {create_status_t::failed, stateful_error_t::moving, 0, {}, false};
            }
            return {create_status_t::existing, stateful_error_t::none, 0,
                    existing->second.reference, false};
        }
        const auto attempt = _next_attempt++;
        if (attempt == 0) {
            return {create_status_t::failed, stateful_error_t::invalid, 0, {}, false};
        }
        object_record_t record;
        record.reference = reserved;
        record.stable_type = stable_type;
        record.attempt = attempt;
        _last_generation[key] = std::max (_last_generation[key], reserved.object_generation);
        _objects.emplace (key, record);
        _attempts.emplace (attempt, key);
        return {create_status_t::reserved, stateful_error_t::none, attempt, reserved, true};
    });
}

task_t<stateful_error_t>
stateful_object_runtime_t::adopt_reserved_actor_owner (object_ref_t reserved,
                                                       std::string stable_type)
{
    return _lane.run_task ([this, reserved = std::move (reserved),
                            stable_type = std::move (stable_type)] () -> stateful_error_t {
        if (reserved.kind != object_kind_t::actor || !valid_text (reserved.key)
            || !valid_text (stable_type) || reserved.object_generation == 0
            || reserved.authority_owner_generation == 0 || !valid_text (reserved.mesh_name)
            || !valid_text (reserved.node_id)) {
            return stateful_error_t::invalid;
        }
        const auto found = _objects.find (key_for (reserved));
        if (found == _objects.end ())
            return stateful_error_t::not_found;
        auto &record = found->second;
        if (record.stable_type != stable_type)
            return stateful_error_t::type_mismatch;
        if (record.reference.object_generation != reserved.object_generation)
            return stateful_error_t::generation_stale;
        if (record.reference == reserved)
            return stateful_error_t::none;
        if (state_on_lane (record) != object_state_t::ready)
            return stateful_error_t::moving;
        if (record.reference.mesh_name != reserved.mesh_name
            || record.reference.node_id == reserved.node_id
            || record.reference.authority_owner_generation == 0
            || reserved.authority_owner_generation <= record.reference.authority_owner_generation) {
            return stateful_error_t::generation_stale;
        }
        record.reference = reserved;
        return stateful_error_t::none;
    });
}

task_t<stateful_error_t>
stateful_object_runtime_t::advance_local_actor_authority (object_ref_t committed,
                                                          std::string stable_type)
{
    return _lane.run_task ([this, committed = std::move (committed),
                            stable_type = std::move (stable_type)] () -> stateful_error_t {
        if (committed.kind != object_kind_t::actor || !valid_text (committed.key)
            || !valid_text (stable_type) || committed.object_generation == 0
            || committed.authority_owner_generation == 0 || !valid_text (committed.mesh_name)
            || !valid_text (committed.node_id)) {
            return stateful_error_t::invalid;
        }
        const auto found = _objects.find (key_for (committed));
        if (found == _objects.end ())
            return stateful_error_t::not_found;
        auto &record = found->second;
        if (record.stable_type != stable_type)
            return stateful_error_t::type_mismatch;
        if (record.reference.object_generation != committed.object_generation)
            return stateful_error_t::generation_stale;
        if (record.reference == committed)
            return stateful_error_t::none;
        if (state_on_lane (record) != object_state_t::ready)
            return stateful_error_t::moving;
        if (record.reference.mesh_name != committed.mesh_name
            || record.reference.node_id != committed.node_id
            || record.reference.authority_owner_generation
                 == std::numeric_limits<std::uint64_t>::max ()
            || committed.authority_owner_generation
                 <= record.reference.authority_owner_generation) {
            return stateful_error_t::generation_stale;
        }
        record.reference = committed;
        return stateful_error_t::none;
    });
}

stateful_error_t stateful_object_runtime_t::reconcile_relocation_restore_authority (
  const object_ref_t &staged,
  const object_ref_t &committed,
  const relocation_restore_identity_t &identity)
{
    return _lane
      .run ([&, this] () -> stateful_error_t {
          if (staged.kind != committed.kind || staged.key != committed.key
              || staged.object_generation != committed.object_generation
              || staged.mesh_name != committed.mesh_name || staged.node_id != committed.node_id
              || committed.authority_owner_generation < staged.authority_owner_generation) {
              return stateful_error_t::generation_stale;
          }
          const auto found = _objects.find (key_for (staged));
          if (found == _objects.end ())
              return stateful_error_t::not_found;
          auto &record = found->second;
          if (record.state != object_state_t::recovering
              || record.restore_identity
                   != std::optional<relocation_restore_identity_t>{identity}) {
              return stateful_error_t::conflict;
          }
          if (record.reference == committed)
              return stateful_error_t::none;
          if (!same_exact_ref (record.reference, staged))
              return stateful_error_t::generation_stale;
          record.reference = committed;
          return stateful_error_t::none;
      })
      .get ();
}

stateful_error_t stateful_object_runtime_t::commit_create (std::uint64_t attempt)
{
    return commit_create_async (attempt).result ().value ();
}

task_t<stateful_error_t> stateful_object_runtime_t::commit_create_async (std::uint64_t attempt)
{
    return _lane.run_task ([this, attempt] () -> stateful_error_t {
        const auto attempt_entry = _attempts.find (attempt);
        if (attempt_entry == _attempts.end ()) {
            return stateful_error_t::conflict;
        }
        auto record = _objects.find (attempt_entry->second);
        if (record == _objects.end () || record->second.state != object_state_t::creating
            || record->second.attempt != attempt) {
            return stateful_error_t::conflict;
        }
        release_pending_capacity_locked (record->second);
        activate_object_on_lane (record->second);
        record->second.attempt = 0;
        _attempts.erase (attempt_entry);
        return stateful_error_t::none;
    });
}

task_t<void> stateful_object_runtime_t::confirm_location_ready (
  object_ref_t object,
  std::optional<authority_snapshot_t> snapshot,
  runtime::serial_execution_queue_t::ready_confirmation_t writer,
  std::chrono::steady_clock::time_point at)
{
    auto confirm = [this, object = std::move (object), snapshot = std::move (snapshot),
                    writer = std::move (writer), at] () mutable {
        const auto found = _objects.find (key_for (object));
        if (found == _objects.end () || found->second.reference != object)
            return;
        if (snapshot)
            found->second.location_fence = std::move (*snapshot);
        if (writer)
            writer (at);
    };
    if (_lane.is_on_lane ()) {
        confirm ();
        return task_t<void> (result_t<void>::success ());
    }
    return _lane.run_task (std::move (confirm));
}

task_t<std::vector<std::pair<authority_key_t, authority_snapshot_t>>>
stateful_object_runtime_t::discard_location_execution (
  runtime::serial_execution_queue_t::execution_admission_t lost)
{
    return _lane.run_task ([this, lost = std::move (lost)] {
        std::vector<std::pair<authority_key_t, authority_snapshot_t>> authorities;
        for (auto &[_, object] : _objects) {
            const auto gate = object.execution_gate.lock ();
            if (!gate
                || lost (*gate)
                     != runtime::serial_execution_queue_t::execution_status_t::ownership_lost)
                continue;
            // cancel_pending installs the existing terminal before scheduling
            // cancellation. It also works while admission is temporarily closed.
            gate->cancel_pending (
              runtime::serial_execution_queue_t::execution_status_t::ownership_lost);
            if (object.location_fence) {
                authorities.emplace_back (object.reference.kind == object_kind_t::actor
                                            ? actor_authority_key (object.reference.key)
                                            : spot_authority_key (object.reference.key),
                                          std::move (*object.location_fence));
                object.location_fence.reset ();
            }
        }
        return authorities;
    });
}

task_t<void> stateful_object_runtime_t::recover_location_execution (
  std::shared_ptr<stateful_object_runtime_t> self,
  std::function<task_t<runtime::serial_execution_queue_t::execution_operation_t> (
    authority_key_t, authority_snapshot_t, std::function<task_t<void> (authority_snapshot_t)>)>
    recover,
  std::chrono::steady_clock::time_point observed_at)
{
    using operation_t = runtime::serial_execution_queue_t::execution_operation_t;
    auto operations = co_await self->_lane.run_task ([self, recover = std::move (recover),
                                                      observed_at] {
        std::vector<
          std::pair<object_record_t *, std::shared_ptr<task_completion_source_t<operation_t>>>>
          pending;
        auto operations = std::make_shared<std::vector<task_t<operation_t>>> ();
        for (auto &[_, object] : self->_objects) {
            const auto gate = object.execution_gate.lock ();
            if (!gate || gate->closed ())
                continue;
            const auto ready_at = gate->execution_ready_at ();
            if (!ready_at || *ready_at >= observed_at
                || self->state_on_lane (object) != object_state_t::ready)
                continue;
            if (auto existing = gate->pending_execution_operation ()) {
                operations->push_back (std::move (*existing));
                continue;
            }
            if (!object.location_fence) {
                assert (object.location_fence && "Ready object has no confirmed Location fence");
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                std::abort ();
#endif
                gate->set_execution_operation (task_t<operation_t> (result_t<operation_t>::success (
                  {runtime::serial_execution_queue_t::execution_status_t::ownership_lost,
                   observed_at})));
                continue;
            }
            auto completion = std::make_shared<task_completion_source_t<operation_t>> ();
            gate->set_execution_operation (completion->task ());
            operations->push_back (completion->task ());
            pending.emplace_back (&object, std::move (completion));
        }
        for (auto &[object, completion] : pending) {
            auto operation = recover (
              (object->reference.kind == object_kind_t::actor
                 ? actor_authority_key (object->reference.key)
                 : spot_authority_key (object->reference.key)),
              *object->location_fence,
              [self, reference = object->reference] (authority_snapshot_t snapshot) {
                  return self->confirm_location_ready (reference, std::move (snapshot), {}, {});
              });
            detail::observe_task_terminal (
              operation, [completion] (const result_t<operation_t> &result) mutable {
                  completion->complete (result);
              });
        }
        return operations;
    });
    result_t<void> terminal = result_t<void>::success ();
    for (auto &operation : *operations) {
        const auto completed = co_await runtime::await_result (std::move (operation));
        if (!completed)
            terminal = detail::propagate_failure<void> (completed, "Location recovery failed");
    }
    terminal.value ();
}

task_t<std::shared_ptr<runtime::serial_execution_queue_t>>
stateful_object_runtime_t::execution_gate (object_ref_t object) const
{
    return _lane.run_task ([this, object = std::move (object)] {
        const auto found = _objects.find (key_for (object));
        return found != _objects.end () && found->second.reference == object
                 ? found->second.execution_gate.lock ()
                 : std::shared_ptr<runtime::serial_execution_queue_t>{};
    });
}

task_t<bool> stateful_object_runtime_t::fence_location_authority (object_ref_t observed,
                                                                  bool owner_matches)
{
    return _lane.run_task ([this, observed = std::move (observed), owner_matches] {
        const auto found = _objects.find (key_for (observed));
        if (found == _objects.end ())
            return false;
        const auto &current = found->second.reference;
        // A delayed read of an older record cannot revoke a newer local incarnation.
        if (observed.object_generation < current.object_generation
            || (observed.object_generation == current.object_generation
                && observed.authority_owner_generation < current.authority_owner_generation))
            return false;
        if (owner_matches && observed == current)
            return false;
        const auto gate = found->second.execution_gate.lock ();
        // Relocation and Close invalidate this proof and retain their own cleanup owner.
        return gate && gate->execution_ready_at () && gate->fence_execution ();
    });
}

task_t<void> stateful_object_runtime_t::bind_execution_gate (
  object_ref_t object, std::weak_ptr<runtime::serial_execution_queue_t> gate)
{
    return _lane.run_task ([this, object = std::move (object), gate = std::move (gate)] {
        const auto found = _objects.find (key_for (object));
        if (found == _objects.end ()
            || found->second.reference.object_generation != object.object_generation
            || found->second.reference.node_id != object.node_id)
            return;
        found->second.execution_gate = gate;
        if (state_on_lane (found->second) != object_state_t::ready)
            if (auto owner = gate.lock ())
                owner->invalidate_execution_ready ();
    });
}

void stateful_object_runtime_t::activate_object_on_lane (object_record_t &object)
{
    for (auto &candidate : _candidates) {
        if (candidate.mesh_name == object.reference.mesh_name
            && candidate.node_id == object.reference.node_id) {
            ++candidate.active_count;
            break;
        }
    }
    object.state = object_state_t::ready;
    record_actor_population (object, 1);
}

bool stateful_object_runtime_t::finalized_relocation_source (object_kind_t kind,
                                                             const std::string &key,
                                                             std::uint64_t object_generation) const
{
    return _lane.run_sync ([&] {
        const auto object = _objects.find (object_key_t{kind, key});
        return object != _objects.end ()
               && object->second.reference.object_generation == object_generation
               && finalized_relocation_source_on_lane (object->second);
    });
}

bool stateful_object_runtime_t::finalized_relocation_source_on_lane (
  const object_record_t &object) const
{
    const auto seal = relocation_source_seal_on_lane (object);
    return seal
           && _relocation_seals.at (*seal).ingress_phase == relocation_ingress_phase_t::follow_only;
}

std::optional<std::uint64_t>
stateful_object_runtime_t::relocation_source_seal_on_lane (const object_record_t &object) const
{
    if (object.barrier_generation != 0 && _relocation_seals.contains (object.barrier_generation))
        return object.barrier_generation;
    return std::nullopt;
}

object_state_t stateful_object_runtime_t::state_on_lane (const object_record_t &object) const
{
    return relocation_source_seal_on_lane (object) ? object_state_t::moving : object.state;
}

bool stateful_object_runtime_t::sealed_by_on_lane (const object_record_t &object,
                                                   std::uint64_t token) const
{
    return token != 0 && object.barrier_generation == token && _relocation_seals.contains (token);
}

const relocation_seal_binding_t *
stateful_object_runtime_t::seal_binding_on_lane (const object_record_t &object) const
{
    if (object.barrier_generation == 0)
        return nullptr;
    const auto seal = _relocation_seals.find (object.barrier_generation);
    return seal == _relocation_seals.end () ? nullptr : seal->second.binding.get ();
}

std::optional<retained_relocation_source_t>
stateful_object_runtime_t::retained_relocation_source_on_lane (const object_record_t &object) const
{
    const auto seal = relocation_source_seal_on_lane (object);
    if (!seal)
        return std::nullopt;
    const auto &route = _relocation_seals.at (*seal);
    if (route.source_fence.owner_id.empty () || route.source_fence.lease_generation == 0)
        return std::nullopt;
    return retained_relocation_source_t{object.reference, route.source_fence};
}

stateful_error_t match_relocation_follow_source (const object_ref_t &source,
                                                 const protocol::request_source_fence_t &fence,
                                                 std::uint64_t object_generation,
                                                 std::uint64_t authority_generation,
                                                 const std::vector<std::uint8_t> &node_routing_id,
                                                 std::uint64_t node_generation,
                                                 std::uint64_t lease_generation,
                                                 std::string_view owner_id)
{
    if (source.object_generation != object_generation
        || source.authority_owner_generation != authority_generation)
        return stateful_error_t::generation_stale;
    if (fence.node_routing_id != node_routing_id || fence.node_generation != node_generation
        || (lease_generation != 0 && fence.lease_generation != lease_generation)
        || (!owner_id.empty () && fence.owner_id != owner_id))
        return stateful_error_t::conflict;
    return stateful_error_t::none;
}

task_t<stateful_error_t> stateful_object_runtime_t::forward_committed_instance_spot (
  const protocol::instance_spot_activation_header_t &header,
  const std::optional<std::vector<std::uint8_t>> &metadata,
  const zlink::message_t &payload)
{
    std::function<void (const object_ref_t &, const turn_record_t &)> forward;
    object_ref_t owner;
    const auto result = co_await _lane.run_task ([&] {
        const auto &target = header.target;
        const auto found = _objects.find ({object_kind_t::instance_spot, target.spot_id});
        if (found == _objects.end () || !finalized_relocation_source_on_lane (found->second))
            return stateful_error_t::not_found;
        owner = found->second.reference;
        auto requested = owner;
        requested.object_generation = target.object_generation;
        requested.authority_owner_generation = target.authority_owner_generation;
        if (replaceable_relocation_remnant (found->second, requested))
            return stateful_error_t::not_found;
        const auto &seal = _relocation_seals.at (found->second.barrier_generation);
        const auto matching = match_relocation_follow_source (
          owner, seal.source_fence, target.object_generation, target.authority_owner_generation,
          target.target_node_routing_id, target.target_node_generation,
          target.owner_lease_generation, target.owner_id);
        if (matching != stateful_error_t::none)
            return matching;
        if (!seal.deliver)
            return stateful_error_t::conflict;
        forward = seal.deliver;
        return stateful_error_t::none;
    });
    if (forward)
        forward (owner, turn_record_t{.instance_follow =
                                        std::make_shared<const ready_instance_spot_send_t> (
                                          header, metadata, payload.copy ())});
    co_return result;
}

task_t<std::optional<retained_relocation_source_t>>
stateful_object_runtime_t::retained_relocation_source (object_ref_t owner) const
{
    co_return co_await _lane.run_task (
      [this, owner = std::move (owner)] () -> std::optional<retained_relocation_source_t> {
          const auto object = _objects.find (object_key_t{owner.kind, owner.key});
          if (object == _objects.end ())
              return std::nullopt;
          return retained_relocation_source_on_lane (object->second);
      });
}

stateful_error_t stateful_object_runtime_t::abort_create (std::uint64_t attempt)
{
    return _lane.run_sync ([&, this] () -> stateful_error_t {
        const auto attempt_entry = _attempts.find (attempt);
        if (attempt_entry == _attempts.end ()) {
            return stateful_error_t::conflict;
        }
        const auto record = _objects.find (attempt_entry->second);
        if (record == _objects.end () || record->second.state != object_state_t::creating
            || record->second.attempt != attempt) {
            return stateful_error_t::conflict;
        }
        release_pending_capacity_locked (record->second);
        erase_object_on_lane (record);
        _attempts.erase (attempt_entry);
        return stateful_error_t::none;
    });
}

create_result_t stateful_object_runtime_t::activate_instance (
  create_request_t request, const std::function<bool (const object_ref_t &)> &factory)
{
    request.kind = object_kind_t::instance_spot;
    request.instance_intent = true;
    auto result = begin_create (request);
    if (!result.factory_owner) {
        return result;
    }
    bool activated = false;
    try {
        activated = factory && factory (result.object);
    }
    catch (...) {
        activated = false;
    }
    if (!activated) {
        (void) abort_create (result.attempt);
        result.status = create_status_t::failed;
        result.error = stateful_error_t::conflict;
        result.factory_owner = false;
        return result;
    }
    const auto committed = commit_create (result.attempt);
    if (committed != stateful_error_t::none) {
        result.status = create_status_t::failed;
        result.error = committed;
        result.factory_owner = false;
        return result;
    }
    result.object = *find (object_kind_t::instance_spot, request.key);
    return result;
}

std::optional<object_ref_t>
stateful_object_runtime_t::find (object_kind_t kind,
                                 std::string key,
                                 std::optional<object_state_t> required_state,
                                 std::optional<retained_relocation_source_t> *retained) const
{
    return find_async (kind, std::move (key), required_state, retained).result ().value ();
}


task_t<std::optional<object_ref_t>>
stateful_object_runtime_t::find_async (object_kind_t kind,
                                       std::string key,
                                       std::optional<object_state_t> required_state,
                                       std::optional<retained_relocation_source_t> *retained) const
{
    return _lane.run_task ([this, kind, key = std::move (key), required_state,
                            retained] () mutable -> std::optional<object_ref_t> {
        if (retained)
            retained->reset ();
        const auto record = _objects.find ({kind, std::move (key)});
        if (record == _objects.end ()
            || (required_state && state_on_lane (record->second) != *required_state)) {
            return std::nullopt;
        }
        if (retained)
            *retained = retained_relocation_source_on_lane (record->second);
        return record->second.reference;
    });
}

task_t<std::optional<object_ref_t>> stateful_object_runtime_t::resolve_spot_async (
  std::string key, std::optional<retained_relocation_source_t> *retained) const
{
    return _lane.run_task ([this, key = object_key_t{object_kind_t::user_spot, std::move (key)},
                            retained] () mutable -> std::optional<object_ref_t> {
        if (retained)
            retained->reset ();
        for (const auto kind : {object_kind_t::user_spot, object_kind_t::instance_spot}) {
            key.kind = kind;
            const auto record = _objects.find (key);
            if (record != _objects.end ()) {
                if (retained)
                    *retained = retained_relocation_source_on_lane (record->second);
                return record->second.reference;
            }
        }
        return std::nullopt;
    });
}

stateful_error_t stateful_object_runtime_t::set_subscription (const object_ref_t &spot,
                                                              const std::string &channel_name,
                                                              const std::string &topic)
{
    return _lane
      .run ([&, this] {
          if (spot.kind == object_kind_t::actor)
              return stateful_error_t::invalid;
          stateful_error_t error = stateful_error_t::none;
          auto *record = find_record_locked (spot, error);
          if (!record)
              return error;
          record->subscriptions.emplace (channel_name, topic);
          return stateful_error_t::none;
      })
      .get ();
}

void stateful_object_runtime_t::unset_subscription (const object_ref_t &spot,
                                                    const std::string &channel_name,
                                                    const std::string &topic)
{
    _lane
      .run ([&, this] {
          stateful_error_t error = stateful_error_t::none;
          if (auto *record = find_record_locked (spot, error))
              record->subscriptions.erase ({channel_name, topic});
      })
      .get ();
}

task_t<std::vector<object_ref_t>>
stateful_object_runtime_t::multicast_local_targets (std::string channel_name,
                                                    std::string topic) const
{
    return _lane.run_task (
      [this, subscription = std::make_pair (std::move (channel_name), std::move (topic))] {
          std::vector<object_ref_t> targets;
          for (const auto kind : {object_kind_t::user_spot, object_kind_t::instance_spot}) {
              for (auto record = _objects.lower_bound ({kind, {}});
                   record != _objects.end () && record->first.kind == kind; ++record) {
                  if (record->second.subscriptions.contains (subscription))
                      targets.push_back (record->second.reference);
              }
          }
          return targets;
      });
}

task_t<bool> stateful_object_runtime_t::contains_async (object_ref_t reference) const
{
    return _lane.run_task ([this, reference = std::move (reference)] {
        stateful_error_t error = stateful_error_t::none;
        return find_record_locked (reference, error) != nullptr;
    });
}


task_t<std::pair<stateful_error_t, membership_token_t>>
stateful_object_runtime_t::begin_membership_move_async (const object_ref_t &actor,
                                                        std::optional<object_ref_t> target_spot)
{
    return _lane.run_task ([this, actor,
                            target_spot] () -> std::pair<stateful_error_t, membership_token_t> {
        stateful_error_t actor_error = stateful_error_t::none;
        auto *actor_record = find_record_locked (actor, actor_error);
        if (actor_record == nullptr) {
            return {actor_error, {}};
        }
        stateful_error_t spot_error = stateful_error_t::not_found;
        auto *spot_record = target_spot ? find_record_locked (*target_spot, spot_error) : nullptr;
        if (spot_record == nullptr) {
            return {spot_error == stateful_error_t::not_found ? stateful_error_t::unavailable
                                                              : spot_error,
                    {}};
        }
        if (actor.kind != object_kind_t::actor || target_spot->kind != object_kind_t::user_spot) {
            return {stateful_error_t::invalid, {}};
        }
        if (state_on_lane (*actor_record) == object_state_t::moving) {
            return {stateful_error_t::moving, {}};
        }
        if (actor_record->queue.application_active) {
            return {stateful_error_t::conflict, {}};
        }
        if (actor_record->state != object_state_t::ready
            || state_on_lane (*spot_record) != object_state_t::ready) {
            return {stateful_error_t::conflict, {}};
        }
        membership_token_t token{_next_membership_token++, actor_record->reference,
                                 spot_record->reference};
        if (auto gate = actor_record->execution_gate.lock ())
            gate->invalidate_execution_ready ();
        actor_record->state = object_state_t::moving;
        _membership_moves.emplace (token.value, membership_move_t{token, actor_record->membership});
        return {stateful_error_t::none, token};
    });
}

task_t<std::pair<stateful_error_t, membership_token_t>>
stateful_object_runtime_t::begin_remote_membership_move_async (const object_ref_t &actor,
                                                               object_ref_t target_spot)
{
    return _lane.run_task ([this, actor, target_spot = std::move (target_spot)] () mutable
                           -> std::pair<stateful_error_t, membership_token_t> {
        stateful_error_t actor_error = stateful_error_t::none;
        auto *actor_record = find_record_locked (actor, actor_error);
        if (actor_record == nullptr)
            return {actor_error, {}};
        if (actor.kind != object_kind_t::actor || target_spot.kind != object_kind_t::user_spot
            || target_spot.key.empty () || target_spot.object_generation == 0
            || target_spot.mesh_name.empty () || target_spot.node_id.empty ()
            || target_spot.node_id == actor_record->reference.node_id)
            return {stateful_error_t::invalid, {}};
        if (state_on_lane (*actor_record) == object_state_t::moving)
            return {stateful_error_t::moving, {}};
        if (actor_record->queue.application_active || actor_record->state != object_state_t::ready)
            return {stateful_error_t::conflict, {}};
        membership_token_t token{_next_membership_token++, actor_record->reference,
                                 std::move (target_spot)};
        if (auto gate = actor_record->execution_gate.lock ())
            gate->invalidate_execution_ready ();
        actor_record->state = object_state_t::moving;
        _membership_moves.emplace (token.value, membership_move_t{token, actor_record->membership});
        return {stateful_error_t::none, token};
    });
}

task_t<std::pair<stateful_error_t, object_ref_t>>
stateful_object_runtime_t::commit_membership_move_async (membership_token_t token)
{
    return _lane.run_task (
      [this, token = std::move (token)] { return commit_membership_move_on_lane (token); });
}

std::pair<stateful_error_t, object_ref_t>
stateful_object_runtime_t::commit_membership_move_on_lane (const membership_token_t &token)
{
    const auto move = _membership_moves.find (token.value);
    if (move == _membership_moves.end () || move->second.token != token) {
        return {stateful_error_t::conflict, {}};
    }
    stateful_error_t actor_error = stateful_error_t::none;
    auto *actor_record = find_record_locked (token.actor, actor_error);
    const bool remote_target = token.target_spot.node_id != token.actor.node_id;
    stateful_error_t spot_error = stateful_error_t::none;
    auto *spot_record =
      remote_target ? nullptr : find_record_locked (token.target_spot, spot_error);
    if (actor_record == nullptr || actor_record->state != object_state_t::moving
        || (!remote_target
            && (spot_record == nullptr || spot_record->state != object_state_t::ready))) {
        return {actor_record == nullptr ? actor_error : spot_error, {}};
    }
    actor_record->membership = token.target_spot.key;
    if (actor_record->reference.node_id != token.target_spot.node_id
        || actor_record->reference.mesh_name != token.target_spot.mesh_name) {
        actor_record->reference.node_id = token.target_spot.node_id;
        actor_record->reference.mesh_name = token.target_spot.mesh_name;
        ++actor_record->reference.authority_owner_generation;
    }
    actor_record->state = object_state_t::ready;
    move_held_application_locked (*actor_record);
    const auto current = actor_record->reference;
    _membership_moves.erase (move);
    return {stateful_error_t::none, current};
}


task_t<stateful_error_t>
stateful_object_runtime_t::abort_membership_move_async (membership_token_t token)
{
    return _lane.run_task (
      [this, token = std::move (token)] { return abort_membership_move_on_lane (token); });
}

stateful_error_t
stateful_object_runtime_t::abort_membership_move_on_lane (const membership_token_t &token)
{
    const auto move = _membership_moves.find (token.value);
    if (move == _membership_moves.end () || move->second.token != token) {
        return stateful_error_t::conflict;
    }
    const auto actor_entry = _objects.find (key_for (token.actor));
    if (actor_entry == _objects.end ()
        || !same_exact_ref (actor_entry->second.reference, token.actor)
        || actor_entry->second.state != object_state_t::moving) {
        return stateful_error_t::generation_stale;
    }
    actor_entry->second.membership = move->second.previous_membership;
    actor_entry->second.state = object_state_t::ready;
    move_held_application_locked (actor_entry->second);
    _membership_moves.erase (move);
    return stateful_error_t::none;
}


std::optional<std::string>
stateful_object_runtime_t::actor_membership (const object_ref_t &actor) const
{
    return _lane
      .run ([&, this] () -> std::optional<std::string> {
          stateful_error_t error = stateful_error_t::none;
          const auto *record = find_record_locked (actor, error);
          if (record == nullptr || actor.kind != object_kind_t::actor) {
              return std::nullopt;
          }
          return record->membership;
      })
      .get ();
}

stateful_error_t stateful_object_runtime_t::destroy_actor (const object_ref_t &actor)
{
    return destroy_actor_async (actor).result ().value ();
}

task_t<stateful_error_t> stateful_object_runtime_t::destroy_actor_async (object_ref_t actor)
{
    return _lane.run_task ([this, actor] () -> stateful_error_t {
        if (_maintenance_inventory_active)
            return stateful_error_t::moving;
        stateful_error_t error = stateful_error_t::none;
        auto *record = find_record_locked (actor, error);
        if (record == nullptr) {
            return error;
        }
        if (actor.kind != object_kind_t::actor) {
            return stateful_error_t::invalid;
        }
        if (state_on_lane (*record) == object_state_t::moving
            || record->state == object_state_t::recovering) {
            return stateful_error_t::moving;
        }
        auto candidate =
          std::find_if (_candidates.begin (), _candidates.end (), [&] (const auto &value) {
              return value.mesh_name == record->reference.mesh_name
                     && value.node_id == record->reference.node_id;
          });
        if (candidate == _candidates.end () || candidate->active_count == 0) {
            return stateful_error_t::conflict;
        }
        --candidate->active_count;
        erase_object_on_lane (key_for (actor));
        return stateful_error_t::none;
    });
}

const stateful_object_runtime_t::object_record_t *
stateful_object_runtime_t::find_closeable_spot_locked (const object_ref_t &spot,
                                                       stateful_error_t &error) const
{
    if (_maintenance_inventory_active) {
        error = stateful_error_t::moving;
        return nullptr;
    }
    const auto *record = find_record_locked (spot, error);
    if (!record)
        return nullptr;
    if (spot.kind == object_kind_t::actor) {
        error = stateful_error_t::invalid;
        return nullptr;
    }
    if (state_on_lane (*record) == object_state_t::moving
        || record->state == object_state_t::recovering) {
        error = stateful_error_t::moving;
        return nullptr;
    }
    if (spot.kind == object_kind_t::user_spot) {
        for (const auto &[key, candidate] : _objects) {
            (void) key;
            if (candidate.reference.kind == object_kind_t::actor
                && candidate.membership == spot.key)
                return nullptr;
        }
    }
    return record;
}

task_t<std::pair<stateful_error_t, bool>>
stateful_object_runtime_t::can_close_spot_async (const object_ref_t &spot) const
{
    return _lane.run_task ([this, spot] {
        stateful_error_t error = stateful_error_t::none;
        const auto *record = find_closeable_spot_locked (spot, error);
        return std::pair{error, record != nullptr};
    });
}


std::pair<stateful_error_t, bool> stateful_object_runtime_t::close_spot (const object_ref_t &spot)
{
    return close_spot_async (spot).result ().value ();
}

task_t<std::pair<stateful_error_t, bool>>
stateful_object_runtime_t::close_spot_async (const object_ref_t &spot)
{
    return _lane.run_task ([this, spot] () -> std::pair<stateful_error_t, bool> {
        stateful_error_t error = stateful_error_t::none;
        const auto *record = find_closeable_spot_locked (spot, error);
        if (!record)
            return {error, false};
        for (auto &candidate : _candidates) {
            if (candidate.mesh_name == record->reference.mesh_name
                && candidate.node_id == record->reference.node_id && candidate.active_count != 0) {
                --candidate.active_count;
                break;
            }
        }
        erase_object_on_lane (key_for (spot));
        return {stateful_error_t::none, true};
    });
}


stateful_object_runtime_t::posted_enqueue_t stateful_object_runtime_t::post_enqueue (
  const object_ref_t &owner, turn_domain_t domain, turn_record_t record, bool restored)
{
    return _lane.run ([this, &owner, domain, record = std::move (record),
                       restored] () mutable -> enqueue_outcome_t {
        enqueue_outcome_t outcome;
        auto *object = find_record_locked (owner, outcome.error);
        if (object == nullptr)
            return outcome;
        if (domain != turn_domain_t::application) {
            outcome.error = enqueue_locked (*object, domain, std::move (record));
            return outcome;
        }
        const auto *binding = seal_binding_on_lane (*object);
        return place_application_on_lane (
          *object, owner, std::move (record),
          binding && binding->bound.load (std::memory_order_acquire), restored);
    });
}

stateful_object_runtime_t::enqueue_outcome_t
stateful_object_runtime_t::place_application_on_lane (object_record_t &object,
                                                      const object_ref_t &owner,
                                                      turn_record_t record,
                                                      bool after_cut,
                                                      bool restored)
{
    enqueue_outcome_t outcome;
    if (owner.kind == object_kind_t::actor
        && record.actor_admitted_at == std::chrono::steady_clock::time_point::min ())
        record.actor_admitted_at = std::chrono::steady_clock::now ();
    // Relocation flow §4.2: ingress admitted after the cut S takes the existing ingress hold;
    // ingress admitted before it stays in the source FIFO that the capture saves.
    if (after_cut) {
        auto &attempt = _relocation_seals.at (object.barrier_generation);
        const auto source = std::find (attempt.sources.begin (), attempt.sources.end (), owner);
        const auto index = static_cast<std::size_t> (source - attempt.sources.begin ());
        if (source == attempt.sources.end ()) {
            outcome.error = stateful_error_t::conflict;
            return outcome;
        }
        if (attempt.ingress_phase != relocation_ingress_phase_t::holding
            && record.application_record
            && record.application_record->kind
                 == protocol::frozen_record_kind_t::instance_spot_activation
            && record.application_record->reply_route_id) {
            outcome.error = stateful_error_t::unavailable;
            return outcome;
        }
        if (attempt.deliver)
            outcome.delivery = [forward = attempt.deliver, owner, record] {
                forward (owner, record);
            };
        if (attempt.ingress_phase != relocation_ingress_phase_t::follow_only) {
            attempt.boundary_application[index].push_back (std::move (record));
        }
        outcome.relocation_handoff = true;
        return outcome;
    }
    if (object.state == object_state_t::recovering && object.restore_identity)
        outcome.relocation_handoff = true;
    // Saved work and the verified boundary precede ordinary ingress
    // held by the recovering object's existing execution gate.
    if (restored && object.state == object_state_t::recovering) {
        object.queue.application_bytes += retained_bytes (record);
        object.queue.application.push_back (std::move (record));
        return outcome;
    }
    outcome.error = enqueue_locked (object, turn_domain_t::application, std::move (record));
    return outcome;
}

stateful_object_runtime_t::object_record_t *
stateful_object_runtime_t::find_application_owner_on_lane (
  const object_ref_t &owner,
  const committed_target_ingress_t *committed,
  const relocation_restore_identity_t *temporary,
  stateful_error_t &error)
{
    if (temporary) {
        const auto entry = _objects.find (key_for (owner));
        if (entry != _objects.end ()
            && (entry->second.restore_identity == *temporary
                || (entry->second.state == object_state_t::ready
                    && same_exact_ref (entry->second.reference, owner))))
            return &entry->second;
        error = stateful_error_t::generation_stale;
        return nullptr;
    }
    if (!committed)
        return find_record_locked (owner, error);
    // Fence publication can occur while the original waits for Store confirmation.
    // The current generation can accept immediately, or the same restore owns the hold.
    if (auto *current = find_record_locked (committed->target, error))
        return current;
    auto *staged = find_record_locked (owner, error);
    if (staged && staged->state == object_state_t::recovering
        && staged->restore_identity == committed->restore)
        return staged;
    error = stateful_error_t::generation_stale;
    return nullptr;
}

stateful_error_t stateful_object_runtime_t::enqueue (const object_ref_t &owner,
                                                     turn_domain_t domain,
                                                     turn_record_t record)
{
    auto outcome = post_enqueue (owner, domain, std::move (record), false).get ();
    if (outcome.delivery)
        outcome.delivery ();
    return outcome.error;
}

stateful_error_t stateful_object_runtime_t::enqueue_locked (object_record_t &object,
                                                            turn_domain_t domain,
                                                            turn_record_t record)
{
    auto &queue = object.queue;
    const auto bytes = retained_bytes (record);
    const auto application = domain == turn_domain_t::application;
    if (application
        && (object.state == object_state_t::moving || object.state == object_state_t::recovering)) {
        queue.held_application.push_back (std::move (record));
        queue.application_bytes += bytes;
        queue.held_application_bytes += bytes;
        return stateful_error_t::none;
    }
    if (application) {
        queue.application.push_back (std::move (record));
        queue.application_bytes += bytes;
    } else {
        queue.infrastructure.push_back (std::move (record));
        queue.infrastructure_bytes += bytes;
    }
    return stateful_error_t::none;
}

std::pair<stateful_error_t, std::optional<turn_record_t>> stateful_object_runtime_t::try_claim (
  const object_ref_t &owner, turn_domain_t domain, std::string *stable_type)
{
    return _lane
      .run (
        [this, &owner, domain, stable_type] { return claim_on_lane (owner, domain, stable_type); })
      .get ();
}

std::pair<stateful_error_t, std::optional<turn_record_t>> stateful_object_runtime_t::claim_on_lane (
  const object_ref_t &owner, turn_domain_t domain, std::string *stable_type)
{
    stateful_error_t error = stateful_error_t::none;
    auto *object = find_record_locked (owner, error);
    if (object == nullptr) {
        return {error, std::nullopt};
    }
    if (stable_type)
        *stable_type = object->stable_type;
    if (domain == turn_domain_t::application && object->queue.application_active
        && object->queue.yielded_continuation) {
        auto continuation = std::move (*object->queue.yielded_continuation);
        object->queue.yielded_continuation.reset ();
        object->queue.application_active_bytes = retained_bytes (continuation);
        return {stateful_error_t::none, std::move (continuation)};
    }
    if (state_on_lane (*object) == object_state_t::moving
        || object->state == object_state_t::recovering) {
        return {stateful_error_t::moving, std::nullopt};
    }
    auto &queue = domain == turn_domain_t::application ? object->queue.application
                                                       : object->queue.infrastructure;
    auto &active = domain == turn_domain_t::application ? object->queue.application_active
                                                        : object->queue.infrastructure_active;
    if (active || queue.empty ()) {
        return {stateful_error_t::none, std::nullopt};
    }
    const auto bytes = retained_bytes (queue.front ());
    auto record = std::move (queue.front ());
    queue.pop_front ();
    if (domain == turn_domain_t::application) {
        object->queue.application_bytes -= bytes;
        object->queue.application_active_bytes = bytes;
    } else {
        object->queue.infrastructure_bytes -= bytes;
        object->queue.infrastructure_active_bytes = bytes;
    }
    active = true;
    return {stateful_error_t::none, std::move (record)};
}

task_t<stateful_object_runtime_t::owner_claim_t>
stateful_object_runtime_t::try_claim_async (object_ref_t owner, turn_domain_t domain)
{
    using retry_t = std::pair<std::shared_ptr<detail::lane_completion_waiter_t>, object_ref_t>;
    using step_t = std::variant<owner_claim_t, retry_t>;
    // The lane turn owns the reference; only a busy owner hands it back with
    // the quiescence waiter it registered in that same turn.
    const auto attempt = [this, domain] (object_ref_t owner) {
        return _lane.run_task ([this, owner = std::move (owner), domain] () mutable -> step_t {
            owner_claim_t claim;
            std::tie (claim.error, claim.turn) = claim_on_lane (owner, domain, &claim.stable_type);
            if (claim.error != stateful_error_t::none || claim.turn)
                return claim;
            stateful_error_t error = stateful_error_t::none;
            const auto *object = find_record_locked (owner, error);
            const bool active = domain == turn_domain_t::application
                                  ? object->queue.application_active
                                  : object->queue.infrastructure_active;
            if (!active)
                return claim;
            auto waiter = std::make_shared<detail::lane_completion_waiter_t> ();
            _quiescence_waiters.push_back (waiter);
            return retry_t{std::move (waiter), std::move (owner)};
        });
    };
    auto first = attempt (std::move (owner));
    // An owner turn that claims or rejects in place needs no continuation frame (#2418).
    if (first.await_ready ()) {
        try {
            if (const auto *claim =
                  std::get_if<owner_claim_t> (&detail::task_result_access_t::read (first).value ()))
                return task_t<owner_claim_t> (result_t<owner_claim_t>::success (*claim));
        }
        catch (...) {
            return task_t<owner_claim_t> (detail::current_exception_result<owner_claim_t> ());
        }
    }
    return [] (decltype (attempt) attempt, task_t<step_t> pending) -> task_t<owner_claim_t> {
        for (;;) {
            auto step = co_await pending;
            if (auto *claim = std::get_if<owner_claim_t> (&step))
                co_return std::move (*claim);
            auto &retry = std::get<retry_t> (step);
            co_await retry.first->task ();
            pending = attempt (std::move (retry.second));
        }
    }(attempt, std::move (first));
}

stateful_error_t stateful_object_runtime_t::complete_claim (const object_ref_t &owner,
                                                            turn_domain_t domain)
{
    return _lane.run ([this, &owner, domain] { return complete_claim_on_lane (owner, domain); })
      .get ();
}

task_t<stateful_error_t> stateful_object_runtime_t::complete_claim_async (object_ref_t owner,
                                                                          turn_domain_t domain)
{
    return _lane.run_task (
      [this, owner = std::move (owner), domain] { return complete_claim_on_lane (owner, domain); });
}

stateful_error_t stateful_object_runtime_t::complete_claim_on_lane (const object_ref_t &owner,
                                                                    turn_domain_t domain)
{
    stateful_error_t error = stateful_error_t::none;
    auto *object = find_record_locked (owner, error);
    if (object == nullptr) {
        return error;
    }
    auto &active = domain == turn_domain_t::application ? object->queue.application_active
                                                        : object->queue.infrastructure_active;
    if (!active) {
        return stateful_error_t::conflict;
    }
    active = false;
    if (domain == turn_domain_t::application)
        object->queue.application_active_bytes = 0;
    else
        object->queue.infrastructure_active_bytes = 0;
    notify_quiescence ();
    return stateful_error_t::none;
}

stateful_error_t stateful_object_runtime_t::yield_claim (const object_ref_t &owner,
                                                         turn_record_t continuation)
{
    return _lane
      .run ([&, this] () -> stateful_error_t {
          stateful_error_t error = stateful_error_t::none;
          auto *object = find_record_locked (owner, error);
          if (object == nullptr) {
              return error;
          }
          if (object->state == object_state_t::recovering)
              return stateful_error_t::moving;
          if (!object->queue.application_active) {
              return stateful_error_t::conflict;
          }
          if (object->queue.yielded_continuation)
              return stateful_error_t::conflict;
          object->queue.application_active_bytes = retained_bytes (continuation);
          object->queue.yielded_continuation = std::move (continuation);
          notify_quiescence ();
          return stateful_error_t::none;
      })
      .get ();
}

std::size_t stateful_object_runtime_t::pending (const object_ref_t &owner,
                                                turn_domain_t domain) const
{
    return _lane
      .run ([&, this] () -> std::size_t {
          stateful_error_t error = stateful_error_t::none;
          const auto *object = find_record_locked (owner, error);
          if (object == nullptr) {
              return 0;
          }
          if (domain == turn_domain_t::application) {
              const auto seal = _relocation_seals.find (object->barrier_generation);
              if (seal != _relocation_seals.end ()) {
                  const auto source =
                    std::find (seal->second.sources.begin (), seal->second.sources.end (), owner);
                  const auto index =
                    static_cast<std::size_t> (source - seal->second.sources.begin ());
                  if (index < seal->second.boundary_application.size ())
                      return object->queue.application.size ()
                             + seal->second.boundary_application[index].size ();
              }
          }
          return domain == turn_domain_t::application
                   ? object->queue.application.size () + object->queue.held_application.size ()
                   : object->queue.infrastructure.size ();
      })
      .get ();
}

std::size_t stateful_object_runtime_t::pending_bytes (const object_ref_t &owner,
                                                      turn_domain_t domain) const
{
    return _lane
      .run ([&, this] () -> std::size_t {
          stateful_error_t error = stateful_error_t::none;
          const auto *object = find_record_locked (owner, error);
          if (object == nullptr)
              return 0;
          if (domain == turn_domain_t::application) {
              const auto seal = _relocation_seals.find (object->barrier_generation);
              if (seal != _relocation_seals.end ()) {
                  const auto source =
                    std::find (seal->second.sources.begin (), seal->second.sources.end (), owner);
                  const auto index =
                    static_cast<std::size_t> (source - seal->second.sources.begin ());
                  std::size_t bytes = 0;
                  if (index < seal->second.boundary_application.size ())
                      for (const auto &record : seal->second.boundary_application[index])
                          bytes += retained_bytes (record);
                  return object->queue.application_bytes + bytes;
              }
          }
          return domain == turn_domain_t::application ? object->queue.application_bytes
                                                      : object->queue.infrastructure_bytes;
      })
      .get ();
}

stateful_error_t stateful_object_runtime_t::discard_application (const object_ref_t &owner,
                                                                 std::uint64_t sequence)
{
    return _lane
      .run ([&, this] () -> stateful_error_t {
          stateful_error_t error = stateful_error_t::none;
          auto *object = find_record_locked (owner, error);
          if (object == nullptr)
              return error;
          const auto seal = _relocation_seals.find (object->barrier_generation);
          if (seal != _relocation_seals.end ()) {
              const auto source =
                std::find (seal->second.sources.begin (), seal->second.sources.end (), owner);
              const auto index = static_cast<std::size_t> (source - seal->second.sources.begin ());
              const auto discard = [sequence] (std::vector<turn_record_t> &records) {
                  const auto record = std::find_if (
                    records.begin (), records.end (),
                    [sequence] (const turn_record_t &entry) { return entry.sequence == sequence; });
                  if (record == records.end ())
                      return false;
                  records.erase (record);
                  return true;
              };
              if ((index < seal->second.boundary_application.size ()
                   && discard (seal->second.boundary_application[index]))
                  || (index < seal->second.frozen.size ()
                      && discard (seal->second.frozen[index].pending_application)))
                  return stateful_error_t::none;
          }
          const auto queued = std::find_if (
            object->queue.application.begin (), object->queue.application.end (),
            [sequence] (const turn_record_t &record) { return record.sequence == sequence; });
          const auto held = std::find_if (
            object->queue.held_application.begin (), object->queue.held_application.end (),
            [sequence] (const turn_record_t &record) { return record.sequence == sequence; });
          if (queued == object->queue.application.end ()
              && held == object->queue.held_application.end ())
              return stateful_error_t::not_found;

          const auto in_held = held != object->queue.held_application.end ();
          const auto &record = in_held ? *held : *queued;
          const auto bytes = retained_bytes (record);
          if (in_held) {
              if (bytes > object->queue.held_application_bytes
                  || bytes > object->queue.application_bytes)
                  return stateful_error_t::conflict;
          } else if (bytes > object->queue.application_bytes) {
              return stateful_error_t::conflict;
          }
          object->queue.application_bytes -= bytes;
          if (in_held) {
              object->queue.held_application_bytes -= bytes;
              object->queue.held_application.erase (held);
          } else {
              object->queue.application.erase (queued);
          }
          if (!in_held) {
              notify_quiescence ();
              return stateful_error_t::none;
          }
          notify_quiescence ();
          return stateful_error_t::none;
      })
      .get ();
}

stateful_error_t stateful_object_runtime_t::register_timer (const object_ref_t &owner,
                                                            logical_timer_t timer)
{
    if (timer.timer_id == 0 || timer.due_after_milliseconds == 0 || timer.next_tick_sequence == 0) {
        return stateful_error_t::invalid;
    }
    return _lane
      .run ([&, this] () -> stateful_error_t {
          stateful_error_t error = stateful_error_t::none;
          auto *object = find_record_locked (owner, error);
          if (object == nullptr) {
              return error;
          }
          if (relocation_source_seal_on_lane (*object)
              || object->state == object_state_t::recovering)
              return stateful_error_t::moving;
          if (!object->timers.emplace (timer.timer_id, timer).second) {
              return stateful_error_t::conflict;
          }
          return stateful_error_t::none;
      })
      .get ();
}

stateful_error_t stateful_object_runtime_t::cancel_timer (const object_ref_t &owner,
                                                          std::uint64_t timer_id)
{
    return _lane
      .run ([&, this] () -> stateful_error_t {
          stateful_error_t error = stateful_error_t::none;
          auto *object = find_record_locked (owner, error);
          if (object == nullptr) {
              return error;
          }
          if (relocation_source_seal_on_lane (*object)
              || object->state == object_state_t::recovering)
              return stateful_error_t::moving;
          return object->timers.erase (timer_id) == 1 ? stateful_error_t::none
                                                      : stateful_error_t::not_found;
      })
      .get ();
}

stateful_error_t stateful_object_runtime_t::enqueue_timer_tick (const object_ref_t &owner,
                                                                std::uint64_t timer_id,
                                                                std::vector<std::uint8_t> payload)
{
    return _lane
      .run ([&, this] () -> stateful_error_t {
          stateful_error_t error = stateful_error_t::none;
          auto *object = find_record_locked (owner, error);
          if (object == nullptr) {
              return error;
          }
          if (relocation_source_seal_on_lane (*object)
              || object->state == object_state_t::recovering)
              return stateful_error_t::moving;
          const auto timer = object->timers.find (timer_id);
          if (timer == object->timers.end ()) {
              return stateful_error_t::not_found;
          }
          const auto sequence = timer->second.next_tick_sequence;
          const auto result =
            enqueue_locked (*object, turn_domain_t::application, {sequence, std::move (payload)});
          if (result == stateful_error_t::none)
              ++timer->second.next_tick_sequence;
          return result;
      })
      .get ();
}

std::vector<logical_timer_t> stateful_object_runtime_t::timers (const object_ref_t &owner) const
{
    return _lane
      .run ([&, this] () -> std::vector<logical_timer_t> {
          stateful_error_t error = stateful_error_t::none;
          const auto *object = find_record_locked (owner, error);
          if (object == nullptr) {
              return {};
          }
          std::vector<logical_timer_t> result;
          result.reserve (object->timers.size ());
          for (const auto &[id, timer] : object->timers) {
              (void) id;
              result.push_back (timer);
          }
          return result;
      })
      .get ();
}


task_t<std::vector<object_ref_t>>
stateful_object_runtime_t::application_owner_refs_async (std::string local_node_id) const
{
    return _lane.run_task ([this, local_node_id = std::move (local_node_id)] {
        std::vector<object_ref_t> result;
        for (const auto &[_, object] : _objects) {
            if (object.reference.node_id != local_node_id
                || (object.queue.application.empty () && !object.queue.yielded_continuation))
                continue;
            const auto state = state_on_lane (object);
            if (state == object_state_t::ready || state == object_state_t::moving
                || state == object_state_t::recovering)
                result.push_back (object.reference);
        }
        return result;
    });
}

task_t<std::vector<object_inventory_t>> stateful_object_runtime_t::inventory_async () const
{
    return _lane.run_task ([this] { return inventory_on_lane (false); });
}

task_t<std::shared_ptr<std::vector<object_inventory_t>>>
stateful_object_runtime_t::actor_inventory () const
{
    return _lane.run_task ([this] {
        return std::make_shared<std::vector<object_inventory_t>> (inventory_on_lane (true));
    });
}

task_t<std::size_t> stateful_object_runtime_t::actor_count_async (
  std::function<bool (const object_ref_t &, std::string_view, object_state_t)> active) const
{
    return _lane.run_task ([this, active = std::move (active)] {
        std::size_t count = 0;
        for (const auto &[_, object] : _objects) {
            if (is_inventory_actor_on_lane (object)
                && active (object.reference, object.stable_type, state_on_lane (object)))
                ++count;
        }
        return count;
    });
}

bool stateful_object_runtime_t::is_inventory_actor_on_lane (
  const object_record_t &object) const
{
    assert (_lane.is_on_lane ());
    return object.reference.kind == object_kind_t::actor
           && !finalized_relocation_source_on_lane (object);
}

std::vector<object_inventory_t>
stateful_object_runtime_t::inventory_on_lane (bool actors_only) const
{
    assert (_lane.is_on_lane ());
    std::vector<object_inventory_t> result;
    result.reserve (_objects.size ());
    for (const auto &[_, object] : _objects) {
        if (actors_only && !is_inventory_actor_on_lane (object))
            continue;
        result.push_back ({.owner = object.reference,
                           .stable_type = object.stable_type,
                           .state = state_on_lane (object),
                           .membership = object.membership});
    }
    return result;
}

task_t<std::optional<std::vector<object_inventory_t>>>
stateful_object_runtime_t::try_begin_maintenance_inventory (bool actors_only)
{
    if (!co_await _actor_transfers->try_seal_maintenance_inventory ())
        co_return std::nullopt;
    std::exception_ptr failure;
    try {
        co_return co_await _lane.run_task ([this, actors_only] {
            auto inventory = inventory_on_lane (actors_only);
            _maintenance_inventory_active = true;
            return inventory;
        });
    }
    catch (...) {
        failure = std::current_exception ();
    }
    co_await end_maintenance_inventory ();
    std::rethrow_exception (failure);
}

task_t<void> stateful_object_runtime_t::end_maintenance_inventory ()
{
    co_await _lane.run_task ([this] { _maintenance_inventory_active = false; });
    co_await _actor_transfers->end_maintenance_inventory ();
}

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
                        saved.frozen_record = protocol::encode_frozen_application_record (
                          std::move (*saved.application_record));
                        saved.application_record.reset ();
                        saved.payload = saved.frozen_record->canonical_bytes;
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
  const std::function<void ()> &before_actor_join_completion,
  const std::function<void ()> &actor_join_dispatch_open)
{
    relocation_state_commit_t commit;
    const auto preflight = _lane.run_sync ([&, this] {
        stateful_error_t error = stateful_error_t::none;
        auto *record = find_record_locked (target, error);
        if (!record)
            return error;
        if (record->state == object_state_t::ready && !record->restore_identity)
            return stateful_error_t::already_exists;
        if (record->state != object_state_t::recovering
            || record->restore_identity != std::optional<relocation_restore_identity_t>{identity})
            return stateful_error_t::conflict;
        commit = _relocation_state_commit;
        return stateful_error_t::none;
    });
    if (preflight != stateful_error_t::none)
        return preflight;
    if (commit) {
        try {
            if (!commit ({target}, before_actor_join_completion, actor_join_dispatch_open))
                return stateful_error_t::conflict;
        }
        catch (...) {
            return stateful_error_t::conflict;
        }
    }
    return _lane.run_sync ([&, this] {
        stateful_error_t error = stateful_error_t::none;
        auto *record = find_record_locked (target, error);
        if (!record)
            return error;
        if (record->state != object_state_t::recovering
            || record->restore_identity != std::optional<relocation_restore_identity_t>{identity})
            return stateful_error_t::conflict;
        move_held_application_locked (*record);
        activate_object_on_lane (*record);
        record->restore_identity.reset ();
        notify_quiescence ();
        return stateful_error_t::none;
    });
}

stateful_error_t stateful_object_runtime_t::commit_relocation_restore_aggregate (
  const std::vector<object_ref_t> &targets, const relocation_restore_identity_t &identity)
{
    relocation_state_commit_t commit;
    const auto preflight = _lane.run_sync ([&, this] {
        if (targets.size () < 2)
            return stateful_error_t::invalid;
        std::size_t already_ready = 0;
        for (const auto &target : targets) {
            stateful_error_t error = stateful_error_t::none;
            auto *record = find_record_locked (target, error);
            if (!record)
                return error;
            if (record->state == object_state_t::ready && !record->restore_identity) {
                ++already_ready;
                continue;
            }
            if (record->state != object_state_t::recovering
                || record->restore_identity
                     != std::optional<relocation_restore_identity_t>{identity})
                return stateful_error_t::conflict;
        }
        if (already_ready != 0)
            return already_ready == targets.size () ? stateful_error_t::already_exists
                                                    : stateful_error_t::conflict;
        commit = _relocation_state_commit;
        return stateful_error_t::none;
    });
    if (preflight != stateful_error_t::none)
        return preflight;
    if (commit) {
        try {
            if (!commit (targets, {}, {}))
                return stateful_error_t::conflict;
        }
        catch (...) {
            return stateful_error_t::conflict;
        }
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
                || record->restore_identity
                     != std::optional<relocation_restore_identity_t>{identity})
                return stateful_error_t::conflict;
            records.push_back (record);
        }
        for (auto *record : records) {
            move_held_application_locked (*record);
            activate_object_on_lane (*record);
            record->restore_identity.reset ();
        }
        notify_quiescence ();
        return stateful_error_t::none;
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
            || found->second.restore_identity
                 != std::optional<relocation_restore_identity_t>{identity})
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
            || found->second.restore_identity
                 != std::optional<relocation_restore_identity_t>{identity})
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
                || found->second.restore_identity
                     != std::optional<relocation_restore_identity_t>{identity})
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
                || found->second.restore_identity
                     != std::optional<relocation_restore_identity_t>{identity})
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

bool stateful_object_runtime_t::valid_text (const std::string &value)
{
    return !value.empty () && value.size () <= zlink::framework::detail::identifier_max_bytes;
}

bool stateful_object_runtime_t::same_exact_ref (const object_ref_t &left, const object_ref_t &right)
{
    return left.kind == right.kind && left.key == right.key
           && left.object_generation == right.object_generation
           && left.authority_owner_generation == right.authority_owner_generation
           && left.mesh_name == right.mesh_name && left.node_id == right.node_id;
}

bool stateful_object_runtime_t::replaceable_relocation_remnant (const object_record_t &record,
                                                                const object_ref_t &target) const
{
    /* Only a record this node already released to another owner qualifies:
     * `moving` with no restore identity of its own, same object identity, and
     * an authority generation strictly older than the incoming (already
     * exact-fence-validated) restore. Anything else — a live record, a record
     * whose authority is at or ahead of the restore — is a real conflict. */
    return state_on_lane (record) == object_state_t::moving && !record.restore_identity
           && record.reference.kind == target.kind && record.reference.key == target.key
           && record.reference.object_generation == target.object_generation
           && record.reference.mesh_name == target.mesh_name
           && record.reference.authority_owner_generation < target.authority_owner_generation;
}

stateful_object_runtime_t::object_key_t
stateful_object_runtime_t::key_for (const object_ref_t &reference)
{
    return {reference.kind, reference.key};
}

stateful_object_runtime_t::object_record_t *
stateful_object_runtime_t::find_record_locked (const object_ref_t &reference,
                                               stateful_error_t &error)
{
    return const_cast<object_record_t *> (
      std::as_const (*this).find_record_locked (reference, error));
}

const stateful_object_runtime_t::object_record_t *
stateful_object_runtime_t::find_record_locked (const object_ref_t &reference,
                                               stateful_error_t &error) const
{
    const auto entry = _objects.find (key_for (reference));
    if (entry == _objects.end ()) {
        error = stateful_error_t::not_found;
        return nullptr;
    }
    if (entry->second.reference.object_generation != reference.object_generation) {
        error = stateful_error_t::generation_stale;
        return nullptr;
    }
    if (!same_exact_ref (entry->second.reference, reference)) {
        error =
          entry->second.reference.authority_owner_generation != reference.authority_owner_generation
            ? stateful_error_t::generation_stale
            : stateful_error_t::conflict;
        return nullptr;
    }
    error = stateful_error_t::none;
    return &entry->second;
}

std::optional<placement_candidate_t>
stateful_object_runtime_t::select_candidate_locked (const create_request_t &request) const
{
    std::vector<const placement_candidate_t *> eligible;
    std::uint64_t total_weight = 0;
    for (const auto &candidate : _candidates) {
        if (request.mesh_name && candidate.mesh_name != *request.mesh_name) {
            continue;
        }
        if (candidate.weight == 0 || !candidate.stable_types.contains (request.stable_type)
            || candidate.active_count >= candidate.active_capacity
            || candidate.pending_count >= candidate.pending_capacity) {
            continue;
        }
        eligible.push_back (&candidate);
        total_weight += static_cast<std::uint64_t> (candidate.weight);
    }
    if (eligible.empty () || total_weight == 0) {
        return std::nullopt;
    }
    auto selection = stable_hash (request.key) % total_weight;
    for (const auto *candidate : eligible) {
        const auto weight = static_cast<std::uint64_t> (candidate->weight);
        if (selection < weight) {
            return *candidate;
        }
        selection -= weight;
    }
    return *eligible.back ();
}

void stateful_object_runtime_t::release_pending_capacity_locked (const object_record_t &record)
{
    for (auto &candidate : _candidates) {
        if (candidate.mesh_name == record.reference.mesh_name
            && candidate.node_id == record.reference.node_id && candidate.pending_count != 0) {
            --candidate.pending_count;
            break;
        }
    }
}

} // namespace zlink::framework::runtime::stateful

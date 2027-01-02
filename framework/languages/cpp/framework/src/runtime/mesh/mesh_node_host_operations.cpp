/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include "runtime/configuration/service_scope.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/host/app_internal.hpp"
#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/async_delay.hpp"

#include <algorithm>
#include <chrono>
#include <functional>
#include <set>
#include <string_view>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime
{

using mesh_node_host_service_detail::actor_result_from_terminal;
using mesh_node_host_service_detail::choose_placement_target;
using mesh_node_host_service_detail::make_target_reservation_ops;
using mesh_node_host_service_detail::placement_candidates;
using mesh_node_host_service_detail::target_actor_authority_payload;

task_t<actor_create_result_t>
mesh_node_host_service_t::create_actor (bool exclusive,
                                        actor_id_t actor_id,
                                        std::string stable_type,
                                        std::optional<std::string> mesh_name,
                                        std::optional<message_t> request,
                                        std::chrono::milliseconds timeout,
                                        creation_operation_identity_t operation)
{
    const auto cancellation = detail::current_wait_owner ();
    if (const auto admission = mesh_node_host_service_detail::creation_admission_failure (
          _status_access ? _status_access->runtime_state () : framework_runtime_state_t::stopped))
        co_return result_t<actor_create_result_t>::failure (
          *admission, "Actor creation is unavailable in the current host state");
    if (!_location_store)
        co_return result_t<actor_create_result_t>::failure (
          framework_error_kind_t::not_configured, "Actor creation requires a Location Store");
    if (actor_id.value ().empty () || stable_type.empty ())
        co_return result_t<actor_create_result_t>::failure (
          framework_error_kind_t::not_configured,
          "Actor creation requires ActorId and stable type");
    auto selected = select_object_mesh (mesh_name);
    if (!selected)
        co_return result_t<actor_create_result_t>::failure (selected.error_kind (),
                                                            selected.error ()->what ());
    const auto source_node = selected.value ();
    const auto native = source_node->pin_creation_node ();
    if (!native)
        co_return result_t<actor_create_result_t>::failure (
          framework_error_kind_t::shutting_down, "Actor creation source MeshNode is stopping");
    const auto source_status = native->status ();
    const auto selected_mesh = source_node->mesh_name ();
    operation.source_node_rid = node_rid_t::from_string (source_status.routing_id ().to_string ());
    operation.source_node_generation = source_status.lifecycle_generation ();
    // Actor model §6.5: a turn that destroyed the Actor creates it again only after it ends.
    for (const auto &registration : _registrations) {
        if (!registration || !registration->spot_state)
            continue;
        if (co_await detail::spot_node_runtime_t (registration->spot_state)
              .destroy_accepted_in_current_turn (stable_type, actor_id))
            co_return result_t<actor_create_result_t>::failure (
              exclusive ? framework_error_kind_t::already_exists
                        : framework_error_kind_t::invalid_operation,
              "This turn destroyed the Actor; it can be created after the turn ends");
    }

    std::vector<std::uint8_t> request_body;
    std::string request_content_type;
    if (request) {
        const auto raw = detail::message_to_raw (*request, *_serializers);
        if (raw.bytes ().size () > protocol::kMaxCreationRequestPayloadBytes)
            co_return result_t<actor_create_result_t>::failure (
              framework_error_kind_t::invalid_operation, "Actor creation request exceeds 1 MiB");
        request_body = raw.to_bytes ();
        request_content_type = request->content_type (*_serializers);
    }

    if (request_content_type.empty ())
        request_content_type = std::string (messaging::envelope_codec_t::default_content_type);

    // 05-host-relocation-flow §7: check local host relocation/shutdown admission AFTER
    // call-argument validation and BEFORE reading Location Store (even for existing objects
    // or remote placement). Relocating / Relocated -> Unavailable; Draining -> ShuttingDown.
    {
        std::optional<framework_error_kind_t> denied;
        for (const auto &registration : _registrations) {
            if (!registration || !registration->spot_state)
                continue;
            const auto error = registration->spot_state->host_relocation_admission_rejection ();
            if (error == framework_error_kind_t::shutting_down) {
                denied = error;
                break;
            }
            if (error)
                denied = error;
        }
        if (denied)
            co_return result_t<actor_create_result_t>::failure (
              *denied, *denied == framework_error_kind_t::unavailable
                         ? "Host is relocating and rejects Actor creation"
                         : "Host is shutting down and rejects Actor creation");
    }

    const auto deadline = std::chrono::steady_clock::now () + timeout;
    const auto operation_deadline = std::chrono::system_clock::now () + timeout;
    const auto source_rid = source_status.routing_id ();

    // A missing epoch excludes the whole host execution generation; a value excludes a replaced peer.
    using unavailable_target_t =
      std::tuple<std::string, std::uint64_t, std::optional<std::uint64_t>>;
    std::set<unavailable_target_t> unavailable_targets;
    const auto complete_existing =
      [&] (const authority_snapshot_t &current) -> std::optional<result_t<actor_create_result_t>> {
        if (current.allocation.stable_type != stable_type)
            return result_t<actor_create_result_t>::failure (framework_error_kind_t::type_mismatch,
                                                             "Actor stable type does not match");
        const auto payload = read_actor_authority_payload (current.payload, actor_id.value ());
        if (payload.state == actor_authority_state_t::creating)
            return std::nullopt;
        if (exclusive)
            return result_t<actor_create_result_t>::failure (framework_error_kind_t::already_exists,
                                                             "Actor already exists");
        if (payload.state != actor_authority_state_t::ready)
            return std::nullopt;
        return result_t<actor_create_result_t>::success (
          actor_create_existing_t{::zlink::framework::detail::actor_ref_access_t::make (
            current.allocation.target.node_rid, current.allocation.stable_type,
            std::string (actor_id.value ()), current.object_generation,
            current.allocation.target.mesh_name)});
    };

    const auto authority_key = actor_authority_key (actor_id.value ());
    _location_store->require_admission ();
    live_location_reader_t reader (*_location_store);
    const auto renew_timeout = _location_runtime
                                 ? _location_runtime->options ().owner_lease_renew_timeout
                                 : default_stored_terminal_renew_timeout;

    const auto source_live = make_target_owns_live (current_location_owner ());
    auto store_keepalive = std::make_shared<
      std::pair<std::shared_ptr<location_repository_t>, std::shared_ptr<location_store_t>>> (
      _location_store,
      _services && _services->get<location_store_t> ()
        ? detail::service_scope_access_t::resolve_shared<location_store_t> (*_services)
        : nullptr);
    const auto source_attempt =
      _location_runtime ? _location_runtime->begin_creation () : object_creation_t{};
    const bool source_accepted_open = !source_attempt.paused ();
    bool placement_refresh_available = true;
    while (std::chrono::steady_clock::now () < deadline) {
        if (_stop.load ())
            co_return result_t<actor_create_result_t>::failure (
              framework_error_kind_t::shutting_down, "Actor creation source is stopping");
        if (source_accepted_open && source_attempt.paused ()) {
            const auto opened = co_await await_result (source_attempt.await_open (deadline));
            if (!opened)
                co_return detail::propagate_failure<actor_create_result_t> (
                  opened, "Actor creation source execution wait failed");
            if (!opened.value ())
                co_return result_t<actor_create_result_t>::failure (
                  framework_error_kind_t::unavailable, "Actor creation source is no longer active");
        }
        if (source_attempt.discarded ())
            co_return result_t<actor_create_result_t>::failure (
              framework_error_kind_t::unavailable, "Actor creation source is no longer active");
        const auto terminal_result = co_await await_within_deadline (
          _location_store->read_creation_terminal (operation), deadline,
          "Actor creation deadline elapsed", store_keepalive);
        if (!terminal_result)
            co_return detail::propagate_failure<actor_create_result_t> (
              terminal_result, "Actor creation terminal lookup failed");
        const auto &terminal = terminal_result.value ();
        const auto current_result =
          co_await await_within_deadline (reader.read_authority (authority_key), deadline,
                                          "Actor creation deadline elapsed", store_keepalive);
        if (!current_result)
            co_return detail::propagate_failure<actor_create_result_t> (
              current_result, "Actor creation authority lookup failed");
        const auto &current = current_result.value ();
        const auto *snapshot = std::get_if<authority_snapshot_t> (&current);
        const auto current_status = native->status ();
        if (_stop.load () || current_status.state != host::node_status_t::state_t::serving)
            co_return result_t<actor_create_result_t>::failure (
              framework_error_kind_t::shutting_down, "Actor creation source is stopping");
        if (!source_live ()
            || current_status.lifecycle_generation () != operation.source_node_generation)
            co_return result_t<actor_create_result_t>::failure (
              framework_error_kind_t::unavailable, "Actor creation source is no longer active");
        if (terminal)
            co_return result_t<actor_create_result_t>::success (actor_result_from_terminal (
              *terminal, snapshot ? snapshot->allocation.target.node_rid : node_rid_t{},
              snapshot ? snapshot->allocation.target.mesh_name : selected_mesh, stable_type,
              [this] (zlink::message_t raw) {
                  return message_t::from_raw (std::move (raw), _serializers);
              }));
        if (snapshot) {
            const auto owner_available_result =
              co_await await_within_deadline (reader.owner_available (snapshot->owner), deadline,
                                              "Actor creation deadline elapsed", store_keepalive);
            if (!owner_available_result)
                co_return detail::propagate_failure<actor_create_result_t> (
                  owner_available_result, "Actor creation owner lease lookup failed");
            if (owner_available_result.value ()) {
                if (auto existing = complete_existing (*snapshot))
                    co_return std::move (*existing);
                co_await detail::delay (
                  _services->get_required<detail::delay_owner_t> (),
                  std::min (std::chrono::milliseconds{10},
                            std::chrono::duration_cast<std::chrono::milliseconds> (
                              deadline - std::chrono::steady_clock::now ())));
                continue;
            } else {
                // Location runtime §6.1 / Pitfall +C: attempt ended-owner release once;
                // if the same dead owner remains un-releasable, return Unavailable cleanly
                // instead of tight-looping reads until DeadlineExceeded.
                object_reserve_request_t release{
                  .key = {placement_object_kind_t::actor, std::string (actor_id.value ())},
                  .intent = {.stable_type = stable_type},
                  .operation_deadline = operation_deadline};
                const auto released_result = co_await await_within_deadline (
                  _location_store->release_ended_reservation (
                    authority_key, snapshot->store_version, {}, std::move (release)),
                  deadline, "Actor creation deadline elapsed", store_keepalive);
                if (!released_result)
                    co_return detail::propagate_failure<actor_create_result_t> (
                      released_result, "Actor creation ended reservation release failed");
                if (!released_result.value ()) {
                    const auto after_result = co_await await_within_deadline (
                      reader.read_authority (authority_key), deadline,
                      "Actor creation deadline elapsed", store_keepalive);
                    if (!after_result)
                        co_return detail::propagate_failure<actor_create_result_t> (
                          after_result, "Actor creation authority re-read failed");
                    const auto *same = std::get_if<authority_snapshot_t> (&after_result.value ());
                    if (same && same->store_version == snapshot->store_version) {
                        const auto same_owner_result = co_await await_within_deadline (
                          reader.owner_available (same->owner), deadline,
                          "Actor creation deadline elapsed", store_keepalive);
                        if (!same_owner_result)
                            co_return detail::propagate_failure<actor_create_result_t> (
                              same_owner_result, "Actor creation owner lease re-read failed");
                        if (!same_owner_result.value ())
                            co_return result_t<actor_create_result_t>::failure (
                              framework_error_kind_t::unavailable,
                              "Actor authority cannot be released after its owner ended");
                        co_await detail::delay (
                          _services->get_required<detail::delay_owner_t> (),
                          std::min (std::chrono::milliseconds{10},
                                    std::chrono::duration_cast<std::chrono::milliseconds> (
                                      deadline - std::chrono::steady_clock::now ())));
                    }
                }
                continue;
            }
        }

        // Source does NOT reserve (§7): pick a candidate and send cmd 49 directly to target
        // (or run the local target-owned procedure when target is this node).
        auto candidates = co_await placement_candidates (
          _services->get_required<live_location_reader_t> (), selected_mesh,
          placement_object_kind_t::actor, stable_type, native, current_location_owner (), deadline,
          [&] (const mesh_node_descriptor_t &descriptor) {
              if (unavailable_targets.contains (
                    {descriptor.rid.to_hex (), descriptor.lifecycle_generation, std::nullopt}))
                  return true;
              const auto epoch = detail::mesh_node_runtime_t::admitted_peer_epoch (
                *native, descriptor.rid, descriptor.lifecycle_generation);
              return epoch
                     && unavailable_targets.contains (
                       {descriptor.rid.to_hex (), descriptor.lifecycle_generation, *epoch});
          },
          placement_refresh_available);
        if (_stop.load ())
            co_return result_t<actor_create_result_t>::failure (
              framework_error_kind_t::shutting_down, "Actor creation is stopping");
        if (candidates.empty ())
            co_return result_t<actor_create_result_t>::failure (
              framework_error_kind_t::unavailable, "No eligible Actor placement target is ready");

        auto target = choose_placement_target (candidates, actor_id.value ());
        auto target_runtime = _nodes.end ();
        std::shared_ptr<host::public_host_runtime_t> owner;
        for (auto it = _nodes.begin (); it != _nodes.end (); ++it) {
            auto candidate = *it == source_node ? native : (*it)->pin_creation_node ();
            if (!candidate || (*it)->mesh_name () != target.mesh_name)
                continue;
            if (candidate->status ().routing_id ().to_hex () == target.rid.to_hex ()) {
                target_runtime = it;
                owner = std::move (candidate);
                break;
            }
        }

        if (target_runtime == _nodes.end ()) {
            const auto target_peer_epoch = target.rid == source_rid
                                             ? std::optional<std::uint64_t>{}
                                             : detail::mesh_node_runtime_t::admitted_peer_epoch (
                                                 *native, target.rid, target.lifecycle_generation);
            if (!target_peer_epoch) {
                unavailable_targets.insert (
                  {target.rid.to_hex (), target.lifecycle_generation, std::nullopt});
                continue;
            }
            bool stale_authority_retry = false;
            auto remote = co_await await_result (complete_remote_actor_creation (
              native, source_status, target, deadline, operation_deadline, actor_id, stable_type,
              request_body, request_content_type, operation, cancellation, stale_authority_retry));
            if (!remote)
                co_return detail::propagate_failure<actor_create_result_t> (
                  remote, "Remote Actor creation failed");
            if (remote.value ())
                co_return result_t<actor_create_result_t>::success (std::move (*remote.value ()));
            if (!stale_authority_retry)
                unavailable_targets.insert (
                  {target.rid.to_hex (), target.lifecycle_generation, std::nullopt});
            continue;
        }

        // Same-host target-owned path: check Entry Spot acceptance BEFORE reserving.
        const auto reg_index =
          static_cast<std::size_t> (std::distance (_nodes.begin (), target_runtime));
        const auto accepting =
          co_await await_result (detail::spot_node_runtime_t (_registrations[reg_index]->spot_state)
                                   .entry_accepts_actor (stable_type));
        if (!accepting || !accepting.value ()) {
            if (!accepting)
                co_return detail::propagate_failure<actor_create_result_t> (
                  accepting, "Local Entry Spot admission failed");
            unavailable_targets.insert (
              {target.rid.to_hex (), target.lifecycle_generation, std::nullopt});
            continue;
        }

        // Target reserves itself as owner without storing creation request bytes in Store (§7).
        const object_creation_key_t key{placement_object_kind_t::actor,
                                        std::string (actor_id.value ())};
        object_reserve_request_t reserve_request{
          .key = key,
          .intent = {.stable_type = stable_type},
          .target = {.mesh_name = target.mesh_name,
                     .node_rid = node_rid_t::from_string (target.rid.to_string ()),
                     .node_lifecycle_generation = target.lifecycle_generation,
                     .owner = {target.owner_id, target.lease_generation}},
          .creating_payload = target_actor_authority_payload (actor_authority_state_t::creating,
                                                              stable_type, actor_id, target),
          .capacity_bundle = {.actor_slots = 1},
          .operation_deadline = operation_deadline};
        const auto attempt =
          _location_runtime ? _location_runtime->begin_creation () : object_creation_t{};
        const auto owns_live =
          make_target_owns_live (location_owner_token_t{target.owner_id, target.lease_generation});
        const auto cleanup = _location_runtime ? _location_runtime->discarded_reservation_cleanup ()
                                               : cleanup_discarded_reservation_fn{};
        const auto lease_ended = make_target_on_owner_lease_ended ();
        const auto ops =
          make_target_reservation_ops (_location_store, owns_live, lease_ended, cleanup);
        const auto reserved_outcome = co_await await_result (reserve_target_creation (
          {ops, _unconfirmed_reservations, std::move (reserve_request), operation, deadline, {}}));
        if (!reserved_outcome) {
            bool outcome_unconfirmed = false;
            try {
                std::rethrow_exception (reserved_outcome.exception ());
            }
            catch (const target_outcome_unconfirmed_exception_t &) {
                outcome_unconfirmed = true;
            }
            catch (...) {
            }
            if (!outcome_unconfirmed)
                co_return detail::propagate_failure<actor_create_result_t> (
                  reserved_outcome, "Local Actor reservation failed");
            const auto lookup = co_await read_stored_creation_terminal_once (
              {[store = _location_store] (const creation_operation_identity_t &op) {
                   return store->read_creation_terminal (op);
               },
               operation, deadline, renew_timeout, cancellation});
            if (lookup.status == stored_terminal_status_t::data_lost)
                co_return result_t<actor_create_result_t>::failure (
                  framework_error_kind_t::data_lost, lookup.error_message);
            if (lookup.status == stored_terminal_status_t::deadline_exceeded)
                co_return result_t<actor_create_result_t>::failure (
                  framework_error_kind_t::deadline_exceeded, "Actor creation deadline elapsed");
            if (lookup.status == stored_terminal_status_t::cancelled)
                co_return result_t<actor_create_result_t>::failure (
                  framework_error_kind_t::shutting_down, "Actor creation was cancelled");
            if (lookup.status == stored_terminal_status_t::found && lookup.terminal)
                co_return result_t<actor_create_result_t>::success (actor_result_from_terminal (
                  *lookup.terminal, node_rid_t::from_string (target.rid.to_string ()),
                  target.mesh_name, stable_type, [this] (zlink::message_t raw) {
                      return message_t::from_raw (std::move (raw), _serializers);
                  }));
            co_return detail::propagate_failure<actor_create_result_t> (
              reserved_outcome, "Local Actor reservation failed");
        }

        const auto &reserved = reserved_outcome.value ().result;
        if (const auto *already = std::get_if<target_reserve_already_completed_t> (&reserved))
            co_return result_t<actor_create_result_t>::success (actor_result_from_terminal (
              already->terminal, node_rid_t::from_string (target.rid.to_string ()),
              target.mesh_name, stable_type, [this] (zlink::message_t raw) {
                  return message_t::from_raw (std::move (raw), _serializers);
              }));
        if (const auto *existing = std::get_if<object_already_exists_t> (&reserved)) {
            if (auto result = complete_existing (existing->current))
                co_return std::move (*result);
            continue;
        }
        if (std::holds_alternative<object_type_mismatch_t> (reserved))
            co_return result_t<actor_create_result_t>::failure (
              framework_error_kind_t::type_mismatch, "Actor stable type does not match");
        if (std::holds_alternative<object_placement_capacity_exhausted_t> (reserved)) {
            unavailable_targets.insert (
              {target.rid.to_hex (), target.lifecycle_generation, std::nullopt});
            continue;
        }
        if (const auto *conflict = std::get_if<object_reserve_conflict_t> (&reserved)) {
            if (std::holds_alternative<authority_missing_t> (conflict->current))
                unavailable_targets.insert (
                  {target.rid.to_hex (), target.lifecycle_generation, std::nullopt});
            continue;
        }
        const auto *winner = std::get_if<object_reserved_t> (&reserved);
        if (!winner)
            co_return result_t<actor_create_result_t>::failure (framework_error_kind_t::unavailable,
                                                                "Local Actor reservation failed");

        const auto local_result = co_await await_result (create_local_actor (
          *target_runtime, owner, target, actor_id, stable_type, std::move (request_body),
          request_content_type, deadline, key, winner->fence, operation, operation_deadline,
          reserved_outcome.value ().tracked, attempt));
        if (!local_result) {
            bool outcome_unconfirmed = false;
            try {
                std::rethrow_exception (local_result.exception ());
            }
            catch (const target_outcome_unconfirmed_exception_t &) {
                outcome_unconfirmed = true;
            }
            catch (...) {
            }
            if (!outcome_unconfirmed)
                co_return detail::propagate_failure<actor_create_result_t> (
                  local_result, "Local Actor creation failed");
            const auto lookup = co_await read_stored_creation_terminal_once (
              {[store = _location_store] (const creation_operation_identity_t &op) {
                   return store->read_creation_terminal (op);
               },
               operation, deadline, renew_timeout, cancellation});
            if (lookup.status == stored_terminal_status_t::data_lost)
                co_return result_t<actor_create_result_t>::failure (
                  framework_error_kind_t::data_lost, lookup.error_message);
            if (lookup.status == stored_terminal_status_t::deadline_exceeded)
                co_return result_t<actor_create_result_t>::failure (
                  framework_error_kind_t::deadline_exceeded, "Actor creation deadline elapsed");
            if (lookup.status == stored_terminal_status_t::cancelled)
                co_return result_t<actor_create_result_t>::failure (
                  framework_error_kind_t::shutting_down, "Actor creation was cancelled");
            if (lookup.status == stored_terminal_status_t::found && lookup.terminal)
                co_return result_t<actor_create_result_t>::success (actor_result_from_terminal (
                  *lookup.terminal, node_rid_t::from_string (target.rid.to_string ()),
                  target.mesh_name, stable_type, [this] (zlink::message_t raw) {
                      return message_t::from_raw (std::move (raw), _serializers);
                  }));
            co_return detail::propagate_failure<actor_create_result_t> (
              local_result, "Local Actor creation failed");
        }
        co_return local_result.value ();
    }
    co_return result_t<actor_create_result_t>::failure (framework_error_kind_t::deadline_exceeded,
                                                        "Actor creation deadline elapsed");
}

} // namespace zlink::framework::runtime

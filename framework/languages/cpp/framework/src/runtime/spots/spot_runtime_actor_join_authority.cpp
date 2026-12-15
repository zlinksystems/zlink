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

namespace service = runtime::host;

namespace detail
{

result_t<actor_join_reply_t>
spot_node_runtime_t::prepare_remote_actor_to_spot (std::string transfer_id,
                                                   const actor_ref_t &actor_ref,
                                                   spot_id_t target_spot_id,
                                                   zlink::message_t transfer_state,
                                                   actor_context_t actor_context,
                                                   bool defer_joined_callback)
{
    std::vector<handoff_packet_t> discarded_backlog;
    const auto pending = _state->actor_transfer_coordinator->begin_commit (
      transfer_id, actor_ref, target_spot_id, discarded_backlog);
    fail_handoff_backlog (_state, std::move (discarded_backlog));
    if (!pending) {
        return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::protocol_error, "remote actor commit has no matching admission");
    }
    const auto key = actor_key (actor_ref);
    struct prepare_plan_t
    {
        spot_node_builder_state_t::actor_factory_registration_t factory;
        spot_actor_admission_callbacks_t admission;
        std::shared_ptr<spot_context_state_t> context;
        std::string node_rid;
        bool available = false;
        bool lifecycle_available = false;
        bool context_reserved = false;
    };
    const auto plan =
      _state->lane
        .run ([&] {
            prepare_plan_t result;
            const auto factory = _state->actor_factories.find (
              std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)));
            const auto context = _state->spot_contexts_by_id.find (std::string (target_spot_id));
            if (factory == _state->actor_factories.end ()
                || context == _state->spot_contexts_by_id.end () || !context->second._state
                || !context->second._state->spot_instance) {
                return result;
            }
            result.factory = factory->second;
            result.context = context->second._state;
            result.node_rid = detail::effective_spot_node_rid (_state->snapshot);
            result.available = true;
            const auto admission =
              result.context->actor_admissions.find (result.factory.actor_type);
            if (admission != result.context->actor_admissions.end ()) {
                result.admission = admission->second;
                result.lifecycle_available = true;
            }
            if (!result.lifecycle_available)
                return result;
            if (!result.context->accepts_membership_core (*_state)
                || _state->actor_instances.contains (key) || _state->actor_spot_ids.contains (key)
                || _state->pending_actor_contexts.contains (key)) {
                return result;
            }
            result.context->actor_count++;
            _state->pending_actor_contexts.emplace (key, target_spot_id);
            result.context_reserved = true;
            return result;
        })
        .get ();
    if (!plan.available) {
        fail_handoff_backlog (_state,
                              _state->actor_transfer_coordinator->fail_commit (transfer_id, false));
        return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::not_found, "remote actor commit dependencies are not registered");
    }
    if (!plan.lifecycle_available) {
        fail_handoff_backlog (_state,
                              _state->actor_transfer_coordinator->fail_commit (transfer_id, false));
        return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::not_found, "target spot actor lifecycle is not registered");
    }

    const auto committed = ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid_t::from_string (plan.node_rid),
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)),
      std::string (actor_ref.actor_id ().value ()), actor_ref.object_generation ());
    if (!plan.context_reserved) {
        fail_handoff_backlog (_state,
                              _state->actor_transfer_coordinator->fail_commit (transfer_id, false));
        return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::unavailable,
          "target Spot closed before the remote Actor could be prepared");
    }

    bool claimed_location = false;
    auto location_claim = claim_pending_actor_location_before_activation (
      _state, pending->source_actor, pending->source_spot_id, committed, *plan.context,
      claimed_location);
    auto release_context_reservation = [&] (bool reconcile) {
        _state->lane
          .run ([&] {
              const auto reservation = _state->pending_actor_contexts.find (key);
              if (reservation == _state->pending_actor_contexts.end ()
                  || reservation->second != target_spot_id) {
                  return;
              }
              decrement_actor_count_unlocked (*plan.context);
              _state->pending_actor_contexts.erase (reservation);
              const auto cleanup = _state->actor_cleanups.find (key);
              if (!reconcile
                  && (cleanup == _state->actor_cleanups.end ()
                      || cleanup->second.generation < committed.object_generation ())) {
                  _state->actor_cleanups.insert_or_assign (
                    key, spot_node_builder_state_t::actor_cleanup_t{committed.object_generation (),
                                                                    std::nullopt});
              }
          })
          .get ();
    };
    if (!location_claim) {
        release_context_reservation (false);
        fail_handoff_backlog (_state,
                              _state->actor_transfer_coordinator->fail_commit (transfer_id, false));
        return result_t<actor_join_reply_t>::failure (
          location_claim.error_kind (), location_claim.error () ? location_claim.error ()->what ()
                                                                : "actor location claim failed");
    }

    auto fail_target_commit = [&] (bool reconcile) {
        release_context_reservation (reconcile);
        if (claimed_location) {
            release_actor_location (_state, committed);
        }
        fail_handoff_backlog (
          _state, _state->actor_transfer_coordinator->fail_commit (transfer_id, reconcile));
    };

    auto committed_context =
      actor_context_t (actor_context._state, committed, 0, plan.context->mesh_name);
    std::shared_ptr<void> actor;
    try {
        const auto &registration = plan.factory;
        actor = registration.create_context_instance
                  ? registration.create_context_instance (std::move (committed_context))
                  : registration.create_instance (std::string (actor_ref.actor_id ().value ()));
        if (actor && !registration.create_context_instance) {
            registration.configure_instance (actor.get (), committed, &committed_context);
        }
        if (actor
            && registration.relocation.kind == detail::factory_relocation_kind_t::preserve_state) {
            const auto bytes = transfer_state.to_bytes ();
            std::vector<std::byte> payload;
            payload.reserve (bytes.size ());
            std::transform (bytes.begin (), bytes.end (), std::back_inserter (payload),
                            [] (std::uint8_t value) { return static_cast<std::byte> (value); });
            auto restored = registration.restore (actor.get (), std::move (payload), {}).result ();
            if (!restored) {
                fail_target_commit (false);
                return result_t<actor_join_reply_t>::failure (
                  restored.error_kind (),
                  restored.error () ? restored.error ()->what () : "actor restore failed");
            }
        }
    }
    catch (const framework_exception_t &error) {
        fail_target_commit (false);
        return detail::result_access_t::failure<actor_join_reply_t> (error);
    }
    catch (const std::exception &error) {
        fail_target_commit (false);
        return result_t<actor_join_reply_t>::failure (framework_error_kind_t::internal_failure,
                                                      error.what ());
    }
    catch (...) {
        fail_target_commit (false);
        return result_t<actor_join_reply_t>::failure (framework_error_kind_t::internal_failure,
                                                      "actor transfer-in failed");
    }
    if (!actor) {
        fail_target_commit (false);
        return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                      "actor materialization returned no actor");
    }

    auto &target = *plan.context;
    try {
        if (!defer_joined_callback && plan.admission.on_actor_joined) {
            const auto completed =
              target
                .run_serial_task (
                  "spot-actor-transfer-joined",
                  [&] () -> task_t<void> {
                      const auto updated =
                        actor_gateway_runtime_t (actor_context._state).update_actor_ref (committed);
                      if (!updated) {
                          throw framework_exception_t (
                            updated.error_kind (), updated.error () != nullptr
                                                     ? updated.error ()->what ()
                                                     : "target actor gateway ref update failed");
                      }
                      co_await plan.admission.on_actor_joined (target.spot_instance.get (),
                                                               actor.get ());
                  })
                .result ();
            if (!completed) {
                fail_target_commit (false);
                return result_t<actor_join_reply_t>::failure (
                  completed.error_kind (), completed.error () != nullptr
                                             ? completed.error ()->what ()
                                             : "spot actor joined callback failed");
            }
        }
    }
    catch (const framework_exception_t &error) {
        _state->lane
          .run ([&] {
              detail::record_actor_instance_index_unlocked (*_state, committed, actor.get ());
              _state->actor_instances[actor_key (committed)] = actor;
          })
          .get ();
        fail_target_commit (true);
        return detail::result_access_t::failure<actor_join_reply_t> (error);
    }
    catch (const std::exception &error) {
        _state->lane
          .run ([&] {
              detail::record_actor_instance_index_unlocked (*_state, committed, actor.get ());
              _state->actor_instances[actor_key (committed)] = actor;
          })
          .get ();
        fail_target_commit (true);
        return result_t<actor_join_reply_t>::failure (framework_error_kind_t::internal_failure,
                                                      error.what ());
    }
    catch (...) {
        _state->lane
          .run ([&] {
              detail::record_actor_instance_index_unlocked (*_state, committed, actor.get ());
              _state->actor_instances[actor_key (committed)] = actor;
          })
          .get ();
        fail_target_commit (true);
        return result_t<actor_join_reply_t>::failure (framework_error_kind_t::internal_failure,
                                                      "target joined callback failed");
    }

    // The node lane was released around the joined callback above — the
    // only window in this synchronous PREPARE where a newer exact identity
    // for the same object can run try_add_admission's target_committing
    // eviction (spec 15 §4.2 newest-attempt-wins) concurrently. Re-check
    // before publishing the staged Actor: installing it for an already
    // evicted transfer would let a dead identity's late PREPARE win the
    // actor_key slot instead of discarding it (spec 15 §4.2 "이전 identity의
    // 늦은 chunk와 Restore는 조립에 연결하지 않고 폐기한다").
    if (!_state->actor_transfer_coordinator->is_current (key, transfer_id)) {
        fail_target_commit (false);
        return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::rejected,
          "remote Actor Join admission was superseded by a newer attempt");
    }
    const auto installed =
      _state->lane
        .run ([&] {
            const auto context = _state->spot_contexts_by_id.find (std::string (target_spot_id));
            if (context == _state->spot_contexts_by_id.end ()
                || context->second._state != plan.context
                || !target.accepts_membership_core (*_state)) {
                return false;
            }
            const auto reservation = _state->pending_actor_contexts.find (key);
            if (reservation == _state->pending_actor_contexts.end ()
                || reservation->second != target_spot_id) {
                return false;
            }
            const auto coordinator = target.ensure_spot_serial_executor ();
            if (!coordinator || !coordinator->ensure_actor_queue (key))
                return false;
            detail::record_actor_instance_index_unlocked (*_state, committed, actor.get ());
            _state->actor_instances[key] = std::move (actor);
            _state->actor_cleanups.erase (key);
            // Core installs the target Actor during the finalize transfer fence.
            decrement_actor_count_unlocked (target);
            _state->pending_actor_contexts.erase (reservation);
            detail::record_actor_context_route_unlocked (*_state, key, plan.node_rid, target,
                                                         committed.object_generation ());
            return true;
        })
        .get ();
    if (!installed) {
        fail_target_commit (false);
        return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::unavailable,
          "target Spot closed before the remote Actor could be staged");
    }
    return result_t<actor_join_reply_t>::success (
      actor_join_reply_t{0, committed, zlink::message_t{}});
}

result_t<void> spot_node_runtime_t::stage_remote_actor_commit_backlog (
  const std::string &transfer_id, std::vector<handoff_packet_t> handoff_backlog)
{
    if (!_state->actor_transfer_coordinator->stage_commit_backlog (transfer_id,
                                                                   std::move (handoff_backlog))) {
        return result_t<void>::failure (
          framework_error_kind_t::protocol_error,
          "target Actor handoff backlog could not be staged atomically");
    }
    return result_t<void>::success ();
}

task_t<result_t<void>> spot_node_runtime_t::commit_remote_actor_authority (
  std::string transfer_id,
  actor_ref_t actor_ref,
  spot_id_t target_spot_id,
  std::uint64_t target_spot_generation,
  std::uint64_t source_authority_owner_generation,
  std::string source_mesh_name,
  std::string target_mesh_name,
  std::uint64_t target_node_lifecycle_generation,
  location_owner_token_t target_owner,
  std::string expected_source_store_version,
  std::uint64_t *committed_previous_authority_owner_generation,
  std::uint64_t *committed_target_authority_owner_generation)
{
    const auto pending =
      _state->actor_transfer_coordinator->pending_commit (transfer_id, actor_ref, target_spot_id);
    if (!pending) {
        co_return result_t<void>::failure (
          framework_error_kind_t::protocol_error,
          "remote Actor authority commit has no pending admission");
    }
    struct authority_commit_plan_t
    {
        std::shared_ptr<runtime::stateful::authority_relocation_port_t> relocation_authority;
        std::shared_ptr<service::mesh_node_t> native;
        runtime::location_lifecycle_t *location_lifecycle = nullptr;
        std::string target_node_id;
        std::string local_mesh_name;
        std::uint64_t membership_epoch = 0;
    };
    const auto plan = _state->lane
                        .run ([&] {
                            authority_commit_plan_t result;
                            result.relocation_authority = _state->relocation_authority;
                            result.native = _state->native_node.lock ();
                            result.location_lifecycle = _state->location_lifecycle;
                            result.target_node_id =
                              detail::effective_spot_node_rid (_state->snapshot);
                            result.local_mesh_name = _state->snapshot.name;
                            const auto epoch = _state->core_actor_membership_epochs.find (
                              std::string (actor_ref.actor_id ().value ()));
                            if (epoch != _state->core_actor_membership_epochs.end ())
                                result.membership_epoch = epoch->second;
                            return result;
                        })
                        .get ();
    if (!plan.relocation_authority) {
        co_return result_t<void>::failure (
          framework_error_kind_t::not_configured,
          "remote Actor authority commit requires a Location Store");
    }
    if (expected_source_store_version.empty () || source_authority_owner_generation == 0
        || source_authority_owner_generation == std::numeric_limits<std::uint64_t>::max ()
        || target_mesh_name.empty () || target_node_lifecycle_generation == 0
        || target_owner.owner_id.empty () || target_owner.lease_generation <= 0) {
        co_return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                           "remote Actor authority commit fence is invalid");
    }

    const auto &native = plan.native;
    const auto &target_node_id = plan.target_node_id;
    if (!native || native->status ().routing_id ().to_string () != target_node_id
        || native->status ().lifecycle_generation () != target_node_lifecycle_generation) {
        co_return result_t<void>::failure (framework_error_kind_t::unavailable,
                                           "remote Actor authority target lifecycle is stale");
    }
    if (target_spot_generation == 0 || source_mesh_name.empty () || target_mesh_name.empty ()) {
        co_return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                           "remote Actor authority route identity is incomplete");
    }
    const runtime::stateful::object_ref_t source{runtime::stateful::object_kind_t::actor,
                                                 std::string (actor_ref.actor_id ().value ()),
                                                 actor_ref.object_generation (),
                                                 source_authority_owner_generation,
                                                 std::move (source_mesh_name),
                                                 std::string (actor_ref.node_rid ().value ())};
    const runtime::stateful::object_ref_t target{
      runtime::stateful::object_kind_t::actor, source.key,       source.object_generation,
      source.authority_owner_generation,       target_mesh_name, target_node_id};
    const auto target_actor = ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid_t::from_string (target_node_id),
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)),
      std::string (actor_ref.actor_id ().value ()), actor_ref.object_generation ());

    std::vector<std::byte> inventory_bytes;
    inventory_bytes.reserve (source.key.size () + sizeof (source.object_generation)
                             + sizeof (source.authority_owner_generation));
    for (const auto value : source.key)
        inventory_bytes.push_back (static_cast<std::byte> (static_cast<unsigned char> (value)));
    for (int shift = 56; shift >= 0; shift -= 8) {
        inventory_bytes.push_back (
          static_cast<std::byte> ((source.object_generation >> shift) & 0xffu));
        inventory_bytes.push_back (
          static_cast<std::byte> ((source.authority_owner_generation >> shift) & 0xffu));
    }
    const auto digest = runtime::sha256 (inventory_bytes);
    runtime::stateful::inventory_digest_t inventory_digest{};
    for (std::size_t index = 0; index != inventory_digest.size (); ++index)
        inventory_digest[index] = std::to_integer<std::uint8_t> (digest[index]);

    runtime::stateful::authority_publish_result_t published;
    try {
        const object_creation_target_t target_placement{
          target_mesh_name, node_rid_t::from_string (target_node_id),
          target_node_lifecycle_generation, target_owner};
        published = plan.relocation_authority->publish (
          source, target, target_owner, target_placement, {}, 0, inventory_digest,
          expected_source_store_version, {}, {}, nullptr, {},
          runtime::encode_actor_authority_payload (runtime::actor_authority_payload_t{
            .state = runtime::actor_authority_state_t::ready,
            .stable_type = std::string (
              ::zlink::framework::detail::actor_ref_access_t::actor_type (target_actor)),
            .actor_id = std::string (target_actor.actor_id ().value ()),
            .current_spot_id = target_spot_id,
            .current_spot_generation = target_spot_generation,
            .current_spot_kind = runtime::actor_authority_spot_kind_t::user,
            .owner_id = target_owner.owner_id,
            .owner_lease_generation = static_cast<std::uint64_t> (target_owner.lease_generation),
            .mesh_name = target_placement.mesh_name,
            .node_rid = target_placement.node_rid,
            .node_generation = target_placement.node_lifecycle_generation}));
        if (published.status != runtime::stateful::authority_publish_status_t::published
            || !published.current) {
            published.current = plan.relocation_authority->read (source.kind, source.key);
        }
    }
    catch (const std::exception &error) {
        co_return result_t<void>::failure (framework_error_kind_t::internal_failure, error.what ());
    }
    const auto &current = published.current;
    if (!current) {
        co_return result_t<void>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor authority commit conflicted with current authority");
    }
    if (current->source != source) {
        co_return result_t<void>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor authority commit conflicted with current authority");
    }
    const bool target_identity_matches =
      current->target.kind == target.kind && current->target.key == target.key
      && current->target.object_generation == target.object_generation
      && current->target.mesh_name == target.mesh_name && current->target.node_id == target.node_id
      && current->target.authority_owner_generation > current->source.authority_owner_generation;
    if (!target_identity_matches) {
        co_return result_t<void>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor authority commit conflicted with current authority");
    }
    if (current->target_owner.owner_id != target_owner.owner_id
        || current->target_owner.lease_generation != target_owner.lease_generation) {
        co_return result_t<void>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor authority commit conflicted with current authority");
    }
    if (!current->relocation_reference.empty () || current->checksum_crc32c != 0) {
        co_return result_t<void>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor authority commit conflicted with current authority");
    }
    if (current->inventory_digest != inventory_digest) {
        co_return result_t<void>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor authority commit conflicted with current authority");
    }
    //  Spec 28-relocation-flow §8: the committed target authority row is the
    //  node's own local Actor authority from this point on. Adopt it into the
    //  local object record so a LATER Join originating from this node fences
    //  with the generation the Store actually holds. Adoption is advisory —
    //  a record that is not in a locally advanceable state keeps the
    //  committed authority in the fence map below and reconciles on its own
    //  lifecycle path, so it must never fail the committed transfer.
    const runtime::stateful::object_ref_t committed_target{
      runtime::stateful::object_kind_t::actor,
      current->target.key,
      current->target.object_generation,
      current->target.authority_owner_generation,
      current->target.mesh_name,
      current->target.node_id};
    (void) co_await native->advance_local_actor_authority (committed_target, current->ready);
    const auto local_node_routing_id = native->status ().routing_id ().to_bytes ();
    _state->lane
      .run ([&] {
          _state->actor_authority_fences.insert_or_assign (
            actor_key (target_actor),
            runtime::protocol::actor_route_fence_t{
              std::string (target_actor.actor_id ().value ()), target_actor.object_generation (),
              local_node_routing_id, target_node_lifecycle_generation,
              current->target.authority_owner_generation,
              static_cast<std::uint64_t> (target_owner.lease_generation)});
      })
      .get ();
    //  Spec 28-relocation-flow §8: the cross-node Join moved the Actor owner
    //  to this target in the same CAS, and the staged transfer skips the
    //  ordinary local claim. Adopt the committed authority into this node's
    //  location lifecycle now — otherwise update_actor_location_after_move
    //  and a later Spot leave renew against an untracked entry.
    if (plan.location_lifecycle
        && !plan.location_lifecycle->owns_actor (actor_location_key_t{
          plan.local_mesh_name, std::string (target_actor.actor_id ().value ())})) {
        const auto adopted = plan.location_lifecycle->claim_actor (
          actor_location_t{
            .mesh_name = plan.local_mesh_name,
            .actor_id = std::string (target_actor.actor_id ().value ()),
            .actor_type = std::string (
              ::zlink::framework::detail::actor_ref_access_t::actor_type (target_actor)),
            .actor_ref = target_actor,
            .owner_node_rid = zlink::routing_id_t::from (std::string (target_node_id)),
            .owner_node_generation = target_node_lifecycle_generation,
            .spot_id = target_spot_id,
            .spot_generation = target_spot_generation,
            .spot_kind = zlink::spot_kind::user,
            .membership_epoch = plan.membership_epoch},
          [weak_state = std::weak_ptr<detail::spot_node_builder_state_t> (_state)] (
            const actor_location_t &lost) { deactivate_actor_location (weak_state, lost); },
          true);
        if (adopted.status != location_write_status_t::stored) {
            co_return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                               "committed remote Actor authority adoption failed");
        }
    }
    if (committed_previous_authority_owner_generation != nullptr)
        *committed_previous_authority_owner_generation = current->source.authority_owner_generation;
    if (committed_target_authority_owner_generation != nullptr)
        *committed_target_authority_owner_generation = current->target.authority_owner_generation;
    if (actor_transfer_marker_enabled ()) {
        emit_actor_transfer_marker ("location_committed", target_actor, transfer_id,
                                    target_spot_id);
    }
    co_return result_t<void>::success ();
}

std::optional<actor_join_reply_t>
spot_node_runtime_t::completed_remote_actor_commit (const std::string &transfer_id,
                                                    const actor_ref_t &source_actor,
                                                    const spot_id_t &target_spot_id) const
{
    const auto completed = _state->actor_transfer_coordinator->completed_commit (
      transfer_id, source_actor, target_spot_id);
    if (!completed)
        return std::nullopt;
    const auto target_actor = ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid (),
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (source_actor)),
      std::string (source_actor.actor_id ().value ()), source_actor.object_generation ());
    return actor_join_reply_t{0, target_actor, zlink::message_t{}};
}

task_t<actor_join_reply_t>
spot_node_runtime_t::commit_remote_actor_to_spot (std::string transfer_id,
                                                  const actor_ref_t &actor_ref,
                                                  spot_id_t target_spot_id,
                                                  zlink::message_t transfer_state,
                                                  actor_context_t actor_context,
                                                  std::vector<handoff_packet_t> handoff_backlog,
                                                  service_provider_t *services)
{
    std::optional<actor_gateway_runtime_t> actor_gateway;
    if (actor_context._state)
        actor_gateway.emplace (actor_context._state);
    auto prepared = prepare_remote_actor_to_spot (
      transfer_id, actor_ref, target_spot_id, std::move (transfer_state), std::move (actor_context),
      actor_gateway.has_value ());
    if (!prepared) {
        co_return prepared;
    }
    if (!handoff_backlog.empty () && services == nullptr) {
        fail_handoff_backlog (_state,
                              _state->actor_transfer_coordinator->fail_commit (transfer_id, true));
        co_return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::protocol_error,
          "remote actor handoff backlog requires a service provider");
    }
    const auto staged =
      stage_remote_actor_commit_backlog (transfer_id, std::move (handoff_backlog));
    if (!staged) {
        fail_handoff_backlog (_state,
                              _state->actor_transfer_coordinator->fail_commit (transfer_id, true));
        co_return detail::propagate_failure<actor_join_reply_t> (
          staged, "remote actor handoff backlog staging failed");
    }
    if (services != nullptr) {
        co_return co_await finalize_remote_actor_to_spot (
          std::move (transfer_id), actor_ref, std::move (target_spot_id), *services,
          actor_gateway ? &*actor_gateway : nullptr);
    }
    service_collection_t empty_services;
    auto empty_provider = empty_services.build_provider ();
    co_return co_await finalize_remote_actor_to_spot (std::move (transfer_id), actor_ref,
                                                      std::move (target_spot_id), empty_provider,
                                                      actor_gateway ? &*actor_gateway : nullptr);
}

} // namespace detail

} // namespace zlink::framework

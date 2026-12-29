/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/stateful/public_host_runtime_internal.hpp"
#include "runtime/stateful/public_host_runtime_authority_shared.hpp"

#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/session_binding_diagnostics.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"

#include <algorithm>
#include <exception>
#include <functional>
#include <iomanip>
#include <limits>
#include <runtime/locations/location_repository.hpp>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <zlink/framework/contracts/detail/handler_invocation.hpp>

namespace zlink::framework::runtime::host
{

using public_host_runtime_detail::session_relocation_key;
using public_host_runtime_detail::stateful_failure_pair;
using public_host_runtime_detail::trace_mesh_host_enabled;
using ::zlink::framework::detail::mesh_trace_enabled;


namespace
{

std::vector<std::byte> closing_user_spot_authority_payload (const stateful::object_ref_t &object,
                                                            const std::string &stable_type,
                                                            const object_creation_target_t &target)
{
    if (target.owner.lease_generation <= 0)
        throw std::invalid_argument ("user Spot authority owner lease is invalid");
    return encode_user_spot_authority_payload (
      {.state = user_spot_authority_state_t::closing,
       .stable_type = stable_type,
       .spot_id = object.key,
       .owner_id = target.owner.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (target.owner.lease_generation),
       .mesh_name = target.mesh_name,
       .node_rid = target.node_rid,
       .node_generation = target.node_lifecycle_generation});
}
} // namespace

namespace
{

using close_completion_t = std::shared_ptr<task_completion_source_t<spot_close_commit_t>>;

task_t<authority_snapshot_t>
reincarnate_closing_authority (std::shared_ptr<location_repository_t> store,
                               authority_key_t key,
                               std::string version,
                               std::vector<std::byte> ready_payload,
                               std::function<task_t<bool> ()> release_local)
{
    (void) co_await release_local ();
    auto exchange = store->compare_exchange_authority (
      key, version, authority_reincarnate_t{std::move (ready_payload)});
    const auto exchanged = co_await await_result (std::move (exchange));
    if (!exchanged)
        co_return result_t<authority_snapshot_t>::failure (
          detail::failure_kind (exchanged),
          exchanged.error () ? exchanged.error ()->what () : "Spot Reincarnate failed");
    const auto *stored = std::get_if<authority_stored_t> (&exchanged.value ());
    if (!stored)
        co_return result_t<authority_snapshot_t>::failure (framework_error_kind_t::unavailable,
                                                           "Spot Reincarnate fence conflicted");
    co_return stored->snapshot;
}

void complete_close_step (const close_completion_t &completion, spot_close_commit_t commit)
{
    completion->complete (result_t<spot_close_commit_t>::success (std::move (commit)));
}

spot_close_commit_t
close_step_failure (framework_error_kind_t kind,
                    const char *message,
                    std::uint32_t cause_code = protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED)
{
    return {detail::result_access_t::failure<bool> (
              detail::with_failure_code (framework_exception_t (kind, message), cause_code)),
            {}};
}

template <typename T> result_t<bool> close_store_failure (const result_t<T> &failed)
{
    return detail::propagate_failure<bool> (failed, "Location Store operation failed");
}

} // namespace

/* Deletes only the authority version owned by this operation. The Store
 * transaction also releases its active capacity. */
task_t<bool>
release_authority_async (std::shared_ptr<zlink::framework::location_repository_t> store,
                         authority_key_t authority_key,
                         std::string expected_store_version,
                         std::function<task_t<bool> ()> before_delete)
{
    if (before_delete)
        (void) co_await before_delete ();
    const auto deleted = co_await await_result (store->compare_exchange_authority (
      authority_key, expected_store_version, authority_delete_t{}));
    if (!deleted)
        co_return close_store_failure (deleted);
    if (!std::holds_alternative<authority_deleted_t> (deleted.value ()))
        co_return result_t<bool>::failure (framework_error_kind_t::internal_failure,
                                           "Spot authority release failed");
    co_return true;
}

namespace
{

std::function<task_t<bool> ()>
release_authority (std::shared_ptr<zlink::framework::location_repository_t> store,
                   authority_key_t authority_key,
                   std::string expected_store_version,
                   std::function<task_t<bool> ()> before_delete)
{
    return [store = std::move (store), authority_key = std::move (authority_key),
            expected_store_version = std::move (expected_store_version),
            before_delete = std::move (before_delete)] {
        return release_authority_async (store, authority_key, expected_store_version,
                                        before_delete);
    };
}

task_t<bool> release_spot_record_async (std::shared_ptr<public_host_runtime_t> host,
                                        stateful::object_ref_t ref)
{
    const auto [error, closed] = co_await host->objects ().close_spot_async (ref);
    if (error != stateful::stateful_error_t::none && error != stateful::stateful_error_t::not_found)
        co_return result_t<bool>::failure (framework_error_kind_t::internal_failure,
                                           "Spot record release failed");
    co_return true;
}

spot_close_commit_t commit_instance_spot_close (std::shared_ptr<public_host_runtime_t> host,
                                                std::shared_ptr<location_repository_t> store,
                                                authority_key_t key,
                                                const std::string &spot_id,
                                                const authority_snapshot_t &closing,
                                                std::vector<std::byte> ready_payload)
{
    const stateful::object_ref_t ref{stateful::object_kind_t::instance_spot,
                                     spot_id,
                                     closing.object_generation,
                                     closing.authority_owner_generation,
                                     closing.allocation.target.mesh_name,
                                     std::string (closing.allocation.target.node_rid.value ())};
    // Release and Reincarnate retire the same fenced local incarnation.
    const auto release_local = [host = std::move (host), ref] {
        return release_spot_record_async (host, ref);
    };
    return {result_t<bool>::success (true),
            release_authority (store, key, closing.store_version, release_local),
            [store, key, version = closing.store_version, ready_payload = std::move (ready_payload),
             release_local] {
                return reincarnate_closing_authority (store, key, version, ready_payload,
                                                      release_local);
            },
            [store, key] (const authority_snapshot_t &next) {
                return release_authority (store, key, next.store_version, {}) ();
            }};
}

} // namespace

task_t<spot_close_commit_t>
public_host_runtime_t::begin_instance_spot_close (const std::string &stable_type,
                                                  const std::string &spot_id,
                                                  std::uint64_t object_generation,
                                                  std::uint64_t authority_owner_generation)
{
    auto completion = std::make_shared<task_completion_source_t<spot_close_commit_t>> ();
    auto output = completion->task ();
    if (stable_type.empty () || spot_id.empty () || object_generation == 0
        || authority_owner_generation == 0) {
        complete_close_step (completion, {});
        return output;
    }

    std::shared_ptr<zlink::framework::location_repository_t> store;
    std::function<std::optional<location_owner_token_t> ()> instance_owner_resolver;
    _lifecycle_configuration_lane.run_sync ([&] {
        store = _user_spot_store;
        instance_owner_resolver = _instance_spot_owner;
    });
    const auto instance_owner = instance_owner_resolver ? instance_owner_resolver () : std::nullopt;
    if (!store || !instance_owner) {
        complete_close_step (completion, {});
        return output;
    }

    const auto authority_key = spot_authority_key (spot_id);
    const auto local = status ();
    const auto mesh_name = _options.mesh.descriptor.mesh_name;
    after_close_step (
      store->read_authority (authority_key), {},
      [self = shared_from_this (), completion, store, authority_key, stable_type, spot_id,
       object_generation, authority_owner_generation, instance_owner = *instance_owner, local,
       mesh_name] (result_t<authority_read_result_t> current) {
          if (!current) {
              complete_close_step (completion, {close_store_failure (current), {}});
              return;
          }
          const auto *snapshot = std::get_if<authority_snapshot_t> (&current.value ());
          const auto finish_if_moved =
            [completion, stable_type, object_generation,
             authority_owner_generation] (const authority_snapshot_t *read) {
                if (!read || read->allocation.object_kind != placement_object_kind_t::instance_spot
                    || read->allocation.stable_type != stable_type
                    || read->object_generation != object_generation)
                    return false;
                // The source keeps its owner generation through capture and prepare.
                const auto *record = read->aggregate && read->aggregate->relocation
                                       ? &*read->aggregate->relocation
                                       : nullptr;
                const bool sealed = read->authority_owner_generation == authority_owner_generation
                                    && record
                                    && (record->phase == "preparing" || record->phase == "captured"
                                        || record->phase == "prepared");
                if (!sealed && read->authority_owner_generation <= authority_owner_generation)
                    return false;
                complete_close_step (
                  completion,
                  close_step_failure (
                    framework_error_kind_t::unavailable, "Instance Spot owner is moving",
                    static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING)));
                return true;
            };
          if (finish_if_moved (snapshot))
              return;
          if (!snapshot || snapshot->allocation.state != placement_allocation_state_t::active
              || snapshot->allocation.object_kind != placement_object_kind_t::instance_spot
              || snapshot->allocation.stable_type != stable_type
              || snapshot->object_generation != object_generation
              || snapshot->authority_owner_generation != authority_owner_generation
              || snapshot->allocation.target.owner.owner_id != instance_owner.owner_id
              || snapshot->allocation.target.owner.lease_generation
                   != instance_owner.lease_generation
              || snapshot->allocation.target.mesh_name != mesh_name
              || snapshot->allocation.target.node_rid.value ()
                   != node_rid_t::from_string (local.routing_id ().to_string ()).value ()
              || snapshot->allocation.target.node_lifecycle_generation
                   != local.lifecycle_generation ()) {
              complete_close_step (completion, {});
              return;
          }

          // A Close that committed Closing for this owner and generation
          // resumes from its remaining steps (Spot address messaging §7).
          if (const auto closing = decode_instance_closing_state (*snapshot);
              closing && closing->stable_type == stable_type && closing->spot_id == spot_id
              && closing->object_generation == object_generation
              && closing->authority_owner_generation == authority_owner_generation) {
              const auto ready_payload = encode_instance_spot_authority_payload (
                {.state = instance_spot_authority_state_t::ready,
                 .stable_type = stable_type,
                 .spot_id = spot_id,
                 .owner_id = instance_owner.owner_id,
                 .owner_lease_generation =
                   static_cast<std::uint64_t> (instance_owner.lease_generation),
                 .mesh_name = snapshot->allocation.target.mesh_name,
                 .node_rid = snapshot->allocation.target.node_rid,
                 .node_generation = snapshot->allocation.target.node_lifecycle_generation});
              complete_close_step (completion,
                                   commit_instance_spot_close (self, store, authority_key, spot_id,
                                                               *snapshot, ready_payload));
              return;
          }

          const auto ready = decode_instance_spot_authority_payload (snapshot->payload);
          if (!ready) {
              complete_close_step (completion,
                                   {result_t<bool>::failure (framework_error_kind_t::data_lost,
                                                             "Unreadable Instance Spot authority"),
                                    {}});
              return;
          }
          if (ready->state != instance_spot_authority_state_t::ready
              || ready->stable_type != stable_type || ready->spot_id != spot_id
              || ready->owner_id != instance_owner.owner_id
              || ready->owner_lease_generation
                   != static_cast<std::uint64_t> (instance_owner.lease_generation)
              || ready->mesh_name != snapshot->allocation.target.mesh_name
              || ready->node_rid.value () != snapshot->allocation.target.node_rid.value ()
              || ready->node_generation != snapshot->allocation.target.node_lifecycle_generation) {
              complete_close_step (completion, {});
              return;
          }
          auto closing_payload = *ready;
          closing_payload.state = instance_spot_authority_state_t::closing;
          after_close_step (
            store->compare_exchange_authority (
              authority_key, snapshot->store_version,
              authority_put_t{encode_instance_spot_authority_payload (closing_payload)}),
            {},
            [self, completion, store, spot_id, ready_payload = snapshot->payload, authority_key,
             finish_if_moved] (result_t<authority_compare_exchange_result_t> sealed) {
                if (!sealed) {
                    complete_close_step (completion, {close_store_failure (sealed), {}});
                    return;
                }
                const auto *closing = std::get_if<authority_stored_t> (&sealed.value ());
                if (!closing) {
                    if (const auto *conflict = std::get_if<authority_conflict_t> (&sealed.value ());
                        conflict
                        && finish_if_moved (std::get_if<authority_snapshot_t> (&conflict->current)))
                        return;
                    complete_close_step (completion, {});
                    return;
                }
                complete_close_step (
                  completion, commit_instance_spot_close (self, store, authority_key, spot_id,
                                                          closing->snapshot, ready_payload));
            });
      });
    return output;
}

bool public_host_runtime_t::evict_instance_spot (const std::string &stable_type,
                                                 const std::string &spot_id,
                                                 std::uint64_t object_generation,
                                                 std::uint64_t authority_owner_generation,
                                                 std::function<void ()> close_local)
{
    if (!close_local)
        return false;
    /* Idle cleanup calls this from its maintenance thread after it sealed the
     * activation and re-checked serial quiescence (Object lifecycle §5), so
     * the local close cannot be refused once Closing is committed and no path
     * returns the authority to Ready. */
    const auto begun = begin_instance_spot_close (stable_type, spot_id, object_generation,
                                                  authority_owner_generation)
                         .result ();
    if (!begun || !begun.value ().release)
        return false;
    try {
        close_local ();
    }
    catch (...) {
        /* commit_idle_close marks the local context closed before invoking
         * the application callback, so the activation is gone either way. */
    }
    const auto released = begun.value ().release ().result ();
    return released && released.value ();
}

task_t<spot_close_commit_t>
public_host_runtime_t::begin_user_spot_close (protocol::user_spot_close_fence_t target)
{
    auto [store, owner_resolver] = co_await _lifecycle_configuration_lane.run_task (
      [this] { return std::pair{_user_spot_store, _session_route_owner_resolver}; });
    if (!store)
        co_return close_step_failure (framework_error_kind_t::not_configured,
                                      "User Spot close requires a Location Store");
    const auto authority_key = spot_authority_key (target.spot_id);
    auto self = shared_from_this ();
    const auto read = co_await await_result (store->read_authority (authority_key));
    const auto moving = [] {
        return close_step_failure (
          framework_error_kind_t::unavailable, "User Spot owner is moving",
          static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
    };
    if (!read) {
        co_return spot_close_commit_t{close_store_failure (read), {}};
    }
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read.value ());
    if (!snapshot) {
        co_return spot_close_commit_t{};
    }
    if (snapshot->object_generation != target.object_generation) {
        co_return close_step_failure (
          framework_error_kind_t::invalid_operation, "User Spot generation is stale",
          static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE));
    }
    // The one classification of a Close request (§7.1, §9): another
    // ObjectGeneration is InvalidOperation; any other owner fence field,
    // including this runtime's Mesh, node and current owner lease, or an
    // allocation that is not active is a moving owner (Unavailable).
    const auto local = self->status ();
    const auto owner = owner_resolver ? owner_resolver () : std::nullopt;
    // A local owner request carries no StoreVersion; command 48 always does.
    if (snapshot->authority_owner_generation != target.authority_owner_generation
        || (!target.expected_store_version.empty ()
            && snapshot->store_version != target.expected_store_version)
        || snapshot->allocation.object_kind != placement_object_kind_t::user_spot
        || snapshot->allocation.state != placement_allocation_state_t::active
        || snapshot->allocation.target.node_rid.value ()
             != node_rid_t::from_string (
                  zlink::routing_id_t::from (target.target_node_routing_id).to_string ())
                  .value ()
        || snapshot->allocation.target.node_lifecycle_generation != target.target_node_generation
        || snapshot->allocation.target.mesh_name != self->_options.mesh.descriptor.mesh_name
        || snapshot->allocation.target.node_rid.value ()
             != node_rid_t::from_string (local.routing_id ().to_string ()).value ()
        || snapshot->allocation.target.node_lifecycle_generation != local.lifecycle_generation ()
        || (owner
            && (snapshot->allocation.target.owner.owner_id != owner->owner_id
                || snapshot->allocation.target.owner.lease_generation
                     != owner->lease_generation))) {
        co_return moving ();
    }
    const stateful::object_ref_t exact_ref{
      stateful::object_kind_t::user_spot,
      target.spot_id,
      target.object_generation,
      target.authority_owner_generation,
      snapshot->allocation.target.mesh_name,
      std::string (snapshot->allocation.target.node_rid.value ())};
    const auto ready_payload = ready_user_spot_authority_payload (
      exact_ref, snapshot->allocation.stable_type, snapshot->allocation.target);
    const auto closing_payload = closing_user_spot_authority_payload (
      exact_ref, snapshot->allocation.stable_type, snapshot->allocation.target);

    // Step 4 releases the local object record, then the authority row.
    const auto release_from = [self, store, authority_key] (std::string closing_version,
                                                            stateful::object_ref_t ref) {
        return release_authority (store, authority_key, std::move (closing_version),
                                  [self, ref] { return release_spot_record_async (self, ref); });
    };

    if (snapshot->payload == closing_payload) {
        // Closing is committed for this owner and generation: a later
        // Close resumes the remaining steps without repeating the
        // completed ones.
        co_return spot_close_commit_t{result_t<bool>::success (true),
                                      release_from (snapshot->store_version, exact_ref)};
    }
    if (snapshot->payload != ready_payload) {
        co_return moving ();
    }
    const auto local_object =
      co_await self->_objects.find_async (stateful::object_kind_t::user_spot, exact_ref.key);
    if (!local_object || *local_object != exact_ref) {
        co_return moving ();
    }
    const auto [close_error, eligible] = co_await self->_objects.can_close_spot_async (exact_ref);
    if (close_error == stateful::stateful_error_t::generation_stale) {
        co_return close_step_failure (
          framework_error_kind_t::invalid_operation, "User Spot generation is stale",
          static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE));
    }
    if (close_error != stateful::stateful_error_t::none) {
        co_return moving ();
    }
    // Actor membership keeps admission and authority (§7).
    if (!eligible) {
        co_return spot_close_commit_t{};
    }
    const auto sealed = co_await await_result (store->compare_exchange_authority (
      authority_key, snapshot->store_version, authority_put_t{closing_payload}));
    const auto *closing = sealed ? std::get_if<authority_stored_t> (&sealed.value ()) : nullptr;
    if (!closing)
        co_return sealed ? moving () : spot_close_commit_t{close_store_failure (sealed), {}};
    co_return spot_close_commit_t{result_t<bool>::success (true),
                                  release_from (closing->snapshot.store_version, exact_ref)};
}

task_t<spot_close_commit_t>
public_host_runtime_t::begin_local_user_spot_close (const std::string &spot_id,
                                                    std::uint64_t object_generation,
                                                    std::uint64_t authority_owner_generation)
{
    const auto local = status ();
    return begin_user_spot_close (protocol::user_spot_close_fence_t{spot_id,
                                                                    object_generation,
                                                                    local.routing_id ().to_bytes (),
                                                                    local.lifecycle_generation (),
                                                                    authority_owner_generation,
                                                                    {}});
}

} // namespace zlink::framework::runtime::host

/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/spots/activation_admission.hpp"

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>
#include <utility>

namespace zlink::framework::runtime
{

using mesh_node_host_service_detail::make_target_reservation_ops;

task_t<actor_create_result_t> mesh_node_host_service_t::create_local_actor (
  std::vector<std::shared_ptr<detail::mesh_node_runtime_t>>::iterator target_runtime,
  const mesh_node_descriptor_t &target,
  actor_id_t &actor_id,
  std::string &stable_type,
  std::vector<std::uint8_t> creation_payload,
  std::chrono::milliseconds timeout,
  const object_creation_key_t &reserve_key,
  const object_reservation_fence_t &fence,
  const creation_operation_identity_t &operation,
  std::chrono::system_clock::time_point operation_deadline,
  unconfirmed_reservation_tracker_t::handle_t tracked)
{
    const auto owns_live = [this] {
        return !_location_runtime || _location_runtime->owner_lease_usable ();
    };
    const auto cleanup = _location_runtime ? _location_runtime->discarded_reservation_cleanup ()
                                           : cleanup_discarded_reservation_fn{};
    on_owner_lease_ended_fn lease_ended;
    if (_location_runtime)
        lease_ended = [runtime = _location_runtime] (owner_lease_ended_listener_t listener) {
            return runtime->on_owner_lease_ended (std::move (listener));
        };
    const auto ops = make_target_reservation_ops (_location_store, owns_live, lease_ended, cleanup);

    const auto cancel = [] (framework_error_kind_t kind) {
        return result_t<actor_create_result_t>::failure (kind, "Actor creation was interrupted");
    };
    if (const auto interrupted =
          mesh_node_host_service_detail::creation_interruption (operation_deadline)) {
        const bool confirmed =
          co_await abort_reservation_without_terminal (ops, tracked, reserve_key, fence);
        if (!confirmed && !owns_live ())
            co_return detail::result_access_t::failure<actor_create_result_t> (
              target_outcome_unconfirmed_exception_t ());
        co_return cancel (*interrupted);
    }

    const auto node = *target_runtime;
    // MeshNode §5.1: hold admission until the reservation is settled.
    std::shared_ptr<void> activation_admission;
    std::optional<framework_exception_t> admission_error;
    try {
        activation_admission = node->activation_admission ().enter_scoped (
          detail::activation_admission_t::actor_key (std::string (actor_id.value ())));
    }
    catch (const framework_exception_t &error) {
        admission_error = error;
    }
    if (const auto interrupted =
          mesh_node_host_service_detail::creation_interruption (operation_deadline)) {
        const bool confirmed =
          co_await abort_reservation_without_terminal (ops, tracked, reserve_key, fence);
        if (!confirmed && !owns_live ())
            co_return detail::result_access_t::failure<actor_create_result_t> (
              target_outcome_unconfirmed_exception_t ());
        co_return cancel (*interrupted);
    }
    if (admission_error) {
        (void) co_await abort_reservation_without_terminal (ops, tracked, reserve_key, fence);
        co_return detail::result_access_t::failure<actor_create_result_t> (*admission_error);
    }

    const auto created = co_await await_result (node->create_application_actor_async (
      stable_type, std::string (actor_id.value ()), fence.object_generation,
      fence.authority_owner_generation));
    if (const auto interrupted = mesh_node_host_service_detail::creation_interruption (
          operation_deadline, created.exception ())) {
        const bool confirmed =
          co_await abort_reservation_without_terminal (ops, tracked, reserve_key, fence);
        if (created)
            node->settle_application_actor_creation (created.value (), false);
        if (!confirmed && !owns_live ())
            co_return detail::result_access_t::failure<actor_create_result_t> (
              target_outcome_unconfirmed_exception_t ());
        co_return cancel (*interrupted);
    }
    if (!created) {
        (void) co_await abort_reservation_without_terminal (ops, tracked, reserve_key, fence);
        co_return detail::propagate_failure<actor_create_result_t> (
          created, "Actor runtime could not prepare the reservation");
    }

    auto joining =
      std::make_shared<task_completion_source_t<zlink::framework::detail::actor_join_reply_t>> ();
    host::pending_operation_t join_operation;
    const auto remaining = std::max (std::chrono::milliseconds::zero (),
                                     std::chrono::ceil<std::chrono::milliseconds> (
                                       operation_deadline - std::chrono::system_clock::now ()));
    auto submitted = co_await await_result (node->submit_application_actor_entry_spot_join (
      created.value (), node_rid_t::from_string (target.rid.to_string ()),
      zlink::message_t::from (creation_payload), std::min (timeout, remaining), join_operation,
      [joining] (result_t<zlink::framework::detail::actor_join_reply_t> reply) {
          joining->complete (std::move (reply));
      }));
    if (!submitted || !submitted.value ()) {
        const auto failure = submitted ? submitted.value ().exception () : submitted.exception ();
        const auto interrupted =
          mesh_node_host_service_detail::creation_interruption (operation_deadline, failure);
        const bool confirmed =
          co_await abort_reservation_without_terminal (ops, tracked, reserve_key, fence);
        node->settle_application_actor_creation (created.value (), false);
        if (!confirmed && !owns_live ())
            co_return detail::result_access_t::failure<actor_create_result_t> (
              target_outcome_unconfirmed_exception_t ());
        if (interrupted)
            co_return cancel (*interrupted);
        if (!submitted)
            co_return detail::propagate_failure<actor_create_result_t> (
              submitted, "Initial Entry membership submission failed");
        co_return detail::propagate_failure<actor_create_result_t> (
          submitted.value (), "Initial Entry membership was not submitted");
    }

    authority_snapshot_t creating_snapshot;
    creating_snapshot.store_version = fence.expected_store_version;
    creating_snapshot.object_generation = fence.object_generation;
    creating_snapshot.authority_owner_generation = fence.authority_owner_generation;
    creating_snapshot.owner = fence.target.owner;
    creating_snapshot.allocation.object_kind = placement_object_kind_t::actor;
    creating_snapshot.allocation.state = placement_allocation_state_t::reserved;
    creating_snapshot.allocation.stable_type = stable_type;
    creating_snapshot.allocation.target = fence.target;
    creating_snapshot.allocation.capacity_bundle = fence.capacity_bundle;
    creating_snapshot.pending_creation = pending_object_creation_t{fence.reservation_id};

    auto creation = complete_local_actor_creation (
      joining->task (), target, created.value (), std::move (actor_id), std::move (stable_type),
      reserve_key, fence, std::move (creating_snapshot), operation, operation_deadline,
      std::move (tracked));
    auto published = std::make_shared<task_completion_source_t<actor_create_result_t>> ();
    auto terminal = published->task ();
    detail::observe_task_completion (
      creation, [node, actor = created.value (), published,
                 activation_admission = std::move (activation_admission)] (
                  const result_t<actor_create_result_t> &result) mutable {
          activation_admission.reset ();
          const bool ready =
            result && !std::holds_alternative<actor_create_rejected_t> (result.value ());
          if (!ready)
              node->settle_application_actor_creation (actor, false);
          published->complete (result);
          if (ready)
              node->settle_application_actor_creation (actor, true);
      });
    co_return co_await terminal;
}

} // namespace zlink::framework::runtime

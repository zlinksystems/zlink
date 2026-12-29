/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"
#include "service-wire-v1.pb.h"

#include "runtime/execution/task_result.hpp"
#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/timers/async_delay.hpp"
#include "runtime/spots/activation_admission.hpp"


#include <chrono>
#include <functional>
#include <set>
#include <string_view>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime
{

using mesh_node_host_service_detail::creation_failed_envelope;

task_t<actor_create_result_t> mesh_node_host_service_t::create_reserved_local_actor (
  std::vector<std::shared_ptr<detail::mesh_node_runtime_t>>::iterator target_runtime,
  const mesh_node_descriptor_t &target,
  actor_id_t &actor_id,
  std::string &stable_type,
  const pending_object_creation_t &pending,
  std::chrono::steady_clock::time_point deadline,
  const object_creation_key_t &reserve_key,
  const object_reservation_fence_t &fence,
  const creation_operation_identity_t &operation,
  std::chrono::system_clock::time_point operation_deadline,
  object_creation_t attempt)
{
    const auto abort = [&] { return attempt.release (_location_store, reserve_key, fence); };
    const auto cancel = [] (framework_error_kind_t kind) {
        return result_t<actor_create_result_t>::failure (kind, "Actor creation was interrupted");
    };
    if (const auto interrupted =
          mesh_node_host_service_detail::creation_interruption (attempt, operation_deadline)) {
        (void) co_await await_result (abort ());
        co_return cancel (*interrupted);
    }
    const auto reading = co_await await_result (_location_store->read_creation_request (pending));
    if (const auto interrupted = mesh_node_host_service_detail::creation_interruption (
          attempt, operation_deadline, reading.exception ())) {
        (void) co_await await_result (abort ());
        co_return cancel (*interrupted);
    }
    if (!reading) {
        (void) co_await await_result (abort ());
        co_return detail::propagate_failure<actor_create_result_t> (
          reading, "Actor creation request could not be read");
    }
    const auto &stored = reading.value ();
    const auto request =
      stored ? mesh_node_host_service_detail::decode_creation_intent (*stored) : std::nullopt;
    const auto failed = [&] {
        const creation_terminal_publication_t publication{
          operation, creation_failed_envelope (reserve_key.kind), operation_deadline};
        return _location_store->complete_creation (
          {reserve_key, fence, object_creation_failed_t{publication}});
    };
    if (!request) {
        const auto published = co_await await_result (failed ());
        if (const auto interrupted = mesh_node_host_service_detail::creation_interruption (
              attempt, operation_deadline, published.exception ());
            !published && interrupted) {
            (void) co_await await_result (abort ());
            co_return cancel (*interrupted);
        }
        co_return result_t<actor_create_result_t>::failure (
          framework_error_kind_t::internal_failure, "Actor creation request failed validation");
    }

    const auto node = *target_runtime;
    auto admission = co_await node->admit_local_object_creation (
      "actor:" + std::string (actor_id.value ()), fence.object_generation, deadline);
    if (!admission) {
        (void) co_await await_result (abort ());
        co_return detail::propagate_failure<actor_create_result_t> (
          admission, "Actor creation could not wait for local cleanup");
    }
    const bool owns_creation = admission.value ().owns;
    if (admission.value ().waited) {
        const auto current = co_await await_result (
          _location_store->read_authority (actor_authority_key (actor_id.value ())));
        const auto *snapshot =
          current ? std::get_if<authority_snapshot_t> (&current.value ()) : nullptr;
        if (!snapshot || snapshot->allocation.object_kind != placement_object_kind_t::actor
            || snapshot->allocation.state != placement_allocation_state_t::reserved
            || snapshot->object_generation != fence.object_generation
            || snapshot->authority_owner_generation != fence.authority_owner_generation
            || snapshot->store_version != fence.expected_store_version
            || !snapshot->pending_creation
            || snapshot->pending_creation->reservation_id != fence.reservation_id) {
            if (owns_creation)
                node->complete_local_actor_creation (std::string (actor_id.value ()),
                                                     fence.object_generation);
            (void) co_await await_result (abort ());
            co_return result_t<actor_create_result_t>::failure (
              framework_error_kind_t::unavailable,
              "Actor reservation changed while local retirement was pending");
        }
    }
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
          mesh_node_host_service_detail::creation_interruption (attempt, operation_deadline)) {
        (void) co_await await_result (abort ());
        co_return cancel (*interrupted);
    }
    if (admission_error) {
        if (owns_creation)
            node->complete_local_actor_creation (std::string (actor_id.value ()),
                                                 fence.object_generation);
        (void) co_await await_result (abort ());
        co_return detail::result_access_t::failure<actor_create_result_t> (*admission_error);
    }
    const auto created = co_await await_result (node->create_application_actor_async (
      stable_type, std::string (actor_id.value ()), fence.object_generation,
      fence.authority_owner_generation));
    if (const auto interrupted = mesh_node_host_service_detail::creation_interruption (
          attempt, operation_deadline, created.exception ())) {
        (void) co_await await_result (abort ());
        if (created)
            node->settle_application_actor_creation (created.value (), false);
        if (owns_creation)
            node->complete_local_actor_creation (std::string (actor_id.value ()),
                                                 created ? created.value ().object_generation ()
                                                         : fence.object_generation);
        co_return cancel (*interrupted);
    }
    if (!created) {
        if (owns_creation)
            node->complete_local_actor_creation (std::string (actor_id.value ()),
                                                 fence.object_generation);
        (void) co_await await_result (abort ());
        co_return detail::propagate_failure<actor_create_result_t> (
          created, "Actor runtime could not prepare the reservation");
    }
    // Initial Entry membership belongs to creation, without an Actor
    // Join completion callback (membership §2).
    auto joining =
      std::make_shared<task_completion_source_t<zlink::framework::detail::actor_join_reply_t>> ();
    host::pending_operation_t join_operation;
    auto submitted = co_await await_result (node->submit_application_actor_entry_spot_join (
      created.value (), node_rid_t::from_string (target.rid.to_string ()),
      zlink::message_t::from (request->body), deadline, join_operation,
      [joining] (result_t<zlink::framework::detail::actor_join_reply_t> reply) {
          joining->complete (std::move (reply));
      },
      request->content_type));
    if (!submitted || !submitted.value ()) {
        const auto failure = submitted ? submitted.value ().exception () : submitted.exception ();
        const auto interrupted = mesh_node_host_service_detail::creation_interruption (
          attempt, operation_deadline, failure);
        (void) co_await await_result (abort ());
        node->settle_application_actor_creation (created.value (), false);
        if (owns_creation)
            node->complete_local_actor_creation (std::string (actor_id.value ()),
                                                 created.value ().object_generation ());
        if (interrupted)
            co_return cancel (*interrupted);
        if (!submitted)
            co_return detail::propagate_failure<actor_create_result_t> (
              submitted, "Initial Entry membership submission failed");
        co_return detail::propagate_failure<actor_create_result_t> (
          submitted.value (), "Initial Entry membership was not submitted");
    }
    auto creation = complete_local_actor_creation (
      joining->task (), target, created.value (), std::move (actor_id), std::move (stable_type),
      reserve_key, fence, operation, operation_deadline, attempt);
    auto published = std::make_shared<task_completion_source_t<actor_create_result_t>> ();
    auto terminal = published->task ();
    detail::observe_task_completion (
      creation, [node, attempt, actor = created.value (), published, joining,
                 activation_admission = std::move (activation_admission),
                 owns_creation] (const result_t<actor_create_result_t> &result) mutable {
          // complete_creation has published the Ready/Created terminal.
          // Publish the creation completion before opening Actor ingress.
          activation_admission.reset ();
          const bool ready = result
                             && !std::holds_alternative<actor_create_rejected_t> (result.value ())
                             && !attempt.discarded ();
          if (!ready) {
              auto terminal_join = joining->task ();
              detail::observe_task_completion (terminal_join, [node, actor,
                                                               owns_creation] (const auto &) {
                  node->settle_application_actor_creation (actor, false);
                  if (owns_creation)
                      node->complete_local_actor_creation (std::string (actor.actor_id ().value ()),
                                                           actor.object_generation ());
              });
          }
          published->complete (result);
          if (ready) {
              node->settle_application_actor_creation (actor, true);
              if (owns_creation)
                  node->complete_local_actor_creation (std::string (actor.actor_id ().value ()),
                                                       actor.object_generation ());
          }
      });
    co_return co_await terminal;
}

} // namespace zlink::framework::runtime

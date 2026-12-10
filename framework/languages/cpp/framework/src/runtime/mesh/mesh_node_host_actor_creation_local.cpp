/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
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

using mesh_node_host_service_detail::actor_terminal_envelope;

namespace
{
namespace terminal_codec = zlink::framework::runtime::protocol::generated::detail;
} // namespace

task_t<actor_create_result_t> mesh_node_host_service_t::create_reserved_local_actor (
  std::vector<std::shared_ptr<detail::mesh_node_runtime_t>>::iterator target_runtime,
  const mesh_node_descriptor_t &target,
  actor_id_t &actor_id,
  std::string &stable_type,
  const pending_object_creation_t &pending,
  std::chrono::milliseconds timeout,
  const object_creation_key_t &reserve_key,
  const object_reservation_fence_t &fence,
  const creation_operation_identity_t &operation,
  std::chrono::system_clock::time_point operation_deadline)
{
    const auto stored = co_await _location_store->read_creation_request (pending);
    const auto request =
      stored ? mesh_node_host_service_detail::decode_actor_creation_intent (*stored) : std::nullopt;
    // MeshNode §5.1: the target MeshNode holds one activation admission for this Actor
    // creation until Ready, rejection or failure.
    std::shared_ptr<void> activation_admission;
    std::optional<result_t<actor_ref_t>> factory_result;
    if (!request)
        factory_result.emplace (result_t<actor_ref_t>::failure (
          framework_error_kind_t::internal_failure, "Actor creation request failed validation"));
    try {
        if (request)
            activation_admission = (*target_runtime)
                                     ->activation_admission ()
                                     .enter_scoped (detail::activation_admission_t::actor_key (
                                       std::string (actor_id.value ())));
    }
    catch (const framework_exception_t &error) {
        factory_result.emplace (detail::result_access_t::failure<actor_ref_t> (error));
    }
    if (!factory_result)
        factory_result.emplace (co_await await_result (
          (*target_runtime)
            ->create_application_actor_async (stable_type, std::string (actor_id.value ()),
                                              fence.object_generation,
                                              fence.authority_owner_generation)));
    const auto created = std::move (*factory_result);
    if (!created) {
        const auto failed_envelope =
          actor_terminal_envelope (terminal_codec::request_terminal_result_t::internalError,
                                   terminal_codec::framework_error_code_t::actorCreateFailed,
                                   std::nullopt, std::nullopt, std::nullopt);
        const creation_terminal_publication_t failed_publication{operation, failed_envelope,
                                                                 operation_deadline};
        (void) co_await await_result (_location_store->complete_creation (
          {reserve_key, fence, object_creation_failed_t{failed_publication}}));
        co_return detail::propagate_failure<actor_create_result_t> (created,
                                                                    "Actor factory failed");
    }
    // Initial Entry membership belongs to creation, without an Actor
    // Join completion callback (membership §2).
    const auto node = *target_runtime;
    auto joining =
      std::make_shared<task_completion_source_t<zlink::framework::detail::actor_join_reply_t>> ();
    auto join_operation = std::make_shared<host::pending_operation_t> ();
    auto submitted = node->submit_application_actor_entry_spot_join (
      created.value (), node_rid_t::from_string (target.rid.to_string ()),
      zlink::message_t::from (*request), timeout, *join_operation,
      [joining] (result_t<zlink::framework::detail::actor_join_reply_t> reply) mutable {
          joining->complete (std::move (reply));
      });
    detail::observe_task_completion (
      submitted, [node, join_operation, joining] (const result_t<result_t<void>> &submitted) {
          if (!submitted)
              joining->complete (detail::propagate_failure<detail::actor_join_reply_t> (
                submitted, "Initial Entry membership submission failed"));
          else if (!submitted.value ())
              joining->complete (detail::propagate_failure<detail::actor_join_reply_t> (
                submitted.value (), "Initial Entry membership was not submitted"));
      });
    auto creation = complete_local_actor_creation (
      joining->task (), target, created.value (), std::move (actor_id), std::move (stable_type),
      reserve_key, fence, operation, operation_deadline);
    auto published = std::make_shared<task_completion_source_t<actor_create_result_t>> ();
    auto terminal = published->task ();
    detail::observe_task_completion (
      creation, [node, actor = created.value (), published,
                 activation_admission = std::move (activation_admission)] (
                  const result_t<actor_create_result_t> &result) mutable {
          // complete_creation has published the Ready/Created terminal.
          // Publish the creation completion before opening Actor ingress.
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

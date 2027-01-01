/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/placement_refusal.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"
#include "service-wire-v1.pb.h"

#include "runtime/execution/task_result.hpp"
#include "runtime/dispatch/owned_task.hpp"
#include "runtime/host/host_relocation_test_probe.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"

#include <chrono>
#include <functional>
#include <utility>

namespace zlink::framework::runtime
{

using mesh_node_host_service_detail::actor_result_from_terminal;
using mesh_node_host_service_detail::actor_terminal_envelope;
using mesh_node_host_service_detail::complete_actor_creation;
using mesh_node_host_service_detail::creation_failed_envelope;
using mesh_node_host_service_detail::make_target_reservation_ops;
using mesh_node_host_service_detail::prepare_creation_terminal_envelope;
using mesh_node_host_service_detail::prepared_creation_terminal_t;
using mesh_node_host_service_detail::target_actor_authority_payload;

namespace
{

target_reserve_result_t adapt_reserve_result (object_reserve_result_t result)
{
    return std::visit (
      [] (auto &&value) -> target_reserve_result_t {
          using value_t = std::decay_t<decltype (value)>;
          if constexpr (std::is_same_v<value_t, object_already_completed_t>)
              return target_reserve_already_completed_t{std::move (value.terminal)};
          else
              return target_reserve_result_t{std::forward<decltype (value)> (value)};
      },
      std::move (result));
}

} // namespace

namespace mesh_node_host_service_detail
{
std::optional<std::vector<std::uint8_t>>
extract_creation_payload_frame (const std::vector<zlink::message_t> &parts)
{
    if (parts.size () < 2)
        return std::nullopt;
    const auto bytes = protocol::message_bytes (parts[1]);
    if (bytes.size () > protocol::kMaxCreationRequestPayloadBytes)
        return std::nullopt;
    return std::vector<std::uint8_t> (bytes.begin (), bytes.end ());
}

target_reservation_ops_t
make_target_reservation_ops (std::shared_ptr<location_repository_t> store,
                             std::function<bool ()> owns_live,
                             on_owner_lease_ended_fn on_owner_lease_ended,
                             cleanup_discarded_reservation_fn cleanup_reservation)
{
    target_reservation_ops_t ops;
    ops.reserve = [store] (const object_reserve_request_t &request,
                           const std::string &reservation_id) -> task_t<target_reserve_result_t> {
        auto copy = request;
        copy.attempt = std::make_shared<object_reservation_attempt_t> (
          object_reservation_attempt_t{reservation_id, false});
        const auto reserved = co_await await_result (store->reserve (copy));
        if (!reserved) {
            if (!copy.attempt->unanswered)
                throw target_definite_reserve_failure_exception_t (reserved.exception ());
            std::rethrow_exception (reserved.exception ());
        }
        co_return adapt_reserve_result (reserved.value ());
    };
    ops.abort = [store] (const object_abort_request_t &request) { return store->abort (request); };
    ops.read_authority = [store] (const authority_key_t &key) {
        return store->read_authority (key);
    };
    ops.read_creation_terminal = [store] (const creation_operation_identity_t &operation) {
        return store->read_creation_terminal (operation);
    };
    ops.owns_live = std::move (owns_live);
    ops.on_owner_lease_ended = std::move (on_owner_lease_ended);
    ops.cleanup_discarded_reservation = std::move (cleanup_reservation);
    return ops;
}

task_t<std::optional<pending_object_creation_t>>
read_actor_creation_reservation (location_repository_t &store,
                                 const protocol::actor_create_header_t &request)
{
    const auto read = co_await store.read_authority (actor_authority_key (request.actor_id));
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
    if (!snapshot || snapshot->allocation.object_kind != placement_object_kind_t::actor
        || snapshot->allocation.state != placement_allocation_state_t::reserved
        || snapshot->allocation.stable_type != request.stable_type
        || snapshot->allocation.target.node_lifecycle_generation != request.target_node_generation
        || !snapshot->pending_creation)
        co_return std::nullopt;
    const auto target_rid = zlink::routing_id_t::from (request.target_node_routing_id);
    if (snapshot->allocation.target.node_rid.value () != target_rid.to_string ())
        co_return std::nullopt;
    co_return snapshot->pending_creation;
}

std::optional<framework_error_kind_t>
creation_interruption (std::chrono::system_clock::time_point deadline, std::exception_ptr failure)
{
    if (std::chrono::system_clock::now () >= deadline)
        return framework_error_kind_t::deadline_exceeded;
    if (!failure)
        return std::nullopt;
    try {
        std::rethrow_exception (failure);
    }
    catch (const framework_exception_t &error) {
        if (error.kind () == framework_error_kind_t::deadline_exceeded)
            return framework_error_kind_t::deadline_exceeded;
        if (error.kind () == framework_error_kind_t::shutting_down)
            return framework_error_kind_t::shutting_down;
    }
    catch (const std::exception &error) {
        if (detail::is_cancellation_exception (error))
            return framework_error_kind_t::shutting_down;
    }
    catch (...) {
        // An application exception of another type is handled by creation completion.
    }
    return std::nullopt;
}

std::optional<framework_error_kind_t>
creation_interruption (const object_creation_t &attempt,
                       std::chrono::system_clock::time_point deadline,
                       std::exception_ptr failure)
{
    if (attempt.discarded ())
        return framework_error_kind_t::unavailable;
    return creation_interruption (deadline, std::move (failure));
}

task_t<object_complete_creation_result_t>
complete_actor_creation (std::shared_ptr<host::public_host_runtime_t> node,
                         std::shared_ptr<location_repository_t> store,
                         object_creation_t attempt,
                         object_complete_creation_request_t request,
                         std::string stable_type)
{
    const auto fence = request.fence;
    const auto key = request.key;
    std::function<task_t<void> (std::optional<authority_snapshot_t>)> confirm;
    if (node && std::holds_alternative<object_creation_completed_t> (request.completion))
        confirm = co_await node->prepare_store_ready (
          {stateful::object_kind_t::actor, key.global_id, fence.object_generation,
           fence.authority_owner_generation, fence.target.mesh_name,
           std::string (fence.target.node_rid.value ())});
    if (attempt.discarded ())
        throw detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                                       "Actor creation was discarded");
    const auto shutdown_stop = node ? node->relocation_stop_token () : std::stop_token{};
    auto result = co_await store->complete_creation (std::move (request), shutdown_stop);
    bool ready = false;
    if (const auto *completed = std::get_if<object_creation_completed_result_t> (&result))
        ready = completed->ready.has_value ();
    else if (const auto *already =
               std::get_if<object_creation_already_completed_result_t> (&result)) {
        const auto terminal = actor_result_from_terminal (
          already->terminal, fence.target.node_rid, fence.target.mesh_name, stable_type,
          [] (zlink::message_t) { return message_t{}; });
        const auto *created = std::get_if<actor_create_created_t> (&terminal);
        ready = created && created->actor.object_generation () == fence.object_generation
                && already->ready.has_value ();
    }
    if (ready && confirm)
        co_await confirm (std::get_if<object_creation_completed_result_t> (&result)
                            ? std::get<object_creation_completed_result_t> (result).ready
                            : std::get<object_creation_already_completed_result_t> (result).ready);
    co_return result;
}

std::vector<std::byte> target_actor_authority_payload (actor_authority_state_t state,
                                                       const std::string &stable_type,
                                                       const actor_id_t &actor_id,
                                                       const mesh_node_descriptor_t &target)
{
    return encode_actor_authority_payload (actor_authority_payload_t{
      .state = state,
      .stable_type = stable_type,
      .actor_id = std::string (actor_id.value ()),
      .current_spot_id = target.entry_spot_id.value_or (target.rid.to_string ()),
      .current_spot_generation = target.lifecycle_generation,
      .current_spot_kind = actor_authority_spot_kind_t::entry,
      .owner_id = target.owner_id,
      .owner_lease_generation = static_cast<std::uint64_t> (target.lease_generation),
      .mesh_name = target.mesh_name,
      .node_rid = actor_authority_node_rid (target.rid),
      .node_generation = target.lifecycle_generation});
}
} // namespace mesh_node_host_service_detail

task_t<std::optional<actor_create_result_t>>
mesh_node_host_service_t::complete_remote_actor_creation (
  std::shared_ptr<host::public_host_runtime_t> source,
  host::node_status_t source_status,
  mesh_node_descriptor_t target,
  std::chrono::steady_clock::time_point deadline,
  std::chrono::system_clock::time_point operation_deadline,
  actor_id_t actor_id,
  std::string stable_type,
  std::vector<std::uint8_t> creation_payload,
  std::string content_type,
  creation_operation_identity_t operation,
  std::stop_token cancellation,
  bool &stale_authority_retry)
{
    stale_authority_retry = false;
    using remote_result_t = result_t<std::optional<actor_create_result_t>>;
    if (!source || source->status ().state != host::node_status_t::state_t::serving)
        co_return remote_result_t::failure (framework_error_kind_t::shutting_down,
                                            "Actor creation source is stopping");
    protocol::actor_create_header_t command;
    command.operation = {operation.operation_id.high, operation.operation_id.low};
    command.source_node_routing_id = source_status.routing_id ().to_bytes ();
    command.source_node_generation = source_status.lifecycle_generation ();
    command.actor_id = std::string (actor_id.value ());
    command.stable_type = stable_type;
    command.deadline_unix_ms = static_cast<std::uint64_t> (
      std::chrono::duration_cast<std::chrono::milliseconds> (operation_deadline.time_since_epoch ())
        .count ());
    command.target_node_routing_id = target.rid.to_bytes ();
    command.target_node_generation = target.lifecycle_generation;
    command.payload_descriptor = {std::string (protocol::kCreationRequestPacketName),
                                  std::move (content_type)};
    const auto now = std::chrono::steady_clock::now ();
    if (now >= deadline)
        co_return remote_result_t::failure (framework_error_kind_t::deadline_exceeded,
                                            "Actor creation timed out");
    const auto remaining = deadline - now;
    struct remote_actor_create_completion_t
    {
        foundation::operation_terminal_t terminal =
          foundation::operation_terminal_t::transport_failed;
        protocol::actor_create_reply_t reply;
        std::optional<protocol::application_payload_t> application_reply;
    };
    auto remote = std::make_shared<task_completion_source_t<remote_actor_create_completion_t>> ();
    std::optional<result_t<actor_create_result_t>> incomplete_result;
    try {
        const auto accepted = co_await source->create_actor_remote (
          target.rid, std::move (command), std::move (creation_payload),
          std::chrono::ceil<std::chrono::milliseconds> (remaining),
          [remote] (foundation::operation_terminal_t terminal, protocol::actor_create_reply_t reply,
                    std::optional<protocol::application_payload_t> application_reply) mutable {
              remote->complete (result_t<remote_actor_create_completion_t>::success (
                {terminal, std::move (reply), std::move (application_reply)}));
          });
        if (!accepted) {
            // Request was not submitted to transport: safe to try another candidate (§7).
            co_return remote_result_t::success (std::nullopt);
        }
        const auto completed_remote = co_await remote->task ();
        // creation_terminal maps route loss after submission to transport_failed.
        if (completed_remote.terminal == foundation::operation_terminal_t::route_unavailable)
            co_return remote_result_t::success (std::nullopt);
        if (completed_remote.terminal != foundation::operation_terminal_t::completed) {
            incomplete_result = result_t<actor_create_result_t>::failure (
              user_spot_terminal::map_user_spot_operation_failure (completed_remote.terminal, {},
                                                                   true),
              "Remote Actor creation transport did not complete");
        } else if (completed_remote.reply.header.terminal_result
                     != protocol::pb::REQUEST_TERMINAL_RESULT_OK
                   && placement_refusal (completed_remote.reply.header.failure_code)
                        == placement_refusal_t::exclude_run) {
            // Target confirmed no reservation was stored: exclude host run and try next candidate.
            co_return remote_result_t::success (std::nullopt);
        } else if (completed_remote.reply.header.terminal_result
                     != protocol::pb::REQUEST_TERMINAL_RESULT_OK
                   && placement_refusal (completed_remote.reply.header.failure_code)
                        == placement_refusal_t::refresh_authority) {
            // Authority changed: re-read authority without excluding candidate (§7).
            stale_authority_retry = true;
            co_return remote_result_t::success (std::nullopt);
        } else if (completed_remote.reply.header.terminal_result
                   != protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
            if (completed_remote.reply.header.failure_code
                == protocol::pb::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED)
                co_return remote_result_t::failure (framework_error_kind_t::internal_failure,
                                                    "Remote Actor creation failed");
            incomplete_result = result_t<actor_create_result_t>::failure (
              messaging::request_failure_mapper_t{}
                .reply_header_exception (completed_remote.reply.header.terminal_result,
                                         completed_remote.reply.header.failure_code,
                                         "Remote Actor creation")
                .kind (),
              "Remote Actor creation target rejected the operation");
        } else if (completed_remote.reply.result == protocol::actor_create_result_t::rejected) {
            std::optional<message_t> rejected_reply;
            if (completed_remote.application_reply)
                rejected_reply = message_t::from_raw (
                  protocol::encode_service_payload_frame (*completed_remote.application_reply),
                  _serializers);
            co_return remote_result_t::success (
              actor_create_rejected_t{std::move (rejected_reply)});
        } else if (completed_remote.reply.result == protocol::actor_create_result_t::existing) {
            if (completed_remote.reply.actor_id == actor_id.value ()
                && completed_remote.reply.node_routing_id == target.rid.to_bytes ()) {
                co_return remote_result_t::success (
                  actor_create_existing_t{::zlink::framework::detail::actor_ref_access_t::make (
                    node_rid_t::from_string (target.rid.to_string ()), stable_type,
                    completed_remote.reply.actor_id, completed_remote.reply.object_generation,
                    target.mesh_name)});
            }
            incomplete_result = result_t<actor_create_result_t>::failure (
              framework_error_kind_t::protocol_error,
              "Remote Actor creation returned a malformed existing reply");
        } else if (completed_remote.reply.result != protocol::actor_create_result_t::created
                   || completed_remote.reply.actor_id != actor_id.value ()
                   || completed_remote.reply.node_routing_id != target.rid.to_bytes ()
                   || completed_remote.reply.object_generation == 0) {
            incomplete_result = result_t<actor_create_result_t>::failure (
              framework_error_kind_t::protocol_error,
              "Remote Actor creation returned a malformed reply");
        } else {
            const auto created = ::zlink::framework::detail::actor_ref_access_t::make (
              node_rid_t::from_string (target.rid.to_string ()), stable_type,
              completed_remote.reply.actor_id, completed_remote.reply.object_generation,
              target.mesh_name);
            std::optional<message_t> reply;
            if (completed_remote.application_reply)
                reply = message_t::from_raw (
                  protocol::encode_service_payload_frame (*completed_remote.application_reply),
                  _serializers);
            co_return remote_result_t::success (actor_create_created_t{created, std::move (reply)});
        }
    }
    catch (const framework_exception_t &) {
        incomplete_result =
          detail::result_access_t::failure<actor_create_result_t> (std::current_exception ());
    }
    catch (const std::exception &error) {
        incomplete_result = result_t<actor_create_result_t>::failure (
          framework_error_kind_t::internal_failure, error.what ());
    }

    // Location Runtime §7: single stored-result read after lost answer, bounded by
    // min(renew_timeout, caller_remaining) with separate caller deadline timer.
    const auto renew_timeout = _location_runtime
                                 ? _location_runtime->options ().owner_lease_renew_timeout
                                 : default_stored_terminal_renew_timeout;
    const auto lookup = co_await read_stored_creation_terminal_once (
      {[store = _location_store] (const creation_operation_identity_t &op) {
           return store->read_creation_terminal (op);
       },
       operation, deadline, renew_timeout, cancellation});
    if (lookup.status == stored_terminal_status_t::data_lost)
        co_return remote_result_t::failure (framework_error_kind_t::data_lost,
                                            lookup.error_message);
    if (lookup.status == stored_terminal_status_t::deadline_exceeded)
        co_return remote_result_t::failure (framework_error_kind_t::deadline_exceeded,
                                            "Actor creation timed out");
    if (lookup.status == stored_terminal_status_t::cancelled)
        co_return remote_result_t::failure (framework_error_kind_t::shutting_down,
                                            "Actor creation was cancelled");
    if (lookup.status == stored_terminal_status_t::found && lookup.terminal)
        co_return remote_result_t::success (actor_result_from_terminal (
          *lookup.terminal, node_rid_t::from_string (target.rid.to_string ()), target.mesh_name,
          stable_type, [this] (zlink::message_t raw) {
              return message_t::from_raw (std::move (raw), _serializers);
          }));
    if (!incomplete_result)
        co_return remote_result_t::failure (
          framework_error_kind_t::internal_failure,
          "Remote Actor creation did not produce a completed result");
    co_return detail::propagate_failure<std::optional<actor_create_result_t>> (
      *incomplete_result, "Remote Actor creation failed");
}

task_t<actor_create_result_t> mesh_node_host_service_t::complete_local_actor_creation (
  task_t<zlink::framework::detail::actor_join_reply_t> joining,
  target_reservation_ops_t ops,
  std::shared_ptr<location_repository_t> store,
  std::shared_ptr<detail::mesh_node_runtime_t> node,
  std::shared_ptr<host::public_host_runtime_t> owner,
  std::shared_ptr<void> admission,
  serializer_registry_t *serializers,
  std::chrono::steady_clock::time_point deadline,
  mesh_node_descriptor_t target,
  actor_ref_t created,
  actor_id_t actor_id,
  std::string stable_type,
  object_creation_key_t reserve_key,
  object_reservation_fence_t fence,
  authority_snapshot_t creating_snapshot,
  creation_operation_identity_t operation,
  std::chrono::system_clock::time_point operation_deadline,
  unconfirmed_reservation_tracker_t::handle_t tracked,
  object_creation_t attempt)
{
    struct local_creation_t
    {
        std::shared_ptr<detail::mesh_node_runtime_t> node;
        actor_ref_t actor;
        std::shared_ptr<void> admission;
        bool ready = false;

        ~local_creation_t ()
        {
            admission.reset ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            if (ready && before_initial_entry_handoff)
                before_initial_entry_handoff (actor);
#endif
            node->settle_application_actor_creation (actor, ready);
        }
    } local{node, created, std::move (admission)};
    const auto &owns_live = ops.owns_live;
    const auto joined = co_await observe_until (std::move (joining), deadline, attempt.stop ());
    if (const auto interrupted = mesh_node_host_service_detail::creation_interruption (
          attempt, operation_deadline, joined.exception ())) {
        if (attempt.discarded ()) {
            co_await attempt.clean_up (reserve_key, fence);
            co_return result_t<actor_create_result_t>::failure (*interrupted,
                                                                "Actor creation was discarded");
        }
        const bool confirmed =
          co_await abort_reservation_without_terminal (ops, tracked, reserve_key, fence);
        if (!confirmed && !owns_live ())
            co_return detail::result_access_t::failure<actor_create_result_t> (
              std::make_exception_ptr (target_outcome_unconfirmed_exception_t ()));
        co_return result_t<actor_create_result_t>::failure (*interrupted,
                                                            "Actor creation was interrupted");
    }
    if (!joined && joined.error ()
        && detail::error_origin (*joined.error ()) == detail::error_origin_t::framework
        && detail::failure_origin (*joined.error ()) != detail::failure_origin_t::payload_encode) {
        const bool confirmed =
          co_await abort_reservation_without_terminal (ops, tracked, reserve_key, fence);
        if (!confirmed && !owns_live ())
            co_return detail::result_access_t::failure<actor_create_result_t> (
              std::make_exception_ptr (target_outcome_unconfirmed_exception_t ()));
        co_return detail::propagate_failure<actor_create_result_t> (
          joined, "Actor creation could not reach Entry Spot completion");
    }
    const bool accepted = joined && joined.value ().result_code == 0;
    std::optional<message_t> reply;
    std::optional<protocol::application_payload_t> terminal_reply;
    prepared_creation_terminal_t prepared_terminal;
    if (!joined)
        prepared_terminal = {creation_failed_envelope (reserve_key.kind), false, true};
    else
        try {
            if (joined.value ().has_reply || !joined.value ().reply.is_empty ()) {
                reply = message_t::from_raw (joined.value ().reply, serializers);
                terminal_reply = protocol::application_payload_t{
                  stable_type, "application/octet-stream", joined.value ().reply.to_bytes ()};
            }
            prepared_terminal = prepare_creation_terminal_envelope (
              reserve_key.kind, service::v1::REQUEST_TERMINAL_RESULT_OK, std::nullopt,
              accepted ? protocol::actor_create_result_t::created
                       : protocol::actor_create_result_t::rejected,
              created, terminal_reply);
        }
        catch (...) {
            prepared_terminal = {creation_failed_envelope (reserve_key.kind), false, true};
        }
    const bool failed = prepared_terminal.failed ();
    const creation_terminal_publication_t publication{
      operation, std::move (prepared_terminal.envelope), operation_deadline};
    const auto settled = co_await settle_target_creation (
      {ops, actor_authority_key (actor_id.value ()), creating_snapshot, fence.reservation_id,
       operation,
       [owner, store, attempt, reserve_key, fence, accepted, failed, stable_type, actor_id, target,
        publication] (const authority_snapshot_t &refreshed) -> task_t<bool> {
           auto current_fence = fence;
           current_fence.expected_store_version = refreshed.store_version;
           object_creation_completion_t completion;
           if (failed)
               completion = object_creation_failed_t{publication};
           else if (accepted)
               completion = object_creation_completed_t{
                 target_actor_authority_payload (actor_authority_state_t::ready, stable_type,
                                                 actor_id, target),
                 publication};
           else
               completion = object_creation_rejected_t{publication};
           return continue_task<bool> (
             complete_actor_creation (owner, store, attempt,
                                      {reserve_key, current_fence, std::move (completion)},
                                      stable_type),
             [requires_ready =
                accepted && !failed] (const object_complete_creation_result_t &result) {
                 const auto *done = std::get_if<object_creation_completed_result_t> (&result);
                 const bool applied = done
                                      && (!requires_ready
                                          || (done->ready
                                              && done->ready->allocation.state
                                                   == placement_allocation_state_t::active));
                 return task_t<bool> (result_t<bool>::success (applied));
             });
       }});
    if (settled.outcome == settle_outcome_t::lease_ended || attempt.discarded ()) {
        co_await attempt.clean_up (reserve_key, fence);
        if (settled.outcome != settle_outcome_t::reservation_ended)
            co_return detail::result_access_t::failure<actor_create_result_t> (
              std::make_exception_ptr (target_outcome_unconfirmed_exception_t ()));
        co_return result_t<actor_create_result_t>::failure (framework_error_kind_t::unavailable,
                                                            "Actor creation was discarded");
    }
    if (settled.outcome == settle_outcome_t::terminal_found && settled.terminal) {
        tracked.mark_creation_finished ();
        auto result = actor_result_from_terminal (
          *settled.terminal, node_rid_t::from_string (target.rid.to_string ()), target.mesh_name,
          stable_type, [serializers] (zlink::message_t raw) {
              return message_t::from_raw (std::move (raw), serializers);
          });
        if (accepted && !failed
            && matches_own_created_terminal (settled, operation, publication.terminal_envelope,
                                             reserve_key.kind, fence)) {
            auto confirm = co_await owner->prepare_store_ready (
              {stateful::object_kind_t::actor, reserve_key.global_id, fence.object_generation,
               fence.authority_owner_generation, fence.target.mesh_name,
               std::string (fence.target.node_rid.value ())});
            if (confirm)
                co_await confirm (settled.ready_snapshot ());
            if (attempt.discarded ()) {
                co_await attempt.clean_up (reserve_key, fence);
                co_return detail::result_access_t::failure<actor_create_result_t> (
                  std::make_exception_ptr (target_outcome_unconfirmed_exception_t ()));
            }
            local.ready = true;
        }
        co_return result_t<actor_create_result_t>::success (std::move (result));
    }
    if (settled.outcome != settle_outcome_t::applied) {
        tracked.finish_processing ();
        co_return detail::result_access_t::failure<actor_create_result_t> (
          messaging::request_failure_mapper_t{}.reply_header_exception (
            service::v1::REQUEST_TERMINAL_RESULT_CONFLICT,
            service::v1::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE, "Actor creation"));
    }
    tracked.mark_creation_finished ();
    if (!joined
        && (!joined.error ()
            || detail::failure_origin (*joined.error ())
                 != detail::failure_origin_t::payload_encode))
        co_return detail::propagate_failure<actor_create_result_t> (
          joined, "Actor creation callback failed");
    if (failed)
        co_return result_t<actor_create_result_t>::failure (
          framework_error_kind_t::internal_failure,
          prepared_terminal.oversized ? "Actor creation terminal result exceeds 1 MiB limit"
                                      : "Actor creation callback or reply encoding failed");
    local.ready = accepted;
    if (accepted)
        co_return result_t<actor_create_result_t>::success (
          actor_create_created_t{created, std::move (reply)});
    co_return result_t<actor_create_result_t>::success (actor_create_rejected_t{std::move (reply)});
}

} // namespace zlink::framework::runtime

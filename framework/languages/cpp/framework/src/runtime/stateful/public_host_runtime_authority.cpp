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
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/pending_creation_projection.hpp"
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
#include <service_wire_constants.hpp>
#include <service_wire_pilot_codec.hpp>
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
} // namespace

std::vector<std::byte> ready_user_spot_authority_payload (const stateful::object_ref_t &object,
                                                          const std::string &stable_type,
                                                          const object_creation_target_t &target)
{
    // The authority payload is framework-owned. Application creation bytes
    // remain in the reservation projection and are never published as Ready.
    if (target.owner.lease_generation <= 0)
        throw std::invalid_argument ("user Spot authority owner lease is invalid");
    return encode_user_spot_authority_payload (
      {.state = user_spot_authority_state_t::ready,
       .stable_type = stable_type,
       .spot_id = object.key,
       .owner_id = target.owner.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (target.owner.lease_generation),
       .mesh_name = target.mesh_name,
       .node_rid = target.node_rid,
       .node_generation = target.node_lifecycle_generation});
}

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


// The retained activation carries the Instance Spot v1 envelope, so the message
// name and flow fields for diagnostics come from its header (#4546).
struct activation_application_identity_t
{
    std::string packet_name;
    std::optional<std::string> flow_id;
    std::optional<flow_origin_t> flow_origin;
};

activation_application_identity_t
activation_application_identity (const protocol::instance_activation_recovery_t &command)
{
    const auto decoded = messaging::decode_instance_spot_application (
      command.application_payload,
      command.activation.request ? messaging::message_kind_t::request
                                 : messaging::message_kind_t::command,
      true);
    if (!decoded)
        return {command.application_payload.packet_name (), command.application_payload.flow_id,
                command.application_payload.flow_origin};
    const auto &header = decoded.value ().header;
    return {std::string (header.message_name),
            header.flow_id ? std::make_optional (std::string (*header.flow_id)) : std::nullopt,
            header.flow_origin};
}

} // namespace

bool bound_session_bind_actor_matches (const protocol::actor_route_fence_t &requested,
                                       const std::optional<stateful::object_ref_t> &local_actor,
                                       const zlink::routing_id_t &local_routing_id,
                                       std::uint64_t local_node_generation) noexcept
{
    return local_actor && local_actor->key == requested.actor_id
           && local_actor->object_generation == requested.object_generation
           && local_actor->authority_owner_generation == requested.authority_owner_generation
           && local_actor->node_id == local_routing_id.to_string ()
           && requested.target_node_routing_id == local_routing_id.to_bytes ()
           && requested.target_node_generation == local_node_generation;
}

bound_session_bind_admission_t
classify_bound_session_bind_admission (bool local_actor_matches) noexcept
{
    return local_actor_matches ? bound_session_bind_admission_t::ready
                               : bound_session_bind_admission_t::actor_not_ready;
}

std::uint64_t spot_status_t::lifecycle_generation () const noexcept
{
    return generation;
}

spot_handle_t::spot_handle_t (std::shared_ptr<public_host_runtime_t> host,
                              stateful::object_ref_t object) :
    _host (std::move (host)), _object (std::move (object))
{
}

spot_status_t spot_handle_t::status () const
{
    return {_object.object_generation};
}

const std::string &spot_handle_t::spot_id () const noexcept
{
    return _object.key;
}

void spot_handle_t::set_subscription (const std::string &channel_name, const std::string &topic)
{
    if (!_host) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "logical multicast subscriber is not connected");
    }
    const auto descriptor = _host->transport ().topology ().local_descriptor ();
    if (!mesh::find_service_channel (descriptor, channel_name)) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "SPOT does not participate in subscription channel: "
                                       + channel_name);
    }
    if (_host->_objects.set_subscription (_object, channel_name, topic)
        != stateful::stateful_error_t::none)
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "logical multicast subscriber is no longer registered");
}

void spot_handle_t::unset_subscription (const std::string &channel_name, const std::string &topic)
{
    if (!_host)
        return;
    _host->_objects.unset_subscription (_object, channel_name, topic);
}

bool spot_handle_t::close () noexcept
{
    if (!_host) {
        return false;
    }
    const auto [error, closed] = _host->objects ().close_spot (_object);
    return error == stateful::stateful_error_t::none && closed;
}

actor_handle_t::actor_handle_t (std::shared_ptr<public_host_runtime_t> host,
                                actor_ref_t actor,
                                stateful::object_ref_t object) :
    _host (std::move (host)), _actor (std::move (actor)), _object (std::move (object))
{
}

const actor_ref_t &actor_handle_t::ref () const noexcept
{
    return _actor;
}

void public_host_runtime_t::configure_location_execution (
  std::function<std::chrono::steady_clock::time_point ()> clock,
  std::function<task_t<runtime::serial_execution_queue_t::ready_confirmation_t> (
    stateful::object_ref_t)> observer,
  std::function<std::optional<location_owner_token_t> (const runtime::serial_execution_queue_t &)>
    bound_owner)
{
    if (!clock || !observer)
        throw std::invalid_argument (
          "Location execution observation requires a clock and an owner");
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started)
            throw std::logic_error ("Location execution must be configured before host start");
        _location_execution_clock = std::move (clock);
        _store_ready_observer = std::move (observer);
        _bound_execution_owner = std::move (bound_owner);
    });
}

task_t<std::function<task_t<void> (std::optional<authority_snapshot_t>)>>
public_host_runtime_t::prepare_store_ready (stateful::object_ref_t object)
{
    using confirmation_t = std::function<task_t<void> (std::optional<authority_snapshot_t>)>;
    if (!_store_ready_observer)
        co_return confirmation_t{};
    auto writer = co_await _store_ready_observer (object);
    if (!writer)
        co_return confirmation_t{};
    co_return [host = shared_from_this (), object = std::move (object), writer = std::move (writer),
               clock = _location_execution_clock] (std::optional<authority_snapshot_t> snapshot) {
        return host->_objects.confirm_location_ready (object, std::move (snapshot), writer,
                                                      clock ());
    };
}

task_t<std::optional<stateful::accepted_record_authority_t>>
public_host_runtime_t::accepted_record_authority (
  stateful::accepted_record_authority_query_t query,
  std::shared_ptr<const location_owner_token_t> owner,
  live_location_reader_t *sources) const
{
    using authority_t = std::optional<stateful::accepted_record_authority_t>;
    using descriptor_t = std::shared_ptr<const mesh_node_descriptor_t>;
    try {
        const auto &local = _options.mesh.descriptor;
        // The execution owner checks a Spot's current incarnation. Actor admission
        // validates the native object fence here, independently of sender availability.
        if (query.target_node_routing_id != local.node_routing_id
            || query.target_node_generation != local.lifecycle_generation)
            throw detail_make_boundary_exception (detail::boundary_error_t::stale_generation,
                                                  "accepted target fence is stale");
        if (query.target.kind == stateful::object_kind_t::actor
            && query.requested_object_generation == query.target.object_generation
            && query.requested_authority_owner_generation
                 != query.target.authority_owner_generation) {
            if (query.direct_actor_message && owner && _local_lease_observation && sources
                && query.requested_authority_owner_generation
                     > query.target.authority_owner_generation)
                return accept_committed_actor_message (std::move (query), *sources);
            throw detail_make_boundary_exception (detail::boundary_error_t::stale_generation,
                                                  "accepted target fence is stale");
        }
        // Admission has ended: only the exact mailbox's retained execution owner may accept.
        // Healthy admission continues without this state-lane lookup.
        if (!owner && _bound_execution_owner) {
            auto gate = _objects.execution_gate (query.target);
            return continue_task<authority_t> (
              std::move (gate),
              [self = shared_from_this (), query = std::move (query),
               sources] (std::shared_ptr<runtime::serial_execution_queue_t> queue) mutable {
                  auto token = queue ? self->_bound_execution_owner (*queue) : std::nullopt;
                  if (!token)
                      return task_t<authority_t> (result_t<authority_t>::success (std::nullopt));
                  return self->accepted_record_authority (
                    std::move (query),
                    std::make_shared<const location_owner_token_t> (std::move (*token)), sources);
              });
        }
        const auto finish =
          [owner = std::move (owner)] (stateful::accepted_record_authority_query_t query) {
              authority_t accepted;
              if (owner && !owner->owner_id.empty () && owner->lease_generation > 0
                  && query.source_original) {
                  protocol::request_source_fence_t source;
                  if (const auto *reference =
                        std::get_if<mesh::local_request_source_t> (&*query.source_original)) {
                      source = {reference->lease->owner_id,
                                static_cast<std::uint64_t> (reference->lease->lease_generation),
                                query.source_node_routing_id, query.source_node_generation};
                  } else {
                      const auto &descriptor = std::get<descriptor_t> (*query.source_original);
                      if (!descriptor)
                          return task_t<authority_t> (
                            result_t<authority_t>::success (std::move (accepted)));
                      source = {descriptor->owner_id,
                                static_cast<std::uint64_t> (descriptor->lease_generation),
                                query.source_node_routing_id, query.source_node_generation};
                  }
                  accepted = stateful::accepted_record_authority_t{
                    std::move (source), static_cast<std::uint64_t> (owner->lease_generation)};
              }
              return task_t<authority_t> (result_t<authority_t>::success (std::move (accepted)));
          };
        if (query.source_original)
            if (const auto *lookup =
                  std::get_if<mesh::request_source_lookup_t> (&*query.source_original)) {
                _transport->mailbox ().start_source_lookup (*lookup);
                auto pending = (*lookup)->completion.task ();
                return continue_task<authority_t> (
                  std::move (pending),
                  [query = std::move (query), finish] (descriptor_t descriptor) mutable {
                      query.source_original = mesh::request_source_t{std::move (descriptor)};
                      return finish (std::move (query));
                  });
            }
        // Location §9.3: the first accepting owner resolves once; forwarded records keep it.
        if (!query.source_original && sources) {
            auto cached = sources->cached_request_source (
              local.mesh_name, query.source_node_routing_id, query.source_node_generation);
            if (!cached) {
                auto pending = sources->request_source (
                  local.mesh_name, query.source_node_routing_id, query.source_node_generation);
                return continue_task<authority_t> (
                  std::move (pending),
                  [query = std::move (query), finish] (descriptor_t descriptor) mutable {
                      query.source_original = mesh::request_source_t{std::move (descriptor)};
                      return finish (std::move (query));
                  });
            }
            query.source_original = mesh::request_source_t{std::move (*cached)};
        }
        return finish (std::move (query));
    }
    catch (...) {
        return task_t<authority_t> (detail::current_exception_result<authority_t> ());
    }
}

task_t<std::optional<stateful::accepted_record_authority_t>>
public_host_runtime_t::accept_committed_actor_message (
  stateful::accepted_record_authority_query_t query, live_location_reader_t &sources) const
{
    auto expected = query.target;
    expected.authority_owner_generation = query.requested_authority_owner_generation;
    // The mailbox retains the original in order while the target confirms the Store.
    // SpotWide commit publishes ordinary participant rows, and the registered
    // relocation attempt owns their shared restore identity.
    const auto staged_owner = _local_lease_observation ();
    const auto restore = co_await _relocation_session_terminal_lane.run_task (
      [&] () -> std::optional<stateful::relocation_restore_identity_t> {
          for (const auto &[key, attempt] : _relocation_target_attempts) {
              const auto &target = attempt.prepare.target;
              if (!staged_owner || attempt.phase == relocation_target_phase_t::waiting_cutover
                  || relocation_target_terminal (attempt)
                  || target.target_node_routing_id != query.target_node_routing_id
                  || target.target_node_generation != query.target_node_generation
                  || target.target_owner_id != staged_owner->owner_id
                  || target.target_owner_lease_generation
                       != static_cast<std::uint64_t> (staged_owner->lease_generation))
                  continue;
              const auto participant = std::find_if (
                attempt.targets.begin (), attempt.targets.end (), [&] (const auto &candidate) {
                    return candidate == query.target || candidate == expected;
                });
              const auto index = static_cast<std::size_t> (participant - attempt.targets.begin ());
              if (index < attempt.sources.size ()
                  && expected.authority_owner_generation
                       > attempt.sources[index].authority_owner_generation)
                  return attempt.restore_identity;
          }
          return std::nullopt;
      });
    auto owner = staged_owner;
    const auto stale = [] {
        return detail_make_boundary_exception (detail::boundary_error_t::stale_generation,
                                               "accepted target fence is stale");
    };
    if (restore) {
        const auto read = co_await sources.read_authority (actor_authority_key (expected.key));
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        owner = _local_lease_observation ();
        if (!snapshot || snapshot->object_generation != expected.object_generation
            || snapshot->authority_owner_generation != expected.authority_owner_generation
            || snapshot->allocation.object_kind != placement_object_kind_t::actor
            || snapshot->allocation.state != placement_allocation_state_t::active
            || snapshot->allocation.target.mesh_name != expected.mesh_name
            || snapshot->allocation.target.node_rid.value () != expected.node_id
            || snapshot->allocation.target.node_lifecycle_generation != query.target_node_generation
            || !owner || owner->owner_id != staged_owner->owner_id
            || owner->lease_generation != staged_owner->lease_generation
            || owner->owner_id != snapshot->owner.owner_id
            || owner->lease_generation != snapshot->owner.lease_generation)
            throw stale ();
    } else {
        const auto current = co_await _objects.find_async (expected.kind, expected.key);
        if (current != expected)
            throw stale ();
    }
    query.target = expected;
    auto authority =
      co_await accepted_record_authority (std::move (query), std::move (owner), &sources);
    if (authority)
        authority->committed_target = std::make_shared<const stateful::committed_target_ingress_t> (
          stateful::committed_target_ingress_t{
            std::move (expected), restore.value_or (stateful::relocation_restore_identity_t{})});
    co_return authority;
}

task_t<stateful::stateful_error_t>
public_host_runtime_t::destroy_application_actor_async (std::string actor_id,
                                                        std::uint64_t object_generation)
{
    const auto host = shared_from_this ();
    stateful::object_ref_t object;
    const auto generation_stale = co_await host->_spot_actor_index_lane.run_task ([&] {
        const auto found = host->_actors.find (std::string (actor_id));
        if (found != host->_actors.end ()) {
            if (found->second.second.object_generation != object_generation)
                return true;
            object = found->second.second;
        }
        return false;
    });
    if (generation_stale)
        co_return stateful::stateful_error_t::generation_stale;
    if (object.key.empty ()) {
        const auto local = co_await host->_objects.find_async (stateful::object_kind_t::actor,
                                                               std::string (actor_id));
        if (!local)
            co_return stateful::stateful_error_t::not_found;
        if (local->object_generation != object_generation)
            co_return stateful::stateful_error_t::generation_stale;
        object = *local;
    }
    const auto destroyed = co_await host->_objects.destroy_actor_async (object);
    if (destroyed != stateful::stateful_error_t::none)
        co_return destroyed;
    co_await host->_spot_actor_index_lane.run_task ([&] {
        const auto found = host->_actors.find (std::string (actor_id));
        if (found != host->_actors.end ()
            && found->second.second.object_generation == object_generation)
            host->_actors.erase (found);
    });
    co_return stateful::stateful_error_t::none;
}

void public_host_runtime_t::configure_user_spot_operations (
  std::shared_ptr<zlink::framework::location_repository_t> store,
  user_spot_materializer_t materializer,
  user_spot_closer_t closer)
{
    if (!store || !materializer)
        throw std::invalid_argument (
          "User Spot operations require a Location Store and materializer");
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started)
            throw std::logic_error ("User Spot operations must be configured before start");
        _user_spot_store = std::move (store);
        _user_spot_materializer = std::move (materializer);
        _user_spot_closer = std::move (closer);
    });
}

void public_host_runtime_t::configure_spot_route_fence_resolver (
  spot_route_fence_resolver_t resolver)
{
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started)
            throw std::logic_error (
              "Spot route fence resolver must be configured before host start");
        _spot_route_fence_resolver = std::move (resolver);
    });
}

void public_host_runtime_t::configure_actor_destroy (actor_destroy_target_t target)
{
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started)
            throw std::logic_error ("Actor destroy target must be configured before host start");
        _actor_destroy_target = std::move (target);
    });
}

void public_host_runtime_t::configure_actor_create_operations (
  actor_create_operation_target_t target)
{
    if (!target)
        throw std::invalid_argument ("Actor create operation target is required");
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started || _actor_create_target)
            throw std::logic_error (
              "Actor create operations must be configured once before host start");
        _actor_create_target = std::move (target);
    });
}

void public_host_runtime_t::configure_actor_left (actor_left_target_t target)
{
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started || _actor_left_target)
            throw std::logic_error ("Actor left target must be configured once before host start");
        _actor_left_target = std::move (target);
    });
}

void public_host_runtime_t::configure_actor_join_operations (actor_join_operation_target_t target)
{
    if (!target)
        throw std::invalid_argument ("Actor join operation target is required");
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started || _actor_join_target)
            throw std::logic_error (
              "Actor join operations must be configured once before host start");
        _actor_join_target = std::move (target);
    });
}

void public_host_runtime_t::configure_instance_spot_operations (
  std::shared_ptr<zlink::framework::location_repository_t> store,
  std::shared_ptr<stateful::relocation_store_port_t> relocations,
  std::function<std::optional<location_owner_token_t> ()> owner,
  instance_spot_activation_materializer_t materializer)
{
    if (!store || !relocations || !owner || !materializer)
        throw std::invalid_argument ("Instance Spot operations require Location and Relocation "
                                     "Stores, an owner lease resolver, and a materializer");
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started)
            throw std::logic_error ("Instance Spot operations must be configured before start");
        _user_spot_store = std::move (store);
        _session_relocations = relocations;
        _instance_spot_relocations = std::move (relocations);
        _instance_spot_owner = std::move (owner);
        for (const auto &type : materializer.metric_types)
            _instance_admission_metrics.emplace (
              type, std::make_shared<runtime::instance_spot_admission_metrics_t> (
                      _options.mesh.descriptor.mesh_name, type, _options.mesh.metric_provider));
        _instance_spot_materializer =
          std::make_shared<const instance_spot_activation_materializer_t> (
            std::move (materializer));
    });
}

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
          exchanged.error_kind (),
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
close_step_failure (framework_error_kind_t kind, const char *message, std::uint32_t cause_code = 0)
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
                    || read->object_generation != object_generation
                    || read->authority_owner_generation <= authority_owner_generation)
                    return false;
                complete_close_step (
                  completion,
                  close_step_failure (
                    framework_error_kind_t::unavailable, "Instance Spot owner is moving",
                    static_cast<std::uint32_t> (protocol::framework_error_code::spotMoving)));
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
          if (const auto closing = decode_instance_closing_state (snapshot->payload);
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

          auto application = *snapshot;
          stateful::authority_relocation_payload_codec_t::project_application_payload (application);
          const auto ready = decode_instance_spot_authority_payload (application.payload);
          if (!ready || ready->state != instance_spot_authority_state_t::ready
              || ready->stable_type != stable_type || ready->spot_id != spot_id
              || ready->owner_id != instance_owner.owner_id
              || ready->owner_lease_generation
                   != static_cast<std::uint64_t> (instance_owner.lease_generation)
              || ready->mesh_name != snapshot->allocation.target.mesh_name
              || ready->node_rid.value () != snapshot->allocation.target.node_rid.value ()
              || ready->node_generation != snapshot->allocation.target.node_lifecycle_generation
              || ready->activation_recovery) {
              complete_close_step (completion, {});
              return;
          }
          after_close_step (
            store->compare_exchange_authority (
              authority_key, snapshot->store_version,
              authority_put_t{encode_instance_closing_state (instance_closing_state_t{
                stable_type, spot_id, object_generation, authority_owner_generation})}),
            {},
            [self, completion, store, spot_id, ready_payload = std::move (application.payload),
             authority_key,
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
          static_cast<std::uint32_t> (protocol::framework_error_code::spotMoving));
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
          static_cast<std::uint32_t> (protocol::framework_error_code::spotGenerationStale));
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
          static_cast<std::uint32_t> (protocol::framework_error_code::spotGenerationStale));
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

task_t<bool> public_host_runtime_t::activate_instance_spot_remote (
  const zlink::routing_id_t &target_node,
  protocol::instance_spot_activation_header_t request,
  std::optional<std::vector<std::uint8_t>> metadata,
  protocol::application_payload_t application_payload,
  std::chrono::milliseconds timeout,
  instance_spot_activation_completion_t completion)
{
    if (!completion)
        throw std::invalid_argument ("Instance Spot activation completion is required");
    co_return co_await _transport->request_instance_spot_activation (
      target_node.to_bytes (), std::move (request), std::move (metadata),
      std::move (application_payload), timeout,
      [completion = std::move (completion), capture = capture_flow ()] (
        foundation::operation_terminal_t terminal,
        ::zlink::framework::result_t<zlink::message_t> completion_payload) mutable {
          auto packed = std::move (completion_payload.value ());
          protocol::reply_header_t reply{};
          std::optional<protocol::application_payload_t> application_reply;
          if (terminal == foundation::operation_terminal_t::completed) {
              try {
                  const auto parts =
                    protocol::unpack_infrastructure_reply (protocol::message_bytes (packed));
                  reply = protocol::decode_reply_header (parts.front ());
                  if (parts.size () == 2)
                      application_reply = protocol::decode_application_payload (parts[1], capture);
              }
              catch (const protocol::service_wire_error_t &) {
                  //  Spec 32-framework-error-model:91-92 — a reply that can't
                  //  be processed is ProtocolError, not a transport failure.
                  //  Synthesize the protocolError wire terminal; the sink's
                  //  reply_header_exception mapper classifies it.
                  reply = {};
                  reply.terminal_result = 104;
                  //  requestProtocolError(16): the schema integrity rule
                  //  forbids a typed terminal with failure none.
                  reply.failure_code = 16;
                  application_reply.reset ();
              }
          }
          completion (terminal, reply, std::move (application_reply));
      });
}

task_t<bool> public_host_runtime_t::send_instance_spot_activation_remote (
  const zlink::routing_id_t &target_node,
  protocol::instance_spot_activation_header_t request,
  std::optional<std::vector<std::uint8_t>> metadata,
  protocol::application_payload_t application_payload)
{
    co_return co_await _transport->send_instance_spot_activation (
      target_node.to_bytes (), std::move (request), std::move (metadata),
      std::move (application_payload));
}

task_t<bool>
public_host_runtime_t::create_user_spot_remote (const zlink::routing_id_t &target_node,
                                                protocol::user_spot_create_header_t request,
                                                std::chrono::milliseconds timeout,
                                                user_spot_create_completion_t completion)
{
    if (!completion)
        throw std::invalid_argument ("User Spot create completion is required");
    co_return co_await _transport->request_user_spot_create (
      target_node.to_bytes (), std::move (request), timeout,
      [completion = std::move (completion), capture = capture_flow ()] (
        foundation::operation_terminal_t terminal,
        ::zlink::framework::result_t<zlink::message_t> completion_payload) mutable {
          if (!completion_payload) {
              completion (terminal,
                          detail::propagate_failure<protocol::user_spot_create_reply_t> (
                            completion_payload, "User Spot creation failed"),
                          std::nullopt);
              return;
          }
          auto packed = std::move (completion_payload.value ());
          protocol::user_spot_create_reply_t reply{};
          std::optional<protocol::application_payload_t> application_reply;
          if (terminal == foundation::operation_terminal_t::completed) {
              try {
                  const auto parts =
                    protocol::unpack_infrastructure_reply (protocol::message_bytes (packed));
                  reply = protocol::decode_user_spot_create_reply (parts.front ());
                  if (parts.size () == 2)
                      application_reply = protocol::decode_application_payload (parts[1], capture);
              }
              catch (const protocol::service_wire_error_t &) {
                  //  Spec 32-framework-error-model:91-92 — a reply that can't
                  //  be processed is ProtocolError, not a transport failure.
                  //  Synthesize the protocolError wire terminal so the
                  //  consumer-side mapper classifies it correctly; the
                  //  completed terminal is kept so the reply header is read.
                  reply = {};
                  reply.header.terminal_result = 104;
                  //  requestProtocolError(16): the schema integrity rule
                  //  forbids a typed terminal with failure none.
                  reply.header.failure_code = 16;
                  application_reply.reset ();
              }
          }
          completion (terminal,
                      result_t<protocol::user_spot_create_reply_t>::success (std::move (reply)),
                      std::move (application_reply));
      });
}

task_t<bool>
public_host_runtime_t::create_actor_remote (zlink::routing_id_t target_node,
                                            protocol::actor_create_header_t request,
                                            std::chrono::milliseconds timeout,
                                            actor_create_operation_completion_t completion)
{
    if (!completion)
        throw std::invalid_argument ("Actor create completion is required");
    if (target_node == status ().routing_id ()) {
        actor_create_operation_target_t target;
        co_await _lifecycle_configuration_lane.run_task ([&] { target = _actor_create_target; });
        if (!target)
            co_return false;
        auto completed = std::make_shared<std::atomic_bool> (false);
        auto forward = [completion = std::move (completion),
                        completed] (actor_create_operation_result_t result) mutable {
            if (completed->exchange (true, std::memory_order_acq_rel))
                return;
            completion (foundation::operation_terminal_t::completed, std::move (result.reply),
                        std::move (result.application_reply));
        };
        try {
            target (request, forward);
        }
        catch (const std::exception &) {
            actor_create_operation_result_t result;
            result.reply.header = {
              request.correlation, 105u,
              static_cast<std::uint32_t> (protocol::framework_error_code::actorCreateFailed)};
            forward (std::move (result));
        }
        catch (...) {
            actor_create_operation_result_t result;
            result.reply.header = {
              request.correlation, 105u,
              static_cast<std::uint32_t> (protocol::framework_error_code::actorCreateFailed)};
            forward (std::move (result));
        }
        co_return true;
    }
    co_return co_await _transport->request_actor_create (
      target_node.to_bytes (), std::move (request), timeout,
      [completion = std::move (completion), capture = capture_flow ()] (
        foundation::operation_terminal_t terminal,
        ::zlink::framework::result_t<zlink::message_t> completion_payload) mutable {
          auto packed = std::move (completion_payload.value ());
          protocol::actor_create_reply_t reply;
          std::optional<protocol::application_payload_t> application_reply;
          if (terminal == foundation::operation_terminal_t::completed) {
              try {
                  const auto parts =
                    protocol::unpack_infrastructure_reply (protocol::message_bytes (packed));
                  reply = protocol::decode_actor_create_reply (parts.front ());
                  if (parts.size () == 2)
                      application_reply = protocol::decode_application_payload (parts[1], capture);
              }
              catch (const protocol::service_wire_error_t &) {
                  //  Spec 32-framework-error-model:91-92 — a reply that can't
                  //  be processed is ProtocolError, not a transport failure.
                  //  Synthesize the protocolError wire terminal so the
                  //  consumer-side mapper classifies it correctly.
                  reply = {};
                  reply.header.terminal_result = 104;
                  //  requestProtocolError(16): the schema integrity rule
                  //  forbids a typed terminal with failure none.
                  reply.header.failure_code = 16;
                  application_reply.reset ();
              }
          }
          completion (terminal, std::move (reply), std::move (application_reply));
      });
}

task_t<bool>
public_host_runtime_t::close_user_spot_remote (const zlink::routing_id_t &target_node,
                                               protocol::user_spot_close_header_t request,
                                               std::chrono::steady_clock::time_point deadline,
                                               user_spot_close_completion_t completion)
{
    if (!completion)
        throw std::invalid_argument ("User Spot close completion is required");
    co_return co_await _transport->request_user_spot_close (
      target_node.to_bytes (), std::move (request), deadline,
      [completion = std::move (completion)] (
        foundation::operation_terminal_t terminal,
        ::zlink::framework::result_t<zlink::message_t> completion_payload) mutable {
          auto packed = std::move (completion_payload.value ());
          protocol::user_spot_close_reply_t reply;
          if (terminal == foundation::operation_terminal_t::completed) {
              try {
                  const auto parts =
                    protocol::unpack_infrastructure_reply (protocol::message_bytes (packed));
                  if (parts.size () != 1)
                      throw protocol::service_wire_error_t (
                        "User Spot close reply carries a payload");
                  reply = protocol::decode_user_spot_close_reply (parts.front ());
              }
              catch (const protocol::service_wire_error_t &) {
                  //  Spec 32-framework-error-model:91-92 — a reply that can't
                  //  be processed is ProtocolError, not a transport failure.
                  //  Synthesize the protocolError wire terminal so the
                  //  consumer-side mapper classifies it correctly.
                  reply = {};
                  reply.header.terminal_result = 104;
                  //  requestProtocolError(16): the schema integrity rule
                  //  forbids a typed terminal with failure none.
                  reply.header.failure_code = 16;
              }
          }
          completion (terminal, std::move (reply));
      });
}

spot_handle_t public_host_runtime_t::entry_spot ()
{
    return get_or_create_spot (_entry_spot_id);
}

spot_handle_t public_host_runtime_t::get_or_create_spot (std::string spot_id)
{
    return get_or_create_spot_async (std::move (spot_id)).result ().value ();
}

task_t<spot_handle_t> public_host_runtime_t::get_or_create_spot_async (std::string spot_id)
{
    return get_or_create_spot_async (std::move (spot_id), {}, "framework.spot");
}

task_t<spot_handle_t> public_host_runtime_t::get_or_create_spot_async (
  std::string spot_id, std::optional<stateful::object_ref_t> reserved, std::string stable_type)
{
    const auto kind = reserved ? reserved->kind : stateful::object_kind_t::user_spot;
    stateful::create_result_t created;
    if (reserved) {
        created = co_await _objects.begin_reserved_object_async (std::move (*reserved),
                                                                 std::move (stable_type), {});
    } else {
        if (const auto existing = co_await _objects.resolve_spot_async (spot_id))
            co_return spot_handle_t (shared_from_this (), *existing);
        created = co_await _objects.begin_create_async (
          stateful::create_request_t{kind,
                                     spot_id,
                                     std::move (stable_type),
                                     _options.mesh.descriptor.mesh_name,
                                     {},
                                     false,
                                     false});
    }
    if (created.error != stateful::stateful_error_t::none) {
        throw std::runtime_error ("framework Spot authority creation failed");
    }
    if (created.factory_owner) {
        const auto committed = co_await _objects.commit_create_async (created.attempt);
        if (committed != stateful::stateful_error_t::none)
            throw std::runtime_error ("framework Spot Ready commit failed");
    }
    auto object = co_await _objects.find_async (kind, spot_id);
    if (!object) {
        throw std::runtime_error ("framework Spot authority is unavailable");
    }
    co_return spot_handle_t (shared_from_this (), *object);
}

task_t<stateful::stateful_error_t>
public_host_runtime_t::advance_local_actor_authority (stateful::object_ref_t committed,
                                                      std::optional<authority_snapshot_t> ready)
{
    auto confirm = co_await prepare_store_ready (committed);
    const auto host = shared_from_this ();
    const auto previous = co_await _spot_actor_index_lane.run_task (
      [&] () -> std::optional<std::pair<std::string, stateful::object_ref_t>> {
          const auto found = _actors.find (committed.key);
          if (found == _actors.end ())
              return std::nullopt;
          return found->second;
      });
    if (!previous)
        co_return stateful::stateful_error_t::none;
    const auto advanced =
      co_await host->_objects.advance_local_actor_authority (committed, previous->first);
    if (advanced != stateful::stateful_error_t::none)
        co_return advanced;
    const auto published = co_await _spot_actor_index_lane.run_task ([&] {
        const auto found = _actors.find (committed.key);
        if (found == _actors.end ())
            return stateful::stateful_error_t::not_found;
        // A duplicate publication is idempotent. A superseding identity or
        // retirement must not be overwritten by the earlier object result.
        if (found->second.first != previous->first
            || (found->second.second != previous->second && found->second.second != committed))
            return stateful::stateful_error_t::generation_stale;
        found->second.second = committed;
        return stateful::stateful_error_t::none;
    });
    if (published == stateful::stateful_error_t::none && confirm)
        co_await confirm (std::move (ready));
    co_return published;
}

actor_handle_t public_host_runtime_t::create_actor (std::string actor_type, std::string actor_id)
{
    const auto existing = _spot_actor_index_lane.run_sync (
      [&] () -> std::optional<std::pair<actor_ref_t, stateful::object_ref_t>> {
          const auto found = _actors.find (actor_id);
          if (found != _actors.end ()) {
              return std::make_pair (
                framework_actor_ref (found->second.second, found->second.first),
                found->second.second);
          }
          return std::nullopt;
      });
    if (existing)
        return actor_handle_t (shared_from_this (), existing->first, existing->second);
    auto created =
      _objects.begin_create (stateful::create_request_t{stateful::object_kind_t::actor,
                                                        actor_id,
                                                        actor_type,
                                                        _options.mesh.descriptor.mesh_name,
                                                        {},
                                                        false,
                                                        false});
    if (created.error != stateful::stateful_error_t::none) {
        throw std::runtime_error ("framework Actor authority creation failed");
    }
    if (created.factory_owner
        && _objects.commit_create (created.attempt) != stateful::stateful_error_t::none) {
        throw std::runtime_error ("framework Actor Ready commit failed");
    }
    auto object = _objects.find (stateful::object_kind_t::actor, actor_id);
    if (!object) {
        throw std::runtime_error ("framework Actor authority is unavailable");
    }
    _spot_actor_index_lane.run_sync (
      [&] { _actors.insert_or_assign (actor_id, std::make_pair (actor_type, *object)); });
    return actor_handle_t (shared_from_this (), framework_actor_ref (*object, actor_type), *object);
}

task_t<actor_handle_t>
public_host_runtime_t::create_reserved_actor_async (std::string actor_type,
                                                    stateful::object_ref_t reserved)
{
    if (reserved.kind != stateful::object_kind_t::actor)
        throw std::invalid_argument ("reserved Actor reference has an invalid object kind");
    const auto host = shared_from_this ();
    const auto previous = co_await _spot_actor_index_lane.run_task (
      [&] () -> std::optional<std::pair<std::string, stateful::object_ref_t>> {
          const auto found = _actors.find (reserved.key);
          if (found == _actors.end ())
              return std::nullopt;
          return found->second;
      });
    if (previous) {
        if (previous->second.object_generation == reserved.object_generation
            && previous->second.authority_owner_generation == reserved.authority_owner_generation)
            co_return actor_handle_t (shared_from_this (),
                                      framework_actor_ref (previous->second, previous->first),
                                      previous->second);
        const auto adopted =
          co_await host->_objects.adopt_reserved_actor_owner (reserved, actor_type);
        if (adopted != stateful::stateful_error_t::none)
            throw std::runtime_error ("reserved Actor generation does not match the local Actor");
        co_await _spot_actor_index_lane.run_task ([&] {
            const auto found = _actors.find (reserved.key);
            if (found == _actors.end () || found->second.first != previous->first
                || (found->second.second != previous->second && found->second.second != reserved))
                throw std::runtime_error (
                  "reserved Actor generation does not match the local Actor");
            found->second.second = reserved;
        });
        co_return actor_handle_t (host, framework_actor_ref (reserved, previous->first), reserved);
    }
    auto created = co_await _objects.begin_reserved_object_async (reserved, actor_type, {});
    if (created.error != stateful::stateful_error_t::none)
        throw std::runtime_error ("reserved framework Actor authority creation failed");
    //  Blocking on the object lane would hold a completion worker until that same dispatcher
    //  delivered its result.
    if (created.factory_owner) {
        const auto committed = co_await _objects.commit_create_async (created.attempt);
        if (committed != stateful::stateful_error_t::none)
            throw std::runtime_error ("reserved framework Actor Ready commit failed");
    }
    auto object = co_await _objects.find_async (stateful::object_kind_t::actor, reserved.key);
    if (!object)
        throw std::runtime_error ("reserved framework Actor authority is unavailable");
    co_await _spot_actor_index_lane.run_task (
      [&] { _actors.insert_or_assign (reserved.key, std::make_pair (actor_type, *object)); });
    co_return actor_handle_t (shared_from_this (), framework_actor_ref (*object, actor_type),
                              *object);
}

task_t<void> public_host_runtime_t::dispatch_instance_spot_activation (
  protocol::instance_activation_recovery_t command,
  std::shared_ptr<const mesh::service_mailbox_reply_target_t> mailbox_record,
  std::function<void (instance_spot_activation_result_t)> done,
  std::optional<mesh::service_mailbox_t::claim_handle_t> slot)
{
    auto lifetime = shared_from_this ();
    auto owned_command =
      std::make_shared<protocol::instance_activation_recovery_t> (std::move (command));
    const auto started = _instance_activation_metrics.enabled ()
                           ? std::chrono::steady_clock::now ()
                           : std::chrono::steady_clock::time_point{};
    const auto activation =
      (_instance_activation_metrics.enabled ()
       || detail::message_flow_tracer_t (_options.mesh.dispatch)
            .enabled_for (message_flow_outcome_t::dropped)
       || detail::dispatch_error_reporter_t (_options.mesh.dispatch).enabled ())
        ? std::make_shared<const protocol::instance_spot_activation_header_t> (
            owned_command->activation)
        : nullptr;
    const auto deliver_terminal = [lifetime, transport = _transport, owned_command, activation,
                                   mailbox_record,
                                   done] (instance_spot_activation_result_t result) {
        if (result.terminal_result != 0) {
            const detail::dispatch_error_reporter_t reporter (lifetime->_options.mesh.dispatch);
            if (reporter.enabled ()) {
                const auto error = messaging::request_failure_mapper_t{}.reply_header_exception (
                  result.terminal_result, result.failure_code, "Instance Spot activation");
                const auto exception =
                  result.exception ? result.exception : std::make_exception_ptr (error);
                reporter.report_lazy ([&] {
                    const auto terminal_error = detail::framework_error (result.exception);
                    const auto identity = activation_application_identity (*owned_command);
                    message_dispatch_error_event_t event{
                      .surface = dispatch_error_surface_t::instance_spot,
                      .message_kind = activation->request ? dispatch_message_kind_t::request
                                                          : dispatch_message_kind_t::send,
                      .reason = terminal_error
                                    && detail::error_origin (*terminal_error)
                                         == detail::error_origin_t::application
                                  ? detail::spot_handler_failure_reason (terminal_error.get ())
                                  : detail::dispatch_reason_from_error (&error),
                      .action = activation->request ? dispatch_error_action_t::reply_error
                                                    : dispatch_error_action_t::drop,
                      .packet_name = identity.packet_name,
                      .spot_id = activation->target.spot_id,
                      .source_rid =
                        zlink::routing_id_t::from (activation->source_node_routing_id).to_string (),
                      .exception = exception,
                      .mesh_name = lifetime->_options.mesh.descriptor.mesh_name};
                    if (result.terminal_flow) {
                        event.flow_id = result.terminal_flow->flow_id;
                        event.flow_origin = result.terminal_flow->origin;
                    } else {
                        event.flow_id = identity.flow_id;
                        event.flow_origin = identity.flow_origin;
                    }
                    return event;
                });
            }
        }
        if (done) {
            done (std::move (result));
            return;
        }
        auto accepted_turn_terminal = std::move (result.accepted_turn_terminal);
        try {
            (void) transport->reply_instance_spot_activation (
              *mailbox_record, result.terminal_result, result.failure_code,
              std::move (result.application_reply));
        }
        catch (...) {
            if (accepted_turn_terminal)
                accepted_turn_terminal ();
            throw;
        }
        if (accepted_turn_terminal)
            accepted_turn_terminal ();
    };
    const auto record_activation = [lifetime, owned_command, activation,
                                    started] (instance_spot_activation_result_t result) {
        // Reuse the frozen factory catalog; wire type names must not create metric series.
        const auto &materializer = lifetime->_instance_spot_materializer;
        const bool collect_metrics =
          lifetime->_instance_activation_metrics.enabled () && materializer
          && materializer->relocation_policy
          && materializer->relocation_policy (activation->target.stable_type).has_value ();
        if (result.terminal_result != 0) {
            const auto &dispatch = lifetime->_options.mesh.dispatch;
            const detail::message_flow_tracer_t tracer (dispatch);
            if (collect_metrics || tracer.enabled_for (message_flow_outcome_t::dropped)) {
                const auto error = messaging::request_failure_mapper_t{}.reply_header_exception (
                  result.terminal_result, result.failure_code, "Instance Spot activation");
                const auto exception =
                  result.exception ? result.exception : std::make_exception_ptr (error);
                auto outcome = instance_spot_activation_outcome_t::rejected;
                const auto typed = detail::framework_error (exception);
                if (typed) {
                    switch (typed->kind ()) {
                        case framework_error_kind_t::deadline_exceeded:
                            outcome = instance_spot_activation_outcome_t::timed_out;
                            break;
                        case framework_error_kind_t::shutting_down:
                            outcome = instance_spot_activation_outcome_t::shutdown;
                            break;
                        case framework_error_kind_t::already_exists:
                            outcome = instance_spot_activation_outcome_t::conflict;
                            break;
                        case framework_error_kind_t::invalid_operation:
                            outcome = instance_spot_activation_outcome_t::fenced;
                            break;
                        case framework_error_kind_t::unavailable:
                        case framework_error_kind_t::internal_failure:
                        case framework_error_kind_t::not_found:
                            outcome = instance_spot_activation_outcome_t::store_failure;
                            break;
                        default:
                            break;
                    }
                } else if (error.kind () == framework_error_kind_t::shutting_down) {
                    outcome = instance_spot_activation_outcome_t::shutdown;
                }
                if (collect_metrics)
                    lifetime->_instance_activation_metrics.complete (
                      started, activation->target.stable_type, outcome);
                if (!activation->request && !result.accepted_turn_terminal) {
                    tracer.trace (message_flow_outcome_t::dropped, [&] {
                        const auto identity = activation_application_identity (*owned_command);
                        message_flow_event_t event{
                          .outcome = message_flow_outcome_t::dropped,
                          .surface = dispatch_error_surface_t::instance_spot,
                          .message_kind = dispatch_message_kind_t::send,
                          .packet_name = identity.packet_name,
                          .source_rid =
                            zlink::routing_id_t::from (activation->source_node_routing_id)
                              .to_string (),
                          .spot_id = activation->target.spot_id,
                          .error_action = dispatch_error_action_t::drop,
                          .exception = exception,
                          .flow_id = identity.flow_id,
                          .flow_origin = identity.flow_origin,
                          .mesh_name = lifetime->_options.mesh.descriptor.mesh_name,
                          .instance_spot_type = activation->target.stable_type,
                          .result = message_flow_result_t::dropped,
                          .reason = outcome == instance_spot_activation_outcome_t::timed_out
                                      ? message_flow_reason_t::activation_timeout
                                    : outcome == instance_spot_activation_outcome_t::shutdown
                                      ? message_flow_reason_t::shutdown
                                      : message_flow_reason_t::activation_rejected};
                        return event;
                    });
                }
            }
        } else if (collect_metrics) {
            lifetime->_instance_activation_metrics.complete (
              started, activation->target.stable_type, instance_spot_activation_outcome_t::ready);
        }
    };
    const auto fail_activation = [record_activation,
                                  deliver_terminal] (std::exception_ptr exception) {
        const auto failure = messaging::request_failure_mapper_t{}.target_failure_reply (exception);
        instance_spot_activation_result_t terminal{
          failure->terminal_result, failure->failure_code, std::nullopt, {}, exception};
        record_activation (terminal);
        deliver_terminal (std::move (terminal));
    };
    std::shared_ptr<instance_activation_operation_t> operation;
    const auto spot_id = owned_command->activation.target.spot_id;
    std::shared_ptr<task_completion_source_t<instance_activation_admission_t>> previous_admission;
    std::shared_ptr<instance_activation_operation_t> previous;
    try {
        previous = co_await _lifecycle_configuration_lane.run_task ([&] {
            if (_closing || !_started
                || _options.mesh.shutdown_admission_seal->load (std::memory_order_acquire))
                throw framework_exception_t (framework_error_kind_t::shutting_down,
                                             "Instance Spot activation target stopped");
            const auto found = _instance_spot_activation_admissions.find (spot_id);
            const auto pending = found != _instance_spot_activation_admissions.end ()
                                 && !found->second->creation_outcome ().task ().await_ready ();
            if (owned_command->activation.target.authority_owner_generation != 0 && !pending)
                return std::shared_ptr<instance_activation_operation_t>{};
            operation = std::make_shared<instance_activation_operation_t> ();
            if (pending)
                operation->joined_creation.emplace ();
            auto previous =
              std::exchange (_instance_spot_activation_admissions[spot_id], operation);
            if (pending)
                previous_admission =
                  std::shared_ptr<task_completion_source_t<instance_activation_admission_t>> (
                    previous, &previous->creation_outcome ());
            return previous;
        });
    }
    catch (...) {
        fail_activation (std::current_exception ());
        co_return;
    }
    if (!operation) {
        try {
            co_await dispatch_instance_spot_activation_core (
              owned_command, mailbox_record,
              [record_activation, deliver_terminal] (instance_spot_activation_result_t result) {
                  if (result.terminal_result != 0 && !result.accepted_turn_terminal)
                      record_activation (result);
                  deliver_terminal (std::move (result));
              },
              nullptr, nullptr, slot);
        }
        catch (...) {
            fail_activation (std::current_exception ());
        }
        co_return;
    }
    const auto metric = _instance_admission_metrics.find (command.activation.target.stable_type);
    if (metric != _instance_admission_metrics.end () && metric->second->enabled ()) {
        const auto metrics = metric->second;
        const auto payload_bytes = command.application_payload.payload_bytes ().size ();
        metrics->retain (payload_bytes);
        auto observed_admission = operation->admission.task ();
        detail::observe_task_terminal (
          observed_admission,
          [metrics, payload_bytes] (const result_t<instance_activation_admission_t> &) {
              metrics->release (payload_bytes);
          });
    }
    auto admission = std::shared_ptr<task_completion_source_t<instance_activation_admission_t>> (
      operation, &operation->admission);
    auto deadline = std::make_shared<detail::deadline_state_t> ();
    auto observed = [] (task_t<instance_activation_admission_t> admitted,
                        std::shared_ptr<detail::deadline_state_t> deadline,
                        std::shared_ptr<instance_activation_operation_t> operation,
                        std::shared_ptr<task_completion_source_t<instance_activation_admission_t>>
                          previous_admission,
                        auto record_activation, auto deliver_terminal) -> task_t<void> {
        const auto result = co_await runtime::await_result (std::move (admitted));
        deadline->cancelled.store (true, std::memory_order_release);
        detail::deadline_scheduler_t::instance ().wake ();
        if (previous_admission) {
            // The next waiter enters after this operation's admission settles. It
            // inherits the creator's result and command. A participant's refusal
            // or deadline belongs to that participant's reply.
            auto previous = previous_admission->task ();
            detail::observe_task_terminal (
              previous, [operation] (const result_t<instance_activation_admission_t> &creation) {
                  operation->creation_outcome ().complete (creation);
              });
        }
        if (result && std::holds_alternative<instance_activation_ready_t> (result.value ())) {
            record_activation ({});
            co_return;
        }
        instance_spot_activation_result_t terminal;
        if (result)
            terminal = std::get<instance_spot_activation_result_t> (result.value ());
        else {
            const auto failure =
              messaging::request_failure_mapper_t{}.target_failure_reply (result.exception ());
            terminal = {failure->terminal_result,
                        failure->failure_code,
                        std::nullopt,
                        {},
                        result.exception ()};
        }
        record_activation (terminal);
        deliver_terminal (std::move (terminal));
    }(admission->task (), deadline, operation, previous_admission, record_activation,
                                                                       deliver_terminal);
    const auto reply_terminal = [admission,
                                 deliver_terminal] (instance_spot_activation_result_t result) {
        auto completed = admission->task ();
        if (result.terminal_result != 0
            && admission->complete (result_t<instance_activation_admission_t>::success (result)))
            return;
        const auto terminal = detail::task_result_access_t::read (completed);
        if (!terminal || !std::holds_alternative<instance_activation_ready_t> (terminal.value ())) {
            if (result.accepted_turn_terminal)
                result.accepted_turn_terminal ();
            return;
        }
        deliver_terminal (std::move (result));
    };
    // Only the cold route carries a source deadline; Ready joins its pending admission.
    if (owned_command->activation.target.authority_owner_generation == 0
        && !admission->task ().await_ready ()) {
        detail::deadline_scheduler_t::instance ().schedule (
          messaging::request_deadline_from_unix_ms (
            owned_command->activation.target.deadline_unix_ms),
          deadline, [weak = std::weak_ptr (admission)] {
              if (auto current = weak.lock ())
                  current->complete (result_t<instance_activation_admission_t>::failure (
                    framework_error_kind_t::deadline_exceeded,
                    "Instance Spot activation deadline expired"));
          });
    }
    const auto finish = [&] {
        auto dispatch =
          dispatch_instance_spot_activation_core (owned_command, mailbox_record, reply_terminal,
                                                  admission, previous_admission, std::nullopt);
        return [] (auto host, auto operation, auto previous, std::string spot_id,
                   auto reply_terminal, task_t<void> dispatch,
                   task_t<void> observed) -> task_t<void> {
            const auto result = co_await runtime::await_result (std::move (dispatch));
            if (!result) {
                const auto failure =
                  messaging::request_failure_mapper_t{}.target_failure_reply (result.exception ());
                reply_terminal ({failure->terminal_result,
                                 failure->failure_code,
                                 std::nullopt,
                                 {},
                                 result.exception ()});
            }
            const auto observed_result = co_await runtime::await_result (std::move (observed));
            if (previous)
                co_await previous->terminal.task ();
            co_await host->_lifecycle_configuration_lane.run_task ([&] {
                auto &admissions = host->_instance_spot_activation_admissions;
                const auto found = admissions.find (spot_id);
                if (found != admissions.end () && found->second == operation)
                    admissions.erase (found);
            });
            operation->terminal.complete (result_t<void>::success ());
            observed_result.value ();
        }(lifetime, std::move (operation), std::move (previous), spot_id, reply_terminal,
                                          std::move (dispatch), std::move (observed));
    };
    if (slot) {
        // The existing activation admission owns this input while creation is pending.
        (void) _transport->mailbox ().take (*slot);
        auto completion = finish ();
        detail::observe_task_terminal (completion, [lifetime] (const result_t<void> &result) {
            if (!result)
                lifetime->_options.mesh.runtime_failures->report (result.exception ());
        });
        co_return;
    }
    co_await finish ();
}


task_t<std::size_t> public_host_runtime_t::dispatch_user_spot_operations ()
{
    const auto dispatch_claim = [this] () -> task_t<std::size_t> {
        receive_batch_budget_t infrastructure_budget;
        auto claim = _transport->mailbox ().try_claim (
          mesh::service_mailbox_domain_t::infrastructure, dispatch_limits::receive_batch_messages,
          dispatch_limits::receive_batch_bytes);
        if (!claim)
            return task_t<std::size_t> (result_t<std::size_t>::success (0));
        try {
            return dispatch_user_spot_operations (std::move (claim), infrastructure_budget);
        }
        catch (...) {
            // The coroutine takes the claim in its first instruction. If its
            // frame or promise cannot be created, this scope still owns it.
            (void) _transport->mailbox ().release (*claim);
            throw;
        }
    };
    try {
        const auto now = std::chrono::steady_clock::now ();
        if (relocation_management_due (now)) {
            std::vector<pending_relocation_assembly_t> expired_relocation_assemblies;
            _relocation_session_terminal_lane.run_sync ([&] {
                for (auto pending = _relocation_assemblies.begin ();
                     pending != _relocation_assemblies.end ();) {
                    if (pending->second.expires_at > now) {
                        ++pending;
                        continue;
                    }
                    expired_relocation_assemblies.push_back (std::move (pending->second));
                    pending = _relocation_assemblies.erase (pending);
                }
            });
            for (const auto &expired : expired_relocation_assemblies)
                reply_relocation_assembly_failure (
                  expired, protocol::framework_error_code::relocationDataLost);
            return continue_task<std::size_t> (
              poll_relocation_target_attempts (), [this, dispatch_claim] {
                  flush_pending_session_relocation_seals ();
                  _relocation_session_terminal_lane.run_sync (
                    [this] { publish_relocation_next_due_on_lane (); });

                  return dispatch_claim ();
              });
        }
        return dispatch_claim ();
    }
    catch (...) {
        return task_t<std::size_t> (detail::current_exception_result<std::size_t> ());
    }
}


task_t<std::size_t> public_host_runtime_t::dispatch_user_spot_operations (
  std::shared_ptr<mesh::service_mailbox_claim_t> &&first_claim,
  receive_batch_budget_t infrastructure_budget)
{
    // task_t starts synchronously. Own the claim before any suspension; the
    // reference parameter is never read again after this transfer.
    static_assert (
      std::is_nothrow_move_constructible_v<std::shared_ptr<mesh::service_mailbox_claim_t>>);
    auto claim = std::move (first_claim);
    std::shared_ptr<zlink::framework::location_repository_t> store;
    user_spot_materializer_t materializer;
    user_spot_closer_t user_spot_closer;
    actor_destroy_target_t actor_destroy_target;
    actor_create_operation_target_t actor_create_target;
    actor_join_operation_target_t actor_join_target;
    std::function<std::optional<location_owner_token_t> ()> session_route_owner_resolver;
    std::function<void (const protocol::message_follow_notice_t &)> message_follow_handler;
    bound_session_operations_t bound_session_operations;
    std::function<void (const protocol::session_relocation_route_t &)>
      late_session_route_update_reporter;
    co_await _lifecycle_configuration_lane.run_task ([&] {
        store = _user_spot_store;
        materializer = _user_spot_materializer;
        user_spot_closer = _user_spot_closer;
        actor_destroy_target = _actor_destroy_target;
        actor_create_target = _actor_create_target;
        actor_join_target = _actor_join_target;
        session_route_owner_resolver = _session_route_owner_resolver;
        message_follow_handler = _message_follow_handler;
        bound_session_operations = _bound_session_operations;
        late_session_route_update_reporter = _late_session_route_update_reporter;
    });
    std::size_t count = 0;
    // Record-processing storage belongs to a claimed infrastructure batch.
    const auto dispatch_batch = [&] (const std::shared_ptr<mesh::service_mailbox_claim_t> &claim)
      -> task_t<std::pair<std::size_t, receive_batch_budget_t>> {
        return dispatch_user_spot_batch (
          store, materializer, user_spot_closer, actor_destroy_target, actor_create_target,
          actor_join_target, session_route_owner_resolver, message_follow_handler,
          bound_session_operations, late_session_route_update_reporter, infrastructure_budget,
          count, claim);
    };
    do {
        {
            const auto release_claim = [this] (mesh::service_mailbox_claim_t *owned) {
                (void) _transport->mailbox ().release (*owned);
            };
            const std::unique_ptr<mesh::service_mailbox_claim_t, decltype (release_claim)>
              claim_owner (claim.get (), release_claim);
            std::tie (count, infrastructure_budget) = co_await dispatch_batch (claim);
        }
        if (infrastructure_budget.exhausted ())
            break;
        claim.reset ();
    } while ((claim = _transport->mailbox ().try_claim (
                mesh::service_mailbox_domain_t::infrastructure,
                dispatch_limits::receive_batch_messages, dispatch_limits::receive_batch_bytes)));
    co_return count;
}

task_t<std::optional<stateful::object_ref_t>>
public_host_runtime_t::resolve_actor_async (const actor_ref_t &actor) const
{
    auto current = co_await resolve_actor_async (std::string (actor.actor_id ().value ()));
    if (current && current->object_generation != actor.object_generation ())
        co_return std::nullopt;
    co_return current;
}


task_t<std::optional<stateful::object_ref_t>>
public_host_runtime_t::resolve_actor_async (std::string actor_id) const
{
    return _spot_actor_index_lane.run_task (
      [this, actor_id = std::move (actor_id)] () -> std::optional<stateful::object_ref_t> {
          const auto found = _actors.find (actor_id);
          if (found == _actors.end ()) {
              return std::nullopt;
          }
          return found->second.second;
      });
}

task_t<std::optional<stateful::object_ref_t>>
public_host_runtime_t::resolve_spot_async (std::string spot_id) const
{
    return _objects.resolve_spot_async (std::move (spot_id));
}

actor_ref_t public_host_runtime_t::framework_actor_ref (const stateful::object_ref_t &object,
                                                        std::string actor_type) const
{
    return ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid_t::from_string (object.node_id), std::move (actor_type), object.key,
      object.object_generation);
}

} // namespace zlink::framework::runtime::host

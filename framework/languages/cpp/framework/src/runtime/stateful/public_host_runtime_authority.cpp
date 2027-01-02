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
#include "runtime/timers/async_delay.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/client_server/client_server_reply_queue.hpp"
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
foundation::operation_terminal_t creation_terminal (foundation::operation_terminal_t terminal,
                                                    const foundation::completion_payload_t &payload)
{
    // Location runtime §7 permits another candidate only before submission.
    if (terminal == foundation::operation_terminal_t::route_unavailable
        && payload.submitted_to_binding)
        return foundation::operation_terminal_t::transport_failed;
    return terminal;
}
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


// The retained activation carries the Instance Spot v1 envelope, so the message
// name and flow fields for diagnostics come from its header (#4546).
struct activation_application_identity_t
{
    std::string packet_name;
    std::optional<std::string> flow_id;
    std::optional<flow_origin_t> flow_origin;
};

activation_application_identity_t
activation_application_identity (const protocol::instance_activation_message_t &command)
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

std::stop_token public_host_runtime_t::relocation_stop_token () const noexcept
{
    return _delay_owner ? _delay_owner->relocation_stop_token () : std::stop_token{};
}

void public_host_runtime_t::configure_location_execution (
  std::function<std::chrono::steady_clock::time_point ()> clock,
  std::function<task_t<runtime::serial_execution_queue_t::ready_confirmation_t> (
    stateful::object_ref_t)> observer,
  std::function<object_creation_t ()> begin_creation)
{
    if (!clock || !observer)
        throw std::invalid_argument (
          "Location execution observation requires a clock and an owner");
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started)
            throw std::logic_error ("Location execution must be configured before host start");
        _location_execution_clock = std::move (clock);
        _store_ready_observer = std::move (observer);
        _begin_creation = std::move (begin_creation);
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
        if (sources && (!owner || owner->owner_id.empty () || owner->lease_generation <= 0))
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "Location admission is closed");
        if (query.disconnect_notification) {
            // The capturing Actor host owns the frozen relay fence. The original
            // transport reply token and the Session identity in the body stay intact.
            query.source_original = mesh::local_request_source_t{owner};
            query.source_node_routing_id = std::move (query.target_node_routing_id);
            query.source_node_generation = query.target_node_generation;
        }
        if (query.direct_bound_session_send && query.source_session_routing_id && owner
            && !owner->owner_id.empty () && owner->lease_generation > 0 && _bound_session_operations
            && _bound_session_operations->bound_session_send_source) {
            if (auto bound_source = _bound_session_operations->bound_session_send_source (
                  query.target.key, query.target.object_generation, query.source_node_routing_id,
                  query.source_node_generation, *query.source_session_routing_id,
                  query.source_binding_generation)) {
                return task_t<authority_t> (
                  result_t<authority_t>::success (stateful::accepted_record_authority_t{
                    std::move (*bound_source),
                    static_cast<std::uint64_t> (owner->lease_generation)}));
            }
        }
        const auto finish =
          [owner = std::move (owner)] (stateful::accepted_record_authority_query_t query) {
              authority_t accepted;
              if (owner && !owner->owner_id.empty () && owner->lease_generation > 0
                  && query.source_original) {
                  protocol::request_source_fence_t source;
                  if (const auto *reference =
                        std::get_if<mesh::local_request_source_t> (&*query.source_original)) {
                      if (!reference->lease)
                          return task_t<authority_t> (
                            result_t<authority_t>::success (std::move (accepted)));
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

task_t<stateful::stateful_error_t> public_host_runtime_t::destroy_application_actor_async (
  std::string actor_id, std::uint64_t object_generation, std::optional<std::uint64_t> owner)
{
    return remove_application_actor_async (
      std::move (actor_id), object_generation,
      stateful::stateful_object_runtime_t::destroy_mode_t::immediate, owner);
}

task_t<stateful::stateful_error_t> public_host_runtime_t::discard_application_actor_async (
  std::string actor_id, std::uint64_t object_generation, std::optional<std::uint64_t> owner)
{
    return remove_application_actor_async (
      std::move (actor_id), object_generation,
      stateful::stateful_object_runtime_t::destroy_mode_t::discard, owner);
}

task_t<stateful::stateful_error_t> public_host_runtime_t::finish_closing_actor_async (
  std::string actor_id, std::uint64_t object_generation, std::optional<std::uint64_t> owner)
{
    return remove_application_actor_async (
      std::move (actor_id), object_generation,
      stateful::stateful_object_runtime_t::destroy_mode_t::finish_closing, owner);
}

task_t<stateful::stateful_error_t> public_host_runtime_t::remove_application_actor_async (
  std::string actor_id,
  std::uint64_t object_generation,
  stateful::stateful_object_runtime_t::destroy_mode_t mode,
  std::optional<std::uint64_t> owner)
{
    const auto host = shared_from_this ();
    stateful::object_ref_t object;
    const auto generation_stale = co_await host->_spot_actor_index_lane.run_task ([&] {
        const auto found = host->_actors.find (std::string (actor_id));
        if (found != host->_actors.end ()) {
            if (found->second.second.object_generation != object_generation
                || (owner && found->second.second.authority_owner_generation > *owner))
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
        if (local->object_generation != object_generation
            || (owner && local->authority_owner_generation > *owner))
            co_return stateful::stateful_error_t::generation_stale;
        object = *local;
    }
    const auto destroyed = co_await host->_objects.destroy_actor_async (
      object, mode,
      host->_delay_owner ? host->_delay_owner->relocation_stop_token () : std::stop_token{});
    if (destroyed != stateful::stateful_error_t::none)
        co_return destroyed;
    co_await host->_spot_actor_index_lane.run_task ([&] {
        const auto found = host->_actors.find (std::string (actor_id));
        if (found != host->_actors.end () && found->second.second == object)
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

void public_host_runtime_t::configure_target_reservation_hooks (
  std::shared_ptr<unconfirmed_reservation_tracker_t> tracker,
  std::function<bool ()> owns_live,
  std::function<std::function<void ()> (std::function<void ()>)> on_owner_lease_ended,
  std::function<task_t<void> (discarded_reservation_t)> cleanup_reservation,
  std::function<std::optional<location_owner_token_t> ()> reply_owner)
{
    _lifecycle_configuration_lane.run_sync ([&] {
        _target_reservation_tracker = std::move (tracker);
        _target_reply_owner = std::move (reply_owner);
        _target_owns_live = std::move (owns_live);
        _target_on_owner_lease_ended = std::move (on_owner_lease_ended);
        _target_cleanup_reservation = std::move (cleanup_reservation);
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
  std::function<std::optional<location_owner_token_t> ()> owner,
  instance_spot_activation_materializer_t materializer)
{
    if (!store || !owner || !materializer)
        throw std::invalid_argument ("Instance Spot operations require a Location Store, "
                                     "an owner lease resolver, and a materializer");
    _lifecycle_configuration_lane.run_sync ([&] {
        if (_started)
            throw std::logic_error ("Instance Spot operations must be configured before start");
        _user_spot_store = std::move (store);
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

task_t<bool> public_host_runtime_t::activate_instance_spot_remote (
  const zlink::routing_id_t &target_node,
  protocol::instance_spot_activation_header_t request,
  std::optional<std::map<std::string, std::string>> metadata,
  protocol::application_payload_t application_payload,
  std::chrono::milliseconds timeout,
  instance_spot_activation_completion_t completion)
{
    if (!completion)
        throw std::invalid_argument ("Instance Spot activation completion is required");
    co_return co_await _transport->request_instance_spot_activation (
      target_node.to_bytes (), std::move (request), std::move (metadata),
      std::move (application_payload), timeout,
      foundation::completion_sink_t::with_reply (
        [completion =
           std::move (completion)] (foundation::operation_terminal_t terminal,
                                    foundation::completion_payload_t reply_payload) mutable {
            const auto *reply = reply_payload.reply_status ();
            std::optional<protocol::application_payload_t> application_reply;
            if (reply_payload.application ())
                application_reply = std::move (*reply_payload.application ());
            completion (terminal, reply ? *reply : protocol::reply_header_t{},
                        std::move (application_reply));
        }));
}

task_t<bool> public_host_runtime_t::send_instance_spot_activation_remote (
  const zlink::routing_id_t &target_node,
  protocol::instance_spot_activation_header_t request,
  std::optional<std::map<std::string, std::string>> metadata,
  protocol::application_payload_t application_payload)
{
    co_return co_await _transport->send_instance_spot_activation (
      target_node.to_bytes (), std::move (request), std::move (metadata),
      std::move (application_payload));
}

task_t<bool>
public_host_runtime_t::create_user_spot_remote (const zlink::routing_id_t &target_node,
                                                protocol::user_spot_create_header_t request,
                                                std::vector<std::uint8_t> creation_payload,
                                                std::chrono::milliseconds timeout,
                                                user_spot_create_completion_t completion)
{
    if (!completion)
        throw std::invalid_argument ("User Spot create completion is required");
    co_return co_await _transport->request_user_spot_create (
      target_node.to_bytes (), std::move (request), std::move (creation_payload), timeout,
      foundation::completion_sink_t::with_reply (
        [completion =
           std::move (completion)] (foundation::operation_terminal_t terminal,
                                    foundation::completion_payload_t reply_payload) mutable {
            terminal = creation_terminal (terminal, reply_payload);
            if (!reply_payload.frame ()) {
                completion (terminal,
                            detail::propagate_failure<protocol::user_spot_create_reply_t> (
                              reply_payload.frame (), "User Spot creation failed"),
                            std::nullopt);
                return;
            }
            std::optional<protocol::application_payload_t> application_reply;
            if (reply_payload.application ())
                application_reply = std::move (*reply_payload.application ());
            completion (terminal,
                        result_t<protocol::user_spot_create_reply_t>::success (
                          reply_payload.take_typed_reply<protocol::user_spot_create_reply_t> ()),
                        std::move (application_reply));
        }));
}

task_t<bool>
public_host_runtime_t::create_actor_remote (zlink::routing_id_t target_node,
                                            protocol::actor_create_header_t request,
                                            std::vector<std::uint8_t> creation_payload,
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
            if (result.suppress_reply) {
                completion (foundation::operation_terminal_t::transport_failed,
                            std::move (result.reply), std::nullopt);
                return;
            }
            completion (foundation::operation_terminal_t::completed, std::move (result.reply),
                        std::move (result.application_reply));
        };
        try {
            target (request, std::move (creation_payload), forward);
        }
        catch (const std::exception &) {
            actor_create_operation_result_t result;
            result.reply.header = {
              request.correlation, protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
              static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED)};
            forward (std::move (result));
        }
        catch (...) {
            actor_create_operation_result_t result;
            result.reply.header = {
              request.correlation, protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
              static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED)};
            forward (std::move (result));
        }
        co_return true;
    }
    co_return co_await _transport->request_actor_create (
      target_node.to_bytes (), std::move (request), std::move (creation_payload), timeout,
      foundation::completion_sink_t::with_reply (
        [completion =
           std::move (completion)] (foundation::operation_terminal_t terminal,
                                    foundation::completion_payload_t reply_payload) mutable {
            std::optional<protocol::application_payload_t> application_reply;
            if (reply_payload.application ())
                application_reply = std::move (*reply_payload.application ());
            completion (creation_terminal (terminal, reply_payload),
                        reply_payload.take_typed_reply<protocol::actor_create_reply_t> (),
                        std::move (application_reply));
        }));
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
      foundation::completion_sink_t::with_reply (
        [completion =
           std::move (completion)] (foundation::operation_terminal_t terminal,
                                    foundation::completion_payload_t reply_payload) mutable {
            completion (terminal,
                        reply_payload.take_typed_reply<protocol::user_spot_close_reply_t> ());
        }));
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
    if (previous && previous->second.object_generation >= reserved.object_generation) {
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
    co_await publish_reserved_actor_async (actor_type, reserved, previous, created.factory_owner);
    co_return actor_handle_t (host, framework_actor_ref (reserved, actor_type), reserved);
}

task_t<void> public_host_runtime_t::publish_reserved_actor_async (
  std::string actor_type,
  stateful::object_ref_t reserved,
  std::optional<std::pair<std::string, stateful::object_ref_t>> previous,
  bool factory_owner)
{
    const auto object = co_await _objects.find_async (stateful::object_kind_t::actor, reserved.key);
    if (!object || *object != reserved)
        throw std::runtime_error ("reserved framework Actor authority is unavailable");
    const bool published = co_await _spot_actor_index_lane.run_task ([&] {
        const auto found = _actors.find (reserved.key);
        if (found != _actors.end () && found->second.second != reserved
            && (!previous || found->second != *previous))
            return false;
        _actors.insert_or_assign (reserved.key, std::make_pair (actor_type, reserved));
        return true;
    });
    if (!published) {
        if (factory_owner)
            co_await _objects.destroy_actor_async (reserved);
        throw std::runtime_error ("reserved Actor reference changed during creation");
    }
}

task_t<void> public_host_runtime_t::dispatch_instance_spot_activation (
  protocol::instance_activation_message_t command,
  std::shared_ptr<const mesh::service_mailbox_reply_target_t> mailbox_record,
  std::function<void (instance_spot_activation_result_t)> done,
  std::optional<mesh::service_mailbox_record_t> input,
  bool replaced)
{
    auto lifetime = shared_from_this ();
    auto owned_command =
      std::make_shared<protocol::instance_activation_message_t> (std::move (command));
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
        if (result.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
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
        if (result.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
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
    std::shared_ptr<instance_activation_operation_t> creator;
    std::optional<std::chrono::steady_clock::time_point> request_deadline;
    std::shared_ptr<instance_activation_operation_t> previous;
    const auto &header = owned_command->activation;
    auto operation_key = header.operation == protocol::wire_operation_id_t{}
                           ? std::string{}
                           : wire_operation_key (header.source_node_routing_id,
                                                 header.source_node_generation, header.operation);
    bool duplicate = false;
    try {
        if (header.request && header.target.authority_owner_generation != 0
            && owned_command->application_payload.packet_name ()
                 == protocol::framework_multipart_packet_name_text ()) {
            auto receipt = messaging::request_receipt_t::now ();
            if (input) {
                if (const auto *at =
                      std::get_if<std::chrono::steady_clock::time_point> (&input->received_at)) {
                    receipt.utc -= std::chrono::duration_cast<std::chrono::system_clock::duration> (
                      receipt.at - *at);
                    receipt.at = *at;
                }
            }
            const auto envelope = messaging::envelope_codec_t{}.decode_header (
              protocol::decode_application_header (owned_command->application_payload), false);
            if (envelope && envelope.value ().deadline)
                request_deadline = client_server::request_deadline (
                  std::string_view (*envelope.value ().deadline), receipt);
        }
        previous = co_await _lifecycle_configuration_lane.run_task ([&] {
            // A first request needs a Missing read to prove that this run can be excluded (§7.1).
            const bool first_request =
              header.request && header.target.authority_owner_generation == 0;
            const auto found = _instance_spot_activation_admissions.find (spot_id);
            if (_closing || !_started
                || (_options.mesh.shutdown_admission_seal->load (std::memory_order_acquire)
                    && (!first_request || found != _instance_spot_activation_admissions.end ())))
                throw framework_exception_t (framework_error_kind_t::shutting_down,
                                             "Instance Spot activation target stopped");
            std::shared_ptr<instance_activation_operation_t> tail;
            if (found != _instance_spot_activation_admissions.end ()) {
                tail = found->second;
                creator = tail->creator.lock ();
                if (creator && creator->admission.task ().await_ready ()) {
                    creator.reset ();
                }
            }
            // Location runtime §7.1: until the creator opens the queue, an operation that
            // arrives again is dropped by its identity alone. Its first copy owns the reply.
            // A message placed again after a Close is still the same accepted copy.
            auto received = creator ? creator->received : tail ? tail->received : nullptr;
            if (received && !replaced && !operation_key.empty ()) {
                const auto found_received = received->find (operation_key);
                if (found_received != received->end ()) {
                    const auto admitted = found_received->second.lock ();
                    if (!admitted || admitted->admission.task ().await_ready ())
                        received->erase (found_received);
                    else
                        duplicate = true;
                }
            }
            if (duplicate)
                return std::shared_ptr<instance_activation_operation_t>{};
            operation = std::make_shared<instance_activation_operation_t> ();
            operation->creator = creator;
            operation->received =
              received ? received
                       : std::make_shared<std::unordered_map<
                           std::string, std::weak_ptr<instance_activation_operation_t>>> ();
            operation->received_key = operation_key;
            if (!operation_key.empty ())
                operation->received->insert_or_assign (operation_key, operation);
            return std::exchange (_instance_spot_activation_admissions[spot_id], operation);
        });
    }
    catch (...) {
        fail_activation (std::current_exception ());
        co_return;
    }
    if (duplicate)
        co_return;
    const auto metric =
      _instance_admission_metrics.find (owned_command->activation.target.stable_type);
    if (metric != _instance_admission_metrics.end () && metric->second->enabled ()) {
        const auto metrics = metric->second;
        const auto payload_bytes = owned_command->application_payload.payload_view ().size ();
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
    auto observed = [] (auto host, task_t<instance_activation_admission_t> admitted,
                        std::shared_ptr<detail::deadline_state_t> deadline,
                        std::shared_ptr<instance_activation_operation_t> operation,
                        std::shared_ptr<instance_activation_operation_t> previous,
                        auto record_activation, auto deliver_terminal) -> task_t<void> {
        const auto result = co_await runtime::await_result (std::move (admitted));
        deadline->cancelled.store (true, std::memory_order_release);
        detail::deadline_scheduler_t::instance ().wake ();
        co_await host->_lifecycle_configuration_lane.run_task ([operation] {
            if (operation->received && !operation->received_key.empty ()) {
                const auto received = operation->received->find (operation->received_key);
                if (received != operation->received->end ()
                    && received->second.lock () == operation)
                    operation->received->erase (received);
            }
        });
        // Spot address messaging §5. A terminal can precede its FIFO position.
        if (previous) {
            auto ordered = previous->ordered.task ();
            detail::observe_task_terminal (ordered, [operation] (const result_t<void> &) {
                operation->ordered.complete (result_t<void>::success ());
            });
        } else {
            operation->ordered.complete (result_t<void>::success ());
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
    }(lifetime, admission->task (), deadline, operation, previous, record_activation,
                                                                       deliver_terminal);
    const auto reply_terminal = [admission,
                                 deliver_terminal] (instance_spot_activation_result_t result) {
        auto completed = admission->task ();
        // A factory can fail before queue admission. Its application error is a
        // successful wire reply, but it still settles the pending admission.
        if (!completed.await_ready ()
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
    // Set by the deadline or by the Ready submission of this activation, whichever is first.
    auto deadline_settled = std::make_shared<std::atomic_bool> (false);
    const auto arm_activation_deadline = [owned_command, admission, deadline, request_deadline,
                                          deadline_settled] {
        if (admission->task ().await_ready ())
            return;
        const auto deadline_at = request_deadline
                                   ? *request_deadline
                                   : messaging::request_deadline_from_unix_ms (
                                       owned_command->activation.target.deadline_unix_ms);
        if (deadline_at <= std::chrono::steady_clock::now ()) {
            deadline_settled->store (true, std::memory_order_release);
            admission->complete (result_t<instance_activation_admission_t>::failure (
              framework_error_kind_t::deadline_exceeded,
              "Instance Spot activation deadline expired"));
            return;
        }
        detail::deadline_scheduler_t::instance ().schedule (
          deadline_at, deadline, [weak = std::weak_ptr (admission), deadline_settled] {
              if (deadline_settled->exchange (true, std::memory_order_acq_rel))
                  return;
              if (auto current = weak.lock ())
                  current->complete (result_t<instance_activation_admission_t>::failure (
                    framework_error_kind_t::deadline_exceeded,
                    "Instance Spot activation deadline expired"));
          });
    };
    if (request_deadline || (header.request && header.target.authority_owner_generation == 0))
        arm_activation_deadline ();
    const bool detached = input.has_value () || header.message_follow_hop_count != 0;
    auto dispatch = task_t<void> (result_t<void>::success ());
    if (!admission->task ().await_ready ())
        dispatch = dispatch_instance_spot_activation_core (
          owned_command, mailbox_record, reply_terminal, operation, creator, previous,
          std::move (input), request_deadline, std::move (operation_key), arm_activation_deadline,
          deadline_settled);
    auto completion = [] (auto host, auto operation, auto previous, std::string spot_id,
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
            if (operation->received && !operation->received_key.empty ()) {
                const auto received = operation->received->find (operation->received_key);
                if (received != operation->received->end ()
                    && received->second.lock () == operation)
                    operation->received->erase (received);
            }
            auto &admissions = host->_instance_spot_activation_admissions;
            const auto found = admissions.find (spot_id);
            if (found != admissions.end () && found->second == operation)
                admissions.erase (found);
        });
        operation->terminal.complete (result_t<void>::success ());
        observed_result.value ();
    }(lifetime, std::move (operation), std::move (previous), spot_id, reply_terminal,
                                                 std::move (dispatch), std::move (observed));
    if (detached) {
        detail::observe_task_terminal (completion, [lifetime] (const result_t<void> &result) {
            if (!result)
                lifetime->_options.mesh.runtime_failures->report (result.exception ());
        });
        co_return;
    }
    co_await std::move (completion);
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
                  expired, protocol::pb::FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST);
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
        if (_bound_session_operations)
            bound_session_operations = *_bound_session_operations;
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
      object.object_generation,
      object.mesh_name.empty () ? _options.mesh.descriptor.mesh_name : object.mesh_name);
}

} // namespace zlink::framework::runtime::host

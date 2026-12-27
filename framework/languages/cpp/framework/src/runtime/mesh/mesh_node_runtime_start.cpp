/* SPDX-License-Identifier: Elastic-2.0 */

#include "service-wire-v1.pb.h"

#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/execution/task_result.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <limits>
#include <random>
#include <set>
#include <string_view>
#include <utility>

namespace zlink::framework::detail
{

using mesh_node_runtime_internal::configuration_error;
namespace mesh_endpoint_notation = mesh_node_runtime_internal::mesh_endpoint_notation;

namespace
{
std::uint64_t make_lifecycle_generation ()
{
    static std::atomic_uint64_t counter{1};
    const auto random = (static_cast<std::uint64_t> (std::random_device{}()) << 32u)
                        ^ static_cast<std::uint64_t> (std::random_device{}());
    const auto time =
      static_cast<std::uint64_t> (std::chrono::steady_clock::now ().time_since_epoch ().count ());
    // Deferred Join completion IDs reserve bit 63, so generated MeshNode generations fit in 63 bits.
    auto value = (random ^ time ^ counter.fetch_add (1, std::memory_order_relaxed))
                 & static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ());
    return value == 0 ? 1 : value;
}

} // namespace

task_t<void> mesh_node_runtime_t::start (
  host::public_host_runtime_t::relocation_gate_t relocation_gate,
  host::public_host_runtime_t::native_spot_target_t native_spot_target,
  runtime::mesh::service_mailbox_t::application_dispatch_t relocation_resume)
{
    if (_node) {
        co_return;
    }

    std::shared_ptr<handler_group_options_state_t> handler_groups;
    std::vector<std::pair<std::string, std::string>> mesh_handler_groups;
    const auto [spot_state, instance_idle_timeout] = co_await _state->lane.run_task ([&] {
        handler_groups = _state->handler_groups;
        if (handler_groups) {
            for (const auto &[channel_name, channel] : _state->channels) {
                if (channel.server && !channel.handler_group.empty ()) {
                    mesh_handler_groups.emplace_back (channel_name, channel.handler_group);
                }
            }
        }
        return std::pair{_state->spot_state, _state->instance_spot_idle_timeout};
    });
    if (handler_groups) {
        for (const auto &[channel_name, group_name] : mesh_handler_groups) {
            mesh_channel_server_builder_t channel (_state, channel_name);
            handler_groups->install_mesh_handlers (group_name, channel);
        }
    }

    auto [spot_snapshot, stateful_capabilities] = co_await spot_state->lane.run_task ([&] {
        spot_state->instance_spot_idle_timeout = instance_idle_timeout;
        const auto &snapshot = spot_state->snapshot;
        std::vector<runtime::mesh::service_stateful_capability_t> capabilities;
        const auto record = [&] (::zlink::framework::service::v1::StatefulObjectKind kind,
                                 const std::string &type, factory_relocation_kind_t relocation) {
            const auto policy = relocation == factory_relocation_kind_t::preserve_state
                                  ? maintenance_policy_kind_t::snapshot
                                : relocation == factory_relocation_kind_t::recreate
                                  ? maintenance_policy_kind_t::recreate
                                  : maintenance_policy_kind_t::disabled;
            capabilities.push_back ({kind, type, policy});
        };
        for (const auto &type : snapshot.actor_types) {
            const auto factory = spot_state->actor_factories.find (type);
            record (::zlink::framework::service::v1::STATEFUL_OBJECT_KIND_ACTOR, type,
                    factory == spot_state->actor_factories.end ()
                      ? factory_relocation_kind_t::disabled
                      : factory->second.relocation.kind);
        }
        for (const auto &type : snapshot.spot_names) {
            if (snapshot.entry_spot_name == type)
                continue;
            const auto instance = std::ranges::find (snapshot.instance_spot_names, type)
                                  != snapshot.instance_spot_names.end ();
            const auto factory = spot_state->spot_factory_relocations.find (type);
            record (instance ? ::zlink::framework::service::v1::STATEFUL_OBJECT_KIND_INSTANCE_SPOT
                             : ::zlink::framework::service::v1::STATEFUL_OBJECT_KIND_USER_SPOT,
                    type,
                    factory == spot_state->spot_factory_relocations.end ()
                      ? factory_relocation_kind_t::disabled
                      : factory->second.kind);
        }
        std::ranges::sort (capabilities, [] (const auto &left, const auto &right) {
            return std::tie (left.kind, left.type) < std::tie (right.kind, right.type);
        });
        return std::make_pair (snapshot, std::move (capabilities));
    });
    auto [node_options, mesh_name, routing_id] = co_await _state->lane.run_task ([&] {
        if (const auto options = _state->framework_options.lock ()) {
            if (!_state->bind_host_override) {
                _state->bind_host = options->bind_host;
            }
            if (!_state->advertise_host_override) {
                _state->advertise_host = options->advertise_host;
            }
        }
        if (_state->listen_port) {
            _state->listen_endpoint = mesh_endpoint_notation::normalize_endpoint (
              "tcp://" + mesh_endpoint_notation::bracket_ipv6_host (_state->bind_host) + ":"
              + std::to_string (*_state->listen_port));
        }
        if (_state->mesh_name.empty ()) {
            throw configuration_error ("MeshName is required");
        }
        if (_state->listen_endpoint.empty ()) {
            throw configuration_error ("MeshNode listen endpoint is required");
        }
        if (!_state->core_context) {
            throw configuration_error ("MeshNode shared Core Context is required");
        }
        for (const auto &[channel_name, channel] : _state->channels) {
            if (!channel.role_selected)
                throw configuration_error ("RouteMesh channel requires a Client or Server role: "
                                           + channel_name);
        }
        if (_state->object_role == object_role_t::client && _state->has_node_direct_handler) {
            throw configuration_error (
              "Object Client cannot register application Node direct handlers");
        }
        if (_state->socket.receive_timeout
            && (_state->socket.receive_timeout->count () <= 0
                || _state->socket.receive_timeout->count () > std::numeric_limits<int>::max ())) {
            throw configuration_error (
              "MeshNode receive timeout must be between 1 and INT_MAX milliseconds");
        }

        std::vector<runtime::mesh::service_channel_descriptor_t> channels;
        channels.reserve (_state->channels.size ());
        for (const auto &[channel_name, channel] : _state->channels) {
            if (channel.server)
                channels.push_back (
                  runtime::mesh::service_channel_descriptor_t{channel_name, channel.weight});
        }
        std::sort (channels.begin (), channels.end (),
                   [] (const auto &left, const auto &right) { return left.name < right.name; });
        std::set<std::string> stable_types (spot_snapshot.actor_types.begin (),
                                            spot_snapshot.actor_types.end ());
        stable_types.insert ("framework.spot");
        const auto &prefix = _state->automatic_routing_id_prefix
                               ? *_state->automatic_routing_id_prefix
                               : _state->mesh_name;
        const auto routing_id =
          _state->routing_id ? *_state->routing_id : new_automatic_routing_id (prefix);
        std::set<std::string> spot_types (spot_snapshot.spot_names.begin (),
                                          spot_snapshot.spot_names.end ());
        auto native_options = runtime::mesh::raw_mesh_node_options_t{
          runtime::mesh::service_node_descriptor_t{
            .mesh_name = _state->mesh_name,
            .node_routing_id = routing_id.to_bytes (),
            .lifecycle_generation = make_lifecycle_generation (),
            .descriptor_revision = 1,
            .advertised_endpoint = _state->listen_endpoint,
            .channels = std::move (channels),
            .state = runtime::mesh::service_node_state_t::preparing,
            .spot_types = {spot_types.begin (), spot_types.end ()},
            .stateful_capabilities = std::move (stateful_capabilities),
            .object_role = _state->object_role == object_role_t::client
                             ? runtime::mesh::service_object_role_t::client
                           : _state->object_role == object_role_t::server
                             ? runtime::mesh::service_object_role_t::server
                             : runtime::mesh::service_object_role_t::none,
            .placement_weight = _state->placement_weight},
          _state->advertise_host, _state->socket.receive_timeout, _state->auto_hwm_profile,
          _state->application_jobs};
        native_options.runtime_failures = _state->spot_state->runtime_failures ();
        if (const auto &monitoring = _state->spot_state->monitoring)
            native_options.metric_provider = monitoring->metric_provider;
        if (const auto *locations = _state->spot_state->location_lifecycle) {
            const auto right = locations->execution_runtime ().execution_right ();
            const auto connection =
              [mesh_name = _state->mesh_name] (const std::vector<std::uint8_t> &node,
                                               std::span<const std::uint8_t> connection_id) {
                  return runtime::peer_connection_t{
                    mesh_name, node, {connection_id.begin (), connection_id.end ()}};
              };
            native_options.store_time = [right] { return right->direct_store_time (); };
            native_options.probe_acknowledged =
              [right, connection] (
                const std::vector<std::uint8_t> &node, std::span<const std::uint8_t> connection_id,
                std::uint64_t confirmation, const std::optional<runtime::store_time_t> &news) {
                  right->probe_acknowledged (connection (node, connection_id), confirmation, news);
              };
            native_options.peer_changed =
              [right, connection] (const std::vector<std::uint8_t> &node,
                                   const std::vector<std::uint8_t> &connection_id, bool ready) {
                  if (ready)
                      right->peer_ready (connection (node, connection_id));
                  else
                      right->peer_closed (connection (node, connection_id));
              };
        }
        auto options = host::host_options_t{
          std::move (native_options), spot_snapshot.entry_spot_name.value_or ("entry"),
          std::move (stable_types),   _owner_lease_fencing_margin,
          _state->core_context,       _session_relocation_seal_timeout};
        const auto spot_state = _state->spot_state;
        options.user_spot_execution_mode = [spot_state] (std::string_view stable_type) {
            const auto found =
              spot_state->snapshot.spot_execution_modes.find (std::string (stable_type));
            if (found == spot_state->snapshot.spot_execution_modes.end ())
                return std::optional<user_spot_execution_mode_t>{};
            return std::optional{found->second};
        };
        return std::make_tuple (std::move (options), _state->mesh_name, routing_id);
    });
    node_options.mesh.shutdown_admission_seal = co_await spot_state->lane.run_task ([&] {
        spot_state->snapshot.routing_id = routing_id;
        return spot_state->drain_flag;
    });
    node_options.mesh.dispatch = spot_state->dispatch;
    co_await _state->lane.run_task ([&] {
        for (const auto &[name, _] : _state->channels)
            node_options.mesh.metric_channel_names.push_back (name);
        const bool manual = !_state->peer_connections.empty ()
                            || !spot_snapshot.router_manual_connections.empty ()
                            || !spot_snapshot.router_manual_rid_connections.empty ();
        node_options.mesh.metric_source =
          _user_spot_store ? (manual ? "manual_and_redis" : "redis") : "manual";
    });
    const auto metric_provider = node_options.mesh.metric_provider;
    auto node = std::make_shared<host::public_host_runtime_t> (std::move (node_options));
    if (_operation_owner_resolver)
        node->transport ().set_operation_owner_resolver (_operation_owner_resolver);
    if (spot_state->location_lifecycle) {
        co_await spot_state->location_lifecycle->execution_runtime ().on_execution_discard (
          [weak = std::weak_ptr (spot_state)] (auto allowed) -> task_t<void> {
              if (auto state = weak.lock ())
                  return spot_node_runtime_t (state).request_location_execution_discard (
                    std::move (allowed));
              return task_t<void> (result_t<void>::success ());
          },
          [weak = std::weak_ptr (spot_state)] (authority_key_t key, authority_snapshot_t snapshot) {
              if (auto state = weak.lock ())
                  spot_node_runtime_t (state).observe_location_authority (
                    std::move (key), std::move (snapshot),
                    state->location_lifecycle->execution_runtime ().owner_id ());
          },
          [weak = std::weak_ptr (spot_state)] {
              if (auto state = weak.lock ())
                  spot_node_runtime_t (state).resume_location_execution ();
          },
          [weak = std::weak_ptr (spot_state)] (isolated_authorities_t ids,
                                               runtime::isolation_attempt_t attempt) {
              if (auto state = weak.lock ())
                  return spot_node_runtime_t (state).isolate_location_execution (
                    std::move (ids), std::move (attempt));
              return task_t<std::set<std::string>> (result_t<std::set<std::string>>::success ({}));
          });
        co_await spot_state->location_lifecycle->execution_runtime ().on_peer_confirmation (
          [weak = std::weak_ptr (node), mesh = std::string (mesh_name)] (
            const runtime::peer_connection_t &connection, std::uint64_t confirmation) {
              const auto host = weak.lock ();
              if (host && connection.mesh_name == mesh)
                  host->transport ().confirm_peer (
                    connection.node_routing_id, connection.connection_id, confirmation,
                    runtime::mesh::service_liveness_registry_t::clock_t::now ());
          });
        node->configure_location_execution (
          spot_state->location_lifecycle->execution_runtime ().execution_clock (),
          [weak = std::weak_ptr (spot_state)] (runtime::stateful::object_ref_t object) {
              const auto state = weak.lock ();
              if (!state)
                  return task_t<runtime::serial_execution_queue_t::ready_confirmation_t> (
                    result_t<runtime::serial_execution_queue_t::ready_confirmation_t>::success (
                      {}));
              return spot_node_runtime_t (state).prepare_store_ready (std::move (object));
          },
          [weak = std::weak_ptr (spot_state)] {
              const auto state = weak.lock ();
              return state && state->location_lifecycle
                       ? state->location_lifecycle->execution_runtime ().begin_creation ()
                       : runtime::object_creation_t{};
          });
    }
    if (_delay_owner)
        node->set_delay_owner (*_delay_owner);
    /* flow-correlation §4: thread the flow-capture provider so the host's
     * cold decode paths skip flow validation/materialization at level Off. */
    node->set_flow_capture_provider (
      [spot_state] { return message_flow_tracer_t (spot_state->dispatch).flow_tracing (); });
    if (_spot_route_fence_resolver)
        node->configure_spot_route_fence_resolver (_spot_route_fence_resolver);
    if (_user_spot_store && _user_spot_materializer) {
        node->configure_user_spot_operations (_user_spot_store, _user_spot_materializer,
                                              _user_spot_closer);
    }
    if (_user_spot_store) {
        struct actor_destroy_target_t
        {
            static task_t<bool> run (std::shared_ptr<spot_node_builder_state_t> state,
                                     std::shared_ptr<location_repository_t> store,
                                     runtime::protocol::actor_route_fence_t fence)
            {
                const auto current =
                  co_await store->read_authority (runtime::actor_authority_key (fence.actor_id));
                const auto *snapshot = std::get_if<authority_snapshot_t> (&current);
                if (!snapshot)
                    co_return false;
                const auto &target = snapshot->allocation.target;
                if (snapshot->object_generation != fence.object_generation
                    || snapshot->authority_owner_generation != fence.authority_owner_generation
                    || target.node_lifecycle_generation != fence.target_node_generation
                    || target.owner.lease_generation <= 0
                    || static_cast<std::uint64_t> (target.owner.lease_generation)
                         != fence.owner_lease_generation
                    || zlink::routing_id_t::from (std::string (target.node_rid.value ()))
                           .to_bytes ()
                         != fence.target_node_routing_id)
                    co_return result_t<bool>::failure (framework_error_kind_t::invalid_operation,
                                                       "Actor destroy owner fence is stale");
                co_return co_await spot_node_runtime_t (std::move (state))
                  .destroy_actor (
                    actor_ref_access_t::make (target.node_rid, snapshot->allocation.stable_type,
                                              std::move (fence.actor_id), fence.object_generation,
                                              target.mesh_name),
                    std::nullopt, snapshot->store_version);
            }
        };
        node->configure_actor_destroy (
          [state = std::weak_ptr (spot_state), store = _user_spot_store] (auto fence) {
              return actor_destroy_target_t::run (lock_runtime_owner (state), store,
                                                  std::move (fence));
          });
    }
    if (_actor_create_target)
        node->configure_actor_create_operations (_actor_create_target);
    // actorJoin(28) receiver admission: self-contained (unlike actorCreate,
    // it needs no external Location Store / materializer), so it is always
    // wired here rather than gated on external configuration. The admission
    // is APPROVAL-ONLY (spec 15 §478-527): admit_wire_actor_join registers
    // the relocation temporary queue and prepared factory and replies
    // approval; actor construction/installation, target location claim,
    // membership CAS, and application dispatch belong to the later
    // transfer/commit stages (prepare/finalize on the actor transfer
    // coordinator). Route binding of wire-admitted actors remains deferred:
    // an admitted actor is not routable by a subsequent actorSend/actorRequest
    // until the transfer commit installs the route. The negotiated receive
    // chunk limit is carried into direct-transfer capture below.
    node->configure_actor_join_operations (
      [spot_state, routing_id,
       serializers = _serializers] (const runtime::protocol::actor_join_request_t &request,
                                    std::optional<runtime::protocol::application_payload_t> payload,
                                    host::actor_join_operation_target_completion_t completion) {
          spot_node_runtime_t spot (spot_state);
          spot.dispatch_wire_actor_join_admission (
            spot_id_t (request.target_spot.spot_id), request.actor.actor_id,
            [spot_state = spot_state, routing_id, request = request, payload = std::move (payload),
             serializers, completion] () mutable -> task_t<void> {
                const auto complete = std::move (completion);
                complete (co_await admit_wire_actor_join (std::move (spot_state), routing_id,
                                                          std::move (request), std::move (payload),
                                                          serializers));
                co_return;
            },
            [completion] (result_t<void> rejected) {
                completion (actor_join_typed_terminal (
                  detail::failure_kind (rejected),
                  rejected.error () ? detail::failure_code (*rejected.error ())
                                    : runtime::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED));
            });
      });
    node->configure_actor_left ([spot_state] (runtime::protocol::actor_left_command_t command,
                                              std::vector<std::uint8_t> sender,
                                              std::uint64_t sender_generation) {
        return spot_node_runtime_t (spot_state)
          .receive_actor_left (std::move (command), std::move (sender), sender_generation);
    });
    node->configure_actor_join_relocation (
      [spot_state] (const runtime::protocol::relocation_prepare_t &prepare, auto received_at,
                    auto deadline, auto ready) -> task_t<std::optional<result_t<void>>> {
          const spot_node_runtime_t spots (spot_state);
          co_return co_await spots.validate_actor_join_relocation_prepare (
            prepare, received_at, deadline, std::move (ready));
      },
      [spot_state] (runtime::stateful::frozen_object_state_t &frozen,
                    const runtime::stateful::object_ref_t &target,
                    const runtime::protocol::relocation_prepare_t &prepare,
                    std::chrono::steady_clock::time_point deadline, std::stop_token cancellation) {
          return spot_node_runtime_t (spot_state)
            .consume_actor_join_recovery_async (frozen, target, prepare, deadline, cancellation);
      },
      [spot_state] (const runtime::stateful::object_ref_t &target,
                    const runtime::protocol::relocation_prepare_t &prepare) {
          return spot_node_runtime_t (spot_state).actor_relocation_target_spot (target, prepare);
      },
      [spot_state] (const std::string &stable_type, const runtime::stateful::object_ref_t &target,
                    const std::string &handoff_id) {
          return spot_node_runtime_t (spot_state)
            .discard_actor_join_recovery_async (stable_type, target, handoff_id);
      },
      [spot_state] (const runtime::stateful::object_ref_t &target,
                    std::uint64_t target_node_generation,
                    std::uint64_t target_owner_lease_generation) {
          return spot_node_runtime_t (spot_state)
            .adopt_committed_actor_relocation_authority (target, target_node_generation,
                                                         target_owner_lease_generation);
      },
      [spot_state] {
          return spot_node_runtime_t (spot_state).discard_unclaimed_actor_admissions_async ();
      });
    if (_instance_spot_materializer) {
        node->configure_instance_spot_operations (_user_spot_store, _instance_spot_owner,
                                                  _instance_spot_materializer);
    }
    if (_session_route_owner_resolver)
        node->configure_session_route_owner (_session_route_owner_resolver);
    std::visit (
      [this, &node] (const auto &configuration) {
          if (configuration)
              node->configure_stateful_dispatch (configuration, _request_sources);
      },
      _stateful_dispatch_configuration);
    if (_bound_session_operations)
        node->configure_bound_session_operations (*_bound_session_operations);
    if (_late_session_route_update_reporter)
        node->configure_late_session_route_update (_late_session_route_update_reporter);
    node->configure_message_follow_handler (
      [this] (const auto &notice) { dispatch_message_follow (notice); });
    if (_relocation_authority)
        node->configure_relocation (_relocation_authority, _relocation_store,
                                    _aggregate_relocation_authority, _relocation_limits);
    _state->spot_state->activation_admission->configure_metrics (_state->mesh_name,
                                                                 metric_provider);
    node->configure_relocation_gate (std::move (relocation_gate), std::move (native_spot_target),
                                     std::move (relocation_resume));
    // Retain partial startup in the lifecycle owner before any further await;
    // coroutine-frame destruction must not close a live completion owner.
    {
        std::lock_guard lock (_peer_callback_gate->mutex);
        _node = node;
    }
    co_await runtime::external_lifecycle_turn_t{};
    node->start ();
    if (_instance_spot_materializer)
        (void) co_await node->release_ended_instance_spots ();
    const auto resolved_endpoint = node->status ().local_endpoint ();
    std::vector<mesh_peer_connection_t> peer_connections;
    co_await _state->lane.run_task ([&] {
        if (!resolved_endpoint.empty ())
            _state->listen_endpoint = resolved_endpoint;
        peer_connections = _state->peer_connections;
    });
    for (const auto &peer : peer_connections)
        node->transport ().connect_peer_intent (peer);
    const auto callback_gate = _peer_callback_gate;
    const auto weak_node = std::weak_ptr<host::public_host_runtime_t> (_node);
    auto runtime_peer_connect = [weak_node,
                                 callback_gate] (const mesh_peer_connection_t &connection) {
        {
            std::lock_guard lock (callback_gate->mutex);
            if (callback_gate->stopping)
                return;
            ++callback_gate->active;
        }
        std::shared_ptr<host::public_host_runtime_t> node;
        try {
            node = weak_node.lock ();
            if (node)
                node->transport ().connect_peer_intent (
                  connection.endpoint, connection.expected_routing_id, 0, "default", false);
        }
        catch (...) {
            std::lock_guard lock (callback_gate->mutex);
            if (--callback_gate->active == 0)
                callback_gate->changed.notify_all ();
            throw;
        }
        std::lock_guard lock (callback_gate->mutex);
        if (--callback_gate->active == 0)
            callback_gate->changed.notify_all ();
    };
    auto runtime_peer_disconnect = [weak_node, callback_gate,
                                    failures = _state->spot_state->runtime_failures ()] (
                                     const mesh_peer_connection_t &connection) {
        {
            std::lock_guard lock (callback_gate->mutex);
            if (callback_gate->stopping)
                return;
            ++callback_gate->active;
        }
        std::shared_ptr<host::public_host_runtime_t> node;
        try {
            node = weak_node.lock ();
            if (node) {
                if (connection.expected_routing_id) {
                    (void) failures->capture ([&] {
                        node->transport ().disconnect_peer_intent (*connection.expected_routing_id,
                                                                   connection.endpoint, false);
                    });
                } else {
                    try {
                        node->transport ().disconnect_peer_intent (connection.endpoint);
                    }
                    catch (...) {
                    }
                }
            }
        }
        catch (...) {
            std::lock_guard lock (callback_gate->mutex);
            if (--callback_gate->active == 0)
                callback_gate->changed.notify_all ();
            throw;
        }
        std::lock_guard lock (callback_gate->mutex);
        if (--callback_gate->active == 0)
            callback_gate->changed.notify_all ();
    };
    co_await _state->lane.run_task ([&] {
        _state->runtime_peer_connect = std::move (runtime_peer_connect);
        _state->runtime_peer_disconnect = std::move (runtime_peer_disconnect);
    });
    spot_node_runtime_t spot_runtime (spot_state);
    spot_runtime.attach_native_node (_node);
    if (spot_snapshot.entry_spot_name) {
        auto native_entry = _node->entry_spot ();
        (void) co_await spot_runtime.get_or_create_spot_async (
          *spot_snapshot.entry_spot_name, spot_id_t (native_entry.spot_id ()), zlink::message_t{},
          native_entry.status ().lifecycle_generation (), mesh_name);
    }
}

} // namespace zlink::framework::detail

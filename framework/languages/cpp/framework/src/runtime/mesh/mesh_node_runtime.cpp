/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/timers/async_delay.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"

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

std::string canonical_actor_join_handoff_id (const std::vector<std::uint8_t> &source_actor_node_rid,
                                             std::string_view actor_id,
                                             std::uint64_t actor_generation,
                                             std::uint64_t source_actor_node_generation,
                                             std::uint64_t correlation)
{
    std::vector<std::byte> material;
    material.reserve (source_actor_node_rid.size () + sizeof (std::uint16_t) + actor_id.size ()
                      + sizeof (std::uint64_t) * 3);
    for (const auto byte : source_actor_node_rid)
        material.push_back (static_cast<std::byte> (byte));
    material.push_back (static_cast<std::byte> ((actor_id.size () >> 8u) & 0xffu));
    material.push_back (static_cast<std::byte> (actor_id.size () & 0xffu));
    for (const auto byte : actor_id)
        material.push_back (static_cast<std::byte> (static_cast<unsigned char> (byte)));
    const auto append_u64 = [&material] (std::uint64_t value) {
        for (int shift = 56; shift >= 0; shift -= 8)
            material.push_back (static_cast<std::byte> ((value >> shift) & 0xffu));
    };
    append_u64 (actor_generation);
    append_u64 (source_actor_node_generation);
    append_u64 (correlation);

    const auto hash = runtime::sha256 (material);
    static constexpr std::array<std::size_t, 16> guid_text_order{3, 2, 1,  0,  5,  4,  7,  6,
                                                                 8, 9, 10, 11, 12, 13, 14, 15};
    static constexpr char hex_digits[] = "0123456789abcdef";
    std::string handoff_id;
    handoff_id.reserve (32);
    for (const auto index : guid_text_order) {
        const auto byte = std::to_integer<std::uint8_t> (hash[index]);
        handoff_id += hex_digits[(byte >> 4u) & 0x0fu];
        handoff_id += hex_digits[byte & 0x0fu];
    }
    return handoff_id;
}

std::optional<runtime::protocol::application_payload_t> canonical_actor_join_application_payload (
  const std::string &packet_name, const std::string &content_type, const zlink::message_t &payload)
{
    if (packet_name.empty () || content_type.empty ())
        return std::nullopt;
    return runtime::protocol::application_payload_t{packet_name, content_type, payload.to_bytes ()};
}

namespace
{

result_t<std::optional<runtime::protocol::application_payload_t>>
canonical_actor_join_application_reply (const std::optional<message_t> &reply,
                                        serializer_registry_t *serializers)
{
    if (!reply)
        return result_t<std::optional<runtime::protocol::application_payload_t>>::success (
          std::nullopt);
    if (serializers == nullptr) {
        return result_t<std::optional<runtime::protocol::application_payload_t>>::failure (
          framework_error_kind_t::protocol_error, "MeshNode serializers are not configured");
    }
    const auto raw = detail::message_to_raw (*reply, *serializers);
    const auto bytes = raw.to_bytes ();
    if (bytes.size () > std::numeric_limits<std::uint32_t>::max () - sizeof (std::uint32_t) * 2)
        throw std::length_error ("Actor join application reply is too large");
    std::vector<std::uint8_t> multipart;
    multipart.reserve (sizeof (std::uint32_t) * 2 + bytes.size ());
    const auto append_u32 = [&multipart] (std::uint32_t value) {
        multipart.push_back (static_cast<std::uint8_t> ((value >> 24u) & 0xffu));
        multipart.push_back (static_cast<std::uint8_t> ((value >> 16u) & 0xffu));
        multipart.push_back (static_cast<std::uint8_t> ((value >> 8u) & 0xffu));
        multipart.push_back (static_cast<std::uint8_t> (value & 0xffu));
    };
    append_u32 (1);
    append_u32 (static_cast<std::uint32_t> (bytes.size ()));
    multipart.insert (multipart.end (), bytes.begin (), bytes.end ());
    return result_t<std::optional<runtime::protocol::application_payload_t>>::success (
      runtime::protocol::application_payload_t{
        std::string (runtime::protocol::framework_multipart_packet_name),
        std::string (runtime::protocol::framework_multipart_content_type), std::move (multipart)});
}

std::vector<std::uint8_t> unwrap_canonical_actor_join_application_reply_impl (
  const runtime::protocol::application_payload_t &payload)
{
    if (payload.packet_name () != runtime::protocol::framework_multipart_packet_name
        || payload.content_type () != runtime::protocol::framework_multipart_content_type)
        return payload.payload_bytes ();

    const auto &encoded = payload.payload_bytes ();
    std::size_t offset = 0;
    const auto read_u32 = [&] {
        if (encoded.size () - offset < sizeof (std::uint32_t))
            throw runtime::protocol::service_wire_error_t (
              "Actor join application reply multipart payload is truncated");
        const auto value = (static_cast<std::uint32_t> (encoded[offset]) << 24u)
                           | (static_cast<std::uint32_t> (encoded[offset + 1]) << 16u)
                           | (static_cast<std::uint32_t> (encoded[offset + 2]) << 8u)
                           | static_cast<std::uint32_t> (encoded[offset + 3]);
        offset += sizeof (std::uint32_t);
        return value;
    };
    const auto count = read_u32 ();
    if (count == 0 || count > (encoded.size () - offset) / sizeof (std::uint32_t))
        throw runtime::protocol::service_wire_error_t (
          "Actor join application reply multipart part count is invalid");

    std::vector<std::uint8_t> first;
    for (std::uint32_t index = 0; index < count; ++index) {
        const auto size = read_u32 ();
        if (size > encoded.size () - offset)
            throw runtime::protocol::service_wire_error_t (
              "Actor join application reply multipart part is truncated");
        if (index == 0) {
            first.assign (encoded.begin () + static_cast<std::ptrdiff_t> (offset),
                          encoded.begin () + static_cast<std::ptrdiff_t> (offset + size));
        }
        offset += size;
    }
    if (offset != encoded.size ())
        throw runtime::protocol::service_wire_error_t (
          "Actor join application reply multipart payload has trailing bytes");
    return first;
}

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

std::vector<std::uint8_t> unwrap_canonical_actor_join_application_reply (
  const runtime::protocol::application_payload_t &payload)
{
    return unwrap_canonical_actor_join_application_reply_impl (payload);
}

namespace mesh_node_runtime_internal
{
framework_exception_t configuration_error (std::string message)
{
    return framework_exception_t (framework_error_kind_t::protocol_error, std::move (message));
}
} // namespace mesh_node_runtime_internal

mesh_node_runtime_t::mesh_node_runtime_t (std::shared_ptr<mesh_node_builder_state_t> state) :
    _state (std::move (state))
{
    if (!_state) {
        throw configuration_error ("MeshNode registration is required");
    }
}

mesh_node_runtime_t::~mesh_node_runtime_t ()
{
    if (!_node && _spots.empty ())
        return;
    auto failures = _state->spot_state->runtime_failures ();
    if (!failures->capture ([&] { stop (); }))
        failures->retain ([node = std::move (_node), spots = std::move (_spots),
                           state = _state->spot_state] () mutable {
            runtime::runtime_failure_collector_t failures;
            for (auto &[_, spot] : spots)
                failures.capture ([&] { (void) spot.close (); });
            failures.capture (
              [&] { runtime::runtime_failure_collector_t::close_resources (node); });
            failures.rethrow_if_failed ();
            spots.clear ();
            spot_node_runtime_t runtime (state);
            runtime.detach_native_node ();
            runtime.release_native_handles ();
        });
}

void mesh_node_runtime_t::bind_serializers (serializer_registry_t &serializers) noexcept
{
    _serializers = &serializers;
}

void mesh_node_runtime_t::bind_descriptor_publisher (
  std::function<void (const std::map<std::string, int> &, int, std::uint64_t)> publisher)
{
    _state->lane.run ([&] { _descriptor_publisher = std::move (publisher); }).get ();
}

host::actor_join_operation_result_t actor_join_typed_terminal (framework_error_kind_t kind,
                                                               std::uint32_t cause_code = 0)
{
    host::actor_join_operation_result_t result;
    const auto failure =
      runtime::messaging::request_failure_mapper_t{}.target_failure_reply (kind, cause_code);
    result.terminal_result = failure->terminal_result;
    result.failure_code = failure->failure_code;
    return result;
}

task_t<host::actor_join_operation_result_t>
admit_wire_actor_join (std::shared_ptr<spot_node_builder_state_t> spot_state,
                       zlink::routing_id_t local_node_rid,
                       runtime::protocol::actor_join_request_t request,
                       std::optional<runtime::protocol::application_payload_t> payload,
                       serializer_registry_t *serializers)
{
    host::actor_join_operation_result_t rejected;

    try {
        spot_node_runtime_t spot (spot_state);
        const auto valid_identifier = [] (std::string_view value) {
            return !value.empty () && value.find ('\0') == std::string_view::npos
                   && std::any_of (value.begin (), value.end (),
                                   [] (unsigned char ch) { return !std::isspace (ch); });
        };
        // Keep malformed canonical records out of the Store and return a
        // command-20 typed terminal. actor_id_t additionally verifies UTF-8.
        if (!detail::is_valid_actor_id (request.actor.actor_id)
            || !valid_identifier (request.actor.actor_id)
            || !valid_identifier (request.target_spot.spot_id)) {
            co_return actor_join_typed_terminal (framework_error_kind_t::protocol_error);
        }
        const auto target =
          co_await spot.resolve_wire_actor_join_target_async (request.target_spot, request.entry);
        if (request.target_spot.target_node_routing_id != local_node_rid.to_bytes ())
            co_return actor_join_typed_terminal (framework_error_kind_t::protocol_error);
        // The actor fence's node coordinates name the CURRENT owner — the
        // source node originating this proposal.
        // actorJoin(28) supplies no type; the empty marker is intentional.
        // admit_remote_actor_to_spot performs the one authoritative Store
        // fence/type resolution and rebuilds this ActorRef with the stable
        // type from the Authority row before it can mutate admission state.
        const auto actor_ref = ::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (
            zlink::routing_id_t::from (request.actor.target_node_routing_id).to_string ()),
          {}, request.actor.actor_id, request.actor.object_generation);
        const auto payload_message =
          payload ? zlink::message_t::from (payload->payload_bytes ()) : zlink::message_t{};
        const auto target_spot_id = spot_id_t (request.target_spot.spot_id);
        std::optional<runtime::protocol::application_payload_t> result_application_reply;
        {
            // Approval-only admission (spec 15 §478-527): run the
            // application admission callback and register the relocation
            // temporary queue (identity-keyed pending admission) with the
            // prepared factory — nothing else. Spec 51 §9: a transfer id
            // never travels on this wire body; the runtime derives one
            // locally from the exact attempt identity (source node RID,
            // Actor ID/generation, source node generation, and correlation),
            // so a duplicate resend of the same attempt parks against the
            // existing preparation while a NEWER attempt (fresh correlation)
            // gets a distinct id and evicts the parked older attempt
            // (later-attempt-wins, try_add_admission).
            auto transfer_id = canonical_actor_join_handoff_id (
              request.actor.target_node_routing_id, request.actor.actor_id,
              request.actor.object_generation, request.actor.target_node_generation,
              request.correlation);
            // This runs in the target Spot's admission lifecycle item
            // (dispatch_wire_actor_join_admission), so the admission is inline.
            const auto admitted = co_await spot.admit_remote_actor_to_spot (
              std::move (transfer_id), actor_ref, spot_id_t{}, target_spot_id, payload_message,
              request.actor.target_node_generation, request.correlation,
              request.actor.authority_owner_generation, request.actor.target_node_generation,
              request.actor.owner_lease_generation, true, request.target_spot.object_generation,
              request.target_spot.authority_owner_generation);
            auto application_reply =
              canonical_actor_join_application_reply (admitted.reply, serializers);
            if (!admitted.accepted) {
                rejected.application_reply = std::move (application_reply.value ());
                co_return rejected;
            }
            result_application_reply = std::move (application_reply.value ());
        }
        host::actor_join_operation_result_t result;
        result.join_result = runtime::protocol::actor_join_result_t::accepted;
        result.spot = runtime::protocol::actor_join_reply_spot_ref_t{target_spot_id, target};
        // Approval-only: membership has not moved yet, so the accepted
        // reply carries the PROPOSED membership epoch (current + 1 — the
        // analog of java's admission-reply coreMembershipEpoch + 1). The
        // target CAS later in the transfer sequence is what actually
        // advances membership.
        result.membership_epoch =
          (co_await spot.resolve_actor_membership_epoch (request.actor.actor_id)).value_or (0) + 1;
        result.receive_chunk_limit_bytes =
          static_cast<std::uint32_t> (detail::spot_actor_join_advertised_receive_chunk_limit_bytes);
        result.application_reply = std::move (result_application_reply);
        co_return result;
    }
    catch (const framework_exception_t &error) {
        co_return actor_join_typed_terminal (error.kind (), detail::failure_code (error));
    }
    catch (...) {
        co_return actor_join_typed_terminal (framework_error_kind_t::internal_failure);
    }
}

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

    const auto spot_snapshot = co_await spot_state->lane.run_task ([&] {
        spot_state->instance_spot_idle_timeout = instance_idle_timeout;
        return spot_state->snapshot;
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
        auto native_options = runtime::mesh::raw_mesh_node_options_t{
          runtime::mesh::service_node_descriptor_t{
            .mesh_name = _state->mesh_name,
            .node_routing_id = routing_id.to_bytes (),
            .lifecycle_generation = make_lifecycle_generation (),
            .descriptor_revision = 1,
            .advertised_endpoint = _state->listen_endpoint,
            .channels = std::move (channels),
            .state = runtime::mesh::service_node_state_t::preparing,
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
        auto options = host::host_options_t{
          std::move (native_options), spot_snapshot.entry_spot_name.value_or ("entry"),
          std::move (stable_types),   _owner_lease_fencing_margin,
          _state->core_context,       _session_relocation_seal_timeout};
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
          [weak = std::weak_ptr (spot_state),
           owner = spot_state->location_lifecycle->execution_runtime ().owner_id ()] (
            authority_key_t key, authority_snapshot_t snapshot) {
              if (auto state = weak.lock ())
                  spot_node_runtime_t (state).observe_location_authority (
                    std::move (key), std::move (snapshot), owner);
          },
          [weak = std::weak_ptr (node)] (
            runtime::location_runtime_t::execution_recovery_t recover,
            std::chrono::steady_clock::time_point observed_at) -> task_t<void> {
              if (auto host = weak.lock ())
                  return runtime::stateful::stateful_object_runtime_t::recover_location_execution (
                    {host, &host->objects ()}, std::move (recover), observed_at);
              return task_t<void> (result_t<void>::success ());
          },
          [weak = std::weak_ptr (spot_state)] {
              if (auto state = weak.lock ())
                  spot_node_runtime_t (state).resume_location_execution ();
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
          spot_state->location_lifecycle->execution_runtime ().bound_execution_owner ());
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
                completion (co_await admit_wire_actor_join (std::move (spot_state), routing_id,
                                                            std::move (request),
                                                            std::move (payload), serializers));
                co_return;
            },
            [completion] (result_t<void> rejected) {
                completion (actor_join_typed_terminal (
                  detail::failure_kind (rejected),
                  rejected.error () ? detail::failure_code (*rejected.error ()) : 0));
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
        node->configure_instance_spot_operations (_user_spot_store, _instance_spot_relocations,
                                                  _instance_spot_owner,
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
    if (_relocation_authority && _relocation_store)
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
        (void) co_await node->recover_instance_spot_activations ();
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

void mesh_node_runtime_t::configure_user_spot_operations (
  std::shared_ptr<location_repository_t> store,
  host::user_spot_materializer_t materializer,
  host::user_spot_closer_t closer)
{
    if (_node)
        throw configuration_error ("User Spot operations must be configured before MeshNode start");
    _user_spot_store = std::move (store);
    _user_spot_materializer = std::move (materializer);
    _user_spot_closer = std::move (closer);
}

void mesh_node_runtime_t::configure_spot_route_fence_resolver (
  host::spot_route_fence_resolver_t resolver,
  std::chrono::milliseconds owner_lease_fencing_margin,
  std::chrono::milliseconds session_relocation_seal_timeout)
{
    if (_node)
        throw configuration_error (
          "Spot route fence resolver must be configured before MeshNode start");
    if (owner_lease_fencing_margin < std::chrono::milliseconds::zero ())
        throw configuration_error ("Owner lease fencing margin must not be negative");
    if (session_relocation_seal_timeout <= std::chrono::milliseconds::zero ())
        throw configuration_error ("Session relocation seal timeout must be greater than zero");
    _spot_route_fence_resolver = std::move (resolver);
    _owner_lease_fencing_margin = owner_lease_fencing_margin;
    _session_relocation_seal_timeout = session_relocation_seal_timeout;
}

void mesh_node_runtime_t::configure_actor_route_resolver (
  std::function<task_t<std::optional<runtime::spot_address_t>> (actor_ref_t)> resolver,
  std::function<void (const runtime::protocol::actor_route_fence_t &)> invalidator)
{
    if (_node)
        throw configuration_error ("Actor route resolver must be configured before MeshNode start");
    _actor_route_resolver = std::move (resolver);
    _actor_route_invalidator = std::move (invalidator);
}

void mesh_node_runtime_t::configure_actor_create_operations (
  host::actor_create_operation_target_t target)
{
    if (_node)
        throw configuration_error (
          "Actor create operations must be configured before MeshNode start");
    _actor_create_target = std::move (target);
}

void mesh_node_runtime_t::configure_instance_spot_operations (
  std::shared_ptr<location_repository_t> store,
  std::shared_ptr<runtime::stateful::relocation_store_port_t> relocations,
  std::function<std::optional<location_owner_token_t> ()> owner,
  host::instance_spot_activation_materializer_t materializer)
{
    if (_node)
        throw configuration_error (
          "Instance Spot operations must be configured before MeshNode start");
    if (!store || !relocations || !owner || !materializer)
        throw configuration_error ("Instance Spot operations require Location and Relocation "
                                   "Stores, an owner lease resolver, and a materializer");
    _user_spot_store = std::move (store);
    _instance_spot_relocations = std::move (relocations);
    _instance_spot_owner = std::move (owner);
    _instance_spot_materializer = std::move (materializer);
}

void mesh_node_runtime_t::configure_relocation_runtime (
  std::shared_ptr<runtime::stateful::authority_relocation_port_t> authority,
  std::shared_ptr<runtime::stateful::relocation_store_port_t> relocations,
  std::shared_ptr<runtime::stateful::aggregate_authority_port_t> aggregate_authority,
  runtime::stateful::relocation_limits_t relocation_limits)
{
    if (_node)
        throw configuration_error ("Relocation runtime must be configured before MeshNode start");
    if (!authority || !relocations)
        throw configuration_error ("Relocation runtime requires Location and Relocation Stores");
    if (relocation_limits.payload_chunk_limit_bytes == 0
        || relocation_limits.payload_chunk_limit_bytes > runtime::protocol::relocationChunkBytes
        || relocation_limits.cutover_wait_timeout <= std::chrono::milliseconds::zero ())
        throw configuration_error ("Relocation transfer options are out of range");
    _relocation_authority = std::move (authority);
    _relocation_store = std::move (relocations);
    _aggregate_relocation_authority = std::move (aggregate_authority);
    _relocation_limits = relocation_limits;
}

void mesh_node_runtime_t::configure_bound_session_relocation_resolver (
  std::function<task_t<std::optional<bound_session_relocation_route_t>> (
    const runtime::stateful::object_ref_t &)> resolver)
{
    if (!resolver)
        throw configuration_error ("Bound Session relocation resolver is required");
    if (_node)
        throw configuration_error (
          "Bound Session relocation resolver must be configured before MeshNode start");
    _bound_session_relocation_resolver = std::move (resolver);
}
} // namespace zlink::framework::detail

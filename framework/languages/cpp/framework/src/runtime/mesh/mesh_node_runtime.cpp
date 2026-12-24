/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"
#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <algorithm>
#include <chrono>
#include <limits>
#include <utility>

namespace zlink::framework::detail
{
using mesh_node_runtime_internal::configuration_error;

namespace mesh_endpoint_notation = mesh_node_runtime_internal::mesh_endpoint_notation;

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
        || relocation_limits.payload_chunk_limit_bytes
             > runtime::protocol::service_wire::BOUNDS.relocationChunkBytes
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

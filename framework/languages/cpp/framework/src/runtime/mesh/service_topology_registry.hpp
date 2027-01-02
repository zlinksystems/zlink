/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include "runtime/diagnostics/metric_provider.hpp"

#include "runtime/execution/state_lane.hpp"
#include "runtime/mesh/service_liveness_registry.hpp"
#include "runtime/transport/listener_identity.hpp"
#include <zlink/Contracts/Sockets/connection_attempt.hpp>
#include <zlink/framework/contracts/errors/result.hpp>

#include "service-wire-v1.pb.h"
#include "service_wire_validator.generated.hpp"
#include <opentelemetry/metrics/meter.h>
#include <opentelemetry/metrics/async_instruments.h>
#include <opentelemetry/metrics/sync_instruments.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>
#include <zlink/framework/contracts/locations/values.hpp>

namespace zlink::framework::service::v1
{
enum StatefulObjectKind : int;
}

namespace zlink::framework::runtime::protocol
{
using service_command_t = service::v1::ServiceRecord::CommandCase;
}

namespace zlink::framework::runtime
{
class peer_owner_tracker_t;
}

namespace zlink::framework::runtime::mesh
{

std::string_view route_mesh_required_capability () noexcept;

struct service_stateful_capability_t
{
    service::v1::StatefulObjectKind kind{};
    std::string type;
    maintenance_policy_kind_t policy;

    friend bool operator== (const service_stateful_capability_t &,
                            const service_stateful_capability_t &) = default;
};

std::uint64_t sum_service_weights (std::span<const int> weights);

struct raw_mesh_byte_vector_less_t
{
    using is_transparent = void;
    bool operator() (std::span<const std::uint8_t> left,
                     std::span<const std::uint8_t> right) const noexcept
    {
        return std::lexicographical_compare (left.begin (), left.end (), right.begin (),
                                             right.end ());
    }
};

enum class service_node_state_t
{
    preparing,
    serving,
    retiring,
    draining,
    stopped,
    error
};

enum class service_object_role_t
{
    none,
    client,
    server
};

struct service_channel_descriptor_t
{
    std::string name;
    int weight = 100;

    friend bool operator== (const service_channel_descriptor_t &,
                            const service_channel_descriptor_t &) = default;
};

struct service_node_descriptor_t
{
    std::string mesh_name;
    std::vector<std::uint8_t> node_routing_id;
    std::uint64_t lifecycle_generation = 0;
    std::uint64_t descriptor_revision = 0;
    std::string advertised_endpoint;
    std::vector<service_channel_descriptor_t> channels;
    service_node_state_t state = service_node_state_t::preparing;
    std::string security_identity = transport::default_security_identity;
    std::int64_t application_version = 0;
    std::vector<std::string> protocol_capabilities{std::string (route_mesh_required_capability ())};
    std::vector<std::string> spot_types;
    std::vector<service_stateful_capability_t> stateful_capabilities;
    std::optional<std::string> maintenance_wave;
    service_object_role_t object_role = service_object_role_t::none;
    int placement_weight = 100;
    std::uint32_t active_capacity_limit =
      protocol::service_wire::CONSTANTS.nodeActiveCapacityDefault;
    std::uint32_t pending_capacity_limit =
      protocol::service_wire::CONSTANTS.nodePendingCapacityDefault;
    std::uint32_t active_capacity_used = 0;
    std::uint32_t pending_capacity_used = 0;

    friend bool operator== (const service_node_descriptor_t &,
                            const service_node_descriptor_t &) = default;
};

enum class peer_admission_result_t
{
    admitted,
    duplicate_connection,
    not_required,
    mesh_mismatch,
    invalid_descriptor,
    stale_descriptor
};

struct admitted_peer_t
{
    service_node_descriptor_t descriptor;
    // The Core selected-route generation (Core ROUTER §10.1) this admission
    // belongs to, as opaque bytes compared only for equality.
    std::vector<std::uint8_t> connection_id;
    // Changes whenever this exact admitted connection is replaced.  Callers
    // use it only as an operation-local availability epoch; it is not a wire
    // generation or an ordering token.
    std::uint64_t admission_epoch = 0;
    // The remote ADMIT was received on this exact selected route.
    bool ready = false;
    service_liveness_registry_t::connection_t liveness;
};

bool route_mesh_connection_not_required (const service_node_descriptor_t &local,
                                         const service_node_descriptor_t &remote) noexcept;

class service_topology_registry_t
{
    struct topology_state_t;

  public:
    // The caller owns the lane; an injected liveness registry shares that owner.
    explicit service_topology_registry_t (runtime::state_lane_t &lane,
                                          service_node_descriptor_t local,
                                          std::vector<std::string> metric_channel_names = {},
                                          service_liveness_registry_t *liveness_owner = nullptr,
                                          metric_provider_t provider = noop_metric_provider ());

    ~service_topology_registry_t ();
    service_topology_registry_t (const service_topology_registry_t &) = delete;
    service_topology_registry_t &operator= (const service_topology_registry_t &) = delete;

    static bool valid_descriptor (const service_node_descriptor_t &descriptor);

    void publish_local (service_node_descriptor_t descriptor);
    std::vector<admitted_peer_t> publish_local_snapshot (service_node_descriptor_t descriptor);
    std::pair<service_node_descriptor_t, std::vector<admitted_peer_t>> publish_draining_snapshot ();
    service_node_descriptor_t local_descriptor () const;
    using peers_t =
      std::map<std::vector<std::uint8_t>, admitted_peer_t, raw_mesh_byte_vector_less_t>;
    using not_required_peers_t =
      std::map<std::vector<std::uint8_t>, service_node_descriptor_t, raw_mesh_byte_vector_less_t>;

    struct monitoring_view_t
    {
        std::shared_ptr<const service_node_descriptor_t> local;
        std::shared_ptr<const peers_t> peers;
        std::shared_ptr<const not_required_peers_t> not_required;
    };
    monitoring_view_t monitoring_snapshot () const;
    task_t<monitoring_view_t> monitoring_snapshot_async () const;
    void bind_channel_owners (std::shared_ptr<peer_owner_tracker_t> owners);
    void set_change_handler (std::function<void ()> handler);
    // The node, its connection ID and whether that connection is ready now.
    using peer_changed_t = std::function<void (
      const std::vector<std::uint8_t> &, const std::vector<std::uint8_t> &, bool ready)>;
    // Set before the first admission. It is called on the lane for each change.
    void on_peer_changed (peer_changed_t changed) { _peer_changed = std::move (changed); }

    struct peer_observation_t
    {
        std::optional<admitted_peer_t> peer;
        task_t<void> changed;
        std::shared_ptr<const std::vector<zlink::connection_attempt_t>> attempts;
        std::string endpoint;
        std::shared_ptr<const service_node_descriptor_t> expectation;
        std::optional<zlink::connection_attempt_t> connection_attempt () const;
    };
    using peer_observer_t = std::function<peer_observation_t ()>;
    peer_observer_t observe_peer (std::vector<std::uint8_t> node_routing_id,
                                  std::string endpoint = {}) const;

    peer_admission_result_t
    admit (service_node_descriptor_t descriptor,
           std::vector<std::uint8_t> connection_id,
           service_liveness_registry_t::clock_t::time_point now =
             service_liveness_registry_t::clock_t::now (),
           protocol::service_command_t command = protocol::service_command_t::kAdmit);
    peer_admission_result_t
    admit (service_node_descriptor_t descriptor,
           std::vector<std::uint8_t> connection_id,
           const service_node_descriptor_t &expected_descriptor,
           service_liveness_registry_t::clock_t::time_point now =
             service_liveness_registry_t::clock_t::now (),
           protocol::service_command_t command = protocol::service_command_t::kAdmit);
    bool disconnect (const std::vector<std::uint8_t> &node_routing_id,
                     const std::vector<std::uint8_t> &connection_id);
    std::vector<admitted_peer_t> peers () const;
    std::vector<service_node_descriptor_t> not_required_peers () const;
    // The admitted peer inside the current immutable topology snapshot; the
    // pointer keeps that snapshot alive and is null when the peer is absent.
    std::shared_ptr<const admitted_peer_t>
    peer (std::span<const std::uint8_t> node_routing_id) const;
    bool retains_admission (std::span<const std::uint8_t> node_routing_id,
                            std::uint64_t lifecycle_generation = 0) const;
    // Application ingress also accepts the last ready admission of an ended route.
    std::shared_ptr<const admitted_peer_t>
    claim_ingress_peer (std::span<const std::uint8_t> node_routing_id,
                        std::uint64_t route_generation,
                        bool application) const;
    result_t<std::vector<std::uint8_t>>
    select (const std::string &channel_name,
            service_liveness_registry_t::connection_t *admission = nullptr);
    std::vector<admitted_peer_t> multicast_targets (const std::string &channel_name) const;
    void observe_channel_metrics (opentelemetry::metrics::ObserverResult result, bool closed) const;

  private:
    friend class raw_mesh_node_owner_t;
    using expected_peers_t =
      std::map<std::vector<std::uint8_t>, service_node_descriptor_t, raw_mesh_byte_vector_less_t>;
    std::shared_ptr<const expected_peers_t> expected_peers () const;
    std::function<void ()> expect_peer_on_lane (const service_node_descriptor_t &descriptor);
    std::function<void ()> forget_peer_on_lane (const std::vector<std::uint8_t> &node_routing_id,
                                                const std::string &endpoint);
    std::function<void ()>
    retire_ended_admissions_at_endpoint_on_lane (const std::string &endpoint,
                                                 const std::vector<std::uint8_t> &node_routing_id);
    bool retire_ended_admission_on_lane (const std::vector<std::uint8_t> &node_routing_id,
                                         std::uint64_t lifecycle_generation = 0);
    std::pair<bool, std::function<void ()>> retire_missing_manual_peer_admissions_on_lane ();
    std::uint64_t begin_receive () noexcept
    {
        return _receive_start_seq.fetch_add (1, std::memory_order_acq_rel) + 1;
    }
    bool has_retired_ended_admissions () const noexcept
    {
        return _retired_ended_count.load (std::memory_order_acquire) != 0;
    }
    void clear_retired_ended_admissions_on_empty_receive (std::uint64_t started_receive_seq);
    std::tuple<service_node_descriptor_t, std::vector<admitted_peer_t>, std::function<void ()>>
    publish_draining_on_lane ();
    std::pair<peer_admission_result_t, std::function<void ()>>
    admit_on_lane (service_node_descriptor_t descriptor,
                   std::vector<std::uint8_t> connection_id,
                   const service_node_descriptor_t *expected_descriptor,
                   service_liveness_registry_t::clock_t::time_point now,
                   protocol::service_command_t command);
    enum class peer_disconnect_t
    {
        removal,
        route_end
    };
    std::pair<bool, std::function<void ()>>
    disconnect_on_lane (const std::vector<std::uint8_t> &node_routing_id,
                        const std::vector<std::uint8_t> &connection_id,
                        peer_disconnect_t reason = peer_disconnect_t::removal);
    std::function<void ()> publish_local_on_lane (service_node_descriptor_t descriptor);
    std::vector<admitted_peer_t> peers_on_lane () const;
    std::vector<service_node_descriptor_t> not_required_peers_on_lane () const;
    static bool selectable (const service_node_descriptor_t &descriptor,
                            const std::string &channel_name);
    peer_admission_result_t admit_impl (service_node_descriptor_t descriptor,
                                        std::vector<std::uint8_t> connection_id,
                                        const service_node_descriptor_t *expected_descriptor,
                                        service_liveness_registry_t::clock_t::time_point now,
                                        protocol::service_command_t command);
    std::function<void ()>
    publish_connection_attempts_on_lane (std::vector<zlink::connection_attempt_t> attempts);
    void report_peer_changes (const peers_t &before, const peers_t &after) const;
    std::function<void ()> publish_topology (std::shared_ptr<topology_state_t> next,
                                             std::function<void ()> handler);

    runtime::state_lane_t &_lane;

  private:
    struct ended_admission_t
    {
        admitted_peer_t peer;
        std::optional<std::uint64_t> retired_after_receive_seq;
    };
    using ended_admissions_t =
      std::map<std::vector<std::uint8_t>, ended_admission_t, raw_mesh_byte_vector_less_t>;
    using withdrawn_admitted_lifecycles_t =
      std::map<std::vector<std::uint8_t>, std::uint64_t, raw_mesh_byte_vector_less_t>;

    struct topology_state_t
    {
        service_node_descriptor_t local;
        std::vector<zlink::connection_attempt_t> attempts;
        std::shared_ptr<task_completion_source_t<void>> changed =
          std::make_shared<task_completion_source_t<void>> ();
        peers_t peers;
        ended_admissions_t ended_admissions;
        withdrawn_admitted_lifecycles_t withdrawn_admitted_lifecycles;
        expected_peers_t expected_peers;
        not_required_peers_t not_required;
    };

    monitoring_view_t monitoring_snapshot_on_lane () const;
    // The registry publishes its sole descriptor/peer state at mutation turns.
    // Monitoring samples on the lane, then retains the immutable publication.
    metric_provider_t _metric_provider;
    peer_changed_t _peer_changed;
    std::shared_ptr<peer_owner_tracker_t> _channel_owners;
    void refresh_channel_owners (const topology_state_t &topology);
    std::shared_ptr<std::shared_ptr<const topology_state_t>> _topology;
    std::atomic<std::uint64_t> _receive_start_seq{0};
    std::atomic<std::size_t> _retired_ended_count{0};
    service_liveness_registry_t *const _liveness_owner;
    struct selection_state_t
    {
        const char *unavailable_reason = "not_ready";
        std::uint64_t total_weight = 0;
        std::map<std::vector<std::uint8_t>, std::uint64_t, raw_mesh_byte_vector_less_t> weights;
        std::map<std::vector<std::uint8_t>, std::int64_t, raw_mesh_byte_vector_less_t> cumulative;
        std::vector<std::pair<std::vector<std::uint8_t>, service_liveness_registry_t::connection_t>>
          ordered_node_ids;
        std::vector<std::function<bool ()>> exclusions;
        bool eligible (std::size_t index) const
        {
            const auto &excluded = exclusions[index];
            return !excluded || !excluded ();
        }
        std::vector<std::uint64_t> ordered_weights;
        std::vector<std::int64_t> precomputed_initial_cumulative;
        std::vector<std::size_t> precomputed_schedule;
        std::size_t precomputed_cursor = 0;
        std::size_t precomputed_cycle_start = 0;
        bool precomputed = false;
    };

    void materialize_selection_state (selection_state_t &state);
    void rebuild_selection_schedule (selection_state_t &state);
    void rebuild_channel_selections ();
    void record_selection_failure (const std::string &channel_name) const noexcept;

    std::unordered_map<std::string, selection_state_t> _selection_state;
    std::vector<std::string> _metric_channel_names;
    opentelemetry::nostd::unique_ptr<opentelemetry::metrics::Counter<double>> _selection_failures;
    std::uint64_t _topology_version = 0;
    std::function<void ()> _change_handler;
};

} // namespace zlink::framework::runtime::mesh

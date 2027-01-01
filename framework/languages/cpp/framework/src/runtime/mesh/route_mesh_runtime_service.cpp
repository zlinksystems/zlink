/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/route_mesh_runtime_service.hpp"
#include "runtime/diagnostics/topology_projection.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/mesh/route_mesh_connection_policy.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/diagnostics/runtime_observation.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/spots/activation_admission.hpp"

#include <zlink/framework/contracts/errors/error.hpp>

#include <algorithm>
#include <array>
#include <condition_variable>
#include <exception>
#include <numeric>
#include <span>
#include <thread>
#include <utility>

namespace zlink::framework::runtime
{

task_t<route_mesh_snapshot_projection_t>
build_snapshot_async (std::shared_ptr<route_mesh_runtime_service_t::state_t> state,
                      std::string mesh_name,
                      std::shared_ptr<const mesh_node_snapshot_t> previous);

namespace
{

topology_state_t map_state (mesh::service_node_state_t state)
{
    switch (state) {
        case mesh::service_node_state_t::preparing:
            return topology_state_t::starting;
        case mesh::service_node_state_t::serving:
            return topology_state_t::ready;
        case mesh::service_node_state_t::draining:
        case mesh::service_node_state_t::retiring:
            return topology_state_t::stopping;
        case mesh::service_node_state_t::stopped:
            return topology_state_t::stopped;
        case mesh::service_node_state_t::error:
            return topology_state_t::failed;
    }
    return topology_state_t::failed;
}

bool has_free_capacity (const capacity_usage_t &usage)
{
    return usage.limit == 0
           || usage.active + usage.reserved < static_cast<std::uint64_t> (usage.limit);
}

framework_exception_t invalid_runtime_call (std::string message)
{
    return framework_exception_t (framework_error_kind_t::protocol_error, std::move (message));
}

class location_descriptor_publication_t
{
  public:
    explicit location_descriptor_publication_t (std::vector<mesh_node_descriptor_t> items) :
        descriptors (std::move (items))
    {
        _by_rid.resize (descriptors.size ());
        _first_visible.resize (descriptors.size ());
        std::iota (_by_rid.begin (), _by_rid.end (), std::size_t{0});
        // Keep Store order within each RID. The first descriptor informs an admitted
        // peer's status, while the first visible descriptor represents a location-only peer.
        std::sort (_by_rid.begin (), _by_rid.end (), [&] (auto left, auto right) {
            const auto &a = descriptors[left].rid;
            const auto &b = descriptors[right].rid;
            return a == b ? left < right : less (bytes (a), bytes (b));
        });
        const mesh_node_descriptor_t *last_visible = nullptr;
        for (const auto index : _by_rid) {
            const auto &entry = descriptors[index];
            if (entry.state == framework_runtime_state_t::relocated
                || entry.state == framework_runtime_state_t::stopped
                || entry.state == framework_runtime_state_t::error)
                continue;
            if (!last_visible || last_visible->rid != entry.rid) {
                _first_visible[index] = true;
                last_visible = &entry;
            }
        }
    }

    const mesh_node_descriptor_t *find (std::span<const std::uint8_t> rid) const
    {
        const auto match =
          std::lower_bound (_by_rid.begin (), _by_rid.end (), rid, [&] (auto index, auto key) {
              return less (bytes (descriptors[index].rid), key);
          });
        if (match == _by_rid.end () || !std::ranges::equal (bytes (descriptors[*match].rid), rid))
            return nullptr;
        return &descriptors[*match];
    }

    bool first_visible (std::size_t index) const { return _first_visible[index]; }

    const std::vector<mesh_node_descriptor_t> descriptors;

  private:
    static std::span<const std::uint8_t> bytes (const zlink::routing_id_t &rid)
    {
        return {rid.data (), rid.size ()};
    }

    static constexpr mesh::raw_mesh_byte_vector_less_t less{};
    // Match vector::size_type so the RID index has no separate 32-bit limit.
    std::vector<std::size_t> _by_rid;
    std::vector<bool> _first_visible;
};

// Compare each mapped public field with the publication this read started
// from. A list keeps borrowing its matching prefix until the first change.
class snapshot_builder_t
{
  public:
    explicit snapshot_builder_t (std::shared_ptr<const mesh_node_snapshot_t> previous) :
        _previous (std::move (previous))
    {
        if (_previous) {
            _old_peers = _previous->peers;
            _old_channels = _previous->channels;
        }
    }

    void add_peer (mesh_peer_snapshot_t peer)
    {
        if (!_peers
            && (_peer_count == _old_peers.size () || !same_peer (_old_peers[_peer_count], peer))) {
            _peers.emplace (_old_peers.begin (), _old_peers.begin () + _peer_count);
        }
        if (_peers)
            _peers->push_back (std::move (peer));
        ++_peer_count;
    }

    void add_channel_name (const std::string &name)
    {
        if (!_channels
            && (_channel_count == _old_channels.size ()
                || _old_channels[_channel_count].channel_name != name)) {
            _channels.emplace (_old_channels.begin (), _old_channels.begin () + _channel_count);
        }
        if (_channels)
            _channels->push_back ({.channel_name = name});
        ++_channel_count;
    }

    std::size_t channel_count () const { return _channel_count; }

    const std::string &channel_name_at (std::size_t index) const
    {
        return (_channels ? (*_channels)[index] : _old_channels[index]).channel_name;
    }

    template <typename ReadyTargets>
    void project_channels (bool node_ready, ReadyTargets ready_targets)
    {
        if (!_channels && _channel_count < _old_channels.size ())
            _channels.emplace (_old_channels.begin (), _old_channels.begin () + _channel_count);

        for (std::size_t index = 0; index < _channel_count; ++index) {
            const auto &channel = _channels ? (*_channels)[index] : _old_channels[index];
            const auto targets = ready_targets (channel.channel_name, index);
            const auto count = static_cast<std::uint32_t> (targets);
            const bool ready = node_ready && targets != 0;
            if (!_channels && (channel.ready_target_count != count || channel.is_ready != ready))
                _channels.emplace (_old_channels.begin (), _old_channels.end ());
            if (_channels) {
                auto &changed = (*_channels)[index];
                changed.ready_target_count = count;
                changed.is_ready = ready;
            }
        }
    }

    route_mesh_snapshot_projection_t finish (const std::string &mesh_name,
                                             topology_state_t state,
                                             std::uint32_t ready_peers,
                                             mesh_placement_snapshot_t placement)
    {
        const bool ready = state == topology_state_t::ready;
        if (_previous && !_peers && _peer_count == _old_peers.size () && !_channels
            && _previous->mesh_name == mesh_name && _previous->state == state
            && _previous->is_ready == ready && _previous->ready_peer_count == ready_peers
            && same_placement (_previous->placement, placement)) {
            return {std::move (_previous), std::nullopt};
        }
        if (!_peers)
            _peers.emplace (_old_peers.begin (), _old_peers.begin () + _peer_count);
        if (!_channels)
            _channels.emplace (_old_channels.begin (), _old_channels.end ());
        const auto sequence = _previous ? _previous->sequence : 0;
        return {std::move (_previous), mesh_node_snapshot_t{.mesh_name = mesh_name,
                                                            .state = state,
                                                            .is_ready = ready,
                                                            .ready_peer_count = ready_peers,
                                                            .channels = std::move (*_channels),
                                                            .peers = std::move (*_peers),
                                                            .placement = placement,
                                                            .sequence = sequence}};
    }

  private:
    static bool same_peer (const mesh_peer_snapshot_t &left, const mesh_peer_snapshot_t &right)
    {
        return left.node_rid == right.node_rid && left.state == right.state
               && left.unavailable_reason == right.unavailable_reason;
    }

    static bool same_placement (const mesh_placement_snapshot_t &left,
                                const mesh_placement_snapshot_t &right)
    {
        return left.is_available == right.is_available
               && left.active_actor_count == right.active_actor_count
               && left.active_spot_count == right.active_spot_count
               && left.unavailable_reason == right.unavailable_reason;
    }

    std::shared_ptr<const mesh_node_snapshot_t> _previous;
    std::span<const mesh_peer_snapshot_t> _old_peers;
    std::span<const mesh_channel_snapshot_t> _old_channels;
    std::optional<std::vector<mesh_peer_snapshot_t>> _peers;
    std::optional<std::vector<mesh_channel_snapshot_t>> _channels;
    std::size_t _peer_count = 0;
    std::size_t _channel_count = 0;
};

} // namespace

struct route_mesh_runtime_service_t::state_t
    : public std::enable_shared_from_this<route_mesh_runtime_service_t::state_t>
{
    using observer_t = observation_detail::runtime_observer_state_t<mesh_node_snapshot_t>;

    struct hub_t
    {
        explicit hub_t (std::shared_ptr<detail::mesh_node_runtime_t> node_) :
            node (std::move (node_))
        {
        }

        std::shared_ptr<detail::mesh_node_runtime_t> node;
        std::mutex mutex;
        std::condition_variable management_changed;
        std::vector<std::weak_ptr<observer_t>> observers;
        std::shared_ptr<const mesh_node_snapshot_t> last_snapshot;
        bool location_store_healthy = false;
        std::shared_ptr<const location_descriptor_publication_t> location_descriptors;
        std::uint64_t location_generation = 0;
        std::chrono::steady_clock::time_point next_listing{};
        std::atomic_bool stopped{false};
        std::thread pump;
    };

    std::map<std::string, std::shared_ptr<hub_t>> hubs;
    location_runtime_query_t *location_runtime = nullptr;
    location_repository_t *location_store = nullptr;
    live_location_reader_t *reader = nullptr;
    std::chrono::milliseconds polling_interval{};
    std::shared_ptr<detail::monitoring_runtime_state_t> monitoring;
    std::function<framework_runtime_state_t ()> host_state;
    mutable std::mutex drain_mutex;
    std::optional<std::chrono::system_clock::time_point> drain_deadline;
    bool work_sealed = false;
    std::atomic_bool stopped{false};

    std::shared_ptr<hub_t> require_hub (const std::string &mesh_name) const
    {
        if (mesh_name.empty ())
            throw invalid_runtime_call ("mesh_name is required");
        const auto found = hubs.find (mesh_name);
        if (found == hubs.end ())
            throw invalid_runtime_call ("RouteMesh is not configured: " + mesh_name);
        return found->second;
    }

    const std::string &mesh_name_for (const hub_t &hub) const
    {
        const auto found = std::find_if (hubs.begin (), hubs.end (), [&hub] (const auto &entry) {
            return entry.second.get () == &hub;
        });
        if (found == hubs.end ())
            throw invalid_runtime_call ("RouteMesh monitor hub is not configured");
        return found->first;
    }

    // Runtime monitoring §4·§6: a projection is published only from the status it was taken
    // from. When another publication won the turn first, either projection may describe the
    // later node state, so this returns nullptr and the caller projects again from the winner.
    std::shared_ptr<const mesh_node_snapshot_t>
    publish_snapshot_locked (hub_t &hub, route_mesh_snapshot_projection_t projection)
    {
        if (hub.last_snapshot && detail::topology_is_terminal (hub.last_snapshot->state))
            return hub.last_snapshot;
        if (projection.previous != hub.last_snapshot)
            return nullptr;
        if (!projection.changed)
            return hub.last_snapshot;
        auto &snapshot = *projection.changed;
        snapshot.sequence = hub.last_snapshot ? hub.last_snapshot->sequence + 1 : 1;
        snapshot.observed_at = std::chrono::system_clock::now ();
        const bool terminal = detail::topology_is_terminal (snapshot.state);
        hub.last_snapshot = std::make_shared<const mesh_node_snapshot_t> (std::move (snapshot));
        const auto &published = *hub.last_snapshot;
        auto write = hub.observers.begin ();
        for (auto read = hub.observers.begin (); read != hub.observers.end (); ++read) {
            if (auto observer = read->lock ()) {
                observer->enqueue (published.mesh_name, published, terminal);
                *write++ = *read;
            }
        }
        hub.observers.erase (write, hub.observers.end ());
        return hub.last_snapshot;
    }

    void publish_current_snapshot (hub_t &hub) noexcept
    {
        const auto &mesh_name = mesh_name_for (hub);
        auto owner = require_hub (mesh_name);
        auto state = shared_from_this ();
        std::shared_ptr<const mesh_node_snapshot_t> previous;
        {
            std::lock_guard lock (hub.mutex);
            previous = hub.last_snapshot;
        }
        auto task = std::make_shared<task_t<route_mesh_snapshot_projection_t>> (
          build_snapshot_async (state, mesh_name, std::move (previous)));
        detail::observe_task_completion (
          *task, [state, owner, task] (const result_t<route_mesh_snapshot_projection_t> &result) {
              if (!result)
                  return;
              {
                  std::lock_guard lock (owner->mutex);
                  if (owner->stopped.load (std::memory_order_acquire)
                      || state->publish_snapshot_locked (*owner, result.value ()) != nullptr)
                      return;
              }
              state->publish_current_snapshot (*owner);
          });
    }

    void poll_location (hub_t &hub)
    {
        if (location_runtime == nullptr)
            return;
        std::optional<location_runtime_status_t> status_for_log;
        try {
            auto query = location_runtime->get_status ();
            const auto &result = detail::task_result_access_t::read (query);
            if (result)
                status_for_log = result.value ();
            else
                status_for_log = location_runtime_status_t{.last_error = result.error ()->what ()};
        }
        catch (const std::exception &error) {
            status_for_log = location_runtime_status_t{.last_error = error.what ()};
        }
        bool changed;
        {
            std::lock_guard lock (hub.mutex);
            const bool healthy = status_for_log && status_for_log->store_healthy;
            changed = hub.location_store_healthy != healthy;
            hub.location_store_healthy = healthy;
        }
        if (status_for_log) {
            const bool diagnostic_changed = changed || status_for_log->last_error.has_value ();
            detail::monitoring_runtime_t (monitoring)
              .publish_location_changes (mesh_name_for (hub), std::move (*status_for_log),
                                         diagnostic_changed, std::nullopt, std::nullopt);
        }
        if (changed)
            publish_current_snapshot (hub);
    }

    void poll_location_descriptors (hub_t &hub)
    {
        refresh_location_descriptors (hub);
        publish_current_snapshot (hub);
    }

    void refresh_location_descriptors (
      hub_t &hub, std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now ())
    {
        if (location_store == nullptr)
            return;

        try {
            if (reader) {
                // Auto-connect owns the paged scan. Keep the last complete view on failure.
                const auto scan = reader->mesh_observation (mesh_name_for (hub));
                if (!scan || scan->generation == hub.location_generation)
                    return;
                auto publication = std::make_shared<const location_descriptor_publication_t> (
                  scan->listed_descriptors);
                std::lock_guard lock (hub.mutex);
                hub.location_descriptors = std::move (publication);
                hub.location_generation = scan->generation;
                return;
            }
            // Standalone monitors have no auto-connect owner.
            if (now < hub.next_listing)
                return;
            hub.next_listing = now + polling_interval;
            std::vector<mesh_node_descriptor_t> descriptors;
            location_page_request_t page;
            for (;;) {
                auto listed = location_store->list_mesh_nodes_core (mesh_name_for (hub), page);
                const auto &result = detail::task_result_access_t::read (listed);
                if (!result)
                    return;
                descriptors.insert (descriptors.end (), result.value ().items.begin (),
                                    result.value ().items.end ());
                if (!result.value ().continuation_token)
                    break;
                page.continuation_token = result.value ().continuation_token;
            }
            auto publication =
              std::make_shared<const location_descriptor_publication_t> (std::move (descriptors));
            std::lock_guard lock (hub.mutex);
            hub.location_descriptors = std::move (publication);
        }
        catch (...) {
            return;
        }
    }
};

namespace
{

class observation_t final : public mesh_runtime_observation_t
{
  public:
    explicit observation_t (
      std::shared_ptr<route_mesh_runtime_service_t::state_t::observer_t> observer) :
        _observer (std::move (observer))
    {
    }

    ~observation_t () override { close (); }

    void close () override
    {
        if (_observer) {
            _observer->close ();
            _observer.reset ();
        }
    }

  private:
    std::shared_ptr<route_mesh_runtime_service_t::state_t::observer_t> _observer;
};

} // namespace

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
void route_mesh_runtime_service_t::test_poll_descriptors (const std::string &name,
                                                          std::chrono::steady_clock::time_point at)
{
    _state->refresh_location_descriptors (*_state->require_hub (name), at);
}

std::shared_ptr<detail::mesh_node_runtime_t>
route_mesh_runtime_service_t::test_node (const std::string &mesh_name) const
{
    return _state->require_hub (mesh_name)->node;
}
#endif

route_mesh_runtime_service_t::route_mesh_runtime_service_t (
  std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> nodes,
  location_runtime_query_t *location_runtime,
  location_repository_t *location_store,
  std::shared_ptr<detail::monitoring_runtime_state_t> monitoring,
  std::function<framework_runtime_state_t ()> host_state,
  live_location_reader_t *reader,
  std::chrono::milliseconds polling_interval) :
    _state (std::make_shared<state_t> ())
{
    _state->location_runtime = location_runtime;
    _state->location_store = location_store;
    _state->reader = reader;
    _state->polling_interval = polling_interval;
    _state->monitoring = std::move (monitoring);
    _state->host_state = std::move (host_state);
    for (auto &node : nodes)
        _state->hubs.emplace (node->mesh_name (), std::make_shared<state_t::hub_t> (node));
}

route_mesh_runtime_service_t::~route_mesh_runtime_service_t ()
{
    stop ();
}

void route_mesh_runtime_service_t::start ()
{
    _state->stopped.store (false, std::memory_order_release);
    for (const auto &[_, hub] : _state->hubs) {
        if (hub->pump.joinable ())
            continue;
        std::weak_ptr<state_t> weak_state = _state;
        std::weak_ptr<state_t::hub_t> weak_hub = hub;
        hub->node->native_node ().transport ().topology ().set_change_handler (
          [weak_state, weak_hub] {
              const auto state = weak_state.lock ();
              const auto observed_hub = weak_hub.lock ();
              if (state && observed_hub && !state->stopped.load (std::memory_order_acquire)) {
                  state->publish_current_snapshot (*observed_hub);
              }
          });
        hub->stopped.store (false, std::memory_order_release);
        const auto state = _state;
        // Prime capacity and any completed discovery scan before
        // exposing the runtime, without a Store read on every query.
        state->poll_location (*hub);
        state->poll_location_descriptors (*hub);
        hub->pump = std::thread ([state, hub] {
            pump_management ([] { return std::chrono::steady_clock::now (); },
                             [&] {
                                 state->poll_location (*hub);
                                 state->poll_location_descriptors (*hub);
                             },
                             [&] (std::chrono::steady_clock::time_point due) {
                                 std::unique_lock lock (hub->mutex);
                                 const auto stopped = [&] {
                                     return hub->stopped.load (std::memory_order_acquire);
                                 };
                                 hub->management_changed.wait_until (lock, due, stopped);
                                 return !hub->stopped.load (std::memory_order_acquire);
                             });
        });
    }
}

void route_mesh_runtime_service_t::stop () noexcept
{
    if (_state->stopped.exchange (true, std::memory_order_acq_rel))
        return;
    for (const auto &[_, hub] : _state->hubs) {
        {
            std::lock_guard lock (hub->mutex);
            hub->stopped.store (true, std::memory_order_release);
        }
        hub->management_changed.notify_all ();
    }
    for (const auto &[_, hub] : _state->hubs) {
        if (hub->pump.joinable ())
            hub->node->native_node ().transport ().topology ().set_change_handler ({});
    }
    for (const auto &[_, hub] : _state->hubs) {
        if (!hub->pump.joinable ())
            continue;
        hub->pump.join ();
        std::vector<std::shared_ptr<state_t::observer_t>> observers;
        std::unique_lock lock (hub->mutex);
        if (!hub->last_snapshot) {
            for (const auto &weak : hub->observers) {
                if (auto observer = weak.lock ())
                    observers.push_back (std::move (observer));
            }
            hub->observers.clear ();
            lock.unlock ();
            for (const auto &observer : observers)
                observer->close ();
            continue;
        }
        auto terminal = *hub->last_snapshot;
        terminal.state = topology_state_t::stopped;
        terminal.is_ready = false;
        terminal.ready_peer_count = 0;
        for (auto &channel : terminal.channels) {
            channel.is_ready = false;
            channel.ready_target_count = 0;
        }
        for (auto &peer : terminal.peers) {
            if (peer.state != peer_state_t::not_required) {
                peer.state = peer_state_t::not_connected;
                peer.unavailable_reason = topology_reason_t::runtime_not_ready;
            }
        }
        terminal.placement.is_available = false;
        terminal.placement.unavailable_reason = topology_reason_t::runtime_not_ready;
        _state->publish_snapshot_locked (*hub, {hub->last_snapshot, std::move (terminal)});
        hub->observers.clear ();
    }
}

bool channel_has_weight (const std::vector<mesh::service_channel_descriptor_t> &channels,
                         const std::string &name)
{
    const auto *channel = mesh::find_service_channel_in (channels, name);
    return channel != nullptr && channel->weight > 0;
}

mesh_peer_snapshot_t project_unavailable_peer (const zlink::routing_id_t &rid,
                                               framework_runtime_state_t state,
                                               bool not_required)
{
    if (not_required)
        return {
          .node_rid = rid, .state = peer_state_t::not_required, .unavailable_reason = std::nullopt};
    return detail::project_topology_peer (rid, state, false, false,
                                          topology_reason_t::no_ready_peer);
}

mesh_placement_snapshot_t project_placement (const mesh::service_node_descriptor_t &descriptor,
                                             const mesh_node_descriptor_t *local_location,
                                             object_role_t local_role,
                                             std::int32_t actor_limit,
                                             std::int32_t spot_limit,
                                             std::size_t active_actor_count,
                                             std::size_t active_spot_count,
                                             topology_state_t mapped_state,
                                             bool location_unavailable,
                                             const detail::mesh_node_runtime_t &node)
{
    // The Store contributes reservations and limits. Active counts come from
    // this MeshNode's local activation records (runtime monitoring §5).
    auto actors =
      local_location ? local_location->capacity.actors : capacity_usage_t{.limit = actor_limit};
    auto spots =
      local_location ? local_location->capacity.spots : capacity_usage_t{.limit = spot_limit};
    actors.active = active_actor_count;
    spots.active = active_spot_count;
    const bool available = local_role == object_role_t::server
                           && mapped_state == topology_state_t::ready && !location_unavailable
                           && descriptor.placement_weight > 0
                           && node.activation_admission ().has_headroom ()
                           && (has_free_capacity (actors) || has_free_capacity (spots));
    return {.is_available = available,
            .active_actor_count = static_cast<std::uint32_t> (actors.active),
            .active_spot_count = static_cast<std::uint32_t> (spots.active),
            .unavailable_reason =
              available
                ? std::nullopt
                : std::optional{mapped_state != topology_state_t::ready
                                  ? mapped_state == topology_state_t::stopping
                                      ? topology_reason_t::draining
                                      : topology_reason_t::runtime_not_ready
                                : location_unavailable ? topology_reason_t::location_unavailable
                                                       : topology_reason_t::capacity_exceeded}};
}

route_mesh_snapshot_projection_t
project_snapshot (snapshot_builder_t &output,
                  const route_mesh_runtime_service_t::state_t &state,
                  route_mesh_runtime_service_t::state_t::hub_t &hub,
                  const std::string &mesh_name,
                  const mesh::service_node_descriptor_t &descriptor,
                  const mesh::service_topology_registry_t::peers_t &peers,
                  const mesh::service_topology_registry_t::not_required_peers_t &not_required,
                  std::int32_t actor_limit,
                  std::int32_t spot_limit,
                  std::size_t active_actor_count,
                  std::size_t active_spot_count)
{
    // Retain the immutable descriptor publication at its existing mutex boundary.
    // Its lifetime is independent of the Store refresh and the health observation.
    std::shared_ptr<const location_descriptor_publication_t> locations;
    {
        std::lock_guard lock (hub.mutex);
        locations = hub.location_descriptors;
    }
    bool location_is_healthy;
    {
        std::lock_guard lock (hub.mutex);
        // An optional query service supplies health. Without it the descriptors
        // are the complete in-process observation.
        location_is_healthy = state.location_runtime == nullptr || hub.location_store_healthy;
    }
    const auto node_rid = zlink::routing_id_t::from (descriptor.node_routing_id);
    // Accumulate targets while each admitted peer's location is in hand.
    // Reserve 128 stack bytes for up to 16 channel counters; larger sets use a vector.
    constexpr std::size_t inline_target_capacity = 16;
    std::array<std::uint64_t, inline_target_capacity> inline_targets{};
    std::vector<std::uint64_t> large_targets;
    std::span<std::uint64_t> ready_targets = inline_targets;
    if (output.channel_count () > inline_targets.size ()) {
        large_targets.resize (output.channel_count ());
        ready_targets = large_targets;
    }
    ready_targets = ready_targets.first (output.channel_count ());

    std::uint32_t ready_peers = 0;
    bool required_peer_unavailable = false;
    const auto add_peer = [&] (mesh_peer_snapshot_t projected) {
        ready_peers += projected.state == peer_state_t::ready;
        required_peer_unavailable |= projected.state == peer_state_t::connecting
                                     || projected.state == peer_state_t::not_connected;
        output.add_peer (std::move (projected));
    };

    for (const auto &[id, peer] : peers) {
        const auto rid = zlink::routing_id_t::from (id);
        const auto *location = locations && location_is_healthy ? locations->find (id) : nullptr;
        // The record of another lifecycle generation tells nothing about this peer.
        if (location && location->lifecycle_generation != peer.descriptor.lifecycle_generation)
            location = nullptr;
        auto projected = location && location->state != framework_runtime_state_t::serving
                           ? project_unavailable_peer (rid, location->state, false)
                           : detail::project_topology_peer (rid, peer.descriptor.state, peer.ready,
                                                            true, topology_reason_t::no_ready_peer);
        if (projected.state == peer_state_t::ready) {
            for (std::size_t index = 0; index < ready_targets.size (); ++index) {
                const auto &name = output.channel_name_at (index);
                if (location) {
                    const auto channel = location->channel_weights.find (name);
                    ready_targets[index] +=
                      channel != location->channel_weights.end () && channel->second > 0;
                } else {
                    ready_targets[index] += channel_has_weight (peer.descriptor.channels, name);
                }
            }
        }
        add_peer (std::move (projected));
    }
    for (const auto &[id, _] : not_required) {
        if (!peers.contains (id))
            add_peer (project_unavailable_peer (zlink::routing_id_t::from (id),
                                                framework_runtime_state_t::serving, true));
    }

    const auto transport_state = map_state (descriptor.state);
    const auto mapped_state =
      hub.stopped.load (std::memory_order_acquire) ? topology_state_t::stopped
      : state.host_state ? detail::topology_state_for_host (state.host_state (), transport_state)
                         : transport_state;
    const auto local_role =
      descriptor.object_role == mesh::service_object_role_t::client   ? object_role_t::client
      : descriptor.object_role == mesh::service_object_role_t::server ? object_role_t::server
                                                                      : object_role_t::none;

    const mesh_node_descriptor_t *local_location = nullptr;
    if (locations) {
        for (std::size_t index = 0; index < locations->descriptors.size (); ++index) {
            const auto &remote = locations->descriptors[index];
            if (remote.rid == node_rid) {
                if (!local_location
                    && remote.lifecycle_generation == descriptor.lifecycle_generation)
                    local_location = &remote;
                // A first-visible mark for the local RID has no effect on other RIDs.
                continue;
            }
            const std::span rid{remote.rid.data (), remote.rid.size ()};
            if (!locations->first_visible (index) || peers.contains (rid)
                || not_required.contains (rid))
                continue;
            const bool optional_peer = mesh::route_mesh_connection_not_required (
              local_role, !descriptor.channels.empty (), remote.object_role,
              !remote.channel_weights.empty ());
            add_peer (project_unavailable_peer (remote.rid, remote.state, optional_peer));
        }
    }
    const bool location_unavailable = state.location_store != nullptr && !location_is_healthy;
    const auto public_state =
      mapped_state == topology_state_t::ready && (required_peer_unavailable || location_unavailable)
        ? topology_state_t::degraded
        : mapped_state;
    output.project_channels (
      public_state == topology_state_t::ready, [&] (const std::string &name, std::size_t index) {
          return ready_targets[index] + channel_has_weight (descriptor.channels, name);
      });
    const auto placement = project_placement (descriptor, local_location, local_role, actor_limit,
                                              spot_limit, active_actor_count, active_spot_count,
                                              mapped_state, location_unavailable, *hub.node);
    return output.finish (mesh_name, public_state, ready_peers, placement);
}

std::optional<route_mesh_snapshot_projection_t>
project_host_snapshot (const route_mesh_runtime_service_t::state_t &state,
                       route_mesh_runtime_service_t::state_t::hub_t &hub,
                       const std::string &mesh_name,
                       snapshot_builder_t &output,
                       const std::shared_ptr<const mesh_node_snapshot_t> &previous)
{
    if (!state.host_state)
        return std::nullopt;
    const auto host = state.host_state ();
    if (host != framework_runtime_state_t::preparing && host != framework_runtime_state_t::stopped
        && host != framework_runtime_state_t::error)
        return std::nullopt;

    if (previous && !previous->channels.empty ()) {
        for (const auto &channel : previous->channels)
            output.add_channel_name (channel.channel_name);
    } else {
        hub.node->visit_channel_names ([&] (const auto &name) { output.add_channel_name (name); });
    }
    output.project_channels (false, [&] (const std::string &, std::size_t index) -> std::uint64_t {
        return previous && index < previous->channels.size ()
                 ? previous->channels[index].ready_target_count
                 : 0;
    });
    if (previous) {
        for (const auto &peer : previous->peers)
            output.add_peer (peer);
    }
    auto placement = previous ? previous->placement : mesh_placement_snapshot_t{};
    placement.is_available = false;
    placement.unavailable_reason = topology_reason_t::runtime_not_ready;
    return output.finish (mesh_name,
                          detail::topology_state_for_host (host, topology_state_t::starting),
                          previous ? previous->ready_peer_count : 0, placement);
}

route_mesh_snapshot_projection_t
build_snapshot (const route_mesh_runtime_service_t::state_t &state,
                route_mesh_runtime_service_t::state_t::hub_t &hub,
                const std::string &mesh_name,
                std::shared_ptr<const mesh_node_snapshot_t> previous)
{
    snapshot_builder_t output (previous);
    if (auto snapshot = project_host_snapshot (state, hub, mesh_name, output, previous))
        return std::move (*snapshot);
    auto &topology = hub.node->native_node ().transport ().topology ();
    const auto inputs = topology.monitoring_snapshot ();
    hub.node->visit_channel_names ([&] (const auto &name) { output.add_channel_name (name); });
    const auto actor_limit = hub.node->actor_limit ();
    const auto spot_limit = hub.node->spot_limit ();
    const auto actor_count = hub.node->active_actor_count ();
    const auto spot_count = hub.node->active_spot_count ();
    return project_snapshot (output, state, hub, mesh_name, *inputs.local, *inputs.peers,
                             *inputs.not_required, actor_limit, spot_limit, actor_count,
                             spot_count);
}

task_t<route_mesh_snapshot_projection_t>
build_snapshot_async (std::shared_ptr<route_mesh_runtime_service_t::state_t> state,
                      std::string mesh_name,
                      std::shared_ptr<const mesh_node_snapshot_t> previous)
{
    const auto hub = state->require_hub (mesh_name);
    snapshot_builder_t output (previous);
    if (auto snapshot = project_host_snapshot (*state, *hub, mesh_name, output, previous))
        co_return std::move (*snapshot);
    auto &topology = hub->node->native_node ().transport ().topology ();
    const auto inputs = co_await topology.monitoring_snapshot_async ();
    auto [names, actor_limit, spot_limit] = co_await hub->node->monitoring_configuration_async ();
    for (const auto &name : names)
        output.add_channel_name (name);
    auto [actor_count, spot_count] = co_await hub->node->monitoring_counts_async ();
    co_return project_snapshot (output, *state, *hub, mesh_name, *inputs.local, *inputs.peers,
                                *inputs.not_required, actor_limit, spot_limit, actor_count,
                                spot_count);
}

std::shared_ptr<const mesh_node_snapshot_t>
route_mesh_runtime_service_t::snapshot (std::string mesh_name) const
{
    const auto hub = _state->require_hub (mesh_name);
    {
        std::lock_guard lock (hub->mutex);
        if (hub->last_snapshot
            && (hub->stopped.load (std::memory_order_acquire)
                || detail::topology_is_terminal (hub->last_snapshot->state)))
            return hub->last_snapshot;
    }
    return complete_query (mesh_name, query_projection (mesh_name));
}

route_mesh_snapshot_projection_t
route_mesh_runtime_service_t::query_projection (const std::string &mesh_name) const
{
    const auto hub = _state->require_hub (mesh_name);
    std::shared_ptr<const mesh_node_snapshot_t> previous;
    {
        std::lock_guard lock (hub->mutex);
        previous = hub->last_snapshot;
    }
    return build_snapshot (*_state, *hub, mesh_name, std::move (previous));
}

std::shared_ptr<const mesh_node_snapshot_t>
route_mesh_runtime_service_t::complete_query (const std::string &mesh_name,
                                              route_mesh_snapshot_projection_t projection) const
{
    const auto hub = _state->require_hub (mesh_name);
    for (;;) {
        {
            std::lock_guard lock (hub->mutex);
            if (hub->last_snapshot && hub->stopped.load (std::memory_order_acquire))
                return hub->last_snapshot;
            if (auto published = _state->publish_snapshot_locked (*hub, std::move (projection)))
                return published;
        }
        projection = query_projection (mesh_name);
    }
}

std::unique_ptr<mesh_runtime_observation_t> route_mesh_runtime_service_t::observe (
  std::string mesh_name,
  std::size_t capacity,
  std::function<void (const observed_status_t<mesh_node_snapshot_t> &)> observer)
{
    if (capacity == 0)
        throw invalid_runtime_call ("capacity must be positive");
    if (!observer)
        throw invalid_runtime_call ("observer is required");
    const auto hub = _state->require_hub (mesh_name);
    auto initial = snapshot (mesh_name);
    auto registered =
      std::make_shared<state_t::observer_t> (capacity, std::move (observer), _state->monitoring);
    registered->start ();
    {
        std::lock_guard lock (hub->mutex);
        hub->observers.push_back (registered);
        if (hub->last_snapshot && hub->last_snapshot->sequence > initial->sequence)
            initial = hub->last_snapshot;
        const bool terminal = detail::topology_is_terminal (initial->state);
        registered->enqueue (initial->mesh_name, *initial, terminal);
    }
    return std::make_unique<observation_t> (std::move (registered));
}

bool route_mesh_runtime_service_t::is_ready (std::string mesh_name) const
{
    return snapshot (std::move (mesh_name))->is_ready;
}

route_mesh_runtime_host_service_t::route_mesh_runtime_host_service_t (
  std::shared_ptr<route_mesh_runtime_service_t> runtime) :
    _runtime (std::move (runtime))
{
}

task_t<void> route_mesh_runtime_host_service_t::start (service_provider_t &)
{
    _runtime->start ();
    return task_t<void> (result_t<void>::success ());
}

void route_mesh_runtime_host_service_t::request_stop () noexcept
{
    _runtime->stop ();
}

void route_mesh_runtime_host_service_t::stop () noexcept
{
    _runtime->stop ();
}

} // namespace zlink::framework::runtime

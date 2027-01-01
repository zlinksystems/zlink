/* SPDX-License-Identifier: Elastic-2.0 */
// Consumes framework/runtime/conformance/route-mesh-placement-v1.json through the public host:
// RouteMesh placement counts come from the reporting MeshNode's activation records, and
// IsAvailable follows runtime monitoring §5 and MeshNode §5.1.

#include <zlink/framework.hpp>
#include "runtime/host/app_internal.hpp"
#include "runtime/host/app_test_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/cpp_source_root.hpp"
#include "../support/locked_value.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/state_lane_test_access.hpp"
#include "../support/stateful_object_runtime_test_access.hpp"
#include "../support/raw_mesh_node_owner_test_access.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/mesh/route_mesh_runtime_service.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <nlohmann/json.hpp>
#include <zlink/json.hpp>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdint>
#include <exception>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <latch>
#include <utility>
#include <vector>

namespace zlink::framework::detail
{
// The host's normal scheduling functions remain responsible for delivery.
task_scheduler_t capture_host_continuation_scheduler (bool scope_exit_only,
                                                      completion_dispatcher_borrow_t *dispatcher);
void check_blocking_submit_context ();
}

namespace
{
namespace fw = zlink::framework;
constexpr auto operation_timeout = std::chrono::seconds (5);
constexpr auto deadline_actor_id = "6065-reservation-actor";

// Keeps a fixture operation in flight (`hold`) until the scenario's expectations are checked.
class hold_t
{
  public:
    void reset (std::set<std::string> kinds)
    {
        std::lock_guard lock (_mutex);
        _kinds = std::move (kinds);
        _entered = 0;
        _released = false;
    }

    void wait_if (const std::string &kind)
    {
        std::unique_lock lock (_mutex);
        if (_released || !_kinds.contains (kind))
            return;
        ++_entered;
        _changed.notify_all ();
        _changed.wait (lock, [&] { return _released; });
    }

    bool wait_entered (int count, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, timeout, [&] { return _entered >= count; });
    }

    void release ()
    {
        {
            std::lock_guard lock (_mutex);
            _released = true;
        }
        _changed.notify_all ();
    }

  private:
    std::mutex _mutex;
    std::condition_variable _changed;
    std::set<std::string> _kinds;
    int _entered = 0;
    bool _released = false;
};

hold_t hold;
std::atomic<int> actor_factory_calls{0};
std::atomic<int> spot_create_calls{0};
// The User Spot an Actor joins right after its creation (fixture object `actorJoin`).
std::optional<std::string> join_spot_id;
std::string join_failure;

class placement_actor_t final : public fw::actor_t
{
  public:
    explicit placement_actor_t (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

  private:
    fw::actor_context_t _context;
};

class placement_actor_factory_t final : public fw::actor_factory_t<placement_actor_t>
{
  public:
    fw::task_t<std::shared_ptr<placement_actor_t>> create (fw::actor_context_t context,
                                                           std::stop_token) override
    {
        hold.wait_if ("actor");
        ++actor_factory_calls;
        co_return std::make_shared<placement_actor_t> (std::move (context));
    }
};

struct placement_probe_message_t
{
    static constexpr const char *packet_name = "placement.actor.probe";
    int value = 0;
};
}

template <> struct zlink::json::dto_traits<placement_probe_message_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &placement_probe_message_t::value)};
};

namespace
{

class placement_entry_spot_t final : public fw::entry_spot_t<placement_actor_t>
{
  public:
    explicit placement_entry_spot_t (fw::entry_spot_context_t context) :
        _context (std::move (context))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_send<&placement_entry_spot_t::on_probe> ();
    }
    // An Actor joins another Spot only from its own handler turn, so the fixture's `actorJoin`
    // starts from a probe message the Actor handles in its Entry Spot.
    fw::task_t<void>
    on_probe (placement_actor_t &actor, fw::message_context_t &, const placement_probe_message_t &)
    {
        if (join_spot_id) {
            try {
                actor.context ().join_spot (fw::spot_id_t (*join_spot_id)).defer ();
            }
            catch (const std::exception &error) {
                join_failure = error.what ();
            }
        }
        co_return;
    }
    fw::task_t<void> on_actor_joined (placement_actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (placement_actor_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
};

class placement_spot_t final : public fw::spot_t<placement_actor_t>
{
  public:
    explicit placement_spot_t (fw::spot_context_t context) : _context (std::move (context)) {}
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        hold.wait_if ("userSpot");
        ++spot_create_calls;
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        hold.wait_if ("actorJoin");
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (placement_actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (placement_actor_t &) override { co_return; }

  private:
    fw::spot_context_t _context;
};

struct placement_instance_probe_t
{
    static constexpr const char *packet_name = "placement.instance.probe";
    int value = 0;
};
}

template <> struct zlink::json::dto_traits<placement_instance_probe_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &placement_instance_probe_t::value)};
};

namespace
{

class placement_instance_spot_t final : public fw::instance_spot_t
{
  public:
    explicit placement_instance_spot_t (fw::instance_spot_context_t context) :
        _context (std::move (context))
    {
    }
    fw::instance_spot_context_t &context () noexcept override { return _context; }
    const fw::instance_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_handler<&placement_instance_spot_t::on_probe> ();
    }
    void on_probe (const placement_instance_probe_t &) {}

  private:
    fw::instance_spot_context_t _context;
};

bool wait_for_route_status (fw::route_mesh_runtime_t &routes,
                            const std::string &mesh_name,
                            const std::function<bool ()> &condition,
                            std::chrono::milliseconds timeout)
{
    std::mutex mutex;
    std::condition_variable changed;
    bool signaled = false;
    auto observation = routes.observe (mesh_name, 8, [&] (const auto &) {
        {
            std::lock_guard lock (mutex);
            signaled = true;
        }
        changed.notify_one ();
    });
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    std::unique_lock lock (mutex);
    bool matched = false;
    while (true) {
        lock.unlock ();
        matched = condition ();
        lock.lock ();
        if (matched)
            break;
        if (!changed.wait_until (lock, deadline, [&] { return signaled; }))
            break;
        signaled = false;
    }
    lock.unlock ();
    observation->close ();
    return matched || condition ();
}

std::string spot_type (const std::string &mesh_name)
{
    return "placement-spot-" + mesh_name;
}

std::string instance_type (const std::string &mesh_name)
{
    return "placement-instance-" + mesh_name;
}

std::string reason_name (const std::optional<fw::topology_reason_t> &reason)
{
    if (!reason)
        return "null";
    switch (*reason) {
        case fw::topology_reason_t::runtime_not_ready:
            return "runtime_not_ready";
        case fw::topology_reason_t::no_ready_peer:
            return "no_ready_peer";
        case fw::topology_reason_t::no_ready_target:
            return "no_ready_target";
        case fw::topology_reason_t::location_unavailable:
            return "location_unavailable";
        case fw::topology_reason_t::capacity_exceeded:
            return "capacity_exceeded";
        case fw::topology_reason_t::draining:
            return "draining";
        case fw::topology_reason_t::internal_failure:
            return "internal_failure";
    }
    return "unknown";
}

struct host_t
{
    fw::app_t app = fw::app_t::create ();
    std::shared_ptr<fw::location_store_t> store =
      std::make_shared<fw::runtime::in_memory_location_store_t> ();
    int exit_code = -1;
    std::thread thread;
};

class conflict_counting_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        return inner.read (std::move (key));
    }
    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }
    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        const auto result = co_await inner.write (std::move (request));
        if (std::holds_alternative<fw::store_write_conflict_t> (result))
            ++conflicts;
        co_return result;
    }
    fw::runtime::in_memory_location_store_t inner;
    std::atomic<int> conflicts{0};
};

class reservation_response_gate_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        return inner.read (std::move (key));
    }
    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }
    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        bool wrote_authority = false;
        for (const auto &mutation : request.mutations) {
            const auto *put = std::get_if<fw::store_put_t> (&mutation);
            const auto *deleted = std::get_if<fw::store_delete_t> (&mutation);
            if ((put && put->key.value == tracked_authority_key)
                || (deleted && deleted->key.value == tracked_authority_key)) {
                ++authority_writes;
                if (deleted)
                    ++authority_deletes;
                wrote_authority = true;
            }
        }
        const bool abort_delete =
          std::ranges::any_of (request.mutations, [&] (const auto &mutation) {
              const auto *deleted = std::get_if<fw::store_delete_t> (&mutation);
              return deleted && deleted->key.value == tracked_authority_key;
          });
        const bool held_abort =
          abort_delete && hold_next_abort.exchange (false, std::memory_order_acq_rel);
        if (held_abort)
            abort_entered.set_value ();
        auto result = co_await inner.write (std::move (request));
        if (held_abort) {
            co_await abort_release.task ();
            abort_completed.set_value ();
        }
        if (wrote_authority && std::holds_alternative<fw::store_write_applied_t> (result)
            && hold_next.exchange (false, std::memory_order_acq_rel)) {
            entered.set_value ();
            co_await release.task ();
        }
        co_return result;
    }

    fw::runtime::in_memory_location_store_t inner;
    std::atomic<bool> hold_next{false};
    std::atomic<bool> hold_next_abort{false};
    const std::string tracked_authority_key =
      std::string ("authority") + '\0' + "actor" + '\0' + deadline_actor_id;
    std::atomic<int> authority_writes{0};
    std::atomic<int> authority_deletes{0};
    std::promise<void> entered;
    fw::task_completion_source_t<void> release;
    std::promise<void> abort_entered;
    fw::task_completion_source_t<void> abort_release;
    std::promise<void> abort_completed;
};

bool wait_for_host_ready (host_t &host, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (!host.app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    return host.app.is_ready ();
}

void configure_host (host_t &host,
                     const nlohmann::json &lease,
                     const nlohmann::json &mesh_nodes,
                     const std::string &prefix,
                     std::optional<int> startup_weight = std::nullopt,
                     std::chrono::milliseconds polling_interval = std::chrono::milliseconds (10),
                     bool automatic_routing_id = false)
{
    auto &options = host.app.add_zlink_framework ();
    options.add_location_store (host.store);
    auto &locations = options.configure_locations ();
    locations.owner_lease_renew_interval =
      std::chrono::milliseconds (lease.at ("renewIntervalMs").get<int> ());
    locations.owner_lease_renew_timeout =
      std::chrono::milliseconds (lease.at ("renewTimeoutMs").get<int> ());
    // The margins of the shared vectors are shorter than startup accepts. The lease lifetime before
    // the margin stays that of the vector.
    locations.owner_lease_fencing_margin = zlink::framework::test::short_owner_lease_fencing_margin;
    locations.owner_lease_ttl =
      std::chrono::milliseconds (lease.at ("ttlMs").get<int> ()
                                 - lease.at ("fencingMarginMs").get<int> ())
      + locations.owner_lease_fencing_margin;
    locations.polling_interval = polling_interval;
    for (const auto &node : mesh_nodes) {
        const auto mesh_name = node.at ("meshName").get<std::string> ();
        const auto endpoint_name = prefix + "-" + mesh_name;
        auto mesh = options.add_route_mesh (mesh_name);
        if (automatic_routing_id)
            mesh.set_automatic_routing_id_prefix (endpoint_name);
        else
            mesh.set_routing_id (zlink::routing_id_t::from (endpoint_name));
        mesh
          .set_object_role (node.value ("client", false) ? fw::object_role_t::client
                                                         : fw::object_role_t::server)
          .listen (node.value ("endpoint", "inproc://" + endpoint_name))
          .set_actor_limit (node.at ("actorLimit").get<std::int32_t> ())
          .set_spot_limit (node.at ("spotLimit").get<std::int32_t> ())
          .set_activation_concurrency (node.at ("activationConcurrency").get<std::int32_t> ())
          .add_spot_factory<placement_spot_t> (
            spot_type (mesh_name),
            [] (fw::spot_context_t context) {
                return std::make_shared<placement_spot_t> (std::move (context));
            },
            [] (auto &factory) { factory.disable_relocation (); });
        if (startup_weight)
            mesh.set_placement_weight (*startup_weight);
        if (node.at ("actorFactory").get<bool> ()) {
            mesh
              .add_entry_spot<placement_entry_spot_t> ([] (fw::entry_spot_context_t context) {
                  return std::make_shared<placement_entry_spot_t> (std::move (context));
              })
              .add_actor_factory<placement_actor_t, placement_actor_factory_t> (
                "placement-actor", std::make_shared<placement_actor_factory_t> (),
                [] (auto &factory) { factory.disable_relocation (); });
        }
        if (node.at ("instanceSpotFactory").get<bool> ()) {
            mesh.add_instance_spot_factory<placement_instance_spot_t> (
              instance_type (mesh_name),
              [] (fw::instance_spot_context_t context) {
                  hold.wait_if ("instanceSpot");
                  return std::make_shared<placement_instance_spot_t> (std::move (context));
              },
              [] (auto &factory) { factory.disable_relocation (); });
        }
    }
}

void start_host (host_t &host)
{
    host.thread = std::thread ([&host] {
        char program[] = "route-mesh-placement-conformance";
        char *arguments[] = {program, nullptr};
        host.exit_code = host.app.run (1, arguments);
    });
}

void stop_host (host_t &host)
{
    host.app.request_stop ();
    if (host.thread.joinable ())
        host.thread.join ();
}

class placement_projection_store_t final : public fw::location_store_t
{
  public:
    enum class projection_t
    {
        serving,
        preparing,
        empty,
        zero_weight,
        expired_lease,
        mixed_admission
    };

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        return _store.read (std::move (key));
    }
    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        return _store.write (std::move (request));
    }
    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        const bool discovery = request.prefix.starts_with ("mesh-node");
        const auto projection = state.load ();
        auto scan = co_await _store.scan (std::move (request));
        if (!discovery)
            co_return scan;
        ++scans;
        if (auto *page = std::get_if<fw::store_scan_page_t> (&scan)) {
            if (projection == projection_t::empty) {
                page->items.clear ();
            } else if (projection != projection_t::serving) {
                for (auto &row : page->items) {
                    const auto *bytes = reinterpret_cast<const char *> (row.value.bytes.data ());
                    auto record = nlohmann::json::parse (bytes, bytes + row.value.bytes.size ());
                    auto &descriptor = record.at ("descriptor");
                    if (projection == projection_t::mixed_admission) {
                        for (auto &capability : descriptor.at ("objectCapabilities")) {
                            if (capability.at ("stableType") == "placement-actor")
                                capability["stableType"] = "alternate-actor";
                        }
                        const auto encoded = record.dump ();
                        const auto *first = reinterpret_cast<const std::byte *> (encoded.data ());
                        row.value.bytes.assign (first, first + encoded.size ());
                        record["descriptor"]["routingIdHex"] = "aabbccdd";
                    }
                    descriptor["state"] = "preparing";
                    if (projection == projection_t::zero_weight)
                        descriptor["placementWeight"] = 0;
                    if (projection == projection_t::expired_lease) {
                        descriptor["leaseGeneration"] = "9223372036854775807";
                        record["leaseGeneration"] = descriptor["leaseGeneration"];
                    }
                    const auto encoded = record.dump ();
                    const auto *first = reinterpret_cast<const std::byte *> (encoded.data ());
                    if (projection == projection_t::mixed_admission) {
                        auto additional = row;
                        additional.value.bytes.assign (first, first + encoded.size ());
                        page->items.push_back (std::move (additional));
                        break;
                    }
                    row.value.bytes.assign (first, first + encoded.size ());
                }
            }
        }
        co_return scan;
    }

    std::atomic<projection_t> state{projection_t::serving};
    std::atomic<int> scans{0};

  private:
    fw::runtime::in_memory_location_store_t _store;
};

bool first_publication_placement ()
{
    using namespace std::chrono_literals;
    const nlohmann::json lease{{"renewIntervalMs", 10000},
                               {"renewTimeoutMs", 1000},
                               {"ttlMs", 30000},
                               {"fencingMarginMs", 200}};
    const auto nodes = nlohmann::json::array ({{{"meshName", "first-placement"},
                                                {"endpoint", "tcp://127.0.0.1:0"},
                                                {"actorLimit", 0},
                                                {"spotLimit", 0},
                                                {"activationConcurrency", 4},
                                                {"actorFactory", true},
                                                {"instanceSpotFactory", false}}});
    host_t existing;
    host_t joining;
    auto store = std::make_shared<placement_projection_store_t> ();
    joining.store = existing.store = store;
    const auto stop = [] (host_t *host) { stop_host (*host); };
    const std::unique_ptr<host_t, decltype (stop)> stop_existing (&existing, stop);
    const std::unique_ptr<host_t, decltype (stop)> stop_joining (&joining, stop);
    configure_host (existing, lease, nodes, "existing", 0, 30s, true);
    start_host (existing);
    if (!wait_for_host_ready (existing, operation_timeout))
        return false;
    configure_host (joining, lease, nodes, "joining", 100, 30s, true);
    start_host (joining);
    if (!wait_for_host_ready (joining, operation_timeout))
        return false;
    auto services = joining.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &spots = services.get_required<fw::spot_manager_t> ();
    // Check the discovery snapshot before either request can run its fallback scan.
    auto &reader = services.get_required<fw::runtime::live_location_reader_t> ();
    const auto observed_both = [&] {
        const auto view = reader.mesh_observation ("first-placement");
        return view && view->sources.size () == 2
               && std::ranges::all_of (view->sources, [] (const auto &item) {
                      return item.available ()
                             && item.descriptor.state == fw::framework_runtime_state_t::serving;
                  });
    };
    const auto deadline = std::chrono::steady_clock::now () + operation_timeout;
    while (!observed_both () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    if (!observed_both ())
        return false;
    auto actor = actors.get_or_create (fw::actor_id_t ("initial-actor"), "placement-actor")
                   .in_mesh ("first-placement")
                   .timeout (5s)
                   .async ();
    auto spot = spots.get_or_create (fw::spot_id_t ("initial-spot"), spot_type ("first-placement"))
                  .in_mesh ("first-placement")
                  .timeout (5s)
                  .async ();
    const auto created_actor = actor.result ();
    const auto created_spot = spot.result ();
    return created_actor && created_spot
           && std::holds_alternative<fw::actor_create_created_t> (created_actor.value ())
           && created_spot.value ().state == fw::spot_create_state_t::created;
}

bool discovery_transitions (const nlohmann::json &scenarios)
{
    using namespace std::chrono_literals;
    using projection = placement_projection_store_t::projection_t;
    hold.reset ({});
    const auto rows = nlohmann::json::array ({{{"meshName", "discovery"},
                                               {"actorLimit", 0},
                                               {"spotLimit", 0},
                                               {"activationConcurrency", 128},
                                               {"actorFactory", true},
                                               {"instanceSpotFactory", false}}});
    const nlohmann::json lease{{"renewIntervalMs", 10000},
                               {"renewTimeoutMs", 1000},
                               {"ttlMs", 30000},
                               {"fencingMarginMs", 200}};
    auto store = std::make_shared<placement_projection_store_t> ();
    host_t host;
    host.store = store;
    // A generated RID lets the host publish before the first scheduled lease renewal.
    configure_host (host, lease, rows, "placement-discovery", std::nullopt, 30s,
                    /*automatic_routing_id=*/true);
    // Status-monitoring scans share the Store but do not participate in placement.
    host.app.advanced ().services ().add_singleton<fw::route_mesh_runtime_t> (
      std::make_unique<fw::runtime::route_mesh_runtime_service_t> (
        std::vector<std::shared_ptr<fw::detail::mesh_node_runtime_t>>{}, nullptr));
    start_host (host);
    if (!wait_for_host_ready (host, operation_timeout)) {
        const auto state = host.app.runtime_state ();
        stop_host (host);
        std::cerr << "[placement discovery] host did not reach Serving, state="
                  << static_cast<int> (state) << ", exit=" << host.exit_code << '\n';
        return false;
    }
    auto services = host.app.advanced ().services ().build_provider ();
    auto &reader = services.get_required<fw::runtime::live_location_reader_t> ();
    // Finish the coordinator's publication scan before projecting the first scenario.
    const auto initialized = [&] {
        const auto view = reader.mesh_observation ("discovery");
        return view && view->generation >= 2;
    };
    const auto initial_scan_deadline = std::chrono::steady_clock::now () + operation_timeout;
    while (!initialized () && std::chrono::steady_clock::now () < initial_scan_deadline)
        std::this_thread::yield ();
    if (!initialized ()) {
        stop_host (host);
        std::cerr << "[placement discovery] initial observation did not complete\n";
        return false;
    }
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &spots = services.get_required<fw::spot_manager_t> ();
    const auto refresh = [&] { reader.poll_mesh_sources ("discovery").result ().value (); };
    int index = 0;
    int failures = 0;
    for (const auto &scenario : scenarios) {
        const auto initial = scenario.at ("initial").get<std::string> ();
        const auto outcome = scenario.at ("result").get<std::string> ();
        const auto &transition = scenario.at ("update");
        for (const bool actor : {true, false}) {
            store->state = initial == "empty"        ? projection::empty
                           : initial == "zeroWeight" ? projection::zero_weight
                                                     : projection::preparing;
            refresh ();
            int discovery_scans = store->scans.load ();
            const int calls = actor ? actor_factory_calls.load () : spot_create_calls.load ();
            const auto id = "discovery-" + std::to_string (index++);
            const auto timeout = outcome == "deadlineExceeded" ? 200ms : 1500ms;
            const auto check = [&] (auto task) {
                bool pending = true;
                bool scanned_while_waiting = false;
                if (initial == "preparing") {
                    pending = !task.result_for (20ms);
                    scanned_while_waiting = store->scans.load () != discovery_scans;
                    if (!transition.is_null ()) {
                        store->state = transition == "serving"      ? projection::serving
                                       : transition == "empty"      ? projection::empty
                                       : transition == "zeroWeight" ? projection::zero_weight
                                                                    : projection::expired_lease;
                        refresh ();
                        ++discovery_scans;
                    }
                }
                const auto result = task.result ();
                const auto *error = result.error ();
                const auto expected_kind = outcome == "unavailable"
                                             ? fw::framework_error_kind_t::unavailable
                                             : fw::framework_error_kind_t::deadline_exceeded;
                const auto request_scans = scenario.at ("requestScans").get<int> ();
                const auto observed_scans = store->scans.load () - discovery_scans;
                const bool expected_result = outcome == "placed"
                                               ? result.has_value ()
                                               : error && error->kind () == expected_kind;
                if (pending && !scanned_while_waiting && expected_result
                    && observed_scans == request_scans)
                    return true;
                std::cerr << "[placement discovery] pending=" << pending
                          << ", scanned while waiting=" << scanned_while_waiting << ", result="
                          << (result  ? "placed"
                              : error ? error->what ()
                                      : "unknown failure")
                          << ", error kind=" << (error ? static_cast<int> (error->kind ()) : -1)
                          << ", request scans=" << observed_scans << '/' << request_scans << '\n';
                return false;
            };
            bool ok;
            if (actor) {
                const std::string type = initial == "incompatible" ? "missing" : "placement-actor";
                ok = check (actors.get_or_create (fw::actor_id_t (id), type)
                              .in_mesh ("discovery")
                              .timeout (timeout)
                              .async ());
                if (ok && outcome == "placed") {
                    store->state = projection::zero_weight;
                    refresh ();
                    const auto ready = actors.get_or_create (fw::actor_id_t (id), type)
                                         .in_mesh ("discovery")
                                         .timeout (timeout)
                                         .async ()
                                         .result ();
                    ok =
                      ready && std::holds_alternative<fw::actor_create_existing_t> (ready.value ());
                }
            } else {
                const auto type =
                  initial == "incompatible" ? std::string ("missing") : spot_type ("discovery");
                ok = check (spots.get_or_create (fw::spot_id_t (id), type)
                              .in_mesh ("discovery")
                              .timeout (timeout)
                              .async ());
                if (ok && outcome == "placed") {
                    store->state = projection::zero_weight;
                    refresh ();
                    const auto ready = spots.get_or_create (fw::spot_id_t (id), type)
                                         .in_mesh ("discovery")
                                         .timeout (timeout)
                                         .async ()
                                         .result ();
                    ok = ready && ready.value ().state == fw::spot_create_state_t::existing;
                }
            }
            ok = ok
                 && (actor ? actor_factory_calls.load () : spot_create_calls.load ())
                      == calls + (outcome == "placed" ? 1 : 0);
            if (!ok) {
                ++failures;
                std::cerr << "[placement discovery] " << (actor ? "Actor " : "Spot ") << initial
                          << " -> " << transition << ": expected " << outcome << '\n';
            }
        }
    }
    store->state = projection::mixed_admission;
    refresh ();
    const auto deadline = std::chrono::steady_clock::now () + 200ms;
    const auto creation = actors.get_or_create (fw::actor_id_t ("discovery-alternate"), "alternate-actor")
                            .in_mesh ("discovery")
                            .timeout (200ms)
                            .async ()
                            .result ();
    if (creation || creation.error_kind () != fw::framework_error_kind_t::unavailable
        || std::chrono::steady_clock::now () < deadline) {
        std::cerr << "Actor placement deadline result did not match the admission outcome\n";
        ++failures;
    }
    stop_host (host);
    return failures == 0;
}

bool run_scenario (const nlohmann::json &lease, const nlohmann::json &scenario, int index)
{
    const auto name = scenario.at ("name").get<std::string> ();
    for (const auto &node : scenario.at ("meshNodes")) {
        if (node.at ("spotRelocation") != "disabled") {
            std::cerr << "[placement] " << name << ": unsupported spotRelocation\n";
            return false;
        }
    }
    std::set<std::string> held_kinds;
    int held_count = 0;
    bool has_join = false;
    for (const auto &objects : scenario.at ("objects")) {
        has_join = has_join || objects.at ("kind") == "actorJoin";
        if (objects.at ("hold").get<bool> ()) {
            held_kinds.insert (objects.at ("kind").get<std::string> ());
            held_count += objects.at ("count").get<int> ();
        }
    }
    hold.reset (held_kinds);
    join_spot_id.reset ();
    join_failure.clear ();

    host_t host;
    configure_host (host, lease, scenario.at ("meshNodes"), "placement-" + std::to_string (index));
    start_host (host);
    bool ok = wait_for_host_ready (host, operation_timeout);
    if (!ok)
        std::cerr << "[placement] " << name
                  << ": host never reached Serving, exit=" << host.exit_code << '\n';

    auto services = host.app.advanced ().services ().build_provider ();
    auto spots = services.get_required<fw::spot_manager_t> ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    auto route_client = services.get_required<fw::route_client_t> ();
    // Creation is admitted once the host holds its owner lease (Location runtime §5).
    for (const auto &node : scenario.at ("meshNodes")) {
        const auto mesh_name = node.at ("meshName").get<std::string> ();
        ok =
          ok
          && wait_for_route_status (
            routes, mesh_name, [&] { return routes.snapshot (mesh_name)->placement.is_available; },
            operation_timeout);
    }

    int object_index = 0;
    std::optional<std::string> join_actor_id;
    std::string last_error;
    std::vector<std::thread> held_operations;
    const auto create_actor = [&] (const std::string &mesh_name, fw::actor_id_t actor_id) {
        auto created = actors.create (actor_id, "placement-actor")
                         .in_mesh (mesh_name)
                         .timeout (operation_timeout)
                         .async ()
                         .result ();
        if (!created && created.error ())
            last_error = created.error ()->what ();
        return static_cast<bool> (created)
               && std::holds_alternative<fw::actor_create_created_t> (created.value ());
    };
    const auto create_spot = [&] (const std::string &mesh_name) -> std::optional<std::string> {
        auto created = spots.create (spot_type (mesh_name))
                         .in_mesh (mesh_name)
                         .timeout (operation_timeout)
                         .async ()
                         .result ();
        if (!created && created.error ())
            last_error = created.error ()->what ();
        if (!created)
            return std::nullopt;
        return std::string (created.value ().spot.spot_id ());
    };
    const auto activate_instance = [&] (const std::string &mesh_name, std::string spot_id) {
        auto sent =
          route_client.send_to_spot (fw::spot_id_t (spot_id), placement_instance_probe_t{1})
            .instance_spot (instance_type (mesh_name))
            .in_mesh (mesh_name)
            .async ()
            .result ();
        if (!sent && sent.error ())
            last_error = sent.error ()->what ();
        return static_cast<bool> (sent);
    };

    // An Actor joins a Spot from its own handler turn, so the Spot it joins exists first.
    auto objects = scenario.at ("objects");
    if (has_join) {
        std::stable_sort (
          objects.begin (), objects.end (), [] (const auto &left, const auto &right) {
              return left.at ("kind") == "userSpot" && right.at ("kind") != "userSpot";
          });
    }
    for (const auto &entry : objects) {
        if (!ok)
            break;
        const auto kind = entry.at ("kind").get<std::string> ();
        const auto mesh_name = entry.at ("meshName").get<std::string> ();
        const auto held = entry.at ("hold").get<bool> ();
        for (int count = 0; ok && count < entry.at ("count").get<int> (); ++count) {
            const auto object_name = name + "-" + std::to_string (object_index++);
            if (kind == "actorJoin")
                continue;
            if (held) {
                held_operations.emplace_back ([&, kind, mesh_name, object_name] {
                    if (kind == "actor")
                        (void) create_actor (mesh_name, fw::actor_id_t (object_name));
                    else if (kind == "userSpot")
                        (void) create_spot (mesh_name);
                    else
                        (void) activate_instance (mesh_name, object_name);
                });
                continue;
            }
            if (kind == "actor") {
                ok = create_actor (mesh_name, fw::actor_id_t (object_name));
                if (ok)
                    join_actor_id = object_name;
            } else if (kind == "userSpot") {
                const auto created = create_spot (mesh_name);
                ok = created.has_value ();
                if (created && has_join)
                    join_spot_id = *created;
            } else {
                ok = activate_instance (mesh_name, object_name);
            }
            if (!ok)
                std::cerr << "[placement] " << name << ": " << kind << " on " << mesh_name
                          << " failed: " << last_error << '\n';
        }
    }
    if (ok && has_join && join_actor_id) {
        auto sent = services.get_required<fw::actor_client_t> ()
                      .send (fw::actor_id_t (*join_actor_id), placement_probe_message_t{1})
                      .async ()
                      .result ();
        if (!sent) {
            join_failure = sent.error () ? sent.error ()->what () : "probe send failed";
            ok = false;
        }
    }
    if (ok && held_count > 0 && !hold.wait_entered (held_count, operation_timeout)) {
        std::cerr << "[placement] " << name << ": held operation never started " << last_error
                  << join_failure << '\n';
        ok = false;
    }

    auto &runtime_options = services.get_required<fw::route_mesh_runtime_options_t> ();
    if (ok && held_kinds.contains ("instanceSpot")) {
        ok = [&] {
            const fw::store_key_t key{"placement-continuation-probe"};
            const auto before = host.store->read (key).result_for (operation_timeout);
            if (!before || !*before
                || !std::holds_alternative<fw::store_missing_t> (before->value ()))
                return false;
            fw::store_write_request_t write;
            write.conditions.emplace_back (fw::store_missing_condition_t{key});
            write.mutations.emplace_back (fw::store_put_t{key, {std::byte{1}}, std::nullopt});
            const auto applied = host.store->write (write).result_for (operation_timeout);
            if (!applied || !*applied
                || !std::holds_alternative<fw::store_write_applied_t> (applied->value ()))
                return false;
            const auto after = host.store->read (key).result_for (operation_timeout);
            if (!after || !*after || !std::holds_alternative<fw::store_found_t> (after->value ())
                || std::get<fw::store_found_t> (after->value ()).value.bytes
                     != std::vector<std::byte>{std::byte{1}})
                return false;
            const auto rejected = host.store->write (write).result_for (operation_timeout);
            return rejected && *rejected
                   && std::holds_alternative<fw::store_write_conflict_t> (rejected->value ());
        }();
        if (!ok) {
            std::cerr << "[placement] " << name << ": Store did not progress while factory held\n";
            hold.release ();
        }
    }
    if (ok)
        for (const auto &node : scenario.at ("meshNodes"))
            runtime_options.mesh (node.at ("meshName").get<std::string> ())
              .placement_weight (node.at ("placementWeightAfterStartup").get<int> ());
    for (const auto &expected : scenario.at ("expected")) {
        if (!ok)
            break;
        const auto mesh_name = expected.at ("meshName").get<std::string> ();
        const auto expected_state = expected.at ("state") == "degraded"
                                      ? fw::topology_state_t::degraded
                                      : fw::topology_state_t::ready;
        const auto expected_available = expected.at ("isAvailable").get<bool> ();
        const auto matches = [&] (const fw::mesh_node_snapshot_t &status) {
            return status.placement.active_actor_count
                     == expected.at ("activeActorCount").get<std::uint32_t> ()
                   && status.placement.active_spot_count
                        == expected.at ("activeSpotCount").get<std::uint32_t> ()
                   && status.placement.is_available == expected_available
                   && status.state == expected_state;
        };
        std::shared_ptr<const fw::mesh_node_snapshot_t> status;
        wait_for_route_status (
          routes, mesh_name,
          [&] {
              status = routes.snapshot (mesh_name);
              return matches (*status);
          },
          operation_timeout);
        if (!matches (*status)) {
            std::fprintf (stderr,
                          "[placement] %s:%s actors=%u spots=%u available=%d reason=%s "
                          "degraded=%d\n",
                          name.c_str (), mesh_name.c_str (), status->placement.active_actor_count,
                          status->placement.active_spot_count,
                          status->placement.is_available ? 1 : 0,
                          reason_name (status->placement.unavailable_reason).c_str (),
                          status->state == fw::topology_state_t::degraded ? 1 : 0);
            ok = false;
        }
    }

    hold.release ();
    for (auto &operation : held_operations)
        operation.join ();
    if (!join_failure.empty ()) {
        std::cerr << "[placement] " << name << ": Actor join failed: " << join_failure << '\n';
        ok = false;
    }
    join_spot_id.reset ();
    stop_host (host);
    return ok;
}

// MeshNode §5.1: placement weight 0 excludes the MeshNode only from new target selection, so a
// host whose MeshNode starts with weight 0 still starts, and a new placement still excludes it.
bool zero_weight_at_startup (const nlohmann::json &lease)
{
    hold.reset ({});
    const auto mesh_nodes = nlohmann::json::array ({{{"meshName", "zero"},
                                                     {"actorLimit", 0},
                                                     {"spotLimit", 0},
                                                     {"activationConcurrency", 128},
                                                     {"actorFactory", true},
                                                     {"instanceSpotFactory", false}}});
    host_t host;
    configure_host (host, lease, mesh_nodes, "placement-zero-weight", 0);
    start_host (host);
    bool ok = wait_for_host_ready (host, operation_timeout);
    if (!ok) {
        std::cerr << "[placement] zero-weight-at-startup: host never reached Serving, exit="
                  << host.exit_code << '\n';
        stop_host (host);
        return false;
    }
    auto services = host.app.advanced ().services ().build_provider ();
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    ok = wait_for_route_status (
      routes, "zero",
      [&] {
          const auto status = routes.snapshot ("zero");
          return status->state == fw::topology_state_t::ready && !status->placement.is_available;
      },
      operation_timeout);
    auto created = services.get_required<fw::spot_manager_t> ()
                     .create (spot_type ("zero"))
                     .in_mesh ("zero")
                     .timeout (std::chrono::seconds (1))
                     .async ()
                     .result ();
    if (!ok || created || created.error_kind () != fw::framework_error_kind_t::unavailable) {
        std::cerr << "[placement] zero-weight-at-startup: status or new placement mismatch\n";
        ok = false;
    }
    stop_host (host);
    return ok;
}

bool concurrent_actor_handle_lookup (const nlohmann::json &lease)
{
    hold.reset ({});
    const auto nodes = nlohmann::json::array ({{{"meshName", "handle-lookup"},
                                                {"actorLimit", 0},
                                                {"spotLimit", 0},
                                                {"activationConcurrency", 128},
                                                {"actorFactory", true},
                                                {"instanceSpotFactory", false}}});
    host_t host;
    configure_host (host, lease, nodes, "2036-handle-lookup");
    auto &builder = host.app.advanced ().zlink ();
    for (const auto &registration : fw::detail::mesh_node_runtime_t::registrations (builder))
        registration->core_context = std::make_shared<zlink::context_t> ();
    auto mesh = fw::detail::mesh_node_runtime_t::from (builder, "handle-lookup");
    // from() constructs a runtime; start this instance instead of the application host.
    mesh->start ().result ().value ();
    const fw::node_rid_t node ("2036-handle-lookup-handle-lookup");
    const fw::actor_ref_t missing (fw::actor_id_t ("missing-actor"), 1, "handle-lookup", node);
    std::barrier start (2);
    bool created = false;
    bool rejected_missing = false;
    std::atomic<bool> creation_finished{false};
    // Visit the inserted tree node without publishing its memory to the reader.
    // A relaxed flag orders the test phases, while the registry must supply the
    // happens-before relation. The missing lookup submits no join operation.
    std::thread lookup ([&] {
        start.arrive_and_wait ();
        while (!creation_finished.load (std::memory_order_relaxed))
            std::this_thread::yield ();
        fw::runtime::host::pending_operation_t operation;
        const auto submitted = mesh
                                 ->submit_application_actor_entry_spot_join (
                                   missing, node, zlink::message_t{},
                                   std::chrono::steady_clock::now () + operation_timeout, operation,
                                   [] (fw::result_t<fw::detail::actor_join_reply_t>) {})
                                 .result ()
                                 .value ();
        rejected_missing =
          !submitted && submitted.error_kind () == fw::framework_error_kind_t::not_found;
    });
    std::thread creation ([&] {
        start.arrive_and_wait ();
        try {
            const auto actor =
              mesh->create_actor ("placement-actor", "created-actor", {}, operation_timeout);
            created = actor.ref ().actor_id () == fw::actor_id_t ("created-actor");
        }
        catch (const std::exception &error) {
            std::cerr << "[2036] Actor creation failed: " << error.what () << '\n';
        }
        creation_finished.store (true, std::memory_order_relaxed);
    });
    lookup.join ();
    creation.join ();
    mesh->stop ();
    std::cout << "[2036] concurrent Actor handle lookup: created=" << created
              << " missing rejected=" << rejected_missing << '\n';
    return created && rejected_missing;
}

bool actor_creation_releases_completion_workers (const nlohmann::json &lease)
{
    hold.reset ({});
    fw::completion_owner_t completion_owner;
    const auto workers = fw::detail::completion_dispatcher_worker_count ();
    const auto nodes = nlohmann::json::array ({{{"meshName", "completion-progress"},
                                                {"actorLimit", 0},
                                                {"spotLimit", 0},
                                                {"activationConcurrency", workers},
                                                {"actorFactory", true},
                                                {"instanceSpotFactory", false}}});
    host_t host;
    configure_host (host, lease, nodes, "2610-completion-progress");
    auto &builder = host.app.advanced ().zlink ();
    for (const auto &registration : fw::detail::mesh_node_runtime_t::registrations (builder))
        registration->core_context = std::make_shared<zlink::context_t> ();
    auto mesh = fw::detail::mesh_node_runtime_t::from (builder, "completion-progress");
    mesh->start ().result ().value ();
    auto *native = &mesh->native_node ();
    auto &lane =
      fw::runtime::stateful::stateful_object_runtime_test_access_t::lane (native->objects ());
    std::promise<void> first_entered, first_release, commits_release;
    std::promise<std::size_t> commits_entered;
    auto first_ready = first_entered.get_future ();
    auto first_held = first_release.get_future ().share ();
    auto commits_ready = commits_entered.get_future ();
    auto commits_held = commits_release.get_future ().share ();
    if (!lane.try_post ([&] {
            first_entered.set_value ();
            first_held.wait ();
        })) {
        std::cerr << "[2610] Object lane rejected reservation hold\n";
        mesh->stop ();
        return false;
    }
    first_ready.wait ();
    std::vector<fw::task_t<fw::actor_ref_t>> pending;
    std::mutex pending_mutex;
    std::latch registered (workers);
    for (std::size_t index = 0; index < workers; ++index) {
        fw::detail::dispatch_completion (
          [&, index] {
              auto creating = mesh->create_application_actor_async (
                "placement-actor", "2610-actor-" + std::to_string (index), 1, 1);
              std::lock_guard lock (pending_mutex);
              pending.push_back (std::move (creating));
              registered.count_down ();
          },
          false);
    }
    const auto wait_pending = [&] {
        const auto deadline = std::chrono::steady_clock::now () + operation_timeout;
        while (fw::runtime::state_lane_test_access_t::largest_pending_group (lane) < workers) {
            if (std::chrono::steady_clock::now () >= deadline)
                return false;
            std::this_thread::yield ();
        }
        return true;
    };
    const auto reservations_pending = wait_pending ();
    // FIFO puts this hold after every reservation and before its Ready commit.
    if (!lane.try_post ([&] {
            commits_entered.set_value (
              fw::runtime::stateful::stateful_object_runtime_test_access_t::
                reserved_actor_count_on_lane (native->objects ()));
            commits_held.wait ();
        })) {
        std::cerr << "[2610] Object lane rejected Ready commit hold\n";
        first_release.set_value ();
        mesh->stop ();
        return false;
    }
    first_release.set_value ();
    const auto reserved_actors = commits_ready.get ();
    const auto commits_pending = wait_pending ();
    std::cout << "[2610] completion workers=" << workers
              << " reservations pending=" << reservations_pending
              << " reserved Actors=" << reserved_actors
              << " Ready commits pending=" << commits_pending << std::endl;
    commits_release.set_value ();
    // This barrier itself needs the completion pool, so starvation is observable
    // before any public operation timeout can hide the missing Ready publication.
    std::promise<void> dispatcher_progress;
    auto progress = dispatcher_progress.get_future ();
    fw::detail::dispatch_completion ([&] { dispatcher_progress.set_value (); }, false);
    progress.wait ();
    registered.wait ();
    bool ok = reservations_pending && commits_pending && reserved_actors == workers;
    {
        std::lock_guard lock (pending_mutex);
        ok = ok && pending.size () == workers;
        for (const auto &creating : pending) {
            const auto created = creating.result ();
            ok = ok && created && created.value ().actor_id ().value ().starts_with ("2610-actor-");
        }
    }
    mesh->stop ();
    std::cout << "[2610] Actor creation leaves completion workers available=" << ok << '\n';
    return ok;
}

bool concurrent_actor_creation (const nlohmann::json &lease)
{
    constexpr int actor_count = 64;
    hold.reset ({});
    actor_factory_calls = 0;
    const auto nodes = nlohmann::json::array ({{{"meshName", "conflict-recheck"},
                                                {"actorLimit", actor_count},
                                                {"spotLimit", 0},
                                                {"activationConcurrency", 128},
                                                {"actorFactory", true},
                                                {"instanceSpotFactory", false}}});
    host_t host;
    const auto store = std::make_shared<conflict_counting_store_t> ();
    host.store = store;
    configure_host (host, lease, nodes, "1304-conflict-recheck");
    start_host (host);
    if (!wait_for_host_ready (host, operation_timeout)) {
        stop_host (host);
        return false;
    }
    auto services = host.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    if (!wait_for_route_status (
          routes, "conflict-recheck",
          [&] { return routes.snapshot ("conflict-recheck")->placement.is_available; },
          operation_timeout)) {
        stop_host (host);
        return false;
    }
    std::barrier start (actor_count);
    std::atomic<int> created_count{0};
    std::vector<std::thread> operations;
    for (int index = 0; index < actor_count; ++index) {
        operations.emplace_back ([&, index] {
            start.arrive_and_wait ();
            const auto created =
              actors
                .create (fw::actor_id_t ("1304-actor-" + std::to_string (index)), "placement-actor")
                .in_mesh ("conflict-recheck")
                .timeout (operation_timeout)
                .async ()
                .result ();
            if (created && std::holds_alternative<fw::actor_create_created_t> (created.value ()))
                ++created_count;
            else
                std::cerr << "[1304] actor=" << index << " error="
                          << (created.error () ? created.error ()->what () : "unexpected terminal")
                          << '\n';
        });
    }
    for (auto &operation : operations)
        operation.join ();
    std::cout << "[1304] concurrent Actor creation " << created_count << '/' << actor_count << '\n';
    std::cout << "[1304] Store conflicts=" << store->conflicts
              << " factory calls=" << actor_factory_calls << '\n';
    stop_host (host);
    return created_count == actor_count && actor_factory_calls == actor_count;
}

bool actor_reservation_deadline (const nlohmann::json &lease)
{
    hold.reset ({});
    actor_factory_calls = 0;
    const auto nodes = nlohmann::json::array ({{{"meshName", "reservation-deadline"},
                                                {"actorLimit", 1},
                                                {"spotLimit", 0},
                                                {"activationConcurrency", 4},
                                                {"actorFactory", true},
                                                {"instanceSpotFactory", false}}});
    host_t host;
    auto store = std::make_shared<reservation_response_gate_store_t> ();
    host.store = store;
    configure_host (host, lease, nodes, "6065-reservation-deadline");
    start_host (host);
    if (!wait_for_host_ready (host, operation_timeout)) {
        stop_host (host);
        return false;
    }
    auto services = host.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    auto &reader = services.get_required<fw::runtime::live_location_reader_t> ();
    if (!wait_for_route_status (
          routes, "reservation-deadline",
          [&] { return routes.snapshot ("reservation-deadline")->placement.is_available; },
          operation_timeout)) {
        stop_host (host);
        return false;
    }

    auto gate_entered = store->entered.get_future ();
    const auto registrations =
      fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ());
    const auto native =
      fw::detail::spot_node_runtime_t (registrations.front ()->spot_state).native_node ();
    if (!native) {
        stop_host (host);
        return false;
    }
    auto &transport = native->transport ();
    using transport_test_access_t = fw::runtime::mesh::raw_mesh_node_owner_test_access_t;
    const auto submissions_before = transport_test_access_t::next_reply_route_id (transport);
    store->hold_next.store (true, std::memory_order_release);
    auto call = actors.create (fw::actor_id_t (deadline_actor_id), "placement-actor")
                  .in_mesh ("reservation-deadline")
                  .timeout (std::chrono::milliseconds (250))
                  .async ();
    const bool reservation_held =
      gate_entered.wait_for (operation_timeout) == std::future_status::ready;
    const auto caller = call.result_for (std::chrono::seconds (2));
    const bool caller_timed_out =
      caller && !*caller && caller->error_kind () == fw::framework_error_kind_t::deadline_exceeded;
    const auto writes_before_release = store->authority_writes.load (std::memory_order_acquire);
    store->release.complete (fw::result_t<void>::success ());

    const auto authority_key = fw::runtime::actor_authority_key (deadline_actor_id);
    const auto abort_deadline = std::chrono::steady_clock::now () + operation_timeout;
    bool authority_missing = false;
    while (std::chrono::steady_clock::now () < abort_deadline) {
        const auto authority =
          reader.read_authority (authority_key).result_for (std::chrono::milliseconds (100));
        if (authority && *authority
            && std::holds_alternative<fw::authority_missing_t> (authority->value ())) {
            authority_missing = true;
            break;
        }
        std::this_thread::yield ();
    }
    const bool factory_not_started = actor_factory_calls.load () == 0;
    const auto abort_writes =
      store->authority_writes.load (std::memory_order_acquire) - writes_before_release;
    const auto remote_submissions =
      transport_test_access_t::next_reply_route_id (transport) - submissions_before;
    stop_host (host);
    const bool ok = reservation_held && caller_timed_out && authority_missing && factory_not_started
                    && remote_submissions == 0 && abort_writes == 1;
    std::cout << "[6065] reservation held=" << reservation_held
              << " caller deadline=" << caller_timed_out
              << " authority missing=" << authority_missing
              << " remote submissions=" << remote_submissions
              << " factory calls=" << actor_factory_calls << " abort writes=" << abort_writes
              << '\n';
    return ok;
}

// The Store observer rejects responses delivered after the deadline. Delay
// delivery to the create coordinator after the observer accepts the winner.
class reservation_handoff_gate_t
{
    using clock_t = std::chrono::steady_clock;
    using deadline_t = fw::detail::deadline_scheduler_test_access_t::pending_deadline_t;

    struct state_t
    {
        fw::test::locked_value_t<std::shared_ptr<const deadline_t>> observer_deadline;
        std::atomic<bool> held_before_deadline{false};

        void pause ()
        {
            auto deadline = observer_deadline.load ();
            if (!deadline || !deadline->state->cancelled.load ()
                || !observer_deadline.replace_if (deadline, {}))
                return;
            held_before_deadline = clock_t::now () < deadline->at;
            std::this_thread::sleep_until (deadline->at);
        }
    };

    static inline fw::test::locked_value_t<std::shared_ptr<state_t>> active;
    static inline const fw::detail::runtime_execution_hooks_t hooks{
      [] {
          fw::detail::completion_dispatcher_borrow_t dispatcher;
          fw::detail::capture_host_continuation_scheduler (true, &dispatcher);
          return dispatcher;
      },
      [] (fw::detail::completion_dispatcher_borrow_t *dispatcher) {
          auto schedule = fw::detail::capture_host_continuation_scheduler (false, dispatcher);
          auto state = active.load ();
          if (!schedule || !state
              || fw::detail::application_job_context_t::current () != state.get ())
              return schedule;
          return fw::detail::task_scheduler_t{
            [schedule = std::move (schedule),
             state = std::move (state)] (std::function<void ()> &&work) {
                state->pause ();
                schedule (std::move (work));
            }};
      },
      [] { return fw::detail::capture_host_continuation_scheduler (true, nullptr); },
      &fw::detail::check_blocking_submit_context};

  public:
    reservation_handoff_gate_t ()
    {
        active.store (state);
        fw::detail::set_runtime_execution_hooks (&hooks);
    }

    ~reservation_handoff_gate_t ()
    {
        fw::runtime::install_host_context_hooks ();
        active.store (nullptr);
    }

    fw::task_t<fw::actor_create_result_t> submit (fw::actor_create_call_t &call)
    {
        const fw::detail::ambient_context_scope_t scope ({}, state.get ());
        return call.async ();
    }

    void arm (deadline_t deadline)
    {
        state->observer_deadline.store (std::make_shared<const deadline_t> (std::move (deadline)));
    }

    bool held_before_deadline () const { return state->held_before_deadline.load (); }

  private:
    const std::shared_ptr<state_t> state = std::make_shared<state_t> ();
};

bool remote_actor_creation_deadline (const nlohmann::json &lease, bool hold_handoff)
{
    using namespace std::chrono_literals;
    constexpr auto mesh_name = "remote-reservation-deadline";
    const auto nodes = nlohmann::json::array ({{{"meshName", mesh_name},
                                                {"endpoint", "tcp://127.0.0.1:0"},
                                                {"actorLimit", 1},
                                                {"spotLimit", 0},
                                                {"activationConcurrency", 4},
                                                {"actorFactory", true},
                                                {"instanceSpotFactory", false}}});
    auto source_nodes = nodes;
    source_nodes[0]["client"] = true;
    source_nodes[0]["actorFactory"] = false;
    host_t source;
    host_t target;
    auto store = std::make_shared<reservation_response_gate_store_t> ();
    source.store = target.store = store;
    configure_host (target, lease, nodes, "6065-target");
    configure_host (source, lease, source_nodes, "6065-source");
    const auto stop = [] (host_t *host) { stop_host (*host); };
    const std::unique_ptr<host_t, decltype (stop)> target_stop (&target, stop);
    const std::unique_ptr<host_t, decltype (stop)> source_stop (&source, stop);
    hold.reset ({});
    start_host (target);
    start_host (source);
    if (!wait_for_host_ready (target, operation_timeout)
        || !wait_for_host_ready (source, operation_timeout)) {
        std::cerr << "[6065] source or target host did not become ready\n";
        return false;
    }
    auto *source_host = fw::detail::app_test_access_t::mesh_host (source.app);
    auto *target_host = fw::detail::app_test_access_t::mesh_host (target.app);
    if (!source_host || !target_host) {
        std::cerr << "[6065] Mesh host services were not registered\n";
        return false;
    }
    const auto source_node = source_host->nodes ().front ();
    const auto target_node = target_host->nodes ().front ();
    const auto target_status = target_node->native_node ().status ();
    auto services = source.app.advanced ().services ().build_provider ();
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    if (!wait_for_route_status (
          routes, mesh_name,
          [&] {
              return source_node
                ->admitted_peer_epoch (target_status.routing_id (),
                                       target_status.lifecycle_generation ())
                .has_value ();
          },
          operation_timeout)) {
        std::cerr << "[6065] target did not become RouteMesh-admitted\n";
        return false;
    }
    const auto requests = std::make_shared<std::atomic<unsigned>> (0);
    fw::runtime::host::public_host_runtime_test_access_t::count_actor_create_requests (
      target_node->native_node (), requests);

    auto &locations = services.get_required<fw::location_repository_t> ();
    const auto descriptors = locations.list_mesh_nodes (mesh_name).result ().value ();
    const auto descriptor = std::ranges::find (descriptors.items, target_status.routing_id (),
                                               &fw::mesh_node_descriptor_t::rid);
    if (descriptor == descriptors.items.end ()) {
        std::cerr << "[6065] target descriptor was not published\n";
        return false;
    }
    constexpr auto caller_timeout = 150ms;
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto call = actors.create (fw::actor_id_t (deadline_actor_id), "placement-actor");
    call.in_mesh (mesh_name).timeout (caller_timeout);
    std::optional<reservation_handoff_gate_t> handoff_gate;
    if (hold_handoff)
        handoff_gate.emplace ();
    std::future<void> abort_started;
    std::future<void> abort_finished;
    if (hold_handoff) {
        store->hold_next_abort = true;
        abort_started = store->abort_entered.get_future ();
        abort_finished = store->abort_completed.get_future ();
    }
    auto entered = store->entered.get_future ();
    store->hold_next = true;
    const auto scheduled_before = fw::detail::deadline_scheduler_t::instance ().scheduled_count ();
    const auto submitted_at = std::chrono::steady_clock::now ();
    auto pending = hold_handoff ? handoff_gate->submit (call) : call.async ();
    const bool reservation_held = entered.wait_for (operation_timeout) == std::future_status::ready;
    const auto earliest_deadline = submitted_at + caller_timeout;
    const auto latest_deadline = std::chrono::steady_clock::now () + caller_timeout;
    if (reservation_held && hold_handoff) {
        // The in-memory Store completes all other calls immediately. Wait
        // until the observer registers the deadline for the pending write, then
        // let the deadline pass before releasing so the target aborts while the
        // caller's abort remains held.
        while (std::chrono::steady_clock::now () < earliest_deadline) {
            if (auto deadline = fw::detail::deadline_scheduler_test_access_t::find_pending (
                  earliest_deadline, latest_deadline, scheduled_before)) {
                handoff_gate->arm (std::move (*deadline));
                break;
            }
            std::this_thread::yield ();
        }
        std::this_thread::sleep_until (latest_deadline);
    } else if (reservation_held) {
        std::this_thread::sleep_until (latest_deadline);
    }
    store->release.complete (fw::result_t<void>::success ());
    if (hold_handoff && abort_started.wait_for (operation_timeout) != std::future_status::ready) {
        std::cerr << "[6065] delayed abort was not submitted\n";
        return false;
    }
    // The abort stays held until the caller returns, so the caller cannot have waited for it.
    const auto expired = pending.result_for (operation_timeout);
    const auto returned_after = std::chrono::steady_clock::now () - submitted_at;
    if (hold_handoff)
        store->abort_release.complete (fw::result_t<void>::success ());
    const bool abort_completed =
      !hold_handoff || abort_finished.wait_for (operation_timeout) == std::future_status::ready;
    std::this_thread::sleep_for (500ms);
    const bool handoff_held = handoff_gate && handoff_gate->held_before_deadline ();
    const bool deadline_exceeded =
      expired && !*expired
      && expired->error_kind () == fw::framework_error_kind_t::deadline_exceeded;
    const auto expired_requests = requests->load ();
    const auto aborts = store->authority_deletes.load ();
    std::cout << "[6065] " << (hold_handoff ? "remote handoff" : "late remote reservation")
              << ": reservation_held=" << reservation_held << " handoff_held=" << handoff_held
              << " deadline_exceeded=" << deadline_exceeded << " returned_ms="
              << std::chrono::duration_cast<std::chrono::milliseconds> (returned_after).count ()
              << " target_requests=" << expired_requests << " aborts=" << aborts;
    if (expired && expired->error ())
        std::cout << " error=" << expired->error ()->what ();
    std::cout << '\n';

    // Target-owned creation (§7) holds the reservation on the target rather than resuming a
    // source-owned Store response handoff, so verify that the caller returns at its deadline
    // while the target's abort write remains held (handoff_held is source-coordinator only).
    if (!reservation_held || !deadline_exceeded || (hold_handoff && returned_after >= 500ms)
        || !abort_completed || expired_requests != 1 || aborts != 1)
        return false;
    const auto retry = actors.create (fw::actor_id_t (deadline_actor_id), "placement-actor")
                         .in_mesh (mesh_name)
                         .timeout (operation_timeout)
                         .async ()
                         .result_for (operation_timeout);
    const auto *created =
      retry && *retry ? std::get_if<fw::actor_create_created_t> (&retry->value ()) : nullptr;
    const bool created_on_target =
      created && created->actor.node_rid ().value () == descriptor->rid.to_string ();
    const auto retry_requests = requests->load () - expired_requests;
    std::cout << "[6065] same-key create with no delay: created_on_target=" << created_on_target
              << " target_requests=" << retry_requests
              << " aborts=" << store->authority_deletes.load () << '\n';
    if (retry && !*retry)
        std::cerr << "[6065] same-key create error: " << retry->error ()->what () << '\n';
    return created_on_target && retry_requests == 1 && store->authority_deletes == 1;
}

bool remote_actor_creation_deadline (const nlohmann::json &lease)
{
    const bool late_reservation = remote_actor_creation_deadline (lease, false);
    const bool late_handoff = remote_actor_creation_deadline (lease, true);
    return late_reservation && late_handoff;
}

} // namespace

int main (int argc, char **argv)
{
    std::ifstream input (
      zlink::framework::test::runtime_fixture ("conformance/route-mesh-placement-v1.json"));
    if (!input) {
        std::cerr << "RouteMesh placement conformance fixture could not be opened\n";
        return 1;
    }
    const auto fixture = nlohmann::json::parse (input);
    if (fixture.at ("fixture") != "zlink.framework.route-mesh-placement"
        || fixture.at ("version") != 1)
        return 1;
    if (argc == 2 && std::string_view (argv[1]) == "--1304-concurrent")
        return concurrent_actor_creation (fixture.at ("ownerLease")) ? 0 : 1;
    if (argc == 2 && std::string_view (argv[1]) == "--2036-handle-lookup")
        return concurrent_actor_handle_lookup (fixture.at ("ownerLease")) ? 0 : 1;
    if (argc == 2 && std::string_view (argv[1]) == "--2610-completion-progress")
        return actor_creation_releases_completion_workers (fixture.at ("ownerLease")) ? 0 : 1;
    if (argc == 2 && std::string_view (argv[1]) == "--6065-reservation-deadline")
        return actor_reservation_deadline (fixture.at ("ownerLease")) ? 0 : 1;
    if (argc == 2 && std::string_view (argv[1]) == "--6065-remote-handoff")
        return remote_actor_creation_deadline (fixture.at ("ownerLease")) ? 0 : 1;
    if (argc == 2 && std::string_view (argv[1]) == "--discovery")
        return discovery_transitions (fixture.at ("discoveryTransitions")) ? 0 : 1;
    int index = 0;
    int failures = 0;
    int scenarios = 0;
    for (const auto &scenario : fixture.at ("scenarios")) {
        ++scenarios;
        failures += run_scenario (fixture.at ("ownerLease"), scenario, index++) ? 0 : 1;
    }
    std::cout << "[placement] " << scenarios - failures << "/" << scenarios
              << " scenarios passed\n";
    if (!first_publication_placement ())
        ++failures;
    if (!discovery_transitions (fixture.at ("discoveryTransitions")))
        ++failures;
    if (!zero_weight_at_startup (fixture.at ("ownerLease")))
        ++failures;
    if (!actor_creation_releases_completion_workers (fixture.at ("ownerLease")))
        ++failures;
    if (!concurrent_actor_creation (fixture.at ("ownerLease")))
        ++failures;
    if (!concurrent_actor_handle_lookup (fixture.at ("ownerLease")))
        ++failures;
    if (!actor_reservation_deadline (fixture.at ("ownerLease")))
        ++failures;
    if (!remote_actor_creation_deadline (fixture.at ("ownerLease")))
        ++failures;
    return failures == 0 ? 0 : 1;
}

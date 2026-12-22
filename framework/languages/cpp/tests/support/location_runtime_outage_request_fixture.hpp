/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "location_runtime_test_access.hpp"
#include "spot_host_relocation_fixture.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace zlink::framework::test::outage_requests
{
struct probe_t
{
    static constexpr const char *packet_name = "outage-probe";
    int value{};
};
struct probed_t
{
    int value{};
};
}

template <> struct zlink::json::dto_traits<zlink::framework::test::outage_requests::probe_t>
{
    static constexpr auto fields = std::tuple{
      zlink::json::field ("value", &zlink::framework::test::outage_requests::probe_t::value)};
};
template <> struct zlink::json::dto_traits<zlink::framework::test::outage_requests::probed_t>
{
    static constexpr auto fields = std::tuple{
      zlink::json::field ("value", &zlink::framework::test::outage_requests::probed_t::value)};
};

namespace zlink::framework::test::outage_requests
{
using namespace std::chrono_literals;
using lease_access = runtime::location_runtime_test_access_t;
using spot_host_relocation::host_t;
using spot_host_relocation::observe;
using spot_host_relocation::wait_budget;

constexpr auto mesh_name = "outage-requests";
constexpr auto actor_type = "player";
constexpr auto room_type = "room";
constexpr auto instance_type = "quest";

inline std::string authority_store_key (std::string_view kind, std::string_view id)
{
    std::string key ("authority");
    key += '\0';
    key += kind;
    key += '\0';
    key += id;
    return key;
}

// Each host reads the shared records through its own access, so a fault reaches one host only.
class host_store_t final : public location_store_t
{
  public:
    explicit host_store_t (std::shared_ptr<runtime::in_memory_location_store_t> records) :
        _records (std::move (records))
    {
    }

    task_t<store_read_result_t> read (store_key_t key) override
    {
        if (failing)
            return fault<store_read_result_t> ();
        bool last = false;
        {
            std::lock_guard lock (_mutex);
            if (!_held.erase (key.value))
                return _records->read (std::move (key));
            last = _held.empty ();
        }
        auto released = runtime::continue_task<store_read_result_t> (
          _release.task (), [records = _records, key] { return records->read (key); });
        if (last)
            _entered.complete (result_t<void>::success ());
        return released;
    }
    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        if (failing)
            return fault<store_write_result_t> ();
        {
            std::lock_guard lock (_mutex);
            if (!_failing_write.empty () && writes (request, _failing_write)) {
                _failing_write.clear ();
                _write_entered.complete (result_t<void>::success ());
                return runtime::continue_task<store_write_result_t> (
                  _fail_write.task (), [this] { return fault<store_write_result_t> (); });
            }
        }
        if (renews_lease (request) && _hold_renewal.exchange (false)) {
            auto released = runtime::continue_task<store_write_result_t> (
              _release_renewal.task (), [records = _records, request = std::move (request)] {
                  return records->write (request);
              });
            _renewal_entered.complete (result_t<void>::success ());
            return released;
        }
        return _records->write (std::move (request));
    }
    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return failing ? fault<store_scan_result_t> () : _records->scan (std::move (request));
    }

    // The next read of each key waits for release().
    void hold (std::set<std::string> keys)
    {
        std::lock_guard lock (_mutex);
        _held = std::move (keys);
    }
    bool wait_held () { return bool (_entered.task ().result_for (wait_budget)); }
    void release () { _release.complete (result_t<void>::success ()); }

    // The next write of the key waits for fail_write () and then fails.
    void hold_failing_write (std::string key)
    {
        std::lock_guard lock (_mutex);
        _failing_write = std::move (key);
    }
    bool wait_failing_write () { return bool (_write_entered.task ().result_for (wait_budget)); }
    void fail_write () { _fail_write.complete (result_t<void>::success ()); }

    // Parks the host's next lease renewal, so only the case renews from here on.
    bool park_renewal ()
    {
        _hold_renewal = true;
        return bool (_renewal_entered.task ().result_for (wait_budget));
    }
    void release_renewal () { _release_renewal.complete (result_t<void>::success ()); }

    std::atomic_bool failing = false;
    std::atomic_uint faults = 0;

  private:
    static bool writes (const store_write_request_t &request, const std::string &key)
    {
        return std::ranges::any_of (request.mutations, [&] (const auto &mutation) {
            const auto *put = std::get_if<store_put_t> (&mutation);
            return put && put->key.value == key;
        });
    }
    static bool renews_lease (const store_write_request_t &request)
    {
        return std::ranges::any_of (request.mutations, [] (const auto &mutation) {
            const auto *put = std::get_if<store_put_t> (&mutation);
            return put && put->key.value.starts_with ("owner-lease");
        });
    }

    template <typename T> task_t<T> fault ()
    {
        ++faults;
        return task_t<T> (
          result_t<T>::failure (framework_error_kind_t::unavailable, "injected Store fault"));
    }

    std::shared_ptr<runtime::in_memory_location_store_t> _records;
    std::mutex _mutex;
    std::set<std::string> _held;
    std::string _failing_write;
    task_completion_source_t<void> _write_entered;
    task_completion_source_t<void> _fail_write;
    task_completion_source_t<void> _entered;
    task_completion_source_t<void> _release;
    std::atomic_bool _hold_renewal = false;
    task_completion_source_t<void> _renewal_entered;
    task_completion_source_t<void> _release_renewal;
};

class member_t final : public actor_t
{
  public:
    member_t (actor_context_t context, std::atomic_uint &released) :
        _context (std::move (context)), _released (released)
    {
    }
    ~member_t () override { ++_released; }
    actor_context_t &context () noexcept override { return _context; }
    const actor_context_t &context () const noexcept override { return _context; }

  private:
    actor_context_t _context;
    std::atomic_uint &_released;
};

class member_factory_t final : public actor_factory_t<member_t>
{
  public:
    explicit member_factory_t (std::atomic_uint &released) : _released (released) {}
    task_t<std::shared_ptr<member_t>> create (actor_context_t context, std::stop_token) override
    {
        co_return std::make_shared<member_t> (std::move (context), _released);
    }

  private:
    std::atomic_uint &_released;
};

// Holds one Entry Spot handler inside its turn.
struct handler_gate_t
{
    std::atomic_bool armed = false;
    task_completion_source_t<void> entered;
    task_completion_source_t<void> release;
};

class entry_t final : public entry_spot_t<member_t>
{
  public:
    entry_t (entry_spot_context_t context,
             std::atomic_uint &calls,
             std::shared_ptr<handler_gate_t> gate) :
        _context (std::move (context)), _calls (calls), _gate (std::move (gate))
    {
    }
    entry_spot_context_t &context () noexcept override { return _context; }
    const entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override { _context.handlers ().add_actor_request<&entry_t::probe> (); }
    task_t<probed_t> probe (member_t &, message_context_t &, const probe_t &request)
    {
        ++_calls;
        const probed_t reply{request.value};
        if (_gate->armed.exchange (false)) {
            _gate->entered.complete (result_t<void>::success ());
            co_await _gate->release.task ();
        }
        co_return reply;
    }
    task_t<actor_create_response_t> on_create_actor (member_t &, const message_t &) override
    {
        co_return actor_create_response_t::accept ();
    }
    task_t<void> on_actor_joined (member_t &) override { co_return; }
    task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    entry_spot_context_t _context;
    std::atomic_uint &_calls;
    std::shared_ptr<handler_gate_t> _gate;
};

class room_t final : public spot_t<member_t>
{
  public:
    room_t (spot_context_t context, std::atomic_uint &calls) :
        _context (std::move (context)), _calls (calls)
    {
    }
    spot_context_t &context () noexcept override { return _context; }
    const spot_context_t &context () const noexcept override { return _context; }
    void configure () override { _context.handlers ().add_handler<&room_t::probe> (); }
    probed_t probe (message_context_t &, const probe_t &request)
    {
        ++_calls;
        return {request.value};
    }
    task_t<spot_create_response_t> on_create (const message_t &) override
    {
        co_return spot_create_response_t::accept ();
    }
    task_t<void> on_initialize () override { co_return; }
    task_t<spot_actor_join_result_t> on_actor_join (std::string_view, const message_t &) override
    {
        co_return spot_actor_join_result_t::accept ();
    }
    task_t<void> on_actor_joined (member_t &) override { co_return; }
    task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    spot_context_t _context;
    std::atomic_uint &_calls;
};

class instance_t final : public instance_spot_t
{
  public:
    instance_t (instance_spot_context_t context, std::atomic_uint &calls) :
        _context (std::move (context)), _calls (calls)
    {
    }
    instance_spot_context_t &context () noexcept override { return _context; }
    const instance_spot_context_t &context () const noexcept override { return _context; }
    void configure () override { _context.handlers ().add_handler<&instance_t::probe> (); }
    probed_t probe (message_context_t &, const probe_t &request)
    {
        ++_calls;
        return {request.value};
    }

  private:
    instance_spot_context_t _context;
    std::atomic_uint &_calls;
};

// One host owns the objects; requests come from that host and from a client host over the mesh.
class LocationOutageRequests : public ::testing::Test
{
  protected:
    using strings_t = std::vector<std::string>;

    auto configure (host_t &host,
                    const char *rid,
                    const std::shared_ptr<host_store_t> &store,
                    object_role_t role)
    {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().store_outage_retention = retention;
        options.configure_locations ().owner_lease_ttl = 1h;
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_renew_timeout = 10min;
        options.configure_locations ().owner_lease_fencing_margin = 1ms;
        options.add_location_store (store);
        options.add_relocation_store (relocations);
        auto node = options.add_route_mesh (mesh_name);
        node.set_object_role (role)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0");
        return node;
    }

    void SetUp () override
    {
        configure (owner, "outage-owner", owner_store, object_role_t::server)
          .add_entry_spot<entry_t> ([this] (entry_spot_context_t context) {
              return std::make_shared<entry_t> (std::move (context), calls, entry_gate);
          })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (released),
            [] (auto &factory) { factory.recreate_on_relocation (); })
          .add_spot_factory<room_t> (
            room_type,
            [this] (spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), calls);
            },
            [] (auto &factory) { factory.recreate_on_relocation (); })
          .add_instance_spot_factory<instance_t> (
            instance_type,
            [this] (instance_spot_context_t context) {
                return std::make_shared<instance_t> (std::move (context), calls);
            },
            [] (auto &factory) { factory.recreate_on_relocation (); });
        ASSERT_TRUE (owner.start ("outage-requests"));
        configure (caller, "outage-caller", caller_store, object_role_t::client);
        ASSERT_TRUE (caller.start ("outage-requests"));
        for (auto *host : {&owner, &caller})
            ASSERT_TRUE (observe ([&] {
                auto services = host->app.advanced ().services ().build_provider ();
                return services.get_required<route_mesh_runtime_t> ()
                         .snapshot (mesh_name)
                         ->ready_peer_count
                       == 1;
            }));
        auto services = owner.app.advanced ().services ().build_provider ();
        location = &services.get_required<runtime::location_runtime_t> ();
        ASSERT_TRUE (owner_store->park_renewal ());
    }

    void TearDown () override
    {
        owner_store->failing = false;
        caller_store->failing = false;
        owner_store->release ();
        owner_store->fail_write ();
        owner_store->release_renewal ();
        entry_gate->release.complete (result_t<void>::success ());
    }

    template <typename T> static std::string outcome (const result_t<T> &result)
    {
        if (result)
            return "accepted";
        switch (result.error_kind ()) {
            case framework_error_kind_t::shutting_down:
                return "ShuttingDown";
            case framework_error_kind_t::unavailable:
                return "Unavailable";
            case framework_error_kind_t::not_found:
                return "NotFound";
            case framework_error_kind_t::internal_failure:
                return "InternalFailure";
            case framework_error_kind_t::deadline_exceeded:
                return "DeadlineExceeded";
            default:
                return "kind " + std::to_string (static_cast<int> (result.error_kind ()));
        }
    }

    void create_actor (const char *id)
    {
        auto services = owner.app.advanced ().services ().build_provider ();
        ASSERT_EQ ("accepted", outcome (services.get_required<actor_manager_t> ()
                                          .get_or_create (actor_id_t (id), actor_type)
                                          .async ()
                                          .result ()));
    }
    void create_spot (const char *id)
    {
        auto services = owner.app.advanced ().services ().build_provider ();
        ASSERT_EQ ("accepted", outcome (services.get_required<spot_manager_t> ()
                                          .get_or_create (spot_id_t (id), room_type)
                                          .async ()
                                          .result ()));
    }

    std::string actor (host_t &host, const char *id)
    {
        auto services = host.app.advanced ().services ().build_provider ();
        return outcome (services.get_required<actor_client_t> ()
                          .request (actor_id_t (id), probe_t{1})
                          .timeout (wait_budget)
                          .async<probed_t> ()
                          .result ());
    }
    std::string spot (host_t &host, const char *id)
    {
        auto services = host.app.advanced ().services ().build_provider ();
        return outcome (host.app.advanced ()
                          .zlink ()
                          .route_client (services.get_required<serializer_registry_t> ())
                          .request_to_spot (spot_id_t (id), probe_t{1})
                          .timeout (wait_budget)
                          .async<probed_t> ()
                          .result ());
    }
    std::string instance (host_t &host, const char *id)
    {
        auto services = host.app.advanced ().services ().build_provider ();
        return outcome (host.app.advanced ()
                          .zlink ()
                          .route_client (services.get_required<serializer_registry_t> ())
                          .request_to_spot (spot_id_t (id), probe_t{1})
                          .instance_spot (instance_type)
                          .timeout (wait_budget)
                          .async<probed_t> ()
                          .result ());
    }

    // Actor, Spot and Instance Spot requests from the client host, then from the owner host.
    strings_t request_all ()
    {
        strings_t results;
        for (auto *host : {&caller, &owner}) {
            results.push_back (actor (*host, "alice"));
            results.push_back (spot (*host, "lobby"));
            results.push_back (instance (*host, "quest-1"));
        }
        return results;
    }

    runtime::serial_execution_queue_t::execution_status_t spot_status (const char *id)
    {
        const auto registration =
          detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ()).at (0);
        return detail::spot_node_runtime_t (registration->spot_state)
          .spot_execution_queue (id)
          .result ()
          .value ()
          ->execution_status ();
    }

    using actor_state_t = runtime::actor_authority_state_t;
    // What the Store says about the Actor, without the owner host's faults and holds.
    std::optional<actor_state_t> actor_state (const char *id)
    {
        runtime::provider_location_repository_t repository (*records);
        const auto read =
          repository.read_authority (runtime::actor_authority_key (id)).result ().value ();
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        if (!snapshot)
            return std::nullopt;
        return runtime::decode_direct_actor_authority_payload (snapshot->payload).value ().state;
    }

    void renew () { lease_access::heartbeat (*location, std::chrono::steady_clock::now ()); }

    bool retention = false;
    std::atomic_uint calls = 0;
    std::atomic_uint released = 0;
    std::shared_ptr<handler_gate_t> entry_gate = std::make_shared<handler_gate_t> ();
    std::shared_ptr<runtime::in_memory_location_store_t> records =
      std::make_shared<runtime::in_memory_location_store_t> ();
    std::shared_ptr<runtime::in_memory_relocation_store_t> relocations =
      std::make_shared<runtime::in_memory_relocation_store_t> ();
    std::shared_ptr<host_store_t> owner_store = std::make_shared<host_store_t> (records);
    std::shared_ptr<host_store_t> caller_store = std::make_shared<host_store_t> (records);
    runtime::location_runtime_t *location = nullptr;
    host_t owner;
    host_t caller;
};

class LocationOutageRetention : public LocationOutageRequests
{
  protected:
    LocationOutageRetention () { retention = true; }
};

class LocationOutageRetentionRequests : public LocationOutageRequests,
                                        public ::testing::WithParamInterface<bool>
{
  protected:
    LocationOutageRetentionRequests () { retention = GetParam (); }
};
} // namespace zlink::framework::test::outage_requests

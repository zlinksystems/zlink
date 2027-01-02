/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/location_runtime_outage_fixture.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/spot_authority_fixture.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/stateful_object_runtime_test_access.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/host/app_test_access.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include "../support/telemetry_observation.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
namespace rt = fw::runtime;

constexpr auto creation_mesh = "creation-outage";
constexpr auto created_actor = "created-actor";
constexpr auto created_room = "created-room";
constexpr auto created_quest = "created-quest";
constexpr auto quest_type = "quest";
// Longer than any wait of a test: a creation that ends on its deadline is a failure.
constexpr auto creation_timeout = wait_budget * 4;

// One application callback of each creation passes here, and the first one can be held.
struct creation_gate_t
{
    fw::task_t<void> enter ()
    {
        std::function<void ()> observed;
        {
            std::lock_guard lock (mutex);
            observed = std::exchange (on_enter, {});
        }
        if (observed)
            observed ();
        if (!hold_next.exchange (false))
            return fw::task_t<void> (fw::result_t<void>::success ());
        entered.complete (fw::result_t<void>::success ());
        return released.task ();
    }

    void release () { released.complete (fw::result_t<void>::success ()); }

    std::mutex mutex;
    std::function<void ()> on_enter;
    std::atomic<bool> hold_factory{false};
    std::atomic<bool> hold_next{false};
    std::atomic<int> instances{0};
    fw::task_completion_source_t<void> entered;
    fw::task_completion_source_t<void> released;
    fw::task_completion_source_t<void> closing;
    fw::task_completion_source_t<void> retired;
    fw::task_completion_source_t<void> first_join;
    fw::task_completion_source_t<void> second_join;
    std::array<fw::task_completion_source_t<int>, 4> direct;
    std::atomic<bool> hold_close{false};
    std::atomic<int> closes{0};
    std::atomic<bool> hold_member_probe{false};
    fw::task_completion_source_t<void> member_probe_entered;
    fw::task_completion_source_t<void> member_probe_released;
    fw::task_completion_source_t<void> member_probe_exited;
    std::atomic<bool> hold_spot_probe{false};
    fw::task_completion_source_t<void> spot_probe_entered;
    fw::task_completion_source_t<void> spot_probe_released;
    fw::task_completion_source_t<void> spot_probe_exited;
    std::atomic<bool> enable_spot_timer{false};
    std::atomic<bool> hold_spot_timer{false};
    fw::task_completion_source_t<void> spot_timer_entered;
    fw::task_completion_source_t<void> spot_timer_released;
    fw::task_completion_source_t<void> spot_timer_exited;
    std::weak_ptr<void> first_member;
    std::weak_ptr<fw::detail::spot_node_builder_state_t> node;
};

class member_t final : public fw::actor_t
{
  public:
    member_t (fw::actor_context_t context, int number) :
        instance (number), _context (std::move (context))
    {
    }
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }
    const int instance;

  private:
    fw::actor_context_t _context;
};

class member_factory_t final : public fw::actor_factory_t<member_t>
{
  public:
    explicit member_factory_t (std::shared_ptr<creation_gate_t> gate) : _gate (std::move (gate)) {}
    fw::task_t<std::shared_ptr<member_t>> create (fw::actor_context_t context,
                                                  std::stop_token) override
    {
        auto actor = std::make_shared<member_t> (std::move (context), ++_gate->instances);
        if (actor->instance == 2)
            _gate->first_member = actor;
        co_return actor;
    }

  private:
    std::shared_ptr<creation_gate_t> _gate;
};

class lobby_t final : public fw::entry_spot_t<member_t>
{
  public:
    lobby_t (fw::entry_spot_context_t context, std::shared_ptr<creation_gate_t> gate) :
        _context (std::move (context)), _gate (std::move (gate))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_request<&lobby_t::probe> ();
        _context.handlers ().add_actor_send<&lobby_t::move> ();
        _context.handlers ().add_actor_send<&lobby_t::acknowledge> ();
    }
    void acknowledge (member_t &actor, fw::message_context_t &, const ready_t &request)
    {
        _gate->direct.at (request.value).complete (fw::result_t<int>::success (actor.instance));
    }
    void move (member_t &actor, fw::message_context_t &, const move_t &request)
    {
        actor.context ().join_spot (fw::spot_id_t (request.target)).defer ();
    }
    probe_t probe (member_t &member, fw::message_context_t &, const probe_t &)
    {
        return {member.instance};
    }
    fw::task_t<fw::actor_create_response_t> on_create_actor (member_t &,
                                                             const fw::message_t &) override
    {
        co_await _gate->enter ();
        co_return fw::actor_create_response_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
    std::shared_ptr<creation_gate_t> _gate;
};

class chamber_t;

struct chamber_timer_handler_t
{
    fw::task_t<void> handle (chamber_t &spot, const fw::timer_tick_t &);
};

class chamber_t final : public fw::spot_t<member_t>
{
  public:
    chamber_t (fw::spot_context_t context, std::shared_ptr<creation_gate_t> gate) :
        _context (std::move (context)), _gate (std::move (gate)), _instance (++_gate->instances)
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    const std::shared_ptr<creation_gate_t> &gate () const noexcept { return _gate; }
    void configure () override
    {
        _context.handlers ().add_handler<&chamber_t::probe> ();
        _context.handlers ().add_actor_request<&chamber_t::member_probe> ();
        if (_gate->enable_spot_timer.load ())
            (void) _context.add_timer<chamber_timer_handler_t> ("spot-tick",
                                                                std::chrono::milliseconds (10));
    }
    probe_t member_probe (member_t &actor, fw::message_context_t &, const probe_t &)
    {
        if (_gate->hold_member_probe.exchange (false)) {
            _gate->member_probe_entered.complete (fw::result_t<void>::success ());
            (void) _gate->member_probe_released.task ().result ();
            _gate->member_probe_exited.complete (fw::result_t<void>::success ());
        }
        return {actor.instance};
    }
    fw::task_t<void> on_closing (const fw::spot_closing_context_t &, std::stop_token) override
    {
        ++_gate->closes;
        _gate->closing.complete (fw::result_t<void>::success ());
        if (_gate->hold_close.exchange (false)) {
            co_await _gate->released.task ();
        }
        co_return;
    }
    ~chamber_t () override
    {
        if (_instance == 1)
            _gate->retired.complete (fw::result_t<void>::success ());
    }
    probe_t probe (const probe_t &)
    {
        if (_gate->hold_spot_probe.exchange (false)) {
            _gate->spot_probe_entered.complete (fw::result_t<void>::success ());
            (void) _gate->spot_probe_released.task ().result ();
            _gate->spot_probe_exited.complete (fw::result_t<void>::success ());
        }
        return {_instance};
    }
    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        co_await _gate->enter ();
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override
    {
        auto &joined = _instance == 1 ? _gate->first_join : _gate->second_join;
        joined.complete (fw::result_t<void>::success ());
        co_return;
    }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<creation_gate_t> _gate;
    const int _instance;
};

inline fw::task_t<void> chamber_timer_handler_t::handle (chamber_t &spot, const fw::timer_tick_t &)
{
    auto gate = spot.gate ();
    if (gate->hold_spot_timer.exchange (false)) {
        gate->spot_timer_entered.complete (fw::result_t<void>::success ());
        (void) gate->spot_timer_released.task ().result ();
        gate->spot_timer_exited.complete (fw::result_t<void>::success ());
    }
    co_return;
}

class quest_t final : public fw::instance_spot_t
{
  public:
    quest_t (fw::instance_spot_context_t context, std::shared_ptr<creation_gate_t> gate) :
        _context (std::move (context)), _gate (std::move (gate)), _instance (++_gate->instances)
    {
    }
    fw::instance_spot_context_t &context () noexcept override { return _context; }
    const fw::instance_spot_context_t &context () const noexcept override { return _context; }
    void configure () override { _context.handlers ().add_handler<&quest_t::probe> (); }
    probe_t probe (const probe_t &) { return {_instance}; }
    fw::task_t<void> on_initialize () override { co_await _gate->enter (); }

  private:
    fw::instance_spot_context_t _context;
    std::shared_ptr<creation_gate_t> _gate;
    const int _instance;
};

// Applies the armed authority write and holds back its reply.
class reply_holding_store_t final : public fw::location_store_t
{
  public:
    // The remote caller can share the same Store without passing through the owner's probe.
    std::shared_ptr<fw::location_store_t> backing () const { return _inner; }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        bool block = false;
        {
            std::lock_guard lock (_mutex);
            if (key.value == _key)
                ++reads;
            block = key.value == _key && std::exchange (hold_read, false);
        }
        if (block) {
            reading.complete (fw::result_t<void>::success ());
            co_await resume_read.task ();
        }
        co_return co_await _inner->read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        for (const auto &mutation : request.mutations)
            if (const auto *put = std::get_if<fw::store_put_t> (&mutation);
                put && put->key.value.starts_with ("creation-terminal"))
                ++terminals;
        bool hold = false;
        {
            std::lock_guard lock (_mutex);
            const bool authority =
              !_key.empty () && std::ranges::any_of (request.mutations, [&] (const auto &mutation) {
                  const auto *put = std::get_if<fw::store_put_t> (&mutation);
                  return put && put->key.value == _key;
              });
            if (authority) {
                ++_puts;
                hold = std::exchange (_hold_next, false);
            }
        }
        if (_hold_removal && std::ranges::any_of (request.mutations, [&] (const auto &mutation) {
                const auto *erase = std::get_if<fw::store_delete_t> (&mutation);
                return erase && erase->key.value == _key;
            }))
            hold = _hold_removal.exchange (false);
        const auto written = co_await _inner->write (std::move (request));
        if (hold) {
            applied.complete (fw::result_t<void>::success ());
            co_await reply.task ();
        }
        co_return written;
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return _inner->scan (std::move (request));
    }

    void watch (const fw::authority_key_t &key, bool hold_next)
    {
        const auto decoded = rt::authority_key_codec_detail::decode_authority_key (key.value);
        if (!decoded)
            throw std::invalid_argument ("invalid authority key");
        const char *kind =
          decoded->kind == rt::authority_key_codec_detail::actor_kind ? "actor" : "spot";
        std::lock_guard lock (_mutex);
        _key = std::string ("authority") + '\0' + kind + '\0' + decoded->object_id;
        _hold_next = hold_next;
        _puts = 0;
        reads = 0;
    }

    void pause_read (const fw::authority_key_t &key)
    {
        watch (key, false);
        std::lock_guard lock (_mutex);
        hold_read = true;
    }
    fw::task_completion_source_t<void> reading;
    fw::task_completion_source_t<void> resume_read;
    void hold_removal () { _hold_removal = true; }
    int puts ()
    {
        std::lock_guard lock (_mutex);
        return _puts;
    }

    std::atomic_int reads{0};
    std::atomic_int terminals{0};
    fw::task_completion_source_t<void> applied;
    fw::task_completion_source_t<void> reply;

  private:
    bool hold_read = false;
    std::atomic_bool _hold_removal{false};
    const std::shared_ptr<fw::location_store_t> _inner =
      std::make_shared<rt::in_memory_location_store_t> ();
    std::mutex _mutex;
    std::string _key;
    bool _hold_next = false;
    int _puts = 0;
};

enum class object_t
{
    actor,
    user_spot,
    instance_spot
};

struct creation_case_param_t
{
    object_t object;
    bool remote;
};

void PrintTo (const creation_case_param_t &param, std::ostream *os)
{
    *os << (param.object == object_t::actor       ? "Actor"
            : param.object == object_t::user_spot ? "UserSpot"
                                                  : "InstanceSpot")
        << (param.remote ? "Remote" : "Local");
}

struct creation_outcome_t
{
    bool succeeded = false;
    bool created = false;
    fw::framework_error_kind_t error{};
    std::string message;
};

class LocationOutageDuringCreation : public testing::TestWithParam<creation_case_param_t>
{
  protected:
    using drops_t = fw::test::telemetry_observations_t<fw::message_dispatch_error_event_t>;
    std::shared_ptr<drops_t> drops = std::make_shared<drops_t> ();
    std::shared_ptr<creation_gate_t> gate = std::make_shared<creation_gate_t> ();
    std::shared_ptr<reply_holding_store_t> store = std::make_shared<reply_holding_store_t> ();
    rt::provider_location_repository_t repository{*store};
    std::shared_ptr<fw::location_store_t> client_store = store;
    host_t owner, client;
    std::optional<fw::service_provider_t> owner_services, client_services;

    // A host cannot stop before its application callbacks end.
    void TearDown () override
    {
        gate->release ();
        store->reply.complete (fw::result_t<void>::success ());
    }

    void start (host_t &host,
                const std::string &rid,
                bool creates_objects,
                bool resolve_from_store = false)
    {
        host.app.logging ().use_file (rid + "-creation.flow");
        auto &options = host.app.add_zlink_framework ();
        if (creates_objects) {
            options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
            fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
              options.configure_dispatch (), [drops = drops] (const auto &event) {
                  if (event.surface == fw::dispatch_error_surface_t::instance_spot
                      && event.action == fw::dispatch_error_action_t::drop)
                      drops->record (event);
              });
        }
        auto &locations = options.configure_locations ();
        if (resolve_from_store)
            locations.route_cache_max_age = std::chrono::milliseconds::zero ();
        // No scheduled renewal may run beside the renewals that the test drives.
        locations.owner_lease_renew_interval = std::chrono::hours (1);
        locations.owner_lease_ttl =
          locations.owner_lease_renew_interval * 2 + locations.owner_lease_renew_timeout;
        locations.owner_isolation_timeout = locations.owner_lease_ttl
                                            + locations.owner_lease_renew_interval
                                            + std::chrono::seconds (30);
        const auto required_margin = std::chrono::milliseconds (
          (locations.owner_isolation_timeout->count () + 2'000'000 + 1998) / 1999);
        locations.owner_lease_fencing_margin =
          std::max (short_owner_lease_fencing_margin, required_margin);
        options.add_location_store (creates_objects ? store : client_store);
        auto mesh = options.add_route_mesh (creation_mesh);
        mesh
          .set_object_role (creates_objects ? fw::object_role_t::server : fw::object_role_t::client)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0");
        if (creates_objects) {
            if (!room_only)
                mesh.add_entry_spot<lobby_t> ([gate = gate] (fw::entry_spot_context_t context) {
                    return std::make_shared<lobby_t> (std::move (context), gate);
                });
            mesh.add_spot_factory<chamber_t> (
              room_type,
              [gate = gate] (fw::spot_context_t context) {
                  gate->node = fw::detail::spot_context_access_t::state (context)->node;
                  auto room = std::make_shared<chamber_t> (std::move (context), gate);
                  if (gate->hold_factory.exchange (false))
                      (void) gate->enter ().result ();
                  return room;
              },
              [] (auto &factory) { factory.disable_relocation (); });
            if (!room_only) {
                mesh.add_instance_spot_factory<quest_t> (
                  quest_type,
                  [gate = gate] (fw::instance_spot_context_t context) {
                      return std::make_shared<quest_t> (std::move (context), gate);
                  },
                  [] (auto &factory) { factory.disable_relocation (); });
                mesh.add_actor_factory<member_t, member_factory_t> (
                  actor_type, std::make_shared<member_factory_t> (gate),
                  [] (auto &factory) { factory.recreate_on_relocation (); });
            }
        }
        host.start ();
        ASSERT_TRUE (ready_with_manual_lease_renewal (host));
    }

    bool room_only = false;
    void start_hosts (bool remote, bool resolve_from_store = false)
    {
        ASSERT_NO_FATAL_FAILURE (start (owner, first_rid, true, resolve_from_store));
        owner_services.emplace (owner.app.advanced ().services ().build_provider ());
        if (!remote)
            return;
        ASSERT_NO_FATAL_FAILURE (start (client, second_rid, false));
        client_services.emplace (client.app.advanced ().services ().build_provider ());
        auto &routes = client_services->get_required<fw::route_mesh_runtime_t> ();
        const auto deadline = std::chrono::steady_clock::now () + wait_budget;
        const auto peer_ready = [&] {
            return routes.snapshot (creation_mesh)->ready_peer_count >= 1;
        };
        while (!peer_ready () && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();
        ASSERT_TRUE (peer_ready ());
    }

    fw::service_provider_t &caller ()
    {
        return client_services ? *client_services : *owner_services;
    }
    rt::location_runtime_t &runtime ()
    {
        return owner_services->get_required<rt::location_runtime_t> ();
    }

    static fw::authority_key_t key_of (object_t object)
    {
        switch (object) {
            case object_t::actor:
                return rt::actor_authority_key (created_actor);
            case object_t::user_spot:
                return rt::spot_authority_key (created_room);
            default:
                return rt::spot_authority_key (created_quest);
        }
    }

    template <typename T> static creation_outcome_t failure (const fw::result_t<T> &result)
    {
        return {false, false, result.error_kind (),
                result.error () ? result.error ()->what () : ""};
    }

    static fw::result_t<probe_t> ask_quest (fw::service_provider_t &services)
    {
        return services.get_required<fw::route_client_t> ()
          .request_to_spot (fw::spot_id_t (created_quest), probe_t{})
          .instance_spot (quest_type)
          .in_mesh (creation_mesh)
          .timeout (creation_timeout)
          .async<probe_t> ()
          .result ();
    }

    // The request that activates an Instance Spot is its creation.
    static creation_outcome_t create (fw::service_provider_t &services,
                                      object_t object,
                                      std::chrono::milliseconds timeout = creation_timeout)
    {
        if (object == object_t::actor) {
            const auto result = services.get_required<fw::actor_manager_t> ()
                                  .get_or_create (fw::actor_id_t (created_actor), actor_type)
                                  .timeout (timeout)
                                  .async ()
                                  .result ();
            if (!result)
                return failure (result);
            return {
              true, std::holds_alternative<fw::actor_create_created_t> (result.value ()), {}, {}};
        }
        if (object == object_t::user_spot) {
            const auto result = services.get_required<fw::spot_manager_t> ()
                                  .get_or_create (fw::spot_id_t (created_room), room_type)
                                  .timeout (timeout)
                                  .async ()
                                  .result ();
            if (!result)
                return failure (result);
            return {true, result.value ().state == fw::spot_create_state_t::created, {}, {}};
        }
        const auto result = ask_quest (services);
        if (!result)
            return failure (result);
        return {true, true, {}, {}};
    }

    // The number of the instance that answers.
    static fw::result_t<probe_t> ask (fw::service_provider_t &services, object_t object)
    {
        if (object == object_t::actor)
            return services.get_required<fw::actor_client_t> ()
              .request (fw::actor_id_t (created_actor), probe_t{})
              .timeout (wait_budget)
              .async<probe_t> ()
              .result ();
        if (object == object_t::user_spot)
            return services.get_required<fw::route_client_t> ()
              .request_to_spot (fw::spot_id_t (created_room), probe_t{})
              .timeout (wait_budget)
              .async<probe_t> ()
              .result ();
        return ask_quest (services);
    }

    std::optional<fw::authority_snapshot_t> read (const fw::authority_key_t &key)
    {
        const auto row = repository.read_authority (key).result ().value ();
        const auto *snapshot = std::get_if<fw::authority_snapshot_t> (&row);
        return snapshot ? std::optional (*snapshot) : std::nullopt;
    }

    void renew () { rt::lease_access::heartbeat (runtime (), std::chrono::steady_clock::now ()); }

    // The next renewal finds no lease, discards the objects and claims a new lease.
    void lose_lease ()
    {
        const auto lost = runtime ().current_owner_token ();
        ASSERT_TRUE (lost);
        ASSERT_TRUE (repository.release_owner_lease (*lost).result ());
        renew ();
        rt::lease_access::wait_heartbeat_publish (runtime ());
        const auto claimed = runtime ().current_owner_token ();
        ASSERT_TRUE (claimed);
        ASSERT_NE (lost->lease_generation, claimed->lease_generation);
        ASSERT_TRUE (runtime ().owner_lease_usable ());
    }

    // Each turn of the loop is one renewal, which repeats an unfinished cleanup.
    bool renew_until_removed (const fw::authority_key_t &key)
    {
        const auto deadline = std::chrono::steady_clock::now () + wait_budget;
        while (read (key)) {
            if (std::chrono::steady_clock::now () >= deadline)
                return false;
            renew ();
            std::this_thread::yield ();
        }
        return true;
    }

    // Only an object created after the discard answers under the same ID.
    void expect_new_object (object_t object)
    {
        // Reclaiming the lease precedes publication of the new execution right.
        // Start the independent creation only once the owner admits work again.
        const auto deadline = std::chrono::steady_clock::now () + wait_budget;
        while (rt::lease_access::decide (runtime ()).state != rt::execution_right_t::state_t::open
               && std::chrono::steady_clock::now () < deadline) {
            renew ();
            std::this_thread::yield ();
        }
        ASSERT_EQ (rt::execution_right_t::state_t::open,
                   rt::lease_access::decide (runtime ()).state);
        const auto before = gate->instances.load ();
        const auto again = create (caller (), object);
        ASSERT_TRUE (again.succeeded) << again.message;
        EXPECT_TRUE (again.created);
        const auto reply = ask (caller (), object);
        ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
        EXPECT_EQ (before + 1, reply.value ().value);
    }
};

class LocalPlacementOwner : public LocationOutageDuringCreation
{
  protected:
    void verify_relocation_membership (bool to_entry);

    void hold_materializer (rt::host::public_host_runtime_t &native,
                            fw::framework_error_kind_t expected)
    {
        using access = rt::host::public_host_runtime_test_access_t;
        auto original = access::exchange_materializer (native, {});

        delay->hold_next = true;
        access::exchange_materializer (
          native,
          [original, delay = delay, observed = observed,
           expected] (const rt::host::user_spot_target_t &target,
                      const rt::stateful::object_ref_t &object, const std::string &type,
                      const std::vector<std::byte> &payload, const std::string &content_type)
            -> fw::task_t<rt::host::user_spot_materialize_result_t> {
              co_await delay->enter ();
              try {
                  co_return co_await original (target, object, type, payload, content_type);
              }
              catch (const fw::framework_exception_t &error) {
                  EXPECT_EQ (expected, error.kind ()) << error.what ();
                  observed->complete (fw::result_t<void>::success ());
                  throw;
              }
          });
    }

    std::shared_ptr<creation_gate_t> delay = std::make_shared<creation_gate_t> ();
    std::shared_ptr<fw::task_completion_source_t<void>> observed =
      std::make_shared<fw::task_completion_source_t<void>> ();
};

TEST_F (LocalPlacementOwner, LocationSectionSeven)
{
    // An Entry Spot is closed on the same lane, before MeshNode releases its native host.
    room_only = true;
    ASSERT_NO_FATAL_FAILURE (start_hosts (true));
    auto *host = fw::detail::app_test_access_t::mesh_host (owner.app);
    ASSERT_NE (host, nullptr);
    const auto target = host->nodes ().front ();
    const auto native = target->native_node ().shared_from_this ();
    const auto key = key_of (object_t::user_spot);
    hold_materializer (*native, fw::framework_error_kind_t::shutting_down);
    store->watch (key, false);
    auto pending = std::async (
      std::launch::async, [this] { return create (caller (), object_t::user_spot, wait_budget); });
    const auto entered = delay->entered.task ().result_for (wait_budget);
    EXPECT_TRUE (entered && *entered);
    owner.app.request_stop ();
    owner.thread.join ();
    EXPECT_FALSE (target->pin_creation_node ());
    delay->release ();
    const auto finished = observed->task ().result_for (wait_budget);
    EXPECT_TRUE (finished && *finished);

    const auto outcome = pending.get ();
    EXPECT_FALSE (outcome.succeeded);
    // The target disconnected before the deadline and no stored result was found (§7).
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, outcome.error) << outcome.message;
    EXPECT_EQ (0, gate->instances.load ());
    EXPECT_FALSE (read (key));
    EXPECT_EQ (0, store->terminals.load ());
    EXPECT_TRUE (rt::stateful::stateful_object_runtime_test_access_t::wait_until_object_removed (
      native->objects (), rt::stateful::object_kind_t::user_spot, created_room, wait_budget));
    EXPECT_FALSE (
      native->objects ().find (rt::stateful::object_kind_t::user_spot, created_room, std::nullopt));
}

TEST_F (LocalPlacementOwner, LocationSectionFivePointOne)
{
    room_only = true;
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    auto *host = fw::detail::app_test_access_t::mesh_host (owner.app);
    ASSERT_NE (host, nullptr);
    const auto target = host->nodes ().front ();
    const auto native = target->native_node ().shared_from_this ();
    const auto key = key_of (object_t::user_spot);
    hold_materializer (*native, fw::framework_error_kind_t::unavailable);
    store->watch (key, false);
    auto pending = std::async (std::launch::async, [this] {
        return create (caller (), object_t::user_spot, creation_timeout);
    });
    const auto entered = delay->entered.task ().result_for (wait_budget);
    struct release_t
    {
        std::shared_ptr<creation_gate_t> delay;
        ~release_t () { delay->release (); }
    } release{delay};
    ASSERT_TRUE (entered && *entered);
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    ASSERT_TRUE (renew_until_removed (key));
    const auto next = create (caller (), object_t::user_spot);
    ASSERT_TRUE (next.succeeded && next.created) << next.message;
    const auto node = gate->node.lock ();
    ASSERT_TRUE (node);
    auto binding = [&] {
        std::shared_ptr<rt::host::spot_handle_t> handle;
        node->lane.run_sync ([&] {
            const auto found = node->native_spots_by_id.find (created_room);
            if (found != node->native_spots_by_id.end ())
                handle = found->second;
        });
        return handle;
    };
    const auto before = binding ();
    ASSERT_TRUE (before);
    const auto generation = before->status ().generation;
    delay->release ();
    const auto finished = observed->task ().result_for (wait_budget);
    EXPECT_TRUE (finished && *finished);
    const auto outcome = pending.get ();
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, outcome.error) << outcome.message;
    const auto after = binding ();
    ASSERT_EQ (before, after);
    EXPECT_EQ (generation, after->status ().generation);
    const auto current = read (key);
    ASSERT_TRUE (current);
    EXPECT_EQ (generation, current->object_generation);
    EXPECT_EQ (fw::placement_allocation_state_t::active, current->allocation.state);
    const auto reply = ask (caller (), object_t::user_spot);
    ASSERT_TRUE (reply);
    EXPECT_EQ (1, reply.value ().value);
}

TEST_F (LocalPlacementOwner, UsesTheOwnerLeaseHeldByThisHost)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    rt::live_location_reader_t discovery (repository);
    const auto previous = discovery.poll_mesh_sources (creation_mesh).result ().value ();
    ASSERT_EQ (1u, previous->size ());
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    const auto owner_token = runtime ().current_owner_token ();
    ASSERT_TRUE (owner_token);
    ASSERT_NE (previous->front ().descriptor.lease_generation, owner_token->lease_generation);
    auto *host = fw::detail::app_test_access_t::mesh_host (owner.app);
    ASSERT_NE (host, nullptr);
    bool refresh_available = true;
    const auto candidates = rt::mesh_node_host_service_detail::placement_candidates (
                              discovery, creation_mesh, fw::placement_object_kind_t::actor,
                              actor_type, host->nodes ().front ()->pin_creation_node (),
                              owner_token, std::chrono::steady_clock::now () + wait_budget,
                              [] (const auto &) { return false; }, refresh_available)
                              .result ()
                              .value ();
    ASSERT_EQ (1u, candidates.size ());
    EXPECT_EQ (owner_token->owner_id, candidates.front ().owner_id);
    EXPECT_EQ (owner_token->lease_generation, candidates.front ().lease_generation);
}

TEST_F (LocalPlacementOwner, UserSpotCreationFollowsLocationRuntimeSectionFive)
{
    constexpr auto object = object_t::user_spot;
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    gate->hold_next = true;
    auto pending =
      std::async (std::launch::async, [this] { return create (caller (), object_t::user_spot); });
    struct release_gate_t
    {
        creation_gate_t &gate;
        bool held = true;
        ~release_gate_t ()
        {
            if (held)
                gate.release ();
        }
    } release_gate{*gate};
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    const auto key = key_of (object);
    ASSERT_TRUE (read (key));
    fw::task_completion_source_t<void> dispatch;
    rt::lease_access::before_discard (runtime (), dispatch.task ());
    struct unblock_t
    {
        fw::task_completion_source_t<void> &dispatch;
        ~unblock_t () { dispatch.complete (fw::result_t<void>::success ()); }
    } unblock{dispatch};
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget));
    const auto outcome = pending.get ();
    ASSERT_FALSE (outcome.succeeded);
    ASSERT_EQ (fw::framework_error_kind_t::unavailable, outcome.error) << outcome.message;
    ASSERT_TRUE (renew_until_removed (key));
    ASSERT_EQ (0, gate->closes.load ());
    ASSERT_NO_FATAL_FAILURE (expect_new_object (object));
    release_gate.held = false;
    gate->release ();
    renew ();
    const auto reply = ask (caller (), object);
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
    EXPECT_EQ (2, reply.value ().value);
}

TEST_F (LocalPlacementOwner, HostShutdownFollowsLocationRuntimeSectionFive)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    const auto room = create (caller (), object_t::user_spot);
    ASSERT_TRUE (room.succeeded && room.created);
    const auto node = gate->node.lock ();
    ASSERT_TRUE (node);
    auto accepted = std::make_shared<fw::task_completion_source_t<void>> ();
    auto release = std::make_shared<fw::task_completion_source_t<void>> ();
    auto cleanup = runtime ().discarded_authority_cleanup ();
    node->lane.run_sync ([&] {
        node->discarded_authority_cleanup = [cleanup = std::move (cleanup), release, accepted] (
                                              fw::authority_key_t key,
                                              fw::authority_snapshot_t fence,
                                              fw::task_t<void> settled) -> fw::task_t<void> {
            accepted->complete (fw::result_t<void>::success ());
            co_await release->task ();
            co_await cleanup (std::move (key), std::move (fence), std::move (settled));
        };
    });
    struct unblock_t
    {
        fw::task_completion_source_t<void> &start;
        ~unblock_t () { start.complete (fw::result_t<void>::success ()); }
    } unblock{*release};
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    const auto requested = accepted->task ().result_for (wait_budget);
    ASSERT_TRUE (requested && *requested);
    auto &locations = runtime ();
    (void) locations.cleanup_owner ();
    release->complete (fw::result_t<void>::success ());
    auto stopped = std::async (std::launch::async, [&locations] { locations.stop (); });
    ASSERT_EQ (std::future_status::ready, stopped.wait_for (wait_budget));
    stopped.get ();
    const auto closed = gate->closing.task ().result_for (wait_budget);
    ASSERT_TRUE (closed && *closed);
    EXPECT_EQ (1, gate->closes.load ());
}

TEST_F (LocalPlacementOwner, ActorDirectMessagesFollowRoutingSectionTwoSix)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (true));
    const auto id = fw::actor_id_t (created_actor);
    auto &manager = owner_services->get_required<fw::actor_manager_t> ();
    const auto make = [&] {
        return manager.get_or_create (id, actor_type).timeout (creation_timeout).async ().result ();
    };
    const auto send = [&] (fw::service_provider_t &source, int index, int instance) {
        const auto result = source.get_required<fw::actor_client_t> ()
                              .send (id, ready_t{index})
                              .async ()
                              .result_for (wait_budget);
        ASSERT_TRUE (result && *result);
        const auto handled = gate->direct[index].task ().result_for (wait_budget);
        ASSERT_TRUE (handled && *handled);
        EXPECT_EQ (instance, handled->value ());
    };
    const auto request = [&] (fw::service_provider_t &source, int instance) {
        const auto response = ask (source, object_t::actor);
        ASSERT_TRUE (response) << (response.error () ? response.error ()->what () : "");
        EXPECT_EQ (instance, response.value ().value);
    };
    const auto original = make ();
    ASSERT_TRUE (original
                 && std::holds_alternative<fw::actor_create_created_t> (original.value ()));
    const auto id_key = key_of (object_t::actor);
    const auto prior = read (id_key);
    ASSERT_TRUE (prior);
    ASSERT_NO_FATAL_FAILURE (send (*owner_services, 0, 1));
    ASSERT_NO_FATAL_FAILURE (send (*client_services, 1, 1));
    const auto destroyed =
      manager.destroy (std::get<fw::actor_create_created_t> (original.value ()).actor)
        .result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    const auto replacement = make ();
    ASSERT_TRUE (replacement
                 && std::holds_alternative<fw::actor_create_created_t> (replacement.value ()));
    const auto current = read (id_key);
    ASSERT_TRUE (current);
    ASSERT_EQ (prior->owner.owner_id, current->owner.owner_id);
    ASSERT_EQ (prior->owner.lease_generation, current->owner.lease_generation);
    ASSERT_GT (current->object_generation, prior->object_generation);
    ASSERT_GT (current->authority_owner_generation, prior->authority_owner_generation);
    ASSERT_NO_FATAL_FAILURE (send (*client_services, 2, 2));
    ASSERT_NO_FATAL_FAILURE (request (*client_services, 2));
    const auto submitted = owner_services->get_required<fw::actor_client_t> ()
                             .send (id, ready_t{3})
                             .async ()
                             .result_for (wait_budget);
    ASSERT_TRUE (submitted && *submitted);
    const auto handled = gate->direct[3].task ().result_for (wait_budget);
    EXPECT_TRUE (handled && *handled);
    if (handled && *handled)
        EXPECT_EQ (2, handled->value ());
    ASSERT_NO_FATAL_FAILURE (request (*owner_services, 2));
}

TEST_F (LocalPlacementOwner, EntryMembershipFollowsLocationRuntimeSectionFive)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    const auto actor = create (caller (), object_t::actor);
    ASSERT_TRUE (actor.succeeded && actor.created) << actor.message;
    const auto key = key_of (object_t::actor);
    const auto prior = read (key);
    ASSERT_TRUE (prior);
    fw::task_completion_source_t<void> dispatch;
    rt::lease_access::before_discard (runtime (), dispatch.task ());
    struct unblock_t
    {
        fw::task_completion_source_t<void> &dispatch;
        bool held = true;
        ~unblock_t ()
        {
            if (held)
                dispatch.complete (fw::result_t<void>::success ());
        }
    } unblock{dispatch};
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    const auto token = runtime ().current_owner_token ();
    ASSERT_TRUE (token);
    const auto removed = repository.cleanup_discarded (key, *prior, *token).result ();
    ASSERT_TRUE (removed && removed.value ());
    const auto room = create (caller (), object_t::user_spot);
    ASSERT_TRUE (room.succeeded && room.created) << room.message;
    const auto replacement = create (caller (), object_t::actor);
    ASSERT_TRUE (replacement.succeeded && replacement.created) << replacement.message;
    const auto sent = caller ()
                        .get_required<fw::actor_client_t> ()
                        .send (fw::actor_id_t (created_actor), move_t{created_room})
                        .async ()
                        .result_for (wait_budget);
    ASSERT_TRUE (sent && *sent);
    const auto joined = gate->second_join.task ().result_for (wait_budget);
    ASSERT_TRUE (joined && *joined);
    unblock.held = false;
    dispatch.complete (fw::result_t<void>::success ());
    renew ();
    const auto reply = ask (caller (), object_t::actor);
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
    EXPECT_EQ (3, reply.value ().value);
}

TEST_F (LocalPlacementOwner, RoomMembershipFollowsLocationRuntimeSectionFive)
{
    // The fixture releases the old lease before expiry, while its cached route is still valid.
    ASSERT_NO_FATAL_FAILURE (start_hosts (false, true));
    const auto populate = [this] (fw::task_completion_source_t<void> &joined) {
        const auto room = create (caller (), object_t::user_spot);
        ASSERT_TRUE (room.succeeded && room.created) << room.message;
        const auto actor = create (caller (), object_t::actor);
        ASSERT_TRUE (actor.succeeded && actor.created) << actor.message;
        const auto sent = caller ()
                            .get_required<fw::actor_client_t> ()
                            .send (fw::actor_id_t (created_actor), move_t{created_room})
                            .async ()
                            .result_for (wait_budget);
        ASSERT_TRUE (sent && *sent);
        const auto admitted = joined.task ().result_for (wait_budget);
        ASSERT_TRUE (admitted && *admitted);
    };
    ASSERT_NO_FATAL_FAILURE (populate (gate->first_join));
    const auto old = ask (caller (), object_t::actor);
    ASSERT_TRUE (old);
    EXPECT_EQ (2, old.value ().value);
    const auto room_key = key_of (object_t::user_spot);
    const auto actor_key = key_of (object_t::actor);
    const auto prior_room = read (room_key);
    const auto prior_actor = read (actor_key);
    ASSERT_TRUE (prior_room && prior_actor);
    gate->hold_close = true;
    struct release_t
    {
        creation_gate_t &gate;
        bool held = true;
        ~release_t ()
        {
            if (held)
                gate.release ();
        }
    } release{*gate};
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    const auto closing = gate->closing.task ().result_for (wait_budget);
    ASSERT_TRUE (closing && *closing);
    EXPECT_FALSE (gate->first_member.expired ());
    // Settle the old Store records first to exercise local admission while Close still runs.
    const auto owner_token = runtime ().current_owner_token ();
    ASSERT_TRUE (owner_token);
    const auto member_removed =
      repository.cleanup_discarded (actor_key, *prior_actor, *owner_token).result ();
    ASSERT_TRUE (member_removed && member_removed.value ());
    const auto room_removed =
      repository.cleanup_discarded (room_key, *prior_room, *owner_token).result ();
    ASSERT_TRUE (room_removed && room_removed.value ());
    ASSERT_NO_FATAL_FAILURE (populate (gate->second_join));
    EXPECT_FALSE (gate->first_member.expired ());
    const auto current_room = read (room_key);
    const auto current_actor = read (actor_key);
    ASSERT_TRUE (current_room && current_actor);
    ASSERT_GT (current_room->object_generation, prior_room->object_generation);
    ASSERT_GT (current_actor->object_generation, prior_actor->object_generation);
    release.held = false;
    gate->release ();
    const auto retired = gate->retired.task ().result_for (wait_budget);
    ASSERT_TRUE (retired && *retired);
    renew ();
    const auto room_row = read (room_key);
    const auto actor_row = read (actor_key);
    ASSERT_TRUE (room_row && actor_row);
    EXPECT_TRUE (current_room->same_incarnation (*room_row));
    EXPECT_TRUE (current_actor->same_incarnation (*actor_row));
    const auto room = ask (caller (), object_t::user_spot);
    ASSERT_TRUE (room);
    EXPECT_EQ (3, room.value ().value);
    const auto member = ask (caller (), object_t::actor);
    ASSERT_TRUE (member);
    EXPECT_EQ (4, member.value ().value);
}

TEST_F (LocalPlacementOwner, MembershipFollowsHostRelocationSectionFourteen)
{
    verify_relocation_membership (false);
}

TEST_F (LocalPlacementOwner, EntryFollowsHostRelocationSectionFourteen)
{
    verify_relocation_membership (true);
}

void LocalPlacementOwner::verify_relocation_membership (bool to_entry)
{
    using namespace rt::stateful;
    ASSERT_NO_FATAL_FAILURE (start_hosts (false, true));
    ASSERT_TRUE (create (caller (), object_t::user_spot).succeeded);
    ASSERT_TRUE (create (caller (), object_t::actor).succeeded);
    const auto key = key_of (object_t::actor);
    const auto original = read (key);
    ASSERT_TRUE (original);
    auto entry = rt::read_actor_authority_payload (original->payload, created_actor);
    auto &client = caller ().get_required<fw::actor_client_t> ();
    ASSERT_TRUE (
      client.send (fw::actor_id_t (created_actor), move_t{created_room}).async ().result ());
    const auto joined = gate->first_join.task ().result_for (wait_budget);
    ASSERT_TRUE (joined && *joined);
    ASSERT_TRUE (ask (caller (), object_t::actor));
    const auto node = gate->node.lock ();
    ASSERT_TRUE (node);
    auto native = node->native_node.lock ();
    ASSERT_TRUE (native);
    auto &objects = native->objects ();
    const auto previous =
      objects.find_async (object_kind_t::actor, created_actor).result ().value ();
    ASSERT_TRUE (previous);
    const auto held = read (key);
    ASSERT_TRUE (held);
    const fw::actor_id_t other ("host-relocation-member");
    const auto extra = caller ()
                         .get_required<fw::actor_manager_t> ()
                         .get_or_create (other, actor_type)
                         .timeout (creation_timeout)
                         .async ()
                         .result ();
    ASSERT_TRUE (extra && std::holds_alternative<fw::actor_create_created_t> (extra.value ()));
    ASSERT_TRUE (client.send (other, move_t{created_room}).async ().result ());
    const auto arrived =
      client.request (other, probe_t{}).timeout (wait_budget).async<probe_t> ().result ();
    ASSERT_TRUE (arrived);
    EXPECT_EQ (3, arrived.value ().value);
    const auto old_member =
      objects.find_async (object_kind_t::actor, std::string (other.value ())).result ().value ();
    ASSERT_TRUE (old_member);
    const auto sealed = objects.try_seal_relocation_aggregate ({*previous}).result ().value ();
    ASSERT_EQ (sealed.error, stateful_error_t::none);
    ASSERT_EQ (objects.begin_relocation_boundary (sealed.seal.token).first, stateful_error_t::none);
    ASSERT_EQ (objects.finalize_relocation_cutover (sealed.seal.token).result ().value (),
               stateful_error_t::none);
    auto &gateway = owner_services->get_required<fw::detail::actor_gateway_runtime_t> ();
    const auto departing = fw::detail::actor_ref_access_t::make (
      node->node_rid, actor_type, old_member->key, old_member->object_generation, creation_mesh);
    fw::serializer_registry_t serializers;
    ASSERT_TRUE (gateway.bind_session_route (
      departing, native, serializers, "member", zlink::routing_id_t::from (old_member->node_id),
      fw::stream_codec_t::message_pack, true, zlink::routing_id_t::from ("previous-session")));
    const auto departing_route = gateway.bound_session_route_async (departing).result ().value ();
    ASSERT_TRUE (departing_route);
    ASSERT_EQ (0u, departing_route->authority_owner_generation);
    if (!to_entry) {
        const auto isolated = std::make_shared<const std::set<std::string>> (
          std::set<std::string>{rt::actor_authority_key (old_member->key).value});
        ASSERT_TRUE (objects.isolate_location_execution (isolated).result ().value ().empty ());
        ASSERT_EQ (objects.find_async (old_member->kind, old_member->key).result ().value (),
                   old_member);
    }
    gate->hold_close = true;
    struct release_t
    {
        creation_gate_t &gate;
        bool held = true;
        ~release_t ()
        {
            if (held)
                gate.release ();
        }
    } release{*gate};
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    const auto closing = gate->closing.task ().result_for (wait_budget);
    ASSERT_TRUE (closing && *closing);
    ASSERT_FALSE (gate->first_member.expired ());
    auto target = *previous;
    const auto token = runtime ().current_owner_token ();
    ASSERT_TRUE (token);
    if (!to_entry) {
        constexpr auto destination = "host-relocation-target";
        const auto room = caller ()
                            .get_required<fw::spot_manager_t> ()
                            .get_or_create (fw::spot_id_t (destination), room_type)
                            .timeout (creation_timeout)
                            .async ()
                            .result ();
        ASSERT_TRUE (room);
        const auto placement_row = read (rt::spot_authority_key (destination));
        ASSERT_TRUE (placement_row);
        entry.current_spot_id = destination;
        entry.current_spot_kind = rt::actor_authority_spot_kind_t::user;
        entry.current_spot_generation = placement_row->object_generation;
    }
    auto placement = held->allocation.target;
    placement.owner = *token;
    entry.owner_id = token->owner_id;
    entry.owner_lease_generation = token->lease_generation;
    const auto changed =
      repository
        .compare_exchange_authority (
          key, held->store_version,
          fw::authority_retarget_t{rt::encode_actor_authority_payload (entry), placement})
        .result ()
        .value ();
    ASSERT_TRUE (std::holds_alternative<fw::authority_stored_t> (changed));
    target.authority_owner_generation =
      std::get<fw::authority_stored_t> (changed).snapshot.authority_owner_generation;
    auto source = sealed.seal.participants.front ();
    source.owner.node_id = "peer";
    const relocation_restore_identity_t identity{"host-relocation-14"};
    const actor_relocation_spot_t destination_spot{
      entry.current_spot_id, entry.current_spot_generation, entry.current_spot_kind};
    ASSERT_TRUE (rt::host::public_host_runtime_test_access_t::restore_member (
                   *native, source, target, identity, destination_spot)
                   .result ()
                   .value ());
    ASSERT_EQ (rt::host::public_host_runtime_test_access_t::advance_authority (
                 *native, target, std::get<fw::authority_stored_t> (changed).snapshot)
                 .result ()
                 .value (),
               stateful_error_t::none);
    ASSERT_EQ (objects.commit_relocation_restore (target, identity), stateful_error_t::none);
    const auto returned = objects.find_async (target.kind, target.key).result ().value ();
    ASSERT_TRUE (returned);
    ASSERT_EQ (returned->object_generation, previous->object_generation);
    ASSERT_GT (returned->authority_owner_generation, previous->authority_owner_generation);
    auto application = fw::detail::spot_node_runtime_t (node)
                         .actor_application_queue (created_actor)
                         .result ()
                         .value ();
    ASSERT_TRUE (application);
    EXPECT_EQ (application->execution_status (),
               rt::serial_execution_queue_t::execution_status_t::allowed);
    const auto actor = fw::detail::actor_ref_access_t::make (
      node->node_rid, actor_type, created_actor, target.object_generation, creation_mesh);
    const auto session = zlink::routing_id_t::from ("session-14");
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, zlink::routing_id_t::from (target.node_id), {}, session,
      placement.node_lifecycle_generation, target.authority_owner_generation,
      token->lease_generation, 1));
    ASSERT_TRUE (gateway.bound_session_route_async (actor).result ().value ());
    release.held = false;
    gate->release ();
    const auto retired = gate->retired.task ().result_for (wait_budget);
    ASSERT_TRUE (retired && *retired);
    EXPECT_FALSE (objects.find_async (old_member->kind, old_member->key).result ().value ());
    EXPECT_FALSE (gateway.bound_session_route_async (departing).result ().value ());
    EXPECT_EQ (objects.find_async (target.kind, target.key).result ().value (), target);
    const auto route = gateway.bound_session_route_async (actor).result ().value ();
    ASSERT_TRUE (route);
    EXPECT_EQ (route->session_rid, session);
    EXPECT_EQ (route->authority_owner_generation, target.authority_owner_generation);
    ASSERT_FALSE (application->closed ());
    ASSERT_EQ (application->execution_status (),
               rt::serial_execution_queue_t::execution_status_t::allowed);
    ASSERT_EQ (
      objects.find_async (target.kind, target.key, object_state_t::ready).result ().value (),
      target);
    ASSERT_EQ (rt::host::public_host_runtime_test_access_t::published_actor (*native, target.key),
               target);
    ASSERT_EQ (read (key)->authority_owner_generation, target.authority_owner_generation);
    const auto reply = ask (caller (), object_t::actor);
    ASSERT_TRUE (reply) << reply.error ()->what ();
    EXPECT_EQ (to_entry ? 4 : 5, reply.value ().value);
}

TEST_P (LocationOutageDuringCreation, CancellationSectionFive)
{
    const auto [object, remote] = GetParam ();
    if (!remote || object == object_t::instance_spot)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (true));
    auto *source = fw::detail::app_test_access_t::mesh_host (client.app);
    ASSERT_NE (source, nullptr);
    std::weak_ptr<rt::host::public_host_runtime_t> pinned =
      source->nodes ().front ()->native_node ().shared_from_this ();
    store->pause_read (key_of (object));
    auto pending = std::async (std::launch::async,
                               [this, object = object] { return create (caller (), object); });
    const auto entered = store->reading.task ().result_for (wait_budget);
    if (!entered || !*entered) {
        store->resume_read.complete (fw::result_t<void>::success ());
        FAIL () << "The source did not reach the Store read";
    }
    client.app.request_stop ();
    client.thread.join ();
    EXPECT_EQ (std::future_status::timeout, pending.wait_for (0ms));
    EXPECT_FALSE (pinned.expired ());
    store->resume_read.complete (fw::result_t<void>::success ());
    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget));
    const auto result = pending.get ();
    EXPECT_FALSE (result.succeeded);
    EXPECT_EQ (fw::framework_error_kind_t::shutting_down, result.error) << result.message;
    EXPECT_EQ (0, gate->instances.load ());
}

TEST_P (LocationOutageDuringCreation, LocationSectionSeven)
{
    const auto [object, remote] = GetParam ();
    if (!remote || object == object_t::instance_spot)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto key = key_of (object);
    gate->hold_next = true;
    auto pending = std::async (std::launch::async,
                               [this, object = object] { return create (caller (), object); });
    struct release_t
    {
        creation_gate_t &gate;
        reply_holding_store_t &store;
        ~release_t ()
        {
            store.reply.complete (fw::result_t<void>::success ());
            gate.release ();
        }
    } release{*gate, *store};
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    store->watch (key, false);
    store->hold_removal ();
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    const auto removed = store->applied.task ().result_for (wait_budget);
    ASSERT_TRUE (removed && *removed);
    rt::execution_right_test_access_t::withdraw_publication (rt::lease_access::right (runtime ()));
    store->reply.complete (fw::result_t<void>::success ());
    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget));
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, pending.get ().error);
    EXPECT_FALSE (runtime ().owner_lease_usable ());
}

TEST_P (LocationOutageDuringCreation, UserSpotReservationReplacement)
{
    const auto [object, remote] = GetParam ();
    if (object != object_t::user_spot)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto key = key_of (object);
    gate->on_enter = [this, key] { store->watch (key, false); };
    gate->hold_next = true;
    auto pending = std::async (
      std::launch::async, [this, object = object] { return create (caller (), object, 1500ms); });
    // The callback ends before the future waits for the creation in its destructor.
    struct release_gate_t
    {
        creation_gate_t &gate;
        ~release_gate_t () { gate.release (); }
    } release_gate{*gate};
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    const auto reserved = read (key);
    ASSERT_TRUE (reserved);
    ASSERT_EQ (fw::placement_allocation_state_t::reserved, reserved->allocation.state);

    // Join the owner's pending operation directly. A public caller polls the Store
    // and can legitimately discover a newer Ready generation.
    const auto node = gate->node.lock ();
    ASSERT_TRUE (node);
    auto waiter = fw::detail::spot_node_runtime_t (node).get_or_create_spot_async (
      room_type, fw::spot_id_t (created_room), zlink::message_t{}, reserved->object_generation);
    // Admission runs on this lane before the barrier. The old operation is still held.
    node->lane.run ([] {}).get ();
    EXPECT_FALSE (waiter.await_ready ());
    EXPECT_EQ (1, gate->instances.load ());
    const auto first = pending.get ();
    EXPECT_FALSE (first.succeeded) << first.message;
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, first.error);
    ASSERT_TRUE (renew_until_removed (key));
    const auto retry = create (caller (), object, 2500ms);
    EXPECT_TRUE (retry.succeeded && retry.created) << retry.message;
    const auto previous = waiter.result_for (wait_budget);
    ASSERT_TRUE (previous);
    EXPECT_FALSE (*previous);
    EXPECT_EQ (2, gate->instances.load ());
    gate->release ();
    const auto retired = gate->retired.task ().result_for (wait_budget);
    ASSERT_TRUE (retired && *retired);
    const auto current = read (key);
    ASSERT_TRUE (current);
    EXPECT_EQ (fw::placement_allocation_state_t::active, current->allocation.state);
    const auto probe = ask (caller (), object);
    ASSERT_TRUE (probe);
    EXPECT_EQ (2, probe.value ().value);
}

TEST (UserSpotReservationCapacity, EachAttemptReleasesOnlyItsOwnSlot)
{
    auto admission = std::make_shared<fw::detail::activation_admission_t> ();
    admission->set_limit (2);
    const auto key = fw::detail::activation_admission_t::spot_key (created_room);
    auto first = admission->enter_scoped (key, 1);
    auto second = admission->enter_scoped (key, 2);
    EXPECT_EQ (2u, admission->active ());
    first.reset ();
    EXPECT_TRUE (admission->holds (key));
    EXPECT_EQ (1u, admission->active ());
    EXPECT_TRUE (admission->try_enter ("other"));
    EXPECT_FALSE (admission->try_enter ("over-limit"));
    second.reset ();
    EXPECT_FALSE (admission->holds (key));
    admission->leave ("other");
    EXPECT_EQ (0u, admission->active ());
}

TEST_P (LocationOutageDuringCreation, UserSpotReservationCapacity)
{
    const auto [object, remote] = GetParam ();
    if (object != object_t::user_spot || remote)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto key = key_of (object);
    gate->on_enter = [this, key] { store->watch (key, false); };
    gate->hold_next = true;
    auto pending = std::async (
      std::launch::async, [this, object = object] { return create (caller (), object, 1500ms); });
    // The callback ends before the future waits for the creation in its destructor.
    struct release_gate_t
    {
        creation_gate_t &gate;
        ~release_gate_t () { gate.release (); }
    } release_gate{*gate};
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    const auto reserved = read (key);
    ASSERT_TRUE (reserved);
    ASSERT_EQ (fw::placement_allocation_state_t::reserved, reserved->allocation.state);

    const auto node = gate->node.lock ();
    ASSERT_TRUE (node);
    const auto admission = node->activation_admission;
    admission->set_limit (1);
    const auto first = pending.get ();
    EXPECT_FALSE (first.succeeded) << first.message;
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, first.error);
    ASSERT_TRUE (renew_until_removed (key));
    const auto retry = create (caller (), object, 2500ms);
    EXPECT_FALSE (retry.succeeded);
    EXPECT_EQ (1, gate->instances.load ());
    EXPECT_EQ (1u, admission->active ());
    node->lane
      .run ([&] {
          EXPECT_FALSE (node->pending_spot_creations_by_id.contains (created_room));
          EXPECT_FALSE (node->native_spots_by_id.contains (created_room));
      })
      .get ();
    gate->release ();
}

TEST_P (LocationOutageDuringCreation, UserSpotLateFactory)
{
    const auto [object, remote] = GetParam ();
    if (object != object_t::user_spot || remote)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto key = key_of (object);
    gate->on_enter = [this, key] { store->watch (key, false); };
    gate->hold_factory = true;
    gate->hold_next = true;
    auto pending = std::async (
      std::launch::async, [this, object = object] { return create (caller (), object, 1500ms); });
    // The callback ends before the future waits for the creation in its destructor.
    struct release_gate_t
    {
        creation_gate_t &gate;
        ~release_gate_t () { gate.release (); }
    } release_gate{*gate};
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    const auto reserved = read (key);
    ASSERT_TRUE (reserved);
    ASSERT_EQ (fw::placement_allocation_state_t::reserved, reserved->allocation.state);

    const auto first = pending.get ();
    EXPECT_FALSE (first.succeeded) << first.message;
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, first.error);
    ASSERT_TRUE (renew_until_removed (key));
    const auto retry = create (caller (), object, 2500ms);
    EXPECT_TRUE (retry.succeeded && retry.created) << retry.message;
    EXPECT_EQ (2, gate->instances.load ());
    gate->release ();
    const auto retired = gate->retired.task ().result_for (wait_budget);
    ASSERT_TRUE (retired && *retired);
    const auto current = read (key);
    ASSERT_TRUE (current);
    EXPECT_EQ (fw::placement_allocation_state_t::active, current->allocation.state);
    const auto probe = ask (caller (), object);
    ASSERT_TRUE (probe);
    EXPECT_EQ (2, probe.value ().value);
}

TEST_P (LocationOutageDuringCreation, UnfinishedCreationEndsWithoutTheApplication)
{
    const auto [object, remote] = GetParam ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto key = key_of (object);
    gate->on_enter = [this, key] { store->watch (key, false); };
    gate->hold_next = true;
    auto pending = std::async (std::launch::async,
                               [this, object = object] { return create (caller (), object); });
    // The callback ends before the future waits for the creation in its destructor.
    struct release_gate_t
    {
        creation_gate_t &gate;
        ~release_gate_t () { gate.release (); }
    } release_gate{*gate};
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    const auto reserved = read (key);
    ASSERT_TRUE (reserved);
    ASSERT_EQ (fw::placement_allocation_state_t::reserved, reserved->allocation.state);

    ASSERT_NO_FATAL_FAILURE (lose_lease ());

    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget))
      << "the creation must not wait for the application callback";
    const auto outcome = pending.get ();
    EXPECT_FALSE (outcome.succeeded);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, outcome.error) << outcome.message;
    EXPECT_TRUE (renew_until_removed (key)) << "the reservation must be given back";
    EXPECT_EQ (1, gate->instances.load ()) << "the creation must not start again";

    // The late callback records nothing.
    gate->release ();
    renew ();
    EXPECT_EQ (0, store->puts ());
    expect_new_object (object);
}

TEST_P (LocationOutageDuringCreation, ReadyReplyArrivesAfterTheDiscard)
{
    const auto [object, remote] = GetParam ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto key = key_of (object);
    // The next write of the authority after the application callback records Ready.
    gate->on_enter = [this, key] { store->watch (key, true); };
    const bool no_reply = remote && object != object_t::instance_spot;
    auto pending = std::async (std::launch::async, [this, object = object, no_reply] {
        return create (caller (), object, no_reply ? wait_budget / 2 : creation_timeout);
    });
    struct release_reply_t
    {
        reply_holding_store_t &store;
        ~release_reply_t () { store.reply.complete (fw::result_t<void>::success ()); }
    } release_reply{*store};
    const auto applied = store->applied.task ().result_for (wait_budget);
    ASSERT_TRUE (applied && *applied);
    const auto ready = read (key);
    ASSERT_TRUE (ready);
    ASSERT_EQ (fw::placement_allocation_state_t::active, ready->allocation.state);

    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    store->reply.complete (fw::result_t<void>::success ());

    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget));
    const auto outcome = pending.get ();
    if (no_reply) {
        EXPECT_FALSE (outcome.succeeded);
        EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, outcome.error) << outcome.message;
    } else if (object != object_t::instance_spot) {
        // The same write recorded the result of the creation, and it stays.
        EXPECT_TRUE (outcome.succeeded) << outcome.message;
        EXPECT_TRUE (outcome.created);
    } else {
        EXPECT_FALSE (outcome.succeeded);
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, outcome.error) << outcome.message;
    }
    EXPECT_TRUE (renew_until_removed (key)) << "the Ready record of the discarded object must go";
    expect_new_object (object);
}

TEST_P (LocationOutageDuringCreation, LostReadyReplyLeavesNoObject)
{
    const auto [object, remote] = GetParam ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto key = key_of (object);
    gate->on_enter = [this, key] { store->watch (key, true); };
    const bool no_reply = remote && object != object_t::instance_spot;
    auto pending = std::async (std::launch::async, [this, object = object, no_reply] {
        return create (caller (), object, no_reply ? wait_budget / 2 : creation_timeout);
    });
    struct release_reply_t
    {
        reply_holding_store_t &store;
        ~release_reply_t () { store.reply.complete (fw::result_t<void>::success ()); }
    } release_reply{*store};
    const auto applied = store->applied.task ().result_for (wait_budget);
    ASSERT_TRUE (applied && *applied);

    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    store->reply.complete (fw::detail::result_access_t::failure<void> (
      std::make_exception_ptr (std::runtime_error ("the Store reply was lost"))));

    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget));
    const auto outcome = pending.get ();
    // §7: the local source reads the terminal even when the target lost the Store response.
    if (no_reply) {
        EXPECT_FALSE (outcome.succeeded);
        EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, outcome.error) << outcome.message;
    } else if (object != object_t::instance_spot) {
        EXPECT_TRUE (outcome.succeeded) << outcome.message;
        EXPECT_TRUE (outcome.created);
    } else {
        EXPECT_FALSE (outcome.succeeded);
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, outcome.error) << outcome.message;
    }
    EXPECT_TRUE (renew_until_removed (key)) << "the Ready record that nobody confirmed must go";
    expect_new_object (object);
}

TEST_F (LocationOutageDuringCreation, PausedOwnerDropsOneRemoteSendWithoutReading)
{
    client_store = store->backing ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (true));
    store->watch (key_of (object_t::instance_spot), false);
    rt::execution_right_test_access_t::withdraw_publication (rt::lease_access::right (runtime ()));
    ASSERT_TRUE (runtime ().descriptor_publication_owner ());
    const auto refused = ask_quest (caller ());
    ASSERT_FALSE (refused);
    EXPECT_EQ (fw::framework_error_kind_t::shutting_down, refused.error_kind ());
    ASSERT_TRUE (caller ()
                   .get_required<fw::route_client_t> ()
                   .send_to_spot (fw::spot_id_t (created_quest), probe_t{})
                   .instance_spot (quest_type)
                   .in_mesh (creation_mesh)
                   .async ()
                   .result ());
    std::unique_lock lock (drops->mutex);
    ASSERT_TRUE (
      drops->changed.wait_for (lock, wait_budget, [&] { return !drops->events.empty (); }));
    ASSERT_EQ (1u, drops->events.size ());
    const auto error = fw::detail::framework_error (drops->events.front ().exception);
    ASSERT_TRUE (error);
    EXPECT_EQ (fw::framework_error_kind_t::shutting_down, error->kind ());
    EXPECT_EQ (0, store->reads.load ());
    EXPECT_EQ (0, store->puts ());
    EXPECT_EQ (0, gate->instances.load ());
}

TEST_F (LocationOutageDuringCreation, PublicationClosesDuringTheFirstAuthorityRead)
{
    client_store = store->backing ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (true));
    store->pause_read (key_of (object_t::instance_spot));
    auto pending = std::async (std::launch::async, [this] { return ask_quest (caller ()); });
    const auto entered = store->reading.task ().result_for (wait_budget);
    rt::execution_right_test_access_t::withdraw_publication (rt::lease_access::right (runtime ()));
    store->resume_read.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (entered && *entered);
    ASSERT_TRUE (runtime ().descriptor_publication_owner ());
    const auto reply = pending.get ();
    ASSERT_FALSE (reply);
    EXPECT_EQ (fw::framework_error_kind_t::shutting_down, reply.error_kind ());
    EXPECT_EQ (0, store->puts ());
    EXPECT_EQ (0, gate->instances.load ());
}

TEST_P (LocationOutageDuringCreation, ClosedHostTakesNoNewOperation)
{
    const auto [object, remote] = GetParam ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto created = create (caller (), object);
    ASSERT_TRUE (created.succeeded) << created.message;
    const auto reply = ask (caller (), object);
    ASSERT_TRUE (reply);
    const auto instances = gate->instances.load ();

    // The host confirms its right again, so it is closed but discards nothing.
    rt::execution_right_test_access_t::withdraw_publication (rt::lease_access::right (runtime ()));
    ASSERT_NE (rt::execution_right_t::state_t::open, rt::lease_access::decide (runtime ()).state);

    const auto existing = ask (caller (), object);
    EXPECT_FALSE (existing);
    EXPECT_EQ (fw::framework_error_kind_t::shutting_down, existing.error_kind ())
      << (existing.error () ? existing.error ()->what () : "");
    const auto other =
      object == object_t::instance_spot ? object_t::user_spot : object_t::instance_spot;
    store->watch (key_of (other), false);
    const auto refused = create (caller (), other);
    EXPECT_EQ (0, store->puts ());
    EXPECT_FALSE (refused.succeeded);
    EXPECT_EQ (fw::framework_error_kind_t::shutting_down, refused.error) << refused.message;
    EXPECT_EQ (instances, gate->instances.load ());
}

INSTANTIATE_TEST_SUITE_P (Objects,
                          LocationOutageDuringCreation,
                          testing::Values (creation_case_param_t{object_t::actor, false},
                                           creation_case_param_t{object_t::actor, true},
                                           creation_case_param_t{object_t::user_spot, false},
                                           creation_case_param_t{object_t::user_spot, true},
                                           creation_case_param_t{object_t::instance_spot, false},
                                           creation_case_param_t{object_t::instance_spot, true}),
                          [] (const auto &param) {
                              const std::string object =
                                param.param.object == object_t::actor       ? "Actor"
                                : param.param.object == object_t::user_spot ? "UserSpot"
                                                                            : "InstanceSpot";
                              return object + (param.param.remote ? "Remote" : "Local");
                          });

class LocationOutageCleanup : public LocationOutageDuringCreation
{
};

INSTANTIATE_TEST_SUITE_P (Room,
                          LocationOutageCleanup,
                          testing::Values (creation_case_param_t{object_t::user_spot, false}));

// A host that was isolated discards its creations and may keep the same lease.
TEST_P (LocationOutageCleanup, ReservationUnderTheKeptLeaseIsAborted)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    ASSERT_TRUE (create (caller (), object_t::user_spot).succeeded);
    const auto room = read (key_of (object_t::user_spot));
    ASSERT_TRUE (room);

    fw::object_reserve_request_t request;
    request.key = {fw::placement_object_kind_t::user_spot, "reserved-room"};
    request.intent.stable_type = room_type;
    request.target = room->allocation.target;
    request.creating_payload = spot_authority_fixture (request, true);
    request.capacity_bundle.spot_slots = 1;
    request.capacity_bundle.spot_type =
      fw::spot_type_capacity_delta_t{fw::placement_object_kind_t::user_spot, room_type, 1};
    const auto reserved = repository.reserve (request).result ().value ();
    const auto *reservation = std::get_if<fw::object_reserved_t> (&reserved);
    ASSERT_NE (nullptr, reservation);

    const auto lease = runtime ().current_owner_token ();
    ASSERT_TRUE (lease);
    EXPECT_TRUE (
      repository
        .cleanup_discarded (rt::spot_authority_key ("reserved-room"), reservation->creating, *lease)
        .result ()
        .value ());
    EXPECT_FALSE (read (rt::spot_authority_key ("reserved-room")));
    // The room beside it keeps its record and its place.
    EXPECT_TRUE (read (key_of (object_t::user_spot)));
}

// After it joined its Store again, a host has another owner ID than its old records.
TEST_P (LocationOutageCleanup, RecordOfTheFormerOwnerIdIsRemoved)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    ASSERT_TRUE (create (caller (), object_t::user_spot).succeeded);
    const auto key = key_of (object_t::user_spot);
    const auto room = read (key);
    ASSERT_TRUE (room);
    const auto rejoined = std::get<fw::owner_lease_claimed_t> (
      repository.claim_owner_lease ("rejoined-owner", std::chrono::hours (1)).result ().value ());

    // The former lease is still valid, so the record stays.
    const auto early = repository.cleanup_discarded (key, *room, rejoined.token).result ();
    ASSERT_TRUE (early) << (early.error () ? early.error ()->what () : "");
    EXPECT_FALSE (early.value ());
    EXPECT_TRUE (read (key));

    ASSERT_TRUE (repository.release_owner_lease (room->owner).result ());
    const auto removed = repository.cleanup_discarded (key, *room, rejoined.token).result ();
    ASSERT_TRUE (removed) << (removed.error () ? removed.error ()->what () : "");
    EXPECT_TRUE (removed.value ());
    EXPECT_FALSE (read (key));
}

TEST_F (LocalPlacementOwner, LocalDiscardSlotsOrderSameGenerationAndLeaveZeroSlots)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    auto &loc = runtime ();
    EXPECT_EQ (0u, loc.local_discard_slot_count ());
    for (int i = 0; i < 64; ++i) {
        const auto key = rt::actor_authority_key ("slot-actor-" + std::to_string (i));
        auto handle = loc.begin_local_discard (key);
        ASSERT_NE (handle, nullptr);
        EXPECT_EQ (1u, loc.local_discard_slot_count ());

        auto waiter =
          loc.await_local_discard (key, std::chrono::steady_clock::now () + wait_budget);
        EXPECT_FALSE (waiter.await_ready ());

        handle.reset ();
        const auto waited = waiter.result ();
        ASSERT_TRUE (waited) << (waited.error () ? waited.error ()->what () : "");
        EXPECT_EQ (0u, loc.local_discard_slot_count ());
    }
}

TEST_F (LocalPlacementOwner, ActorRecreationWaitsWhilePreparedDiscardIsHeld)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    const auto room = create (caller (), object_t::user_spot);
    ASSERT_TRUE (room.succeeded && room.created) << room.message;
    const auto first = create (caller (), object_t::actor);
    ASSERT_TRUE (first.succeeded && first.created) << first.message;

    const auto key = key_of (object_t::actor);
    const auto before = read (key);
    ASSERT_TRUE (before);

    const auto node = gate->node.lock ();
    ASSERT_TRUE (node);
    auto accepted = std::make_shared<fw::task_completion_source_t<void>> ();
    auto release = std::make_shared<fw::task_completion_source_t<void>> ();
    auto cleanup = runtime ().discarded_authority_cleanup ();
    node->lane.run_sync ([&] {
        node->discarded_authority_cleanup = [cleanup = std::move (cleanup), release, accepted,
                                             key] (fw::authority_key_t k,
                                                   fw::authority_snapshot_t fence,
                                                   fw::task_t<void> settled) -> fw::task_t<void> {
            if (k.value == key.value) {
                accepted->complete (fw::result_t<void>::success ());
                co_await release->task ();
            }
            co_await cleanup (std::move (k), std::move (fence), std::move (settled));
        };
    });
    struct unblock_t
    {
        fw::task_completion_source_t<void> &start;
        ~unblock_t () { start.complete (fw::result_t<void>::success ()); }
    } unblock{*release};

    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    const auto requested = accepted->task ().result_for (wait_budget);
    ASSERT_TRUE (requested && *requested);
    EXPECT_GE (runtime ().local_discard_slot_count (), 1u);

    // Simulate another host releasing the expired record while this host's prepared cleanup is
    // still held, so a same-ID recreation arrives before discard_local_actor_async detaches.
    const auto owner_token = runtime ().current_owner_token ();
    ASSERT_TRUE (owner_token);
    const auto removed = repository.cleanup_discarded (key, *before, *owner_token).result ();
    ASSERT_TRUE (removed) << (removed.error () ? removed.error ()->what () : "");
    ASSERT_TRUE (removed.value ());
    ASSERT_FALSE (read (key));

    const auto admission_deadline = std::chrono::steady_clock::now () + wait_budget;
    while (rt::lease_access::decide (runtime ()).state != rt::execution_right_t::state_t::open
           && std::chrono::steady_clock::now () < admission_deadline) {
        renew ();
        std::this_thread::yield ();
    }
    ASSERT_EQ (rt::execution_right_t::state_t::open, rt::lease_access::decide (runtime ()).state);

    const auto admission_key = fw::detail::activation_admission_t::actor_key (created_actor);
    const auto before_instances = gate->instances.load ();
    auto recreated = std::async (
      std::launch::async, [this] { return create (caller (), object_t::actor, creation_timeout); });
    // Confirm the recreation has entered target activation admission (immediately before
    // await_local_discard) and remains blocked on the previous generation's discard slot without
    // creating a new instance yet.
    const auto admit_deadline = std::chrono::steady_clock::now () + wait_budget;
    while (!node->activation_admission->holds (admission_key)
           && recreated.wait_for (std::chrono::milliseconds (0)) != std::future_status::ready
           && gate->instances.load () == before_instances
           && std::chrono::steady_clock::now () < admit_deadline) {
        std::this_thread::yield ();
    }
    ASSERT_TRUE (node->activation_admission->holds (admission_key))
      << "recreation did not hold target activation admission while previous discard was held";
    EXPECT_EQ (std::future_status::timeout, recreated.wait_for (std::chrono::milliseconds (100)));
    EXPECT_EQ (before_instances, gate->instances.load ());
    EXPECT_TRUE (node->activation_admission->holds (admission_key));

    release->complete (fw::result_t<void>::success ());
    const auto next = recreated.get ();
    ASSERT_TRUE (next.succeeded && next.created) << next.message;
    EXPECT_EQ (0u, runtime ().local_discard_slot_count ());
    const auto reply = ask (caller (), object_t::actor);
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
    EXPECT_EQ (before_instances + 1, reply.value ().value);
}

TEST_F (LocalPlacementOwner, UserSpotRecreatesWhileMemberActorHandlerBlocks)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    const auto room = create (caller (), object_t::user_spot);
    ASSERT_TRUE (room.succeeded && room.created) << room.message;
    const auto first_actor = create (caller (), object_t::actor);
    ASSERT_TRUE (first_actor.succeeded && first_actor.created) << first_actor.message;

    const auto sent = caller ()
                        .get_required<fw::actor_client_t> ()
                        .send (fw::actor_id_t (created_actor), move_t{created_room})
                        .async ()
                        .result_for (wait_budget);
    ASSERT_TRUE (sent && *sent);
    const auto admitted = gate->first_join.task ().result_for (wait_budget);
    ASSERT_TRUE (admitted && *admitted);

    const auto room_key = key_of (object_t::user_spot);
    const auto actor_key = key_of (object_t::actor);
    const auto room_before = read (room_key);
    const auto actor_before = read (actor_key);
    ASSERT_TRUE (room_before && actor_before);

    gate->hold_member_probe.store (true);
    auto blocked =
      std::async (std::launch::async, [this] { return ask (caller (), object_t::actor); });
    struct unblock_t
    {
        fw::task_completion_source_t<void> &released;
        ~unblock_t () { released.complete (fw::result_t<void>::success ()); }
    } unblock{gate->member_probe_released};
    const auto entered = gate->member_probe_entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);

    ASSERT_NO_FATAL_FAILURE (lose_lease ());

    const auto owner_token = runtime ().current_owner_token ();
    ASSERT_TRUE (owner_token);
    const auto actor_removed =
      repository.cleanup_discarded (actor_key, *actor_before, *owner_token).result ();
    ASSERT_TRUE (actor_removed) << (actor_removed.error () ? actor_removed.error ()->what () : "");
    const auto room_removed =
      repository.cleanup_discarded (room_key, *room_before, *owner_token).result ();
    ASSERT_TRUE (room_removed) << (room_removed.error () ? room_removed.error ()->what () : "");
    ASSERT_FALSE (read (room_key));

    const auto admission_deadline = std::chrono::steady_clock::now () + wait_budget;
    while (rt::lease_access::decide (runtime ()).state != rt::execution_right_t::state_t::open
           && std::chrono::steady_clock::now () < admission_deadline) {
        renew ();
        std::this_thread::yield ();
    }
    ASSERT_EQ (rt::execution_right_t::state_t::open, rt::lease_access::decide (runtime ()).state);

    // While the discarded member Actor's handler is still blocked, recreating the same-ID User
    // Spot succeeds because local and native registration detached without waiting for callbacks.
    const auto before_instances = gate->instances.load ();
    const auto next = create (caller (), object_t::user_spot, creation_timeout);
    ASSERT_TRUE (next.succeeded && next.created) << next.message;
    EXPECT_FALSE (gate->member_probe_exited.task ().await_ready ());
    EXPECT_EQ (0u, runtime ().local_discard_slot_count ());

    const auto probe_during = ask (caller (), object_t::user_spot);
    ASSERT_TRUE (probe_during) << (probe_during.error () ? probe_during.error ()->what () : "");
    EXPECT_EQ (before_instances + 1, probe_during.value ().value);

    // Releasing the old member Actor's blocked callback must not disturb the recreated User Spot.
    gate->member_probe_released.complete (fw::result_t<void>::success ());
    const auto exited = gate->member_probe_exited.task ().result_for (wait_budget);
    ASSERT_TRUE (exited && *exited);
    (void) blocked.get ();

    const auto probe_after = ask (caller (), object_t::user_spot);
    ASSERT_TRUE (probe_after) << (probe_after.error () ? probe_after.error ()->what () : "");
    EXPECT_EQ (before_instances + 1, probe_after.value ().value);
    EXPECT_EQ (0u, runtime ().local_discard_slot_count ());
}

TEST_F (LocalPlacementOwner, UserSpotRecreatesWhileSpotMessageHandlerBlocks)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    const auto room = create (caller (), object_t::user_spot);
    ASSERT_TRUE (room.succeeded && room.created) << room.message;

    const auto room_key = key_of (object_t::user_spot);
    const auto room_before = read (room_key);
    ASSERT_TRUE (room_before);

    gate->hold_spot_probe.store (true);
    auto blocked =
      std::async (std::launch::async, [this] { return ask (caller (), object_t::user_spot); });
    struct unblock_t
    {
        fw::task_completion_source_t<void> &released;
        ~unblock_t () { released.complete (fw::result_t<void>::success ()); }
    } unblock{gate->spot_probe_released};
    const auto entered = gate->spot_probe_entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);

    ASSERT_NO_FATAL_FAILURE (lose_lease ());

    const auto owner_token = runtime ().current_owner_token ();
    ASSERT_TRUE (owner_token);
    const auto room_removed =
      repository.cleanup_discarded (room_key, *room_before, *owner_token).result ();
    ASSERT_TRUE (room_removed) << (room_removed.error () ? room_removed.error ()->what () : "");
    ASSERT_FALSE (read (room_key));

    const auto admission_deadline = std::chrono::steady_clock::now () + wait_budget;
    while (rt::lease_access::decide (runtime ()).state != rt::execution_right_t::state_t::open
           && std::chrono::steady_clock::now () < admission_deadline) {
        renew ();
        std::this_thread::yield ();
    }
    ASSERT_EQ (rt::execution_right_t::state_t::open, rt::lease_access::decide (runtime ()).state);

    const auto before_instances = gate->instances.load ();
    const auto next = create (caller (), object_t::user_spot, creation_timeout);
    ASSERT_TRUE (next.succeeded && next.created) << next.message;
    EXPECT_FALSE (gate->spot_probe_exited.task ().await_ready ());
    EXPECT_EQ (0u, runtime ().local_discard_slot_count ());

    const auto probe_during = ask (caller (), object_t::user_spot);
    ASSERT_TRUE (probe_during) << (probe_during.error () ? probe_during.error ()->what () : "");
    EXPECT_EQ (before_instances + 1, probe_during.value ().value);

    gate->spot_probe_released.complete (fw::result_t<void>::success ());
    const auto exited = gate->spot_probe_exited.task ().result_for (wait_budget);
    ASSERT_TRUE (exited && *exited);
    (void) blocked.get ();

    const auto probe_after = ask (caller (), object_t::user_spot);
    ASSERT_TRUE (probe_after) << (probe_after.error () ? probe_after.error ()->what () : "");
    EXPECT_EQ (before_instances + 1, probe_after.value ().value);
    EXPECT_EQ (0u, runtime ().local_discard_slot_count ());
}

TEST_F (LocalPlacementOwner, UserSpotRecreatesWhileSpotTimerHandlerBlocks)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    gate->enable_spot_timer.store (true);
    gate->hold_spot_timer.store (true);
    struct unblock_t
    {
        fw::task_completion_source_t<void> &released;
        ~unblock_t () { released.complete (fw::result_t<void>::success ()); }
    } unblock{gate->spot_timer_released};

    const auto room = create (caller (), object_t::user_spot);
    ASSERT_TRUE (room.succeeded && room.created) << room.message;

    const auto room_key = key_of (object_t::user_spot);
    const auto room_before = read (room_key);
    ASSERT_TRUE (room_before);

    const auto entered = gate->spot_timer_entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);

    ASSERT_NO_FATAL_FAILURE (lose_lease ());

    const auto owner_token = runtime ().current_owner_token ();
    ASSERT_TRUE (owner_token);
    const auto room_removed =
      repository.cleanup_discarded (room_key, *room_before, *owner_token).result ();
    ASSERT_TRUE (room_removed) << (room_removed.error () ? room_removed.error ()->what () : "");
    ASSERT_FALSE (read (room_key));

    const auto admission_deadline = std::chrono::steady_clock::now () + wait_budget;
    while (rt::lease_access::decide (runtime ()).state != rt::execution_right_t::state_t::open
           && std::chrono::steady_clock::now () < admission_deadline) {
        renew ();
        std::this_thread::yield ();
    }
    ASSERT_EQ (rt::execution_right_t::state_t::open, rt::lease_access::decide (runtime ()).state);

    const auto before_instances = gate->instances.load ();
    const auto next = create (caller (), object_t::user_spot, creation_timeout);
    ASSERT_TRUE (next.succeeded && next.created) << next.message;
    EXPECT_FALSE (gate->spot_timer_exited.task ().await_ready ());
    EXPECT_EQ (0u, runtime ().local_discard_slot_count ());

    const auto probe_during = ask (caller (), object_t::user_spot);
    ASSERT_TRUE (probe_during) << (probe_during.error () ? probe_during.error ()->what () : "");
    EXPECT_EQ (before_instances + 1, probe_during.value ().value);

    gate->spot_timer_released.complete (fw::result_t<void>::success ());
    const auto exited = gate->spot_timer_exited.task ().result_for (wait_budget);
    ASSERT_TRUE (exited && *exited);

    const auto probe_after = ask (caller (), object_t::user_spot);
    ASSERT_TRUE (probe_after) << (probe_after.error () ? probe_after.error ()->what () : "");
    EXPECT_EQ (before_instances + 1, probe_after.value ().value);
    EXPECT_EQ (0u, runtime ().local_discard_slot_count ());
}

TEST_F (LocalPlacementOwner, PlacementCandidatesRefreshesDiscoveryAtMostOncePerCreation)
{
    ASSERT_NO_FATAL_FAILURE (start_hosts (false));
    rt::live_location_reader_t discovery (repository);
    const auto owner_token = runtime ().current_owner_token ();
    ASSERT_TRUE (owner_token);
    auto *host = fw::detail::app_test_access_t::mesh_host (owner.app);
    ASSERT_NE (host, nullptr);

    bool refresh_available = true;
    const auto first = rt::mesh_node_host_service_detail::placement_candidates (
                         discovery, creation_mesh, fw::placement_object_kind_t::actor, actor_type,
                         host->nodes ().front ()->pin_creation_node (), owner_token,
                         std::chrono::steady_clock::now () + wait_budget,
                         [] (const auto &) { return true; }, refresh_available)
                         .result ()
                         .value ();
    EXPECT_TRUE (first.empty ());
    EXPECT_FALSE (refresh_available);

    const auto second = rt::mesh_node_host_service_detail::placement_candidates (
                          discovery, creation_mesh, fw::placement_object_kind_t::actor, actor_type,
                          host->nodes ().front ()->pin_creation_node (), owner_token,
                          std::chrono::steady_clock::now () + wait_budget,
                          [] (const auto &) { return true; }, refresh_available)
                          .result ()
                          .value ();
    EXPECT_TRUE (second.empty ());
    EXPECT_FALSE (refresh_available);
}
} // namespace
} // namespace zlink::framework::test::actor_maintenance_join

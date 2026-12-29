/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/location_runtime_outage_fixture.hpp"
#include "../support/route_mesh_runtime_service_test_access.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/spot_authority_fixture.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include <zlink/framework.hpp>

#include <algorithm>
#include <atomic>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <typeinfo>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
namespace rt = fw::runtime;

constexpr auto creation_mesh = "creation-outage";
constexpr auto created_actor = "created-actor";
constexpr auto created_other_actor = "created-other-actor";
constexpr auto created_room = "created-room";
constexpr auto created_other_room = "created-other-room";
constexpr auto created_quest = "created-quest";
constexpr auto quest_type = "quest";
// Longer than any wait of a test: a creation that ends on its deadline is a failure.
constexpr auto creation_timeout = wait_budget * 4;

// One application callback of each creation passes here, and the first one can be held.
enum class cleanup_race_t
{
    cleanup_entered,
    create_completed
};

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

    fw::task_t<void> hold_cleanup ()
    {
        const bool fail = fail_cleanup_next.exchange (false);
        if (!hold_cleanup_next.exchange (false)) {
            if (fail)
                throw fw::framework_exception_t (fw::framework_error_kind_t::internal_failure,
                                                 "injected local cleanup failure");
            co_return;
        }
        cleanup_or_retry.complete (fw::result_t<cleanup_race_t>::success (
          cleanup_race_t::cleanup_entered));
        co_await cleanup_released.task ();
        if (fail)
            throw fw::framework_exception_t (fw::framework_error_kind_t::internal_failure,
                                             "injected local cleanup failure");
    }

    void release_cleanup () { cleanup_released.complete (fw::result_t<void>::success ()); }

    std::mutex mutex;
    std::function<void ()> on_enter;
    std::atomic<bool> hold_next{false};
    std::atomic<bool> hold_cleanup_next{false};
    std::atomic<bool> fail_cleanup_next{false};
    std::atomic<int> instances{0};
    fw::task_completion_source_t<void> entered;
    fw::task_completion_source_t<void> released;
    fw::task_completion_source_t<cleanup_race_t> cleanup_or_retry;
    fw::task_completion_source_t<void> cleanup_released;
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
        co_return std::make_shared<member_t> (std::move (context), ++_gate->instances);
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
    void configure () override { _context.handlers ().add_actor_request<&lobby_t::probe> (); }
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
    fw::task_t<void> on_leave_actor (member_t &) override { co_await _gate->hold_cleanup (); }

  private:
    fw::entry_spot_context_t _context;
    std::shared_ptr<creation_gate_t> _gate;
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
    void configure () override { _context.handlers ().add_handler<&chamber_t::probe> (); }
    probe_t probe (const probe_t &) { return {_instance}; }
    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        co_await _gate->enter ();
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<void> on_closing (const fw::spot_closing_context_t &, std::stop_token) override
    {
        co_await _gate->hold_cleanup ();
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<creation_gate_t> _gate;
    const int _instance;
};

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
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        return _inner->read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        bool hold = false;
        std::function<void ()> observed;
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
                observed = std::move (_on_authority_write);
            }
        }
        const auto written = co_await _inner->write (std::move (request));
        if (observed)
            observed ();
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

    void watch (const fw::authority_key_t &key,
                bool hold_next,
                std::function<void ()> on_authority_write = {})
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
        _on_authority_write = std::move (on_authority_write);
    }

    int puts ()
    {
        std::lock_guard lock (_mutex);
        return _puts;
    }

    fw::task_completion_source_t<void> applied;
    fw::task_completion_source_t<void> reply;

  private:
    const std::shared_ptr<fw::location_store_t> _inner =
      std::make_shared<rt::in_memory_location_store_t> ();
    std::mutex _mutex;
    std::string _key;
    bool _hold_next = false;
    int _puts = 0;
    std::function<void ()> _on_authority_write;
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
    std::optional<fw::framework_error_kind_t> error;
    std::string message;
};

class LocationOutageDuringCreation : public testing::TestWithParam<creation_case_param_t>
{
  protected:
    std::shared_ptr<creation_gate_t> gate = std::make_shared<creation_gate_t> ();
    std::shared_ptr<reply_holding_store_t> store = std::make_shared<reply_holding_store_t> ();
    std::shared_ptr<rt::in_memory_relocation_store_t> relocations =
      std::make_shared<rt::in_memory_relocation_store_t> ();
    rt::provider_location_repository_t repository{*store};
    host_t owner, client;
    std::optional<fw::service_provider_t> owner_services, client_services;

    // A host cannot stop before its application callbacks end.
    void TearDown () override
    {
        gate->release ();
        store->reply.complete (fw::result_t<void>::success ());
    }

    void start (host_t &host, const std::string &rid, bool creates_objects)
    {
        host.app.logging ().use_file (rid + "-creation.flow");
        auto &options = host.app.add_zlink_framework ();
        auto &locations = options.configure_locations ();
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
        options.add_location_store (store);
        options.add_relocation_store (relocations);
        auto mesh = options.add_route_mesh (creation_mesh);
        mesh
          .set_object_role (creates_objects ? fw::object_role_t::server : fw::object_role_t::client)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0");
        if (creates_objects) {
            mesh.add_entry_spot<lobby_t> ([gate = gate] (fw::entry_spot_context_t context) {
                return std::make_shared<lobby_t> (std::move (context), gate);
            });
            mesh.add_spot_factory<chamber_t> (
              room_type,
              [gate = gate] (fw::spot_context_t context) {
                  return std::make_shared<chamber_t> (std::move (context), gate);
              },
              [] (auto &factory) { factory.disable_relocation (); });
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
        host.start ();
        ASSERT_TRUE (ready_with_manual_lease_renewal (host));
    }

    void start_hosts (bool remote)
    {
        ASSERT_NO_FATAL_FAILURE (start (owner, first_rid, true));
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

    static fw::authority_key_t key_of (object_t object, std::string_view object_id = {})
    {
        switch (object) {
            case object_t::actor:
                return rt::actor_authority_key (object_id.empty () ? created_actor : object_id);
            case object_t::user_spot:
                return rt::spot_authority_key (object_id.empty () ? created_room : object_id);
            default:
                return rt::spot_authority_key (created_quest);
        }
    }

    template <typename T> static creation_outcome_t failure (const fw::result_t<T> &result)
    {
        if (const auto *error = result.error ())
            return {false, false, error->kind (), error->what ()};
        if (!result.exception ())
            return {false, false, std::nullopt, "null exception"};
        try {
            std::rethrow_exception (result.exception ());
        }
        catch (const std::exception &error) {
            return {false, false, std::nullopt,
                    std::string (typeid (error).name ()) + ": " + error.what ()};
        }
        catch (...) {
            return {false, false, std::nullopt, "non-standard exception"};
        }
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
                                      std::string_view object_id = {},
                                      std::chrono::milliseconds timeout = creation_timeout,
                                      std::function<void ()> submitted = {})
    {
        if (object == object_t::actor) {
            auto call =
              services.get_required<fw::actor_manager_t> ()
                .get_or_create (fw::actor_id_t (std::string (
                                  object_id.empty () ? std::string_view (created_actor) : object_id)),
                                actor_type)
                .timeout (timeout)
                .async ();
            if (submitted)
                submitted ();
            const auto result = call.result ();
            if (!result)
                return failure (result);
            return {
              true, std::holds_alternative<fw::actor_create_created_t> (result.value ()), {}, {}};
        }
        if (object == object_t::user_spot) {
            auto call =
              services.get_required<fw::spot_manager_t> ()
                .get_or_create (fw::spot_id_t (object_id.empty () ? created_room : object_id),
                                room_type)
                .timeout (timeout)
                .async ();
            if (submitted)
                submitted ();
            const auto result = call.result ();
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
    static fw::result_t<probe_t>
    ask (fw::service_provider_t &services, object_t object, std::string_view object_id = {})
    {
        if (object == object_t::actor)
            return services.get_required<fw::actor_client_t> ()
              .request (fw::actor_id_t (std::string (
                          object_id.empty () ? std::string_view (created_actor) : object_id)),
                        probe_t{})
              .timeout (wait_budget)
              .async<probe_t> ()
              .result ();
        if (object == object_t::user_spot)
            return services.get_required<fw::route_client_t> ()
              .request_to_spot (fw::spot_id_t (object_id.empty () ? created_room : object_id),
                                probe_t{})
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
    void expect_new_object (object_t object, std::string_view object_id = {})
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
        const auto again = create (caller (), object, object_id);
        ASSERT_TRUE (again.succeeded) << again.message;
        EXPECT_TRUE (again.created);
        const auto reply = ask (caller (), object, object_id);
        ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
        EXPECT_EQ (before + 1, reply.value ().value);
    }
};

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

TEST_P (LocationOutageDuringCreation, SameIdWaitsForDiscardedLocalCleanup)
{
    const auto [object, remote] = GetParam ();
    if (object == object_t::instance_spot)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    gate->on_enter = [this, object] { store->watch (key_of (object), false); };
    gate->hold_next = true;
    auto pending =
      std::async (std::launch::async, [this, object] { return create (caller (), object); });
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    const auto key = key_of (object);
    const auto reserved = read (key);
    ASSERT_TRUE (reserved);
    ASSERT_EQ (fw::placement_allocation_state_t::reserved, reserved->allocation.state);

    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget));
    const auto outcome = pending.get ();
    ASSERT_FALSE (outcome.succeeded) << outcome.message;
    ASSERT_EQ (fw::framework_error_kind_t::unavailable, outcome.error) << outcome.message;
    ASSERT_TRUE (renew_until_removed (key));

    gate->hold_cleanup_next = true;
    std::promise<void> reservation_written;
    auto reservation_write_task = reservation_written.get_future ();
    store->watch (key, false, [&reservation_written] { reservation_written.set_value (); });
    std::promise<void> submitted;
    auto submitted_task = submitted.get_future ();
    auto retry = std::async (std::launch::async, [this, object, &submitted, gate = gate] {
        auto result = create (caller (), object, {}, creation_timeout,
                              [&submitted] { submitted.set_value (); });
        gate->cleanup_or_retry.complete (fw::result_t<cleanup_race_t>::success (
          cleanup_race_t::create_completed));
        return result;
    });
    ASSERT_EQ (std::future_status::ready, submitted_task.wait_for (wait_budget));
    ASSERT_EQ (std::future_status::ready, reservation_write_task.wait_for (wait_budget));
    const auto next_reservation = read (key);
    ASSERT_TRUE (next_reservation);
    ASSERT_GT (next_reservation->object_generation, reserved->object_generation);
    const bool waited_while_old_callback_ran =
      retry.wait_for (std::chrono::milliseconds (0)) == std::future_status::timeout;

    // The original application callback still owns the old Actor/Spot at this point.
    gate->release ();
    const auto phase = gate->cleanup_or_retry.task ().result_for (wait_budget);
    ASSERT_TRUE (phase && *phase);
    if (phase->value () == cleanup_race_t::create_completed) {
        gate->release_cleanup ();
        ASSERT_EQ (std::future_status::ready, retry.wait_for (wait_budget));
        const auto rejected = retry.get ();
        EXPECT_TRUE (waited_while_old_callback_ran);
        ADD_FAILURE () << "new generation completed before old local cleanup entered";
        (void) rejected;
        return;
    }
    EXPECT_TRUE (waited_while_old_callback_ran);
    EXPECT_EQ (std::future_status::timeout, retry.wait_for (std::chrono::milliseconds (0)));

    const auto other_id = object == object_t::actor ? created_other_actor : created_other_room;
    const auto other = create (caller (), object, other_id);
    ASSERT_TRUE (other.succeeded) << other.message;
    ASSERT_TRUE (other.created);
    const auto other_reply = ask (caller (), object, other_id);
    ASSERT_TRUE (other_reply) << (other_reply.error () ? other_reply.error ()->what () : "");

    gate->release_cleanup ();
    ASSERT_EQ (std::future_status::ready, retry.wait_for (wait_budget));
    const auto recreated = retry.get ();
    ASSERT_TRUE (recreated.succeeded) << recreated.message;
    ASSERT_TRUE (recreated.created);
    const auto reply = ask (caller (), object);
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
    EXPECT_EQ (other_reply.value ().value + 1, reply.value ().value);
    if (object == object_t::actor) {
        auto &route_mesh = dynamic_cast<fw::runtime::route_mesh_runtime_service_t &> (
          owner_services->get_required<fw::route_mesh_runtime_t> ());
        auto mesh =
          fw::runtime::route_mesh_runtime_service_test_access_t::node (route_mesh, creation_mesh);
        ASSERT_TRUE (mesh);
        EXPECT_EQ (fw::runtime::stateful::stateful_error_t::generation_stale,
                   mesh->native_node ()
                     .destroy_application_actor_async (created_actor, reserved->object_generation)
                     .result ()
                     .value ());
        const auto still_live = ask (caller (), object);
        ASSERT_TRUE (still_live) << (still_live.error () ? still_live.error ()->what () : "");
        EXPECT_EQ (reply.value ().value, still_live.value ().value);
    }
}

TEST_P (LocationOutageDuringCreation, SameIdWaitUsesItsDeadline)
{
    const auto [object, remote] = GetParam ();
    if (object == object_t::instance_spot)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    gate->on_enter = [this, object] { store->watch (key_of (object), false); };
    gate->hold_next = true;
    auto pending =
      std::async (std::launch::async, [this, object] { return create (caller (), object); });
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    const auto key = key_of (object);
    ASSERT_TRUE (read (key));
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget));
    ASSERT_FALSE (pending.get ().succeeded);
    ASSERT_TRUE (renew_until_removed (key));

    std::promise<void> reservation_written;
    auto reservation_write_task = reservation_written.get_future ();
    store->watch (key, false, [&reservation_written] { reservation_written.set_value (); });
    std::promise<void> submitted;
    auto submitted_task = submitted.get_future ();
    auto retry = std::async (std::launch::async, [this, object, &submitted] {
        return create (caller (), object, {}, std::chrono::milliseconds (250),
                       [&submitted] { submitted.set_value (); });
    });
    ASSERT_EQ (std::future_status::ready, submitted_task.wait_for (wait_budget));
    ASSERT_EQ (std::future_status::ready, reservation_write_task.wait_for (wait_budget));
    ASSERT_EQ (std::future_status::ready, retry.wait_for (wait_budget));
    const auto expired = retry.get ();
    EXPECT_FALSE (expired.succeeded);
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, expired.error) << expired.message;
    EXPECT_FALSE (read (key));
    gate->release ();
}

TEST_P (LocationOutageDuringCreation, SameIdWaitIsReleasedWhenOldCleanupFails)
{
    const auto [object, remote] = GetParam ();
    if (object == object_t::instance_spot)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    gate->on_enter = [this, object] { store->watch (key_of (object), false); };
    gate->hold_next = true;
    auto pending =
      std::async (std::launch::async, [this, object] { return create (caller (), object); });
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    const auto key = key_of (object);
    ASSERT_TRUE (read (key));
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget));
    ASSERT_FALSE (pending.get ().succeeded);
    ASSERT_TRUE (renew_until_removed (key));

    gate->hold_cleanup_next = true;
    gate->fail_cleanup_next = true;
    std::promise<void> reservation_written;
    auto reservation_write_task = reservation_written.get_future ();
    store->watch (key, false, [&reservation_written] { reservation_written.set_value (); });
    std::promise<void> submitted;
    auto submitted_task = submitted.get_future ();
    auto retry = std::async (std::launch::async, [this, object, &submitted, gate = gate] {
        auto result = create (caller (), object, {}, creation_timeout,
                              [&submitted] { submitted.set_value (); });
        gate->cleanup_or_retry.complete (fw::result_t<cleanup_race_t>::success (
          cleanup_race_t::create_completed));
        return result;
    });
    ASSERT_EQ (std::future_status::ready, submitted_task.wait_for (wait_budget));
    ASSERT_EQ (std::future_status::ready, reservation_write_task.wait_for (wait_budget));
    gate->release ();
    const auto phase = gate->cleanup_or_retry.task ().result_for (wait_budget);
    ASSERT_TRUE (phase && *phase);
    if (phase->value () == cleanup_race_t::create_completed) {
        gate->release_cleanup ();
        ASSERT_EQ (std::future_status::ready, retry.wait_for (wait_budget));
        const auto rejected = retry.get ();
        ADD_FAILURE () << "new generation completed before cleanup failure was exercised";
        (void) rejected;
        return;
    }
    gate->release_cleanup ();

    ASSERT_EQ (std::future_status::ready, retry.wait_for (wait_budget));
    const auto outcome = retry.get ();
    // Cleanup failure must wake the waiter; the retry reports the local object's actual state.
    EXPECT_TRUE (outcome.succeeded || outcome.error == fw::framework_error_kind_t::unavailable)
      << outcome.message;
    if (!outcome.succeeded)
        EXPECT_FALSE (read (key));
}

TEST_P (LocationOutageDuringCreation, SameIdWaitEndsWhenHostShutsDown)
{
    const auto [object, remote] = GetParam ();
    if (object == object_t::instance_spot)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    gate->on_enter = [this, object] { store->watch (key_of (object), false); };
    gate->hold_next = true;
    auto pending =
      std::async (std::launch::async, [this, object] { return create (caller (), object); });
    const auto entered = gate->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (entered && *entered);
    const auto key = key_of (object);
    ASSERT_TRUE (read (key));
    ASSERT_NO_FATAL_FAILURE (lose_lease ());
    ASSERT_EQ (std::future_status::ready, pending.wait_for (wait_budget));
    ASSERT_FALSE (pending.get ().succeeded);
    ASSERT_TRUE (renew_until_removed (key));

    std::promise<void> reservation_written;
    auto reservation_write_task = reservation_written.get_future ();
    store->watch (key, false, [&reservation_written] { reservation_written.set_value (); });
    std::promise<void> submitted;
    auto submitted_task = submitted.get_future ();
    auto retry = std::async (std::launch::async, [this, object, &submitted] {
        return create (caller (), object, {}, creation_timeout,
                       [&submitted] { submitted.set_value (); });
    });
    ASSERT_EQ (std::future_status::ready, submitted_task.wait_for (wait_budget));
    ASSERT_EQ (std::future_status::ready, reservation_write_task.wait_for (wait_budget));
    auto shutdown = std::async (std::launch::async,
                                [this] { return owner.app.shutdown (wait_budget).result (); });
    ASSERT_EQ (std::future_status::ready, retry.wait_for (wait_budget));
    const auto stopped = retry.get ();
    EXPECT_FALSE (stopped.succeeded);
    EXPECT_EQ (fw::framework_error_kind_t::shutting_down, stopped.error) << stopped.message;
    EXPECT_FALSE (read (key));

    gate->release ();
    ASSERT_EQ (std::future_status::ready, shutdown.wait_for (wait_budget));
    EXPECT_TRUE (shutdown.get ());
}

TEST_P (LocationOutageDuringCreation, SuccessfulObjectCanBeCreatedAgainAfterLocalRemoval)
{
    const auto [object, remote] = GetParam ();
    if (object == object_t::instance_spot)
        GTEST_SKIP ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto key = key_of (object);
    const auto initial = create (caller (), object);
    ASSERT_TRUE (initial.succeeded) << initial.message;
    ASSERT_TRUE (initial.created);
    const auto first = read (key);
    ASSERT_TRUE (first);
    ASSERT_EQ (fw::placement_allocation_state_t::active, first->allocation.state);
    if (object == object_t::actor) {
        const auto actor = caller ()
                             .get_required<fw::actor_manager_t> ()
                             .find (fw::actor_id_t (created_actor))
                             .result ();
        ASSERT_TRUE (actor);
        ASSERT_TRUE (actor.value ());
        ASSERT_TRUE (
          caller ().get_required<fw::actor_manager_t> ().destroy (*actor.value ()).result ());
    } else {
        const auto spot = caller ()
                            .get_required<fw::spot_manager_t> ()
                            .find (fw::spot_id_t (created_room))
                            .result ();
        ASSERT_TRUE (spot);
        ASSERT_TRUE (spot.value ());
        ASSERT_TRUE (
          caller ().get_required<fw::spot_manager_t> ().close (*spot.value ()).result ());
    }

    const auto recreated = create (caller (), object);
    ASSERT_TRUE (recreated.succeeded) << recreated.message;
    EXPECT_TRUE (recreated.created);
    const auto next = read (key);
    ASSERT_TRUE (next);
    EXPECT_GT (next->object_generation, first->object_generation);
}

TEST_P (LocationOutageDuringCreation, ReadyReplyArrivesAfterTheDiscard)
{
    const auto [object, remote] = GetParam ();
    ASSERT_NO_FATAL_FAILURE (start_hosts (remote));
    const auto key = key_of (object);
    // The next write of the authority after the application callback records Ready.
    gate->on_enter = [this, key] { store->watch (key, true); };
    auto pending = std::async (std::launch::async,
                               [this, object = object] { return create (caller (), object); });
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
    if (object == object_t::actor) {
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
    auto pending = std::async (std::launch::async,
                               [this, object = object] { return create (caller (), object); });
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
    // The requester may find the recorded result of an Actor creation. Nobody else does.
    if (object != object_t::actor || !outcome.succeeded) {
        EXPECT_FALSE (outcome.succeeded);
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, outcome.error) << outcome.message;
    }
    EXPECT_TRUE (renew_until_removed (key)) << "the Ready record that nobody confirmed must go";
    expect_new_object (object);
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
    const auto refused = create (caller (), other);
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
} // namespace
} // namespace zlink::framework::test::actor_maintenance_join

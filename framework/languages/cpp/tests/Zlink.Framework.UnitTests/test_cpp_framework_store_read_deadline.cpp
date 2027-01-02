/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/spot_host_relocation_fixture.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

// Spec: Submit & completion §9, Actor model §6.2, Spot address messaging §3 and §5.
// Verifies that Actor creation, User Spot creation, and Instance Spot requests
// complete with DeadlineExceeded at the caller deadline when Location Store operations
// do not respond, and that late Store responses do not disturb completed calls or state.
namespace
{
struct ping_request_t
{
    static constexpr const char *packet_name = "store-deadline-ping";
    int value = 0;
};

struct pong_reply_t
{
    static constexpr const char *packet_name = "store-deadline-pong";
    int value = 0;
};
} // namespace

template <> struct zlink::json::dto_traits<ping_request_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &ping_request_t::value)};
};

template <> struct zlink::json::dto_traits<pong_reply_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &pong_reply_t::value)};
};

namespace
{
namespace fw = zlink::framework;
namespace rt = fw::runtime;
using namespace std::chrono_literals;
using fw::test::spot_host_relocation::host_t;
using gate_t = fw::task_completion_source_t<void>;

constexpr auto mesh_name = "store-deadline-mesh";
constexpr auto node_rid = "store-deadline-node";
constexpr auto actor_type = "deadline-actor";
constexpr auto user_spot_type = "deadline-user-spot";
constexpr auto instance_spot_type = "deadline-instance-spot";
constexpr auto caller_timeout = 120ms;
constexpr auto completion_guard = 2500ms;

std::string actor_authority_key (std::string_view id)
{
    return std::string ("authority") + '\0' + "actor" + '\0' + std::string (id);
}

std::string spot_authority_key (std::string_view id)
{
    return std::string ("authority") + '\0' + "spot" + '\0' + std::string (id);
}

bool is_creation_terminal_key (std::string_view key)
{
    static const std::string prefix = std::string ("creation-terminal") + '\0';
    return key.starts_with (prefix);
}

bool is_owner_lease_key (std::string_view key)
{
    static const std::string prefix = std::string ("owner-lease") + '\0';
    return key.starts_with (prefix);
}

bool is_mesh_node_prefix (std::string_view prefix)
{
    static const std::string expected = std::string ("mesh-node") + '\0';
    return prefix.starts_with (expected);
}

bool writes_key (const fw::store_write_request_t &request, std::string_view key)
{
    for (const auto &mutation : request.mutations) {
        if (const auto *put = std::get_if<fw::store_put_t> (&mutation)) {
            if (put->key.value == key)
                return true;
        }
        if (const auto *del = std::get_if<fw::store_delete_t> (&mutation)) {
            if (del->key.value == key)
                return true;
        }
    }
    return false;
}

bool is_reserve_write (const fw::store_write_request_t &request, std::string_view key)
{
    if (!writes_key (request, key))
        return false;
    for (const auto &condition : request.conditions) {
        if (const auto *missing = std::get_if<fw::store_missing_condition_t> (&condition)) {
            if (missing->key.value == key)
                return true;
        }
    }
    return false;
}

class stalling_location_store_t final : public fw::location_store_t
{
  public:
    struct stall_control_t
    {
        std::shared_ptr<gate_t> entered = std::make_shared<gate_t> ();
        std::shared_ptr<gate_t> release = std::make_shared<gate_t> ();
        std::atomic<int> hits{0};

        bool wait_entered (std::chrono::milliseconds budget = 3000ms) const
        {
            return entered->task ().result_for (budget).has_value ();
        }

        void unblock () const { (void) release->complete (fw::result_t<void>::success ()); }
    };

    void clear_hooks ()
    {
        const std::lock_guard lock (_mutex);
        _on_read = nullptr;
        _on_write = nullptr;
        _on_scan = nullptr;
        _conflict_once = nullptr;
        _missing_owner_leases = false;
    }

    void set_missing_owner_leases (bool missing)
    {
        const std::lock_guard lock (_mutex);
        _missing_owner_leases = missing;
    }

    std::shared_ptr<stall_control_t>
    stall_read_matching (std::function<bool (std::string_view)> pred, int on_hit = 1)
    {
        auto control = std::make_shared<stall_control_t> ();
        const std::lock_guard lock (_mutex);
        _on_read = [pred = std::move (pred), on_hit,
                    control] (std::string_view key) -> std::shared_ptr<stall_control_t> {
            if (!pred (key))
                return nullptr;
            const int hit = control->hits.fetch_add (1, std::memory_order_acq_rel) + 1;
            return hit == on_hit ? control : nullptr;
        };
        return control;
    }

    std::shared_ptr<stall_control_t>
    stall_write_matching (std::function<bool (const fw::store_write_request_t &)> pred,
                          int on_hit = 1)
    {
        auto control = std::make_shared<stall_control_t> ();
        const std::lock_guard lock (_mutex);
        _on_write =
          [pred = std::move (pred), on_hit,
           control] (const fw::store_write_request_t &request) -> std::shared_ptr<stall_control_t> {
            if (!pred (request))
                return nullptr;
            const int hit = control->hits.fetch_add (1, std::memory_order_acq_rel) + 1;
            return hit == on_hit ? control : nullptr;
        };
        return control;
    }

    void set_write_conflict_once (std::function<bool (const fw::store_write_request_t &)> pred)
    {
        const std::lock_guard lock (_mutex);
        _conflict_once = std::move (pred);
    }

    std::shared_ptr<stall_control_t>
    stall_scan_matching (std::function<bool (std::string_view)> pred, int on_hit = 1)
    {
        auto control = std::make_shared<stall_control_t> ();
        const std::lock_guard lock (_mutex);
        _on_scan = [pred = std::move (pred), on_hit,
                    control] (std::string_view prefix) -> std::shared_ptr<stall_control_t> {
            if (!pred (prefix))
                return nullptr;
            const int hit = control->hits.fetch_add (1, std::memory_order_acq_rel) + 1;
            return hit == on_hit ? control : nullptr;
        };
        return control;
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        std::shared_ptr<stall_control_t> control;
        bool missing_lease = false;
        {
            const std::lock_guard lock (_mutex);
            if (_on_read)
                control = _on_read (key.value);
            missing_lease = _missing_owner_leases && is_owner_lease_key (key.value);
        }
        if (control) {
            (void) control->entered->complete (fw::result_t<void>::success ());
            co_await control->release->task ();
        }
        if (missing_lease)
            co_return fw::store_missing_t{std::chrono::system_clock::now ()};
        co_return co_await _inner.read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        std::shared_ptr<stall_control_t> control;
        bool force_conflict = false;
        {
            const std::lock_guard lock (_mutex);
            if (_conflict_once && _conflict_once (request)) {
                force_conflict = true;
                _conflict_once = nullptr;
            } else if (_on_write) {
                control = _on_write (request);
            }
        }
        if (force_conflict)
            co_return fw::store_write_conflict_t{};
        if (control) {
            (void) control->entered->complete (fw::result_t<void>::success ());
            co_await control->release->task ();
        }
        co_return co_await _inner.write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        std::shared_ptr<stall_control_t> control;
        {
            const std::lock_guard lock (_mutex);
            if (_on_scan)
                control = _on_scan (request.prefix);
        }
        if (control) {
            (void) control->entered->complete (fw::result_t<void>::success ());
            co_await control->release->task ();
        }
        co_return co_await _inner.scan (std::move (request));
    }

    rt::in_memory_location_store_t &inner () { return _inner; }

  private:
    std::mutex _mutex;
    std::function<std::shared_ptr<stall_control_t> (std::string_view)> _on_read;
    std::function<std::shared_ptr<stall_control_t> (const fw::store_write_request_t &)> _on_write;
    std::function<bool (const fw::store_write_request_t &)> _conflict_once;
    std::function<std::shared_ptr<stall_control_t> (std::string_view)> _on_scan;
    bool _missing_owner_leases = false;
    rt::in_memory_location_store_t _inner;
};

class deadline_actor_t final : public fw::actor_t
{
  public:
    explicit deadline_actor_t (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

  private:
    fw::actor_context_t _context;
};

class deadline_entry_spot_t final : public fw::entry_spot_t<deadline_actor_t>
{
  public:
    explicit deadline_entry_spot_t (fw::entry_spot_context_t context) :
        _context (std::move (context))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    fw::task_t<fw::actor_create_response_t> on_create_actor (deadline_actor_t &,
                                                             const fw::message_t &) override
    {
        co_return fw::actor_create_response_t::accept ();
    }
    fw::task_t<void> on_actor_joined (deadline_actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (deadline_actor_t &) override { co_return; }
    fw::task_t<void> on_disconnect_actor (deadline_actor_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
};

class deadline_actor_factory_t final : public fw::actor_factory_t<deadline_actor_t>
{
  public:
    fw::task_t<std::shared_ptr<deadline_actor_t>> create (fw::actor_context_t context,
                                                          std::stop_token) override
    {
        co_return std::make_shared<deadline_actor_t> (std::move (context));
    }
};

class deadline_user_spot_t final : public fw::spot_t<deadline_actor_t>
{
  public:
    explicit deadline_user_spot_t (fw::spot_context_t context) : _context (std::move (context)) {}
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (deadline_actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (deadline_actor_t &) override { co_return; }

  private:
    fw::spot_context_t _context;
};

class deadline_instance_spot_t final : public fw::instance_spot_t
{
  public:
    explicit deadline_instance_spot_t (fw::instance_spot_context_t context) :
        _context (std::move (context))
    {
    }
    fw::instance_spot_context_t &context () noexcept override { return _context; }
    const fw::instance_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_handler<&deadline_instance_spot_t::on_ping> ();
    }
    fw::task_t<pong_reply_t> on_ping (const ping_request_t &req)
    {
        co_return pong_reply_t{req.value + 1};
    }

  private:
    fw::instance_spot_context_t _context;
};

struct deadline_test_host_t
{
    explicit deadline_test_host_t (
      std::shared_ptr<stalling_location_store_t> shared_store = nullptr) :
        store (shared_store ? std::move (shared_store)
                            : std::make_shared<stalling_location_store_t> ())
    {
        auto &options = host.app.add_zlink_framework ();
        options.add_location_store (store);
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (node_rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<deadline_entry_spot_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<deadline_entry_spot_t> (std::move (context));
          })
          .add_actor_factory<deadline_actor_t, deadline_actor_factory_t> (
            actor_type, std::make_shared<deadline_actor_factory_t> (),
            [] (auto &factory) { factory.disable_relocation (); })
          .add_spot_factory<deadline_user_spot_t> (
            user_spot_type,
            [] (fw::spot_context_t context) {
                return std::make_shared<deadline_user_spot_t> (std::move (context));
            },
            [] (auto &factory) { factory.disable_relocation (); })
          .add_instance_spot_factory<deadline_instance_spot_t> (
            instance_spot_type,
            [] (fw::instance_spot_context_t context) {
                return std::make_shared<deadline_instance_spot_t> (std::move (context));
            },
            [] (auto &factory) { factory.disable_relocation (); });
    }

    ~deadline_test_host_t () { store->clear_hooks (); }

    bool start ()
    {
        if (!host.start ())
            return false;
        services.emplace (host.app.advanced ().services ().build_provider ());
        services->get_required<fw::location_repository_t> ().configure_release_wait (0ms);
        route.emplace (host.app.advanced ().zlink ().route_client (
          services->get_required<fw::serializer_registry_t> ()));
        return true;
    }

    fw::actor_manager_t &actors () { return services->get_required<fw::actor_manager_t> (); }
    fw::spot_manager_t &spots () { return services->get_required<fw::spot_manager_t> (); }
    fw::route_client_t &client () { return *route; }

    std::shared_ptr<stalling_location_store_t> store;
    host_t host;
    std::optional<fw::service_provider_t> services;
    std::optional<fw::route_client_t> route;
};

template <typename T>
void expect_error_and_release (
  fw::task_t<T> task,
  const std::shared_ptr<stalling_location_store_t::stall_control_t> &stall,
  stalling_location_store_t &store,
  fw::framework_error_kind_t expected_kind,
  bool release_after = true)
{
    ASSERT_TRUE (stall->wait_entered ()) << "Expected Store operation was not reached";
    const auto observed = task.result_for (completion_guard);
    store.clear_hooks ();
    if (!observed.has_value ()) {
        stall->unblock ();
        (void) task.result_for (5000ms);
        FAIL () << "Operation did not complete within caller deadline while Store was stalled";
    }
    ASSERT_FALSE (observed->has_value ());
    EXPECT_EQ (expected_kind, observed->error_kind ())
      << (observed->error () ? observed->error ()->what () : "");
    if (observed->error ()) {
        EXPECT_EQ (std::string::npos,
                   std::string (observed->error ()->what ()).find ("Location coordinator"));
    }
    if (release_after) {
        // Late Store completion after caller already finished must not disturb completed state.
        stall->unblock ();
        std::this_thread::sleep_for (30ms);
        EXPECT_EQ (expected_kind, observed->error_kind ());
    }
}

TEST (StoreReadDeadline, CreateActorCompletesAtDeadlineWhenTerminalReadStalls)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const auto stall = env.store->stall_read_matching (is_creation_terminal_key);
    auto pending = env.actors ()
                     .create (fw::actor_id_t ("actor-term-stall"), actor_type)
                     .timeout (caller_timeout)
                     .async ();
    expect_error_and_release (std::move (pending), stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded);

    const auto healthy = env.actors ()
                           .create (fw::actor_id_t ("actor-term-healthy"), actor_type)
                           .timeout (3000ms)
                           .async ()
                           .result_for (5000ms);
    ASSERT_TRUE (healthy.has_value () && healthy->has_value ());
}

TEST (StoreReadDeadline, CreateActorCompletesAtDeadlineWhenAuthorityReadStalls)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const std::string key = actor_authority_key ("actor-auth-stall");
    const auto stall =
      env.store->stall_read_matching ([key] (std::string_view k) { return k == key; });
    auto pending = env.actors ()
                     .create (fw::actor_id_t ("actor-auth-stall"), actor_type)
                     .timeout (caller_timeout)
                     .async ();
    expect_error_and_release (std::move (pending), stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded);
}

TEST (StoreReadDeadline, CreateActorCompletesAtDeadlineWhenOwnerLeaseReadStalls)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const auto seeded = env.actors ()
                          .create (fw::actor_id_t ("actor-lease-stall"), actor_type)
                          .timeout (3000ms)
                          .async ()
                          .result_for (5000ms);
    ASSERT_TRUE (seeded.has_value () && seeded->has_value ());

    const auto stall = env.store->stall_read_matching (is_owner_lease_key);
    auto pending = env.actors ()
                     .get_or_create (fw::actor_id_t ("actor-lease-stall"), actor_type)
                     .timeout (caller_timeout)
                     .async ();
    expect_error_and_release (std::move (pending), stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded);
}

TEST (StoreReadDeadline, CreateActorEndedReservationReleaseStallDoesNotDeleteNewerAuthority)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const auto seeded = env.actors ()
                          .create (fw::actor_id_t ("actor-release-stall"), actor_type)
                          .timeout (3000ms)
                          .async ()
                          .result_for (5000ms);
    ASSERT_TRUE (seeded.has_value () && seeded->has_value ());

    const std::string key = actor_authority_key ("actor-release-stall");
    env.store->set_missing_owner_leases (true);
    const auto stall = env.store->stall_write_matching (
      [key] (const fw::store_write_request_t &req) { return writes_key (req, key); });
    auto pending = env.actors ()
                     .get_or_create (fw::actor_id_t ("actor-release-stall"), actor_type)
                     .timeout (caller_timeout)
                     .async ();
    expect_error_and_release (std::move (pending), stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded, false);

    // Replace the ended authority with a newer store version before the stalled release runs.
    const auto current = env.store->inner ().read ({key}).result ();
    ASSERT_TRUE (current.has_value ());
    const auto *found = std::get_if<fw::store_found_t> (&current.value ());
    ASSERT_NE (nullptr, found);
    fw::store_write_request_t rewrite;
    rewrite.conditions.push_back (fw::store_version_condition_t{{key}, found->value.version});
    rewrite.mutations.push_back (fw::store_put_t{{key}, found->value.bytes, std::nullopt});
    const auto rewritten = env.store->inner ().write (std::move (rewrite)).result ();
    ASSERT_TRUE (rewritten.has_value ()
                 && std::holds_alternative<fw::store_write_applied_t> (rewritten.value ()));

    // Unblock the late release; its CAS version no longer matches, so the newer authority survives.
    stall->unblock ();
    std::this_thread::sleep_for (40ms);
    const auto after = env.store->inner ().read ({key}).result ();
    ASSERT_TRUE (after.has_value ());
    EXPECT_TRUE (std::holds_alternative<fw::store_found_t> (after.value ()));
}

TEST (StoreReadDeadline, CreateUserSpotCompletesAtDeadlineWhenAuthorityReadStalls)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const std::string key = spot_authority_key ("user-spot-auth-stall");
    const auto stall =
      env.store->stall_read_matching ([key] (std::string_view k) { return k == key; });
    auto pending = env.spots ()
                     .get_or_create (fw::spot_id_t ("user-spot-auth-stall"), user_spot_type)
                     .timeout (caller_timeout)
                     .async ();
    expect_error_and_release (std::move (pending), stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded);

    const auto healthy = env.spots ()
                           .get_or_create (fw::spot_id_t ("user-spot-healthy"), user_spot_type)
                           .timeout (3000ms)
                           .async ()
                           .result_for (5000ms);
    ASSERT_TRUE (healthy.has_value () && healthy->has_value ());
}

TEST (StoreReadDeadline, CreateUserSpotCompletesAtDeadlineWhenOwnerLeaseReadStalls)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const auto seeded = env.spots ()
                          .get_or_create (fw::spot_id_t ("user-spot-lease-stall"), user_spot_type)
                          .timeout (3000ms)
                          .async ()
                          .result_for (5000ms);
    ASSERT_TRUE (seeded.has_value () && seeded->has_value ());

    const auto stall = env.store->stall_read_matching (is_owner_lease_key);
    auto pending = env.spots ()
                     .get_or_create (fw::spot_id_t ("user-spot-lease-stall"), user_spot_type)
                     .timeout (caller_timeout)
                     .async ();
    expect_error_and_release (std::move (pending), stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded);
}

TEST (StoreReadDeadline, CreateUserSpotCompletesAtDeadlineWhenEndedReservationReleaseStalls)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const auto seeded = env.spots ()
                          .get_or_create (fw::spot_id_t ("user-spot-release-stall"), user_spot_type)
                          .timeout (3000ms)
                          .async ()
                          .result_for (5000ms);
    ASSERT_TRUE (seeded.has_value () && seeded->has_value ());

    const std::string key = spot_authority_key ("user-spot-release-stall");
    env.store->set_missing_owner_leases (true);
    const auto stall = env.store->stall_write_matching (
      [key] (const fw::store_write_request_t &req) { return writes_key (req, key); });
    auto pending = env.spots ()
                     .get_or_create (fw::spot_id_t ("user-spot-release-stall"), user_spot_type)
                     .timeout (caller_timeout)
                     .async ();
    expect_error_and_release (std::move (pending), stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded);
}

TEST (StoreReadDeadline, CreateUserSpotKeepsUnavailableWhenRacedReadHitsDeadline)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const std::string key = spot_authority_key ("user-spot-raced-stall");
    // 1st read is the source loop top (Missing); placement finds no target for the unregistered
    // type and reaches the raced authority read (2nd read). When that read hits deadline, the
    // caller still observes Unavailable rather than DeadlineExceeded.
    const auto stall =
      env.store->stall_read_matching ([key] (std::string_view k) { return k == key; }, 2);
    auto pending = env.spots ()
                     .get_or_create (fw::spot_id_t ("user-spot-raced-stall"), "unregistered-type")
                     .timeout (caller_timeout)
                     .async ();
    expect_error_and_release (std::move (pending), stall, *env.store,
                              fw::framework_error_kind_t::unavailable);
}

TEST (StoreReadDeadline, InstanceSpotRequestCompletesAtDeadlineWhenTargetLookupStalls)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const auto stall = env.store->stall_scan_matching (is_mesh_node_prefix);
    auto pending = env.client ()
                     .request_to_spot (fw::spot_id_t ("inst-target-stall"), ping_request_t{10})
                     .instance_spot (instance_spot_type)
                     .timeout (caller_timeout)
                     .async<pong_reply_t> ();
    expect_error_and_release (std::move (pending), stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded);

    const auto healthy =
      env.client ()
        .request_to_spot (fw::spot_id_t ("inst-target-healthy"), ping_request_t{20})
        .instance_spot (instance_spot_type)
        .timeout (3000ms)
        .async<pong_reply_t> ()
        .result_for (5000ms);
    ASSERT_TRUE (healthy.has_value () && healthy->has_value ());
    EXPECT_EQ (21, healthy->value ().value);
}

TEST (StoreReadDeadline, InstanceSpotRequestCompletesAtDeadlineWhenCreatingAuthorityPollStalls)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const std::string key = spot_authority_key ("inst-creating-stall");
    // Hold the first request's Ready commit so the authority remains in Creating state.
    const auto commit_stall =
      env.store->stall_write_matching ([key] (const fw::store_write_request_t &req) {
          return writes_key (req, key) && !is_reserve_write (req, key);
      });
    auto first = env.client ()
                   .request_to_spot (fw::spot_id_t ("inst-creating-stall"), ping_request_t{1})
                   .instance_spot (instance_spot_type)
                   .timeout (5000ms)
                   .async<pong_reply_t> ();
    ASSERT_TRUE (commit_stall->wait_entered ());

    // Second caller sees Creating on its first read (resolve_request_spot_address),
    // then stalls on the second read inside await_instance_creation_authority.
    const auto poll_stall =
      env.store->stall_read_matching ([key] (std::string_view k) { return k == key; }, 2);
    auto second = env.client ()
                    .request_to_spot (fw::spot_id_t ("inst-creating-stall"), ping_request_t{2})
                    .instance_spot (instance_spot_type)
                    .timeout (caller_timeout)
                    .async<pong_reply_t> ();
    expect_error_and_release (std::move (second), poll_stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded);

    commit_stall->unblock ();
    const auto first_result = first.result_for (5000ms);
    ASSERT_TRUE (first_result.has_value () && first_result->has_value ());
    EXPECT_EQ (2, first_result->value ().value);
}

TEST (StoreReadDeadline, InstanceSpotRequestCompletesAtDeadlineWhenMovingRetryResolveStalls)
{
    deadline_test_host_t env;
    ASSERT_TRUE (env.start ());

    const std::string key = spot_authority_key ("inst-moving-stall");
    // Force a single reserve conflict -> target replies SPOT_MOVING -> source retries and
    // hits the SPOT_MOVING retry resolve_spot_address on the 3rd authority read.
    env.store->set_write_conflict_once (
      [key] (const fw::store_write_request_t &req) { return is_reserve_write (req, key); });
    const auto retry_stall =
      env.store->stall_read_matching ([key] (std::string_view k) { return k == key; }, 3);
    auto pending = env.client ()
                     .request_to_spot (fw::spot_id_t ("inst-moving-stall"), ping_request_t{5})
                     .instance_spot (instance_spot_type)
                     .timeout (caller_timeout)
                     .async<pong_reply_t> ();
    expect_error_and_release (std::move (pending), retry_stall, *env.store,
                              fw::framework_error_kind_t::deadline_exceeded);
}

TEST (StoreReadDeadline, LateStoreResponseAfterHostShutdownIsSafe)
{
    auto store = std::make_shared<stalling_location_store_t> ();
    std::shared_ptr<stalling_location_store_t::stall_control_t> scan_stall;
    std::shared_ptr<stalling_location_store_t::stall_control_t> actor_stall;
    std::shared_ptr<stalling_location_store_t::stall_control_t> spot_stall;
    {
        deadline_test_host_t env (store);
        ASSERT_TRUE (env.start ());

        scan_stall = store->stall_scan_matching (is_mesh_node_prefix);
        auto inst_req = env.client ()
                          .request_to_spot (fw::spot_id_t ("inst-shutdown-late"), ping_request_t{1})
                          .instance_spot (instance_spot_type)
                          .timeout (caller_timeout)
                          .async<pong_reply_t> ();
        expect_error_and_release (std::move (inst_req), scan_stall, *store,
                                  fw::framework_error_kind_t::deadline_exceeded, false);

        const std::string actor_key = actor_authority_key ("actor-shutdown-late");
        actor_stall =
          store->stall_read_matching ([actor_key] (std::string_view k) { return k == actor_key; });
        auto actor_req = env.actors ()
                           .create (fw::actor_id_t ("actor-shutdown-late"), actor_type)
                           .timeout (caller_timeout)
                           .async ();
        expect_error_and_release (std::move (actor_req), actor_stall, *store,
                                  fw::framework_error_kind_t::deadline_exceeded, false);

        const std::string spot_key = spot_authority_key ("spot-shutdown-late");
        spot_stall =
          store->stall_read_matching ([spot_key] (std::string_view k) { return k == spot_key; });
        auto spot_req = env.spots ()
                          .get_or_create (fw::spot_id_t ("spot-shutdown-late"), user_spot_type)
                          .timeout (caller_timeout)
                          .async ();
        expect_error_and_release (std::move (spot_req), spot_stall, *store,
                                  fw::framework_error_kind_t::deadline_exceeded, false);
    }
    // Host is now completely shut down and destroyed; unblock all abandoned Store operations.
    scan_stall->unblock ();
    actor_stall->unblock ();
    spot_stall->unblock ();
    std::this_thread::sleep_for (50ms);
}

} // namespace

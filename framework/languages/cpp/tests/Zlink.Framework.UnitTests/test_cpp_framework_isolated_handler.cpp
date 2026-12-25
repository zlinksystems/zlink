/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/discarded_authority_fixture.hpp"
#include "../support/location_runtime_wait.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "../support/provider_location_repository_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <set>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime
{
namespace
{
enum class isolated_t
{
    user_spot,
    user_spot_member, // The Spot is isolated while a handler of its member Actor runs.
    instance_spot,
    actor
};

// Passes internal work to the manual scheduler until a test refuses it.
class refusing_executor_t final : public offload_executor_t
{
  public:
    explicit refusing_executor_t (std::shared_ptr<test::manual_internal_scheduler_t> scheduler) :
        offload_executor_t (1, "refusing"), _scheduler (std::move (scheduler))
    {
    }

    bool try_submit_internal (std::function<void ()> work) override
    {
        return accepting && _scheduler->try_submit_internal (std::move (work));
    }

    std::atomic<bool> accepting = true;

  private:
    std::shared_ptr<test::manual_internal_scheduler_t> _scheduler;
};

// Location runtime §3.5, steps 2 and 3, on the objects of one host.
class IsolatedHandler : public authority_fixture_t<isolated_t>
{
  protected:
    using status_t = serial_execution_queue_t::execution_status_t;
    static constexpr auto node_name = "isolated-node";
    static constexpr auto member = "player:isolated-actor";

    std::shared_ptr<test::manual_internal_scheduler_t> scheduler =
      std::make_shared<test::manual_internal_scheduler_t> ();
    // The cleanup is submitted to the first executor, the queues of the Spots to the second.
    std::shared_ptr<refusing_executor_t> cleanup_executor =
      std::make_shared<refusing_executor_t> (scheduler);
    std::shared_ptr<refusing_executor_t> queue_executor =
      std::make_shared<refusing_executor_t> (scheduler);
    std::shared_ptr<detail::spot_node_builder_state_t> node =
      test::runtime_failure_fixture<detail::spot_node_builder_state_t> (node_name);
    std::shared_ptr<detail::spot_context_state_t> spot;
    std::shared_ptr<detail::spot_context_state_t> other;
    std::shared_ptr<serial_execution_queue_t> queue;
    std::function<void ()> finish_handler;

    void SetUp () override
    {
        authority_fixture_t::SetUp ();
        node->worker_executor = cleanup_executor;
        spot = add_spot ("isolated-spot", GetParam () == isolated_t::instance_spot
                                            ? detail::spot_lifecycle_domain_t::instance ()
                                            : detail::spot_lifecycle_domain_t::user ());
        other = add_spot ("other-spot", detail::spot_lifecycle_domain_t::user ());
        node->actor_types_by_id["isolated-actor"] = "player";
        node->actor_spot_ids[member] = spot->spot_id;
        node->actor_generations[member] = 1;
        node->actor_instances[member] = std::make_shared<int> (0);
        spot->actor_count = 1;
        const auto actor = spot->spot_serial_executor->actor_executor (member)->queue ();
        const bool in_actor =
          GetParam () == isolated_t::actor || GetParam () == isolated_t::user_spot_member;
        queue = in_actor ? actor : spot->spot_serial_executor->spot_queue ();
        scheduler->run_all ();

        auto access = std::make_shared<location_repository_t::access_t> ();
        access->isolate = [node = node] (isolated_authorities_t ids) {
            return detail::spot_node_runtime_t (node).isolate_location_execution (std::move (ids));
        };
        provider.configure_access (access);
    }

    void TearDown () override
    {
        if (finish_handler)
            std::exchange (finish_handler, {}) ();
        for (const auto &context : {spot, other}) {
            std::vector<task_t<void>> completions;
            if (const auto executor = context->spot_serial_executor)
                executor->close (&completions);
            for (auto &completion : completions)
                EXPECT_TRUE (scheduler->run_until (completion, auto_connect_wait));
        }
        scheduler->retire ();
        cleanup_executor->drain ();
        queue_executor->drain ();
        for (const auto &context : {spot, other})
            context->node.reset ();
        node->spot_contexts_by_id.clear ();
    }

    std::shared_ptr<detail::spot_context_state_t> add_spot (std::string id,
                                                            detail::spot_lifecycle_domain_t domain)
    {
        auto context = std::make_shared<detail::spot_context_state_t> ();
        context->node = node;
        context->lane_owner = node;
        context->serial_executor = queue_executor;
        context->lifecycle_domain = domain;
        context->spot_id = spot_id_t (id);
        context->spot_name = "room";
        context->mesh_name = node_name;
        context->node_rid = node_rid_t::from_string (node_name);
        context->execution_mode = domain.is_instance () ? user_spot_execution_mode_t::spot_wide
                                                        : user_spot_execution_mode_t::per_actor;
        context->object_generation = 1;
        context->authority_owner_generation = 1;
        node->spot_contexts_by_id.emplace (std::move (id),
                                           detail::spot_context_access_t::create (context));
        (void) context->ensure_spot_serial_executor ();
        return context;
    }

    void isolate ()
    {
        const bool actor = GetParam () == isolated_t::actor;
        const store_key_t raw{std::string ("authority") + '\0'
                              + (actor ? std::string ("actor") + '\0' + "isolated-actor"
                                       : std::string ("spot") + '\0' + "isolated-spot")};
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          opaque.inner.write ({{}, {store_put_t{raw, {std::byte{'{'}}, {}}}}).result ().value ()));
        const auto broken = provider
                              .read_authority (actor ? actor_authority_key ("isolated-actor")
                                                     : spot_authority_key ("isolated-spot"))
                              .result ();
        ASSERT_FALSE (broken);
        ASSERT_EQ (broken.error_kind (), framework_error_kind_t::data_lost);
    }

    void start_handler ()
    {
        ASSERT_TRUE (queue->try_post_async ("running", [this] (auto complete) {
            finish_handler = [complete = std::move (complete)] { complete ([] {}); };
        }));
        scheduler->run_all ();
        ASSERT_TRUE (finish_handler);
    }

    std::chrono::system_clock::time_point lease_expiry ()
    {
        return std::get<owner_lease_found_t> (
                 provider.read_owner_lease (owner.owner_id).result ().value ())
          .lease_expires_at;
    }

    // Every heartbeat must extend the lease, whatever the isolated ID still does.
    void heartbeat ()
    {
        const auto before = lease_expiry ();
        clock.advance_store (1s);
        ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
          provider.renew_owner_lease (owner, 1h).result ().value ()));
        provider_location_repository_test_access_t::wait_isolation_cleanup (provider);
        EXPECT_EQ (lease_expiry (), before + 1s);
    }

    std::size_t acknowledgments ()
    {
        const auto prefix = "authority-isolation-ack" + std::string (1, '\0');
        const auto scan = opaque.inner.scan ({prefix, {}, 10}).result ().value ();
        return std::get<store_scan_page_t> (scan).items.size ();
    }

    bool registered ()
    {
        return node->lane.run_sync ([&] {
            return GetParam () == isolated_t::actor
                     ? node->actor_types_by_id.contains ("isolated-actor")
                     : node->spot_contexts_by_id.contains ("isolated-spot");
        });
    }

    bool cleanup_ended ()
    {
        return node->lane.run_sync ([&] {
            return std::ranges::all_of (node->isolated_cleanups,
                                        [] (const auto &entry) { return entry.second.expired (); });
        });
    }

    // The cleanup moves between the scheduler, the lane and the blocking executor.
    bool run_until (const std::function<bool ()> &reached,
                    std::chrono::steady_clock::duration timeout = auto_connect_wait)
    {
        const auto deadline = std::chrono::steady_clock::now () + timeout;
        for (;;) {
            scheduler->run_all ();
            if (reached ())
                return true;
            if (std::chrono::steady_clock::now () >= deadline)
                return false;
            std::this_thread::yield ();
        }
    }

    void expect_unfinished ()
    {
        EXPECT_FALSE (run_until ([&] { return cleanup_ended (); }, 100ms));
        EXPECT_TRUE (registered ());
        ASSERT_NO_FATAL_FAILURE (heartbeat ());
        EXPECT_EQ (acknowledgments (), 0u);
    }

    // The cleanup of the last heartbeat ends, and the next heartbeat acknowledges it.
    void expect_acknowledged ()
    {
        ASSERT_TRUE (run_until ([&] { return cleanup_ended (); }));
        EXPECT_FALSE (registered ());
        EXPECT_EQ (acknowledgments (), 0u);
        ASSERT_NO_FATAL_FAILURE (heartbeat ());
        EXPECT_EQ (acknowledgments (), 1u);
    }

    // The cleanup of the last heartbeat failed, so the next heartbeat starts a new one.
    void expect_cleanup_again ()
    {
        ASSERT_TRUE (run_until ([&] { return cleanup_ended (); }));
        EXPECT_TRUE (registered ());
        ASSERT_NO_FATAL_FAILURE (heartbeat ());
        EXPECT_EQ (acknowledgments (), 0u) << "a failed cleanup must not be acknowledged";
    }
};

// Only a queue that owns the Spot gate submits its control work, so only a Spot can fail to wait.
class IsolatedSpotHandler : public IsolatedHandler
{
};

// Only the Actor selection reads a record that a test can take away.
class IsolatedActorHandler : public IsolatedHandler
{
};

TEST_P (IsolatedHandler, RunningHandlerPutsOffOnlyTheAcknowledgment)
{
    auto closing_calls = std::make_shared<std::atomic<int>> (0);
    auto handler_released = std::make_shared<std::atomic<bool>> (false);
    auto closed_before_release = std::make_shared<std::atomic<bool>> (false);
    spot->spot_instance = std::make_shared<int> (0);
    spot->lifecycle.on_closing = [closing_calls, handler_released, closed_before_release] (
                                   void *, const spot_closing_context_t &, std::stop_token) {
        if (!handler_released->load (std::memory_order_acquire))
            closed_before_release->store (true, std::memory_order_release);
        ++*closing_calls;
        return task_t<void> (result_t<void>::success ());
    };
    ASSERT_NO_FATAL_FAILURE (start_handler ());
    ASSERT_NO_FATAL_FAILURE (isolate ());
    ASSERT_NO_FATAL_FAILURE (heartbeat ());
    EXPECT_EQ (acknowledgments (), 0u);

    // Another ID is still created, and another Spot still runs.
    EXPECT_NE (create ("other-actor").object_generation, 0u);
    int other_calls = 0;
    const auto other_queue = other->spot_serial_executor->spot_queue ();
    EXPECT_TRUE (other_queue->try_post ("other", [&] { ++other_calls; }));
    EXPECT_TRUE (run_until ([&] { return other_calls == 1; }));

    ASSERT_NO_FATAL_FAILURE (expect_unfinished ());
    EXPECT_EQ (closing_calls->load (), 0);
    handler_released->store (true, std::memory_order_release);
    std::exchange (finish_handler, {}) ();
    ASSERT_NO_FATAL_FAILURE (expect_acknowledged ());
    EXPECT_FALSE (closed_before_release->load (std::memory_order_acquire));
    EXPECT_EQ (closing_calls->load (), GetParam () == isolated_t::actor ? 0 : 1);
}

TEST_P (IsolatedHandler, AdmissionClosesBeforeTheLeaseWrite)
{
    ASSERT_NO_FATAL_FAILURE (start_handler ());
    int calls = 0;
    ASSERT_TRUE (queue->try_post ("accepted-before", [&] { ++calls; }));
    ASSERT_NO_FATAL_FAILURE (isolate ());

    // The acknowledgment is put off, so the next write is the renewal itself.
    bool observed = false;
    opaque.before_write = [&] () -> task_t<void> {
        observed = true;
        EXPECT_EQ (queue->execution_status (), status_t::ownership_lost);
        EXPECT_FALSE (queue->try_post ("during-renewal", [&] { ++calls; }));
        co_return;
    };
    ASSERT_NO_FATAL_FAILURE (heartbeat ());
    EXPECT_TRUE (observed);
    EXPECT_FALSE (queue->try_post ("after-renewal", [&] { ++calls; }));

    std::exchange (finish_handler, {}) ();
    ASSERT_TRUE (run_until ([&] { return cleanup_ended (); }));
    scheduler->run_all ();
    EXPECT_EQ (calls, 0);
}

TEST_P (IsolatedHandler, FailedCleanupRunsAgainAtTheNextHeartbeat)
{
    std::atomic<int> closing_calls = 0;
    spot->spot_instance = std::make_shared<int> (0);
    spot->lifecycle.on_closing = [&] (void *, const spot_closing_context_t &, std::stop_token) {
        ++closing_calls;
        return task_t<void> (result_t<void>::success ());
    };
    ASSERT_NO_FATAL_FAILURE (isolate ());
    // The Actor cleanup refuses a reference to another node.
    node->lane.run_sync ([&] { spot->node_rid = node_rid_t::from_string ("another-node"); });
    ASSERT_NO_FATAL_FAILURE (heartbeat ());
    EXPECT_EQ (acknowledgments (), 0u);
    ASSERT_TRUE (run_until ([&] { return cleanup_ended (); }));

    node->lane.run_sync ([&] { spot->node_rid = node_rid_t::from_string (node_name); });
    ASSERT_NO_FATAL_FAILURE (expect_cleanup_again ());
    ASSERT_NO_FATAL_FAILURE (expect_acknowledged ());
    EXPECT_EQ (closing_calls.load (), GetParam () == isolated_t::actor ? 0 : 1);
}

TEST_P (IsolatedHandler, FailedCleanupWithRunningHandlerWaitsAndClosesOnce)
{
    auto closing_calls = std::make_shared<std::atomic<int>> (0);
    auto handler_released = std::make_shared<std::atomic<bool>> (false);
    auto closed_before_release = std::make_shared<std::atomic<bool>> (false);
    spot->spot_instance = std::make_shared<int> (0);
    spot->lifecycle.on_closing = [closing_calls, handler_released, closed_before_release] (
                                   void *, const spot_closing_context_t &, std::stop_token) {
        if (!handler_released->load (std::memory_order_acquire))
            closed_before_release->store (true, std::memory_order_release);
        ++*closing_calls;
        return task_t<void> (result_t<void>::success ());
    };
    ASSERT_NO_FATAL_FAILURE (start_handler ());
    ASSERT_NO_FATAL_FAILURE (isolate ());
    // The Actor cleanup refuses a reference to another node.
    node->lane.run_sync ([&] { spot->node_rid = node_rid_t::from_string ("another-node"); });
    ASSERT_NO_FATAL_FAILURE (heartbeat ());
    EXPECT_EQ (acknowledgments (), 0u);
    ASSERT_NO_FATAL_FAILURE (expect_unfinished ());
    EXPECT_EQ (closing_calls->load (), 0);

    handler_released->store (true, std::memory_order_release);
    std::exchange (finish_handler, {}) ();
    ASSERT_TRUE (run_until ([&] { return cleanup_ended (); }));
    EXPECT_FALSE (closed_before_release->load (std::memory_order_acquire));
    EXPECT_TRUE (registered ());
    EXPECT_EQ (acknowledgments (), 0u);
    EXPECT_EQ (closing_calls->load (), GetParam () == isolated_t::actor ? 0 : 1);

    node->lane.run_sync ([&] { spot->node_rid = node_rid_t::from_string (node_name); });
    ASSERT_NO_FATAL_FAILURE (expect_cleanup_again ());
    ASSERT_NO_FATAL_FAILURE (expect_acknowledged ());
    EXPECT_EQ (closing_calls->load (), GetParam () == isolated_t::actor ? 0 : 1);
}

TEST_P (IsolatedHandler, RefusedCleanupRunsAgainAndStillWaitsForTheHandler)
{
    ASSERT_NO_FATAL_FAILURE (start_handler ());
    ASSERT_NO_FATAL_FAILURE (isolate ());
    cleanup_executor->accepting = false;
    ASSERT_NO_FATAL_FAILURE (heartbeat ());
    EXPECT_EQ (acknowledgments (), 0u);

    cleanup_executor->accepting = true;
    ASSERT_NO_FATAL_FAILURE (expect_cleanup_again ());
    ASSERT_NO_FATAL_FAILURE (expect_unfinished ());
    std::exchange (finish_handler, {}) ();
    ASSERT_NO_FATAL_FAILURE (expect_acknowledged ());
}

TEST_P (IsolatedSpotHandler, FailedHandlerWaitRunsAgainAndStillWaitsForTheHandler)
{
    ASSERT_NO_FATAL_FAILURE (start_handler ());
    ASSERT_NO_FATAL_FAILURE (isolate ());
    // The Spot queue cannot observe its handlers while its executor refuses control work.
    queue_executor->accepting = false;
    ASSERT_NO_FATAL_FAILURE (heartbeat ());
    EXPECT_EQ (acknowledgments (), 0u);
    ASSERT_TRUE (run_until ([&] { return cleanup_ended (); }));

    queue_executor->accepting = true;
    ASSERT_NO_FATAL_FAILURE (expect_cleanup_again ());
    ASSERT_NO_FATAL_FAILURE (expect_unfinished ());
    std::exchange (finish_handler, {}) ();
    ASSERT_NO_FATAL_FAILURE (expect_acknowledged ());
}

TEST_P (IsolatedActorHandler, FailedSelectionRunsAgainAtTheNextHeartbeat)
{
    ASSERT_NO_FATAL_FAILURE (isolate ());
    node->lane.run_sync ([&] { node->actor_generations.erase (member); });
    // The admission of the ID may still be open, so the lease must not be written.
    EXPECT_FALSE (provider.renew_owner_lease (owner, 1h).result ());
    EXPECT_EQ (acknowledgments (), 0u);

    node->lane.run_sync ([&] { node->actor_generations[member] = 1; });
    ASSERT_NO_FATAL_FAILURE (expect_cleanup_again ());
    ASSERT_NO_FATAL_FAILURE (expect_acknowledged ());
}

// The native records of one host: a transition puts off the acknowledgment and then ends.
TEST (IsolatedObjectRecords, LocalTransitionIsReturnedUntilItEnds)
{
    test::manual_internal_scheduler_t scheduler;
    stateful::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{.mesh_name = "mesh",
                                            .node_id = "node",
                                            .stable_types = {"room", "player"},
                                            .weight = 100,
                                            .active_capacity = 100,
                                            .pending_capacity = 100}});
    const auto reserve = [&] (stateful::object_kind_t kind, std::string key, std::string type) {
        return objects.begin_create ({.kind = kind,
                                      .key = std::move (key),
                                      .stable_type = std::move (type),
                                      .mesh_name = "mesh",
                                      .exclusive = true});
    };
    const auto creating = reserve (stateful::object_kind_t::actor, "creating", "player");
    ASSERT_EQ (creating.status, stateful::create_status_t::reserved);
    const auto running = reserve (stateful::object_kind_t::actor, "running", "player");
    ASSERT_EQ (objects.commit_create (running.attempt), stateful::stateful_error_t::none);
    const auto closed = reserve (stateful::object_kind_t::user_spot, "closed", "room");
    ASSERT_EQ (objects.commit_create (closed.attempt), stateful::stateful_error_t::none);
    const auto other = reserve (stateful::object_kind_t::user_spot, "other", "room");
    ASSERT_EQ (objects.commit_create (other.attempt), stateful::stateful_error_t::none);
    const auto gate = std::make_shared<serial_execution_queue_t> (scheduler);
    ASSERT_TRUE (objects.bind_execution_gate (running.object, gate).result ());

    // The local Close of this Spot has ended, so no gate remains.
    const auto closed_id = spot_authority_key ("closed").value;
    const auto creating_id = actor_authority_key ("creating").value;
    const auto isolated = std::make_shared<const std::set<std::string>> (
      std::set<std::string>{closed_id, creating_id, actor_authority_key ("running").value});
    EXPECT_EQ (objects.isolate_location_execution (isolated).result ().value (),
               (std::set<std::string>{closed_id, creating_id}));
    EXPECT_EQ (gate->execution_status (),
               serial_execution_queue_t::execution_status_t::ownership_lost);
    EXPECT_NE (objects.commit_create (creating.attempt), stateful::stateful_error_t::none);
    EXPECT_FALSE (objects.find (stateful::object_kind_t::user_spot, "closed"));
    EXPECT_TRUE (objects.find (stateful::object_kind_t::user_spot, "other"));
    EXPECT_TRUE (objects.isolate_location_execution (isolated).result ().value ().empty ());
    scheduler.retire ();
}

INSTANTIATE_TEST_SUITE_P (Objects,
                          IsolatedHandler,
                          ::testing::Values (isolated_t::user_spot,
                                             isolated_t::user_spot_member,
                                             isolated_t::instance_spot,
                                             isolated_t::actor));
INSTANTIATE_TEST_SUITE_P (Spots,
                          IsolatedSpotHandler,
                          ::testing::Values (isolated_t::user_spot,
                                             isolated_t::user_spot_member,
                                             isolated_t::instance_spot));
INSTANTIATE_TEST_SUITE_P (Actors, IsolatedActorHandler, ::testing::Values (isolated_t::actor));
} // namespace
} // namespace zlink::framework::runtime

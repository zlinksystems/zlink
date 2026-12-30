/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/discarded_authority_fixture.hpp"
#include "../support/location_runtime_wait.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "../support/provider_location_repository_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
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
        access->isolate = [node = node] (isolated_authorities_t ids, isolation_attempt_t attempt) {
            return detail::spot_node_runtime_t (node).isolate_location_execution (
              std::move (ids), std::move (attempt));
        };
        provider.configure_access (access);
    }

    void TearDown () override
    {
        if (finish_handler)
            std::exchange (finish_handler, {}) ();
        provider_location_repository_test_access_t::wait_isolation_cleanup (provider);
        // Selection submits local Close work that can outlive the renewal.
        const bool cleanup_finished = run_until ([&] { return cleanup_ended (); });
        EXPECT_TRUE (cleanup_finished);
        while (!cleanup_finished && !cleanup_ended ()) {
            scheduler->run_all ();
            std::this_thread::sleep_for (1ms);
        }
        for (const auto &context : {spot, other}) {
            std::vector<task_t<void>> completions;
            if (const auto executor = context->spot_serial_executor)
                executor->close (&completions);
            for (auto &completion : completions) {
                const bool completion_finished =
                  scheduler->run_until (completion, auto_connect_wait);
                EXPECT_TRUE (completion_finished);
                if (!completion_finished)
                    scheduler->run_until (completion);
            }
        }
        scheduler->retire ();
        cleanup_executor->drain ();
        queue_executor->drain ();
        node->lane.run_sync ([&] {
            for (const auto &context : {spot, other})
                context->node.reset ();
            node->spot_contexts_by_id.clear ();
        });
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

TEST_P (IsolatedHandler, InactiveAttemptLeavesObjectRegisteredAndOpen)
{
    ASSERT_NO_FATAL_FAILURE (isolate ());
    const auto key = GetParam () == isolated_t::actor ? actor_authority_key ("isolated-actor").value
                                                      : spot_authority_key ("isolated-spot").value;
    const auto ids = std::make_shared<const std::set<std::string>> (std::set<std::string>{key});
    isolation_attempt_t inactive;
    inactive.is_current = [] { return false; };
    const auto unfinished = detail::spot_node_runtime_t (node)
                              .isolate_location_execution (ids, inactive)
                              .result ()
                              .value ();
    EXPECT_EQ (unfinished, *ids);
    EXPECT_TRUE (registered ());
    EXPECT_EQ (queue->execution_status (), status_t::allowed);
    int calls = 0;
    EXPECT_TRUE (queue->try_post ("still-open", [&] { ++calls; }));
    scheduler->run_all ();
    EXPECT_EQ (calls, 1);
}

TEST_P (IsolatedHandler, ObjectCreatedAfterAttemptStartIsSkippedAndAcknowledged)
{
    class scan_hook_store_t final : public location_store_t
    {
      public:
        explicit scan_hook_store_t (in_memory_location_store_t &inner_store) : inner (inner_store)
        {
        }

        task_t<store_read_result_t> read (store_key_t key) override
        {
            return inner.read (std::move (key));
        }

        task_t<store_write_result_t> write (store_write_request_t request) override
        {
            return inner.write (std::move (request));
        }

        task_t<store_scan_result_t> scan (store_scan_request_t request) override
        {
            if (on_isolation_scan && request.prefix == std::string ("authority-isolation") + '\0')
                std::exchange (on_isolation_scan, {}) ();
            return inner.scan (std::move (request));
        }

        in_memory_location_store_t &inner;
        std::function<void ()> on_isolation_scan;
    };

    ASSERT_NO_FATAL_FAILURE (isolate ());
    scan_hook_store_t hook_store (opaque.inner);
    provider_location_repository_t hook_provider (hook_store);
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->isolate = [node = node] (isolated_authorities_t ids, isolation_attempt_t attempt) {
        return detail::spot_node_runtime_t (node).isolate_location_execution (std::move (ids),
                                                                              std::move (attempt));
    };
    hook_provider.configure_access (access);

    std::shared_ptr<serial_execution_queue_t> recreated_queue;
    std::atomic<int> closing_calls = 0;
    hook_store.on_isolation_scan = [&] {
        if (GetParam () == isolated_t::actor) {
            node->lane.run_sync ([&] {
                detail::record_actor_generation_unlocked (*node, member, 2);
                node->set_actor_instance (member,
                                          ::zlink::framework::detail::actor_ref_access_t::make (
                                            spot->node_rid, "player", "isolated-actor", 2, {}),
                                          std::make_shared<int> (1));
            });
            recreated_queue = queue;
            return;
        }
        std::shared_ptr<detail::spot_context_state_t> previous;
        node->lane.run_sync ([&] {
            node->spot_contexts_by_id.erase ("isolated-spot");
            previous = std::move (spot);
            spot = add_spot ("isolated-spot", GetParam () == isolated_t::instance_spot
                                                ? detail::spot_lifecycle_domain_t::instance ()
                                                : detail::spot_lifecycle_domain_t::user ());
            spot->object_generation = 2;
            spot->spot_instance = std::make_shared<int> (1);
            spot->lifecycle.on_closing = [&] (void *, const spot_closing_context_t &,
                                              std::stop_token) {
                ++closing_calls;
                return task_t<void> (result_t<void>::success ());
            };
            recreated_queue = spot->spot_serial_executor->spot_queue ();
        });
        if (const auto executor = previous ? previous->spot_serial_executor : nullptr) {
            std::vector<task_t<void>> completions;
            executor->close (&completions);
            for (auto &completion : completions)
                EXPECT_TRUE (scheduler->run_until (completion, auto_connect_wait));
        }
        if (previous)
            node->lane.run_sync ([&] { previous->node.reset (); });
    };

    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      hook_provider.renew_owner_lease (owner, 1h).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (hook_provider);
    ASSERT_TRUE (recreated_queue);
    EXPECT_TRUE (registered ());
    EXPECT_EQ (recreated_queue->execution_status (), status_t::allowed);
    EXPECT_EQ (closing_calls.load (), 0);
    // Skipped post-start IDs are deferred rather than acknowledged on the same renewal.
    EXPECT_EQ (acknowledgments (), 0u);
    int calls = 0;
    EXPECT_TRUE (recreated_queue->try_post ("after-skip", [&] { ++calls; }));
    scheduler->run_all ();
    EXPECT_EQ (calls, 1);

    // A later renewal starts with a higher watermark, re-judges the object, and acknowledges it.
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      hook_provider.renew_owner_lease (owner, 1h).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (hook_provider);
    EXPECT_EQ (recreated_queue->execution_status (), status_t::ownership_lost);
    ASSERT_TRUE (run_until ([&] { return !registered () && cleanup_ended (); }));
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      hook_provider.renew_owner_lease (owner, 1h).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (hook_provider);
    EXPECT_EQ (acknowledgments (), 1u);
}

TEST_P (IsolatedHandler, NewObjectRemainsProtectedAcrossWriteConflictRetry)
{
    class conflict_once_store_t final : public location_store_t
    {
      public:
        explicit conflict_once_store_t (in_memory_location_store_t &inner_store) :
            inner (inner_store)
        {
        }

        task_t<store_read_result_t> read (store_key_t key) override
        {
            return inner.read (std::move (key));
        }

        task_t<store_write_result_t> write (store_write_request_t request) override
        {
            if (conflict_next_write) {
                conflict_next_write = false;
                co_return store_write_result_t{store_write_conflict_t{}};
            }
            co_return co_await inner.write (std::move (request));
        }

        task_t<store_scan_result_t> scan (store_scan_request_t request) override
        {
            if (request.prefix == std::string ("authority-isolation") + '\0') {
                ++scan_calls;
                if (on_first_scan)
                    std::exchange (on_first_scan, {}) ();
            }
            return inner.scan (std::move (request));
        }

        in_memory_location_store_t &inner;
        int scan_calls = 0;
        bool conflict_next_write = false;
        std::function<void ()> on_first_scan;
    };

    ASSERT_NO_FATAL_FAILURE (isolate ());
    const auto native = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "retry-watermark",
                              .node_routing_id =
                                zlink::routing_id_t::from (std::string (node_name)).to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<runtime_failure_collector_t> ()}});
    native->objects ().replace_placement_candidates ({{.mesh_name = "retry-watermark",
                                                       .node_id = node_name,
                                                       .stable_types = {"room", "player"},
                                                       .weight = 100,
                                                       .active_capacity = 100,
                                                       .pending_capacity = 100}});
    node->lane.run_sync ([&] { node->native_node = native; });

    conflict_once_store_t hook_store (opaque.inner);
    provider_location_repository_t hook_provider (hook_store);
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->isolate = [node = node] (isolated_authorities_t ids, isolation_attempt_t attempt) {
        return detail::spot_node_runtime_t (node).isolate_location_execution (std::move (ids),
                                                                              std::move (attempt));
    };
    hook_provider.configure_access (access);

    const bool is_actor = GetParam () == isolated_t::actor;
    const auto object_kind =
      is_actor ? stateful::object_kind_t::actor : stateful::object_kind_t::user_spot;
    const std::string object_key = is_actor ? "isolated-actor" : "isolated-spot";
    const std::string stable_type = is_actor ? "player" : "room";
    std::shared_ptr<serial_execution_queue_t> recreated_queue;
    std::shared_ptr<serial_execution_queue_t> native_gate;
    std::atomic<int> closing_calls = 0;

    hook_store.conflict_next_write = true;
    hook_store.on_first_scan = [&] {
        const auto created = native->objects ().begin_create ({.kind = object_kind,
                                                               .key = object_key,
                                                               .stable_type = stable_type,
                                                               .mesh_name = "retry-watermark",
                                                               .exclusive = true});
        ASSERT_EQ (created.status, stateful::create_status_t::reserved);
        ASSERT_EQ (native->objects ().commit_create (created.attempt),
                   stateful::stateful_error_t::none);
        native_gate = std::make_shared<serial_execution_queue_t> (*scheduler);
        ASSERT_TRUE (
          native->objects ().bind_execution_gate (created.object, native_gate).result ());

        if (is_actor) {
            node->lane.run_sync ([&] {
                detail::record_actor_generation_unlocked (*node, member, 2);
                node->set_actor_instance (member,
                                          ::zlink::framework::detail::actor_ref_access_t::make (
                                            spot->node_rid, "player", "isolated-actor", 2, {}),
                                          std::make_shared<int> (1));
            });
            recreated_queue = queue;
            return;
        }
        std::shared_ptr<detail::spot_context_state_t> previous;
        node->lane.run_sync ([&] {
            node->spot_contexts_by_id.erase ("isolated-spot");
            previous = std::move (spot);
            spot = add_spot ("isolated-spot", GetParam () == isolated_t::instance_spot
                                                ? detail::spot_lifecycle_domain_t::instance ()
                                                : detail::spot_lifecycle_domain_t::user ());
            spot->object_generation = 2;
            spot->spot_instance = std::make_shared<int> (1);
            spot->lifecycle.on_closing = [&] (void *, const spot_closing_context_t &,
                                              std::stop_token) {
                ++closing_calls;
                return task_t<void> (result_t<void>::success ());
            };
            recreated_queue = spot->spot_serial_executor->spot_queue ();
        });
        if (const auto executor = previous ? previous->spot_serial_executor : nullptr) {
            std::vector<task_t<void>> completions;
            executor->close (&completions);
            for (auto &completion : completions)
                EXPECT_TRUE (scheduler->run_until (completion, auto_connect_wait));
        }
        if (previous)
            node->lane.run_sync ([&] { previous->node.reset (); });
    };

    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      hook_provider.renew_owner_lease (owner, 1h).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (hook_provider);
    EXPECT_EQ (hook_store.scan_calls, 2);
    ASSERT_TRUE (recreated_queue);
    ASSERT_TRUE (native_gate);
    EXPECT_TRUE (registered ());
    EXPECT_EQ (recreated_queue->execution_status (), status_t::allowed);
    EXPECT_EQ (native_gate->execution_status (), status_t::allowed);
    EXPECT_TRUE (native->objects ().find (object_kind, object_key));
    EXPECT_EQ (closing_calls.load (), 0);
    // Skipped post-start IDs remain unacknowledged until a subsequent renewal re-judges them.
    EXPECT_EQ (acknowledgments (), 0u);
}

TEST_P (IsolatedHandler, InvalidationBeforeAndDuringApplyLeavesConsistentState)
{
    const bool is_actor = GetParam () == isolated_t::actor;
    const auto object_kind =
      is_actor ? stateful::object_kind_t::actor : stateful::object_kind_t::user_spot;
    const std::string object_key = is_actor ? "isolated-actor" : "isolated-spot";
    const std::string stable_type = is_actor ? "player" : "room";
    const auto main_id = is_actor ? actor_authority_key ("isolated-actor").value
                                  : spot_authority_key ("isolated-spot").value;

    const auto make_native = [&] {
        auto native = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
          .mesh = {.descriptor = {.mesh_name = "apply-guard",
                                  .node_routing_id =
                                    zlink::routing_id_t::from (std::string (node_name)).to_bytes (),
                                  .lifecycle_generation = 1,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .runtime_failures = std::make_shared<runtime_failure_collector_t> ()}});
        native->objects ().replace_placement_candidates ({{.mesh_name = "apply-guard",
                                                           .node_id = node_name,
                                                           .stable_types = {"room", "player"},
                                                           .weight = 100,
                                                           .active_capacity = 100,
                                                           .pending_capacity = 100}});
        return native;
    };
    const auto bind_native = [&] (const std::shared_ptr<host::public_host_runtime_t> &native,
                                  stateful::object_kind_t kind, std::string key, std::string type) {
        const auto created = native->objects ().begin_create ({.kind = kind,
                                                               .key = std::move (key),
                                                               .stable_type = std::move (type),
                                                               .mesh_name = "apply-guard",
                                                               .exclusive = true});
        EXPECT_EQ (created.status, stateful::create_status_t::reserved);
        EXPECT_EQ (native->objects ().commit_create (created.attempt),
                   stateful::stateful_error_t::none);
        auto gate = std::make_shared<serial_execution_queue_t> (*scheduler);
        EXPECT_TRUE (native->objects ().bind_execution_gate (created.object, gate).result ());
        return gate;
    };

    // Before apply starts: neither queue nor native record changes.
    auto native = make_native ();
    const auto native_gate = bind_native (native, object_kind, object_key, stable_type);
    node->lane.run_sync ([&] { node->native_node = native; });
    const auto main_ids =
      std::make_shared<const std::set<std::string>> (std::set<std::string>{main_id});
    isolation_attempt_t before_start;
    before_start.is_current = [] { return false; };
    EXPECT_EQ (detail::spot_node_runtime_t (node)
                 .isolate_location_execution (main_ids, before_start)
                 .result ()
                 .value (),
               *main_ids);
    EXPECT_TRUE (registered ());
    EXPECT_EQ (queue->execution_status (), status_t::allowed);
    EXPECT_EQ (native_gate->execution_status (), status_t::allowed);
    EXPECT_TRUE (native->objects ().find (object_kind, object_key));

    // After selection starts (first active check succeeds, subsequent checks fail):
    // native isolation and cleanup finish for the already-selected object.
    std::atomic<int> checks = 0;
    isolation_attempt_t after_selection;
    after_selection.is_current = [&] { return ++checks == 1; };
    const auto after_selection_unfinished =
      detail::spot_node_runtime_t (node)
        .isolate_location_execution (main_ids, after_selection)
        .result ()
        .value ();
    EXPECT_EQ (after_selection_unfinished, *main_ids);
    EXPECT_EQ (queue->execution_status (), status_t::ownership_lost);
    EXPECT_EQ (native_gate->execution_status (), status_t::ownership_lost);
    EXPECT_TRUE (run_until ([&] { return cleanup_ended (); }));
    EXPECT_FALSE (registered ());
}

TEST_P (IsolatedHandler, InvalidationAfterNativeReturnsFinishesStartedCleanup)
{
    const bool is_actor = GetParam () == isolated_t::actor;
    const auto object_kind =
      is_actor ? stateful::object_kind_t::actor : stateful::object_kind_t::user_spot;
    const std::string object_key = is_actor ? "isolated-actor" : "isolated-spot";
    const std::string stable_type = is_actor ? "player" : "room";
    const auto main_id = is_actor ? actor_authority_key ("isolated-actor").value
                                  : spot_authority_key ("isolated-spot").value;
    const auto native_only_id = spot_authority_key ("native-only").value;

    auto native = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "apply-native",
                              .node_routing_id =
                                zlink::routing_id_t::from (std::string (node_name)).to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<runtime_failure_collector_t> ()}});
    native->objects ().replace_placement_candidates ({{.mesh_name = "apply-native",
                                                       .node_id = node_name,
                                                       .stable_types = {"room", "player"},
                                                       .weight = 100,
                                                       .active_capacity = 100,
                                                       .pending_capacity = 100}});
    const auto create_bound = [&] (stateful::object_kind_t kind, std::string key,
                                   std::string type) {
        const auto created = native->objects ().begin_create ({.kind = kind,
                                                               .key = std::move (key),
                                                               .stable_type = std::move (type),
                                                               .mesh_name = "apply-native",
                                                               .exclusive = true});
        EXPECT_EQ (created.status, stateful::create_status_t::reserved);
        EXPECT_EQ (native->objects ().commit_create (created.attempt),
                   stateful::stateful_error_t::none);
        auto gate = std::make_shared<serial_execution_queue_t> (*scheduler);
        EXPECT_TRUE (native->objects ().bind_execution_gate (created.object, gate).result ());
        return gate;
    };
    const auto main_gate = create_bound (object_kind, object_key, stable_type);
    const auto native_only_gate =
      create_bound (stateful::object_kind_t::user_spot, "native-only", "room");
    node->lane.run_sync ([&] { node->native_node = native; });

    const auto ids = std::make_shared<const std::set<std::string>> (
      std::set<std::string>{main_id, native_only_id});
    std::atomic<int> checks = 0;
    isolation_attempt_t after_native;
    // Allow selection, remaining native check, and remaining native lane entry, then invalidate.
    after_native.is_current = [&] { return ++checks <= 3; };
    const auto unfinished = detail::spot_node_runtime_t (node)
                              .isolate_location_execution (ids, after_native)
                              .result ()
                              .value ();
    EXPECT_EQ (unfinished, *ids);
    EXPECT_EQ (queue->execution_status (), status_t::ownership_lost);
    EXPECT_EQ (main_gate->execution_status (), status_t::ownership_lost);
    EXPECT_EQ (native_only_gate->execution_status (), status_t::ownership_lost);
    EXPECT_TRUE (run_until ([&] { return cleanup_ended (); }));
    EXPECT_FALSE (registered ());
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

TEST (IsolatedObjectRecords, ObjectsCreatedAfterAttemptStartAreSkipped)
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
    isolation_attempt_t attempt;
    attempt.creation_watermark = current_local_object_sequence ();

    const auto creating = reserve (stateful::object_kind_t::actor, "creating", "player");
    ASSERT_EQ (creating.status, stateful::create_status_t::reserved);
    const auto running = reserve (stateful::object_kind_t::actor, "running", "player");
    ASSERT_EQ (objects.commit_create (running.attempt), stateful::stateful_error_t::none);
    const auto closed = reserve (stateful::object_kind_t::user_spot, "closed", "room");
    ASSERT_EQ (objects.commit_create (closed.attempt), stateful::stateful_error_t::none);
    const auto gate = std::make_shared<serial_execution_queue_t> (scheduler);
    ASSERT_TRUE (objects.bind_execution_gate (running.object, gate).result ());

    const auto isolated = std::make_shared<const std::set<std::string>> (std::set<std::string>{
      spot_authority_key ("closed").value, actor_authority_key ("creating").value,
      actor_authority_key ("running").value});
    EXPECT_EQ (objects.isolate_location_execution (isolated, attempt).result ().value (),
               *isolated);
    EXPECT_EQ (gate->execution_status (), serial_execution_queue_t::execution_status_t::allowed);
    EXPECT_EQ (objects.commit_create (creating.attempt), stateful::stateful_error_t::none);
    EXPECT_TRUE (objects.find (stateful::object_kind_t::user_spot, "closed"));
    scheduler.retire ();
}

TEST_P (IsolatedHandler, StoreForgetInvalidatesInFlightIsolationAttempt)
{
    ASSERT_NO_FATAL_FAILURE (isolate ());
    class forget_on_scan_store_t final : public location_store_t
    {
      public:
        explicit forget_on_scan_store_t (in_memory_location_store_t &inner_store) :
            inner (inner_store)
        {
        }

        task_t<store_read_result_t> read (store_key_t key) override
        {
            return inner.read (std::move (key));
        }

        task_t<store_write_result_t> write (store_write_request_t request) override
        {
            return inner.write (std::move (request));
        }

        task_t<store_scan_result_t> scan (store_scan_request_t request) override
        {
            if (on_scan && request.prefix == std::string ("authority-isolation") + '\0')
                std::exchange (on_scan, {}) ();
            return inner.scan (std::move (request));
        }

        in_memory_location_store_t &inner;
        std::function<void ()> on_scan;
    };

    forget_on_scan_store_t hook_store (opaque.inner);
    provider_location_repository_t hook_provider (hook_store);
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->isolate = [node = node] (isolated_authorities_t ids, isolation_attempt_t attempt) {
        return detail::spot_node_runtime_t (node).isolate_location_execution (std::move (ids),
                                                                              std::move (attempt));
    };
    hook_provider.configure_access (access);
    hook_store.on_scan = [&] { hook_provider.forget_store (); };

    const auto renewed = hook_provider.renew_owner_lease (owner, 1h).result ();
    EXPECT_FALSE (renewed);
    EXPECT_EQ (queue->execution_status (), status_t::allowed);
    EXPECT_TRUE (registered ());
    EXPECT_EQ (acknowledgments (), 0u);
}

TEST_P (IsolatedHandler, OlderRenewalNumberIsRejected)
{
    ASSERT_NO_FATAL_FAILURE (isolate ());
    isolation_attempt_t newer;
    newer.renewal_number = 5;
    newer.creation_watermark = current_local_object_sequence ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      provider.renew_owner_lease (owner, 1h, newer).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (provider);

    isolation_attempt_t older;
    older.renewal_number = 3;
    older.creation_watermark = current_local_object_sequence ();
    const auto rejected = provider.renew_owner_lease (owner, 1h, older).result ();
    ASSERT_FALSE (rejected);
    EXPECT_EQ (rejected.error_kind (), framework_error_kind_t::deadline_exceeded);
}

TEST_P (IsolatedHandler, StoppingNodeDefersIsolationSelection)
{
    node->stopping.store (true, std::memory_order_release);
    const auto id = GetParam () == isolated_t::actor ? actor_authority_key ("isolated-actor").value
                                                     : spot_authority_key ("isolated-spot").value;
    const auto ids = std::make_shared<const std::set<std::string>> (std::set<std::string>{id});
    const auto unfinished =
      detail::spot_node_runtime_t (node).isolate_location_execution (ids, {}).result ().value ();
    EXPECT_EQ (unfinished, *ids);
    EXPECT_EQ (queue->execution_status (), status_t::allowed);
    EXPECT_TRUE (registered ());
}

TEST_P (IsolatedSpotHandler, PostWatermarkMemberActorDefersPreWatermarkSpot)
{
    const auto watermark = current_local_object_sequence ();
    node->lane.run_sync ([&] {
        detail::record_actor_generation_unlocked (*node, member, 2);
        node->set_actor_instance (member,
                                  ::zlink::framework::detail::actor_ref_access_t::make (
                                    spot->node_rid, "player", "isolated-actor", 2, {}),
                                  std::make_shared<int> (2));
    });
    const auto spot_key = spot_authority_key ("isolated-spot").value;
    const auto actor_key = actor_authority_key ("isolated-actor").value;
    const auto ids =
      std::make_shared<const std::set<std::string>> (std::set<std::string>{spot_key, actor_key});
    isolation_attempt_t attempt;
    attempt.creation_watermark = watermark;
    const auto unfinished = detail::spot_node_runtime_t (node)
                              .isolate_location_execution (ids, attempt)
                              .result ()
                              .value ();
    EXPECT_EQ (unfinished, *ids);
    EXPECT_EQ (spot->spot_serial_executor->spot_queue ()->execution_status (), status_t::allowed);
    EXPECT_EQ (spot->spot_serial_executor->actor_executor (member)->queue ()->execution_status (),
               status_t::allowed);
    EXPECT_TRUE (cleanup_ended ());
}

TEST_P (IsolatedActorHandler, MissingActorGenerationFailsClosed)
{
    const auto sibling_key = std::string ("player:sibling-actor");
    std::shared_ptr<serial_execution_queue_t> sibling_queue;
    node->lane.run_sync ([&] {
        node->actor_types_by_id["sibling-actor"] = "player";
        node->actor_spot_ids[sibling_key] = other->spot_id;
        node->actor_generations[sibling_key] = 1;
        node->actor_instances[sibling_key] = std::make_shared<int> (1);
        sibling_queue = other->spot_serial_executor->actor_executor (sibling_key)->queue ();
        node->actor_generations.erase (member);
    });
    const auto missing_id = actor_authority_key ("isolated-actor").value;
    const auto sibling_id = actor_authority_key ("sibling-actor").value;
    const auto ids =
      std::make_shared<const std::set<std::string>> (std::set<std::string>{missing_id, sibling_id});
    const auto result =
      detail::spot_node_runtime_t (node).isolate_location_execution (ids, {}).result ();
    ASSERT_FALSE (result);
    EXPECT_EQ (result.error_kind (), framework_error_kind_t::internal_failure);
    EXPECT_EQ (queue->execution_status (), status_t::allowed);
    EXPECT_EQ (sibling_queue->execution_status (), status_t::allowed);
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

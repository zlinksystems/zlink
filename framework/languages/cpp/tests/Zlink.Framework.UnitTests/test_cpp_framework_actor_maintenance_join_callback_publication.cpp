/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_location_store_fixtures.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_stream_fixture.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/relocation_completion_store.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <memory>
#include <optional>
#include <sstream>
#include <stop_token>
#include <string>
#include <string_view>
#include <tuple>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
struct publication_observation_t
{
    fw::task_completion_source_t<fw::authority_snapshot_t> at_callback;
    fw::task_completion_source_t<void> handler_entered;
    std::atomic<int> handler_calls{0};
    fw::task_completion_source_t<void> release_handler;
    std::atomic<int> routes{0};
    std::atomic<int> leaves{0};
    fw::task_completion_source_t<void> joined;
    fw::task_completion_source_t<void> release_joined;
    fw::task_completion_source_t<void> normalization_started;
    fw::task_completion_source_t<void> release_normalization;
};

std::shared_ptr<fw::runtime::host::public_host_runtime_t> native_node (host_t &host)
{
    return fw::detail::spot_node_runtime_t (
             fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
               .front ()
               ->spot_state)
      .native_node ();
}

// Where the Actor's application work stands on one node: turns accepted so far, the object
// state, and turns still queued on the object.
std::string application_position (std::string_view name, host_t &host)
{
    namespace st = fw::runtime::stateful;
    const auto node = native_node (host);
    std::ostringstream out;
    const auto accepted = kernel_accepted (*node).result ();
    const auto inventory = node->objects ().inventory_async ().result ();
    out << "\n  " << name << ": ";
    if (!accepted || !inventory) {
        out << "not available";
        return out.str ();
    }
    out << "accepted=" << accepted.value ();
    for (const auto &object : inventory.value ())
        if (object.owner.kind == st::object_kind_t::actor && object.owner.key == actor_id)
            out << " generation=" << object.owner.object_generation
                << " state=" << static_cast<int> (object.state) << " queued="
                << node->objects ().pending (object.owner, st::turn_domain_t::application);
    return out.str ();
}

std::string request_outcome (fw::task_t<probe_t> &request)
{
    if (!request.await_ready ())
        return "\n  request: pending";
    const auto result = request.result ();
    return std::string ("\n  request: ")
           + (result            ? "completed"
              : result.error () ? result.error ()->what ()
                                : "failed");
}

fw::task_t<void> hold_joined_publication (std::shared_ptr<publication_observation_t> publication)
{
    EXPECT_EQ (publication->routes, 1);
    EXPECT_EQ (publication->leaves, 0);
    publication->joined.complete (fw::result_t<void>::success ());
    co_await publication->release_joined.task ();
}

class ActorJoinCallbackPublication
    : public testing::TestWithParam<std::tuple<bool, bool, bool, bool>>
{
};

TEST_P (ActorJoinCallbackPublication, NormalizesAtCapturedRequestBoundary)
{
    const auto [remote, capture_request, fail_joined, fail_completion] = GetParam ();
    auto evidence = std::make_shared<observations_t> ();
    const bool bound = remote && !fail_joined && !fail_completion;
    if (bound) {
        evidence->joined_payloads = {71, 72, 73};
        evidence->completion_to_hold = 1;
    }
    evidence->hold_join_admission = capture_request;
    evidence->fail_joined_callback = fail_joined;
    evidence->fail_completion = fail_completion;
    auto store = std::make_shared<observed_location_store_t> ();
    auto repository = std::make_shared<fw::runtime::provider_location_repository_t> (*store);
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto publication = std::make_shared<publication_observation_t> ();
    host_t source, target;
    release_callbacks_t release_callbacks{*evidence};
    const auto release_publication = std::shared_ptr<void> (nullptr, [publication] (void *) {
        publication->release_joined.complete (fw::result_t<void>::success ());
        publication->release_handler.complete (fw::result_t<void>::success ());
        publication->release_normalization.complete (fw::result_t<void>::success ());
    });
    configure (source, evidence, first_rid, store, relocations);
    if (bound)
        add_relay_session (source, evidence);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    std::optional<view_client_t> connection;
    if (bound) {
        connection.emplace (services.get_required<fw::framework_runtime_t> ()
                              .listener_status (fw::listener_kind_t::stream, stream_name)
                              .endpoint);
        ASSERT_TRUE (connection->connect ());
        ASSERT_EQ (connection->probe (70), 70);
    }
    auto target_services = services;
    if (remote) {
        ASSERT_TRUE (set_published_placement_weight (services, 0));
        configure (target, evidence, second_rid, store, relocations);
        target.start ();
        ASSERT_TRUE (ready (target));
        target_services = target.app.advanced ().services ().build_provider ();
        ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    }
    const auto created = target_services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t (local_spot), room_type)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    const auto &target_rid = remote ? second_rid : first_rid;
    ASSERT_EQ (created.value ().spot.node_rid ().value (), target_rid);

    if (bound) {
        auto native = native_node (target);
        native->session_route_submit_probe = [publication,
                                              owner = native.get ()] (const auto &route) {
            ++publication->routes;
            return owner->route_session_remote (
              zlink::routing_id_t::from (route.session_owner_node_routing_id), route);
        };
        auto state =
          fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
            .front ()
            ->spot_state;
        state->lane.run_sync ([&] {
            auto &sender = state->actor_leave_notification_sender;
            sender = [send = std::move (sender), publication] (const auto &rid, auto frames) {
                EXPECT_EQ (publication->routes, 1);
                EXPECT_TRUE (publication->joined.task ().await_ready ());
                EXPECT_FALSE (publication->at_callback.task ().await_ready ());
                ++publication->leaves;
                return send (rid, std::move (frames));
            };
        });
        evidence->joined_view = [publication] (auto) -> fw::task_t<void> {
            return hold_joined_publication (publication);
        };
    }
    const auto key = fw::runtime::actor_authority_key (actor_id);
    evidence->join_completion_view = [repository, key, publication] () -> fw::task_t<void> {
        auto row = co_await repository->read_authority (key);
        publication->at_callback.complete (fw::result_t<fw::authority_snapshot_t>::success (
          std::get<fw::authority_snapshot_t> (std::move (row))));
    };
    evidence->before_room_probe_reply = [publication] () -> fw::task_t<void> {
        EXPECT_TRUE (publication->at_callback.task ().await_ready ());
        ++publication->handler_calls;
        publication->handler_entered.complete (fw::result_t<void>::success ());
        co_await publication->release_handler.task ();
    };

    if (remote && !capture_request) {
        // Keep the target publication visible until the Store lets the finishing CAS proceed.
        store->before_next_write_when (
          [repository, key] (const fw::store_write_request_t &request) -> fw::task_t<bool> {
              auto row = co_await repository->read_authority (key);
              const auto *snapshot = std::get_if<fw::authority_snapshot_t> (&row);
              if (!snapshot || !fw::runtime::finishing_relocation (*snapshot)
                  || snapshot->allocation.target.node_rid.value () != second_rid)
                  co_return false;
              co_return std::ranges::any_of (request.conditions, [&] (const auto &condition) {
                  const auto *version = std::get_if<fw::store_version_condition_t> (&condition);
                  return version && version->expected.value == snapshot->store_version;
              });
          },
          [publication] () -> fw::task_t<void> {
              publication->normalization_started.complete (fw::result_t<void>::success ());
              co_await publication->release_normalization.task ();
          });
    }

    auto &client = services.get_required<fw::actor_client_t> ();
    ASSERT_TRUE (client.send (fw::actor_id_t (actor_id), move_t{local_spot}).async ().result ());
    std::optional<fw::task_t<probe_t>> request;
    if (capture_request) {
        const auto admission = evidence->join_admission_entered.task ().result_for (wait_budget);
        if (!admission || !*admission) {
            std::lock_guard lock (evidence->mutex);
            for (const auto &completion : evidence->completions)
                if (const auto *failure = std::get_if<fw::actor_join_failed_t> (&completion))
                    ADD_FAILURE () << "Join failed before admission with error "
                                   << static_cast<int> (failure->error_kind);
        }
        ASSERT_TRUE (admission && *admission);
        const auto node = native_node (source);
        const auto accepted_before_request = kernel_accepted (*node).result ().value ();
        request.emplace (client.request (fw::actor_id_t (actor_id), probe_t{71})
                           .timeout (wait_budget)
                           .async<probe_t> ());
        ASSERT_TRUE (wait_kernel_accepted (*node, accepted_before_request + 1));
        evidence->release_join_admission.complete (fw::result_t<void>::success ());
    }

    if (remote && !capture_request) {
        const auto normalization =
          publication->normalization_started.task ().result_for (wait_budget);
        ASSERT_TRUE (normalization && *normalization);
        EXPECT_EQ (publication->routes, bound ? 1 : 0);
        EXPECT_EQ (publication->handler_calls, 0);
        EXPECT_FALSE (publication->at_callback.task ().result_for (150ms))
          << "Join completion ran before the finishing CAS";
        publication->release_normalization.complete (fw::result_t<void>::success ());
    }
    if (bound) {
        ASSERT_TRUE (publication->joined.task ().result_for (wait_budget));
        const auto source_node = native_node (source);
        ASSERT_TRUE (host_lifecycle::wait_until (
          [&] {
              const auto binding = source_node->sessions ().current_binding (actor_id);
              return binding && binding->actor.node_id == second_rid;
          },
          wait_budget));
        auto native = native_node (target);
        const auto accepted = kernel_accepted (*native).result ().value ();
        connection->send_probe (72);
        ASSERT_TRUE (wait_kernel_accepted (*native, accepted + 1));
        EXPECT_EQ (publication->handler_calls, 0);
        if (!capture_request)
            EXPECT_FALSE (connection->wait_closed (3100ms));
        publication->release_joined.complete (fw::result_t<void>::success ());
        ASSERT_TRUE (evidence->join_completed.task ().result_for (wait_budget));
        EXPECT_EQ (publication->leaves, 1);
        EXPECT_EQ (publication->routes, 1);
        connection->send_probe (73);
        ASSERT_TRUE (wait_kernel_accepted (*native, accepted + 2));
        {
            std::lock_guard lock (evidence->mutex);
            EXPECT_TRUE (evidence->handled_payloads.empty ());
        }
        EXPECT_FALSE (connection->closed ());
        evidence->release_completion.complete (fw::result_t<void>::success ());
    }
    const auto authority_is_steady = [&] {
        auto row = repository->read_authority (key).result ().value ();
        const auto &snapshot = std::get<fw::authority_snapshot_t> (row);
        return !snapshot.aggregate || !snapshot.aggregate->relocation;
    };
    if (fail_joined) {
        ASSERT_TRUE (evidence->joined_callback_failed.task ().result_for (wait_budget));
        // Read the snapshot captured synchronously at on_join_completed before dispatch_open
        // triggers background normalization, avoiding a race with the test thread wakeup.
        const auto callback = publication->at_callback.task ().result_for (wait_budget);
        ASSERT_TRUE (callback && *callback);
        const auto &pending = callback->value ();
        const auto finishing = fw::runtime::finishing_relocation (pending);
        ASSERT_TRUE (finishing);
        const auto native = native_node (target);
        const auto publication_wait = native
                                        ->await_relocation_publication (
                                          pending, std::chrono::steady_clock::now () + wait_budget)
                                        .result_for (wait_budget);
        ASSERT_TRUE (publication_wait && *publication_wait);
        EXPECT_TRUE (host_lifecycle::wait_until (authority_is_steady, wait_budget));
        const auto rows = store->scan ({fw::runtime::relocation_completion::prefix (finishing->id)})
                            .result ()
                            .value ();
        ASSERT_TRUE (std::holds_alternative<fw::store_scan_page_t> (rows));
        EXPECT_EQ (std::get<fw::store_scan_page_t> (rows).items.size (), 1u);
        ASSERT_TRUE (evidence->join_completed.task ().result_for (wait_budget));
        {
            std::lock_guard lock (evidence->mutex);
            ASSERT_EQ (evidence->completions.size (), 1u);
            EXPECT_TRUE (
              std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]));
            EXPECT_EQ (evidence->completion_owners[0], target_rid);
        }
        return;
    }

    if (fail_completion) {
        ASSERT_TRUE (evidence->join_completed.task ().result_for (wait_budget));
        {
            std::lock_guard lock (evidence->mutex);
            ASSERT_EQ (evidence->completions.size (), 1u);
            EXPECT_TRUE (
              std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]));
            EXPECT_EQ (evidence->completion_owners[0], target_rid);
        }
        EXPECT_TRUE (host_lifecycle::wait_until (authority_is_steady, wait_budget));
        return;
    }

    const auto callback = publication->at_callback.task ().result_for (wait_budget);
    ASSERT_TRUE (callback && *callback);
    const auto &at_callback = callback->value ();
    ASSERT_EQ (at_callback.allocation.target.node_rid.value (), target_rid);
    const auto finishing = fw::runtime::finishing_relocation (at_callback);
    EXPECT_EQ (finishing.has_value (), remote && capture_request)
      << "Actor authority is finishing at Join completion";

    if (request) {
        const auto entered = publication->handler_entered.task ().result_for (wait_budget);
        ASSERT_TRUE (entered && *entered)
          << "The captured request did not reach its handler" << request_outcome (*request)
          << application_position ("source", source)
          << (remote ? application_position ("target", target) : std::string{})
          << "\n  authority steady=" << authority_is_steady ();
        EXPECT_FALSE (request->await_ready ());
        if (remote) {
            ASSERT_TRUE (finishing);
            EXPECT_TRUE (host_lifecycle::wait_until (authority_is_steady, wait_budget));
            const auto rows =
              store->scan ({fw::runtime::relocation_completion::prefix (finishing->id)})
                .result ()
                .value ();
            ASSERT_TRUE (std::holds_alternative<fw::store_scan_page_t> (rows));
            EXPECT_EQ (std::get<fw::store_scan_page_t> (rows).items.size (), 1u);
            EXPECT_FALSE (request->await_ready ());
        }
        publication->release_handler.complete (fw::result_t<void>::success ());
        const auto reply = request->result_for (wait_budget);
        ASSERT_TRUE (reply && *reply);
        EXPECT_EQ (reply->value ().value, 71);
        EXPECT_EQ (publication->handler_calls, 1);
    } else {
        EXPECT_FALSE (publication->handler_entered.task ().await_ready ());
    }

    if (bound) {
        std::unique_lock lock (evidence->mutex);
        const auto expected =
          capture_request ? std::vector<int>{71, 72, 73} : std::vector<int>{72, 73};
        ASSERT_TRUE (evidence->changed.wait_for (lock, wait_budget, [&] {
            return evidence->handled_payloads.size () >= expected.size ();
        }));
        EXPECT_EQ (evidence->handled_payloads, expected);
        EXPECT_EQ (publication->routes, 1);
        EXPECT_EQ (publication->leaves, 1);
    }
    ASSERT_TRUE (evidence->join_completed.task ().result_for (wait_budget));
    {
        std::lock_guard lock (evidence->mutex);
        ASSERT_EQ (evidence->completions.size (), 1u);
        EXPECT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]));
        EXPECT_EQ (evidence->completion_owners[0], target_rid);
    }
    EXPECT_TRUE (host_lifecycle::wait_until (authority_is_steady, wait_budget));
}

// Membership §4.2 step 7: the target starts a restored request once the Join completed and the
// Actor is open. It does not wait for the authority normalization.
TEST (ActorMaintenanceJoin, RestoredRequestStartsWhenItsActorOpens)
{
    auto evidence = std::make_shared<observations_t> ();
    evidence->hold_join_admission = true;
    auto store = std::make_shared<observed_location_store_t> ();
    auto repository = std::make_shared<fw::runtime::provider_location_repository_t> (*store);
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto publication = std::make_shared<publication_observation_t> ();
    auto completed_first = std::make_shared<std::atomic<bool>> (false);
    host_t source, target;
    release_callbacks_t release_callbacks{*evidence};
    const auto release_publication = std::shared_ptr<void> (nullptr, [publication] (void *) {
        publication->release_normalization.complete (fw::result_t<void>::success ());
    });
    configure (source, evidence, first_rid, store, relocations);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    ASSERT_TRUE (set_published_placement_weight (services, 0));
    configure (target, evidence, second_rid, store, relocations);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (target_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());

    evidence->before_room_probe_reply = [publication,
                                         observed = evidence.get ()] () -> fw::task_t<void> {
        EXPECT_TRUE (observed->join_completed.task ().await_ready ());
        ++publication->handler_calls;
        publication->handler_entered.complete (fw::result_t<void>::success ());
        co_return;
    };
    const auto key = fw::runtime::actor_authority_key (actor_id);
    store->before_next_write_when (
      [repository, key] (const fw::store_write_request_t &request) -> fw::task_t<bool> {
          auto row = co_await repository->read_authority (key);
          const auto *snapshot = std::get_if<fw::authority_snapshot_t> (&row);
          if (!snapshot || !fw::runtime::finishing_relocation (*snapshot)
              || snapshot->allocation.target.node_rid.value () != second_rid)
              co_return false;
          co_return std::ranges::any_of (request.conditions, [&] (const auto &condition) {
              const auto *version = std::get_if<fw::store_version_condition_t> (&condition);
              return version && version->expected.value == snapshot->store_version;
          });
      },
      [publication] () -> fw::task_t<void> {
          publication->normalization_started.complete (fw::result_t<void>::success ());
          co_await publication->release_normalization.task ();
      });
    const auto state =
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    native_node (target)->objects ().configure_relocation_materialization (
      [state] (const auto &frozen, const auto &object, const auto &spot,
               std::stop_token cancellation) {
          return fw::detail::spot_node_runtime_t (state).materialize_relocation_state (
            frozen, object, spot, cancellation);
      },
      [state, evidence, completed_first] (const auto &objects, const auto &before_join_completion,
                                          const auto &dispatch_open) {
          const auto committed =
            fw::detail::spot_node_runtime_t (state).commit_relocation_materialization (
              objects, before_join_completion, dispatch_open);
          if (!committed || !evidence->join_completed.task ().result_for (wait_budget))
              return committed;
          const auto deliveries =
            state->lane.run ([&] { return state->pending_join_delivery_work; }).get ();
          completed_first->store (std::ranges::all_of (deliveries, [] (const auto &delivery) {
              return delivery->terminal.task ().result_for (wait_budget).has_value ();
          }));
          return committed;
      },
      [state] (const auto &objects) {
          return fw::detail::spot_node_runtime_t (state).abort_relocation_materialization_async (
            objects);
      });

    auto &client = services.get_required<fw::actor_client_t> ();
    ASSERT_TRUE (client.send (fw::actor_id_t (actor_id), move_t{local_spot}).async ().result ());
    const auto admission = evidence->join_admission_entered.task ().result_for (wait_budget);
    ASSERT_TRUE (admission && *admission);
    const auto node = native_node (source);
    const auto accepted_before_request = kernel_accepted (*node).result ().value ();
    auto request = client.request (fw::actor_id_t (actor_id), probe_t{71})
                     .timeout (wait_budget)
                     .async<probe_t> ();
    ASSERT_TRUE (wait_kernel_accepted (*node, accepted_before_request + 1));
    evidence->release_join_admission.complete (fw::result_t<void>::success ());

    const auto entered = publication->handler_entered.task ().result_for (wait_budget);
    const auto held = publication->normalization_started.task ().result_for (wait_budget);
    EXPECT_TRUE (completed_first->load ()) << "The Join did not complete before activation";
    ASSERT_TRUE (held && *held)
      << "The authority normalization write was not intercepted before handler start";
    ASSERT_TRUE (entered && *entered)
      << "The restored request did not reach its handler" << request_outcome (request)
      << application_position ("source", source) << application_position ("target", target);
    publication->release_normalization.complete (fw::result_t<void>::success ());
    const auto reply = request.result_for (wait_budget);
    ASSERT_TRUE (reply && *reply);
    EXPECT_EQ (reply->value ().value, 71);
    EXPECT_EQ (publication->handler_calls, 1);
}

INSTANTIATE_TEST_SUITE_P (LocalAndRemote,
                          ActorJoinCallbackPublication,
                          testing::Values (std::make_tuple (false, false, false, false),
                                           std::make_tuple (false, true, false, false),
                                           std::make_tuple (true, false, false, false),
                                           std::make_tuple (true, true, false, false),
                                           std::make_tuple (true, true, true, false),
                                           std::make_tuple (true, false, false, true)),
                          [] (const auto &info) {
                              const bool remote = std::get<0> (info.param);
                              const bool capture_request = std::get<1> (info.param);
                              const bool fail_joined = std::get<2> (info.param);
                              const bool fail_completion = std::get<3> (info.param);
                              return std::string (remote ? "Remote" : "Local")
                                     + (capture_request ? "OneRequest" : "ZeroRequests")
                                     + (fail_joined ? "JoinCallbackFailure" : "")
                                     + (fail_completion ? "CompletionCallbackFailure" : "");
                          });
} // namespace
} // namespace zlink::framework::test::actor_maintenance_join

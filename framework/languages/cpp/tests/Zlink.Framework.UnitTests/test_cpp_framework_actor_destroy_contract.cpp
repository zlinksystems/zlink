/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_authority_fixture.hpp"
#include "../support/actor_destroy_end.hpp"
#include "../support/actor_maintenance_join_actors.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/cpp_source_root.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "../support/locked_value.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_record_fields.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>
#include <fstream>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
struct write_gate_t
{
    fw::task_t<void> hold ()
    {
        reached.complete (fw::result_t<void>::success ());
        return released.task ();
    }

    void release () { released.complete (fw::result_t<void>::success ()); }

    fw::task_completion_source_t<void> reached;
    fw::task_completion_source_t<void> released;
};

struct release_gate_t
{
    fw::task_completion_source_t<void> &released;

    ~release_gate_t () { released.complete (fw::result_t<void>::success ()); }
};

fw::store_key_t owner_lease_key (const std::string &owner_id)
{
    return {std::string ("owner-lease") + '\0' + owner_id};
}

const auto mesh_descriptor_prefix = std::string ("mesh-node") + '\0' + mesh_name + '\0';

enum class authority_put_hold_t
{
    none,
    before_write,
    after_write,
    fail_after_write,
    after_write_then_fail,
    before_write_then_fail_after_write
};

class actor_destroy_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        const auto authority = authority_key.load ();
        const bool rereading = authority && key.value == authority->value
                               && authority_reads.load () >= 0
                               && authority_reads.fetch_add (1) == authority_reread_at.load ();
        auto read = inner->read (std::move (key));
        if (rereading) {
            fw::detail::observe_task_terminal (
              read, [observed = reread_before_create_terminal] (const auto &result) {
                  if (result)
                      observed->complete (fw::result_t<bool>::success (true));
              });
            if (hold_authority_reread)
                return deliver_after (std::move (read), authority_reread_gate);
        }
        return read;
    }

    // The reader keeps the record that the Store returned before the gate opened.
    static fw::task_t<fw::store_read_result_t>
    deliver_after (fw::task_t<fw::store_read_result_t> read, write_gate_t &gate)
    {
        auto result = co_await read;
        co_await gate.hold ();
        co_return result;
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        const auto authority = authority_key.load ();
        const bool authority_put =
          authority && std::ranges::any_of (request.mutations, [&] (const auto &mutation) {
              const auto *put = std::get_if<fw::store_put_t> (&mutation);
              return put && put->key.value == authority->value;
          });
        const auto hold =
          authority_put
              && std::ranges::any_of (request.conditions,
                                      [&] (const auto &condition) {
                                          const auto *version =
                                            std::get_if<fw::store_version_condition_t> (&condition);
                                          return version && version->key.value == authority->value;
                                      })
            ? hold_next_authority_put.exchange (authority_put_hold_t::none)
            : authority_put_hold_t::none;
        if (hold == authority_put_hold_t::before_write
            || hold == authority_put_hold_t::before_write_then_fail_after_write)
            co_await authority_put_gate.hold ();
        if (authority_put && reject_next_authority_put.exchange (false))
            co_return fw::store_write_corrupt_t{};
        if (authority && !pass_authority_deletes
            && std::ranges::any_of (request.mutations, [&] (const auto &mutation) {
                   const auto *remove = std::get_if<fw::store_delete_t> (&mutation);
                   return remove && remove->key.value == authority->value;
               })) {
            co_await authority_delete_gate.hold ();
            if (reject_delete)
                co_return fw::store_write_corrupt_t{};
        }
        if (const auto owner = republishing_owner.load ()) {
            static const auto descriptor_key =
              mesh_descriptor_prefix + zlink::routing_id_t::from (first_rid).to_hex ();
            for (const auto &mutation : request.mutations) {
                const auto *put = std::get_if<fw::store_put_t> (&mutation);
                if (!put)
                    continue;
                if (put->key.value == descriptor_key) {
                    namespace fields = fw::runtime::location_record_fields;
                    const auto record = nlohmann::json::parse (put->bytes);
                    if (record.at (fields::ownerId) == owner->owner_id
                        && record.at (fields::leaseGeneration)
                             != std::to_string (owner->lease_generation))
                        co_await descriptor_gate.hold ();
                }
                // The next heartbeat reaches this write after the publication has settled.
                if (descriptor_gate.released.task ().await_ready ()
                    && put->key.value == owner_lease_key (owner->owner_id).value)
                    owner_renewing.complete (fw::result_t<void>::success ());
            }
        }
        auto written = co_await inner->write (std::move (request));
        if (hold == authority_put_hold_t::after_write
            || hold == authority_put_hold_t::after_write_then_fail)
            co_await authority_put_gate.hold ();
        if (hold == authority_put_hold_t::fail_after_write
            || hold == authority_put_hold_t::after_write_then_fail
            || hold == authority_put_hold_t::before_write_then_fail_after_write)
            co_return fw::store_write_corrupt_t{};
        co_return written;
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        if (hide_mesh_descriptors && request.prefix == mesh_descriptor_prefix)
            co_return fw::store_scan_page_t{};
        co_return co_await inner->scan (std::move (request));
    }

    std::shared_ptr<fw::location_store_t> inner =
      std::make_shared<fw::runtime::in_memory_location_store_t> ();
    locked_value_t<std::shared_ptr<const fw::store_key_t>> authority_key;
    std::atomic<int> authority_reads{-1};
    std::atomic<int> authority_reread_at{1};
    std::atomic<bool> hold_authority_reread{false};
    const std::shared_ptr<fw::task_completion_source_t<bool>> reread_before_create_terminal =
      fw::detail::make_task_completion_source<bool> ();
    std::atomic<bool> hide_mesh_descriptors{false};
    std::atomic<authority_put_hold_t> hold_next_authority_put{authority_put_hold_t::none};
    std::atomic<bool> reject_next_authority_put{false};
    std::atomic<bool> pass_authority_deletes{false};
    std::atomic<bool> reject_delete{false};
    locked_value_t<std::shared_ptr<const fw::location_owner_token_t>> republishing_owner;
    write_gate_t authority_put_gate;
    write_gate_t authority_delete_gate;
    write_gate_t authority_reread_gate;
    write_gate_t descriptor_gate;
    fw::task_completion_source_t<void> owner_renewing;
};

using dispatch_errors_t = fw::test::telemetry_observations_t<fw::message_dispatch_error_event_t>;

class ActorDestroyContract : public testing::Test
{
  protected:
    void SetUp () override
    {
        configure (owner, observations, first_rid, store,
                   std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
        auto &dispatch = owner.app.add_zlink_framework ().configure_dispatch ();
        fw::detail::dispatch_options_access_t::set_observer_for_tests (
          dispatch, [relayed = disconnect_relayed] (const fw::message_flow_event_t &event) {
              if (event.packet_name == fw::runtime::protocol::session_disconnected_packet_name
                  && event.detail_stage == "relay_actor_packet.enter")
                  relayed->complete (fw::result_t<void>::success ());
          });
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          dispatch, [errors = disconnect_errors] (const fw::message_dispatch_error_event_t &event) {
              if (event.packet_name == fw::runtime::protocol::session_disconnected_packet_name)
                  errors->record (event);
          });
        owner.start ();
        ASSERT_TRUE (ready (owner));
        services = owner.app.advanced ().services ().build_provider ();
        manager = services->get_required<fw::actor_manager_t> ();
        const auto created = manager.get_or_create (fw::actor_id_t (actor_id), actor_type)
                               .async ()
                               .result_for (wait_budget);
        ASSERT_TRUE (created && *created);
        actor_reference = std::get<fw::actor_create_created_t> (created->value ()).actor;
        // An application reply confirms that the initial Entry handoff released the move seal.
        const auto probe = services->get_required<fw::actor_client_t> ()
                             .request (fw::actor_id_t (actor_id), probe_t{17})
                             .async<probe_t> ()
                             .result_for (wait_budget);
        ASSERT_TRUE (probe && *probe);
        ASSERT_EQ (probe->value ().value, 17);
        identify_authority ();
    }

    // Host shutdown removes the remaining authority row; a held Delete would block that sweep.
    void TearDown () override
    {
        store->reject_delete = false;
        store->authority_delete_gate.release ();
    }

    void identify_authority ()
    {
        const auto authority = services->get_required<fw::location_repository_t> ()
                                 .read_authority (fw::runtime::actor_authority_key (actor_id))
                                 .result ()
                                 .value ();
        before_destroy = std::get<fw::authority_snapshot_t> (authority);
        const auto scan = store->scan ({"", std::nullopt, 100}).result ().value ();
        for (const auto &entry : std::get<fw::store_scan_page_t> (scan).items)
            if (entry.value.version.value == before_destroy.store_version)
                store->authority_key.store (std::make_shared<const fw::store_key_t> (entry.key));
        ASSERT_TRUE (store->authority_key.load ());
    }

    fw::task_t<fw::store_write_result_t> end_owner_lease ()
    {
        return store->inner->write (
          {{}, {fw::store_delete_t{owner_lease_key (before_destroy.owner.owner_id)}}});
    }

    // Ends the owner lease as if the owner process stopped. The owner cannot take the Actor over
    // with a new lease until the two gates open.
    void end_owner_lease_for_good ()
    {
        store->hold_next_authority_put = authority_put_hold_t::before_write;
        store->republishing_owner.store (
          std::make_shared<const fw::location_owner_token_t> (before_destroy.owner));
        const auto ended = end_owner_lease ().result_for (wait_budget);
        ASSERT_TRUE (ended && *ended);
        ASSERT_TRUE (store->descriptor_gate.reached.task ().result_for (wait_budget));
    }

    std::shared_ptr<fw::detail::spot_node_builder_state_t> owner_node ()
    {
        return fw::detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ())
          .front ()
          ->spot_state;
    }

    // The notification that the node of a closed session sends to its Actor.
    fw::task_t<void> notify_session_disconnected (fw::service_provider_t &session_node,
                                                  std::string target_actor = actor_id)
    {
        const auto &target = before_destroy.allocation.target;
        const auto node_generation = static_cast<std::uint64_t> (target.node_lifecycle_generation);
        const fw::runtime::stateful::stream_binding_t binding{
          .connection = {.connection_id = "closed-session",
                         .connection_generation = 1,
                         .owner_node_rid = zlink::routing_id_t::from (first_rid),
                         .owner_node_generation = node_generation},
          .binding_generation = 7,
          .actor = {.key = std::move (target_actor),
                    .object_generation = before_destroy.object_generation,
                    .authority_owner_generation = before_destroy.authority_owner_generation,
                    .mesh_name = mesh_name,
                    .node_id = first_rid},
          .target_node_generation = node_generation,
          .owner_lease_generation =
            static_cast<std::uint64_t> (before_destroy.owner.lease_generation)};
        const auto gateway =
          session_node.get_required<fw::detail::actor_gateway_runtime_t> ().weak_state ().lock ();
        co_await gateway->disconnect_dispatcher (actor (), binding);
    }

    // While the authority is Ready, only the Actor's queue refuses a request with this message. It
    // runs the request after the notification, so the reply shows that the notification has found
    // the pending destroy and has given its turn back.
    void expect_disconnect_held (const fw::task_t<void> &notified)
    {
        const auto relayed = disconnect_relayed->task ().result_for (wait_budget);
        ASSERT_TRUE (relayed) << failure_of (notified);
        ASSERT_EQ (authority_state (), fw::runtime::actor_authority_state_t::ready);
        const auto during = services->get_required<fw::actor_client_t> ()
                              .request (actor ().actor_id (), probe_t{29})
                              .async<probe_t> ()
                              .result_for (wait_budget);
        ASSERT_TRUE (during);
        ASSERT_FALSE (*during);
        EXPECT_EQ (during->error_kind (), fw::framework_error_kind_t::unavailable);
        ASSERT_NE (during->error (), nullptr);
        EXPECT_STREQ (during->error ()->what (), "actor destruction is pending");
        EXPECT_FALSE (notified.await_ready ())
          << "The notification did not wait for the CAS. " << failure_of (notified);
        EXPECT_EQ (disconnect_callbacks (), 0);
    }

    static std::string failure_of (const fw::task_t<void> &notified)
    {
        if (!notified.await_ready ())
            return "The notification is pending";
        const auto &result = notified.result ();
        return result ? "The notification succeeded"
                      : "Notification Failure: "
                          + std::string (result.error () ? result.error ()->what () : "");
    }

    int disconnect_callbacks ()
    {
        std::lock_guard lock (observations->mutex);
        return observations->disconnect_callbacks;
    }

    void expect_disconnect_dropped (const fw::task_t<void> &notified)
    {
        const auto result = notified.result_for (wait_budget);
        ASSERT_TRUE (result) << "The notification did not end";
        EXPECT_TRUE (*result) << failure_of (notified);
        fw::test::acknowledge_delivery (std::chrono::steady_clock::now () + wait_budget);
        EXPECT_TRUE (disconnect_errors->snapshot ().empty ());
        EXPECT_EQ (disconnect_callbacks (), 0);
    }

    // A node that only calls. A route to the owner is admitted unless descriptors are hidden.
    struct caller_t
    {
        host_t host;
        std::optional<fw::service_provider_t> services;

        fw::actor_manager_t &manager () { return services->get_required<fw::actor_manager_t> (); }
        std::size_t ready_peers ()
        {
            return services->get_required<fw::route_mesh_runtime_t> ()
              .snapshot (mesh_name)
              ->ready_peer_count;
        }
    };

    void start_caller (caller_t &caller, std::chrono::milliseconds request_timeout = wait_budget)
    {
        auto &options = caller.host.app.add_zlink_framework ();
        caller.host.app.logging ().use_file (std::string (second_rid) + ".flow");
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::detailed);
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (store);
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::client)
          .set_routing_id (zlink::routing_id_t::from (second_rid))
          .listen ("tcp://127.0.0.1:0")
          .set_default_request_timeout (request_timeout);
        caller.host.start ();
        ASSERT_TRUE (ready (caller.host));
        caller.services = caller.host.app.advanced ().services ().build_provider ();
        if (!store->hide_mesh_descriptors) {
            ASSERT_TRUE (
              peer_ready (caller.services->get_required<fw::route_mesh_runtime_t> (), first_rid));
        }
    }

    // Without a route, a call that needs command 27 ends with "not RouteMesh-admitted".
    void start_unconnected_caller (caller_t &caller)
    {
        store->hide_mesh_descriptors = true;
        ASSERT_NO_FATAL_FAILURE (start_caller (caller));
        ASSERT_EQ (caller.ready_peers (), 0u);
    }

    void expect_destroy_error (caller_t &caller,
                               const fw::actor_ref_t &reference,
                               fw::framework_error_kind_t kind,
                               const char *message)
    {
        const auto destroyed = caller.manager ().destroy (reference).result_for (wait_budget);
        ASSERT_TRUE (destroyed);
        ASSERT_FALSE (*destroyed);
        EXPECT_EQ (destroyed->error_kind (), kind);
        ASSERT_NE (destroyed->error (), nullptr);
        EXPECT_STREQ (destroyed->error ()->what (), message);
    }

    fw::authority_snapshot_t current_authority ()
    {
        return std::get<fw::authority_snapshot_t> (
          services->get_required<fw::location_repository_t> ()
            .read_authority (fw::runtime::actor_authority_key (actor_id))
            .result ()
            .value ());
    }

    fw::runtime::actor_authority_state_t authority_state ()
    {
        return fw::runtime::read_actor_authority_payload (current_authority ().payload, actor_id)
          .state;
    }

    fw::task_t<fw::actor_create_result_t> contend_for_creation (fw::actor_create_call_t call)
    {
        // A Create reads the authority before it chooses a target (location runtime §6.1), at most
        // once more to release an ended record, and once to reserve. The fourth read is a reread.
        store->authority_reread_at = 3;
        store->authority_reads = 0;
        auto creating = call.async ();
        fw::detail::observe_task_terminal (
          creating, [observed = store->reread_before_create_terminal] (const auto &) {
              observed->complete (fw::result_t<bool>::success (false));
          });
        return creating;
    }

    void expect_authority_reread_before_completion (
      const fw::task_t<fw::actor_create_result_t> &creating)
    {
        const auto first = store->reread_before_create_terminal->task ().result_for (wait_budget);
        ASSERT_TRUE (first && *first) << "The creation neither reread authority nor completed";
        ASSERT_TRUE (first->value ())
          << "The creation completed before rereading authority, error kind "
          << static_cast<int> (creating.result ().error_kind ());
        EXPECT_FALSE (creating.await_ready ());
    }

    // The first destroy fails although the Store keeps its Closing, and the Actor stays alive.
    void store_closing_but_report_failure ()
    {
        store->pass_authority_deletes = true;
        store->hold_next_authority_put = authority_put_hold_t::fail_after_write;
        const auto failed = manager.destroy (actor ()).result_for (wait_budget);
        ASSERT_TRUE (failed && !*failed);
        ASSERT_EQ (authority_state (), fw::runtime::actor_authority_state_t::closing);
        const auto node = owner_node ();
        ASSERT_TRUE (node->lane.run_sync ([&] { return node->destroying_actors.empty (); }));
        ASSERT_TRUE (fw::detail::spot_node_runtime_t (node).actor_spot (actor ()));
    }

    // The first call's Closing is stored and its reply is held. The second call reads that Closing,
    // joins from the Actor's turn, and keeps the turn while it waits.
    void join_before_the_first_cas_reply (authority_put_hold_t hold,
                                          std::optional<fw::result_t<bool>> &first,
                                          std::optional<fw::result_t<bool>> &second)
    {
        const auto node = owner_node ();
        const auto entered = fw::detail::make_task_completion_source<void> ();
        const auto call = fw::detail::make_task_completion_source<void> ();
        release_gate_t release_call{*call};
        release_gate_t release_put{store->authority_put_gate.released};
        const auto turn = fw::detail::spot_node_runtime_t (node).run_actor_turn (
          actor (),
          [manager = manager, ref = actor (), entered,
           call] (fw::actor_t &, std::stop_token) mutable -> fw::task_t<fw::result_t<bool>> {
              entered->complete (fw::result_t<void>::success ());
              co_await call->task ();
              co_return co_await fw::runtime::await_result (manager.destroy (ref));
          });
        ASSERT_TRUE (entered->task ().result_for (wait_budget));

        store->pass_authority_deletes = true;
        store->hold_next_authority_put = hold;
        const auto destroying = manager.destroy (actor ());
        ASSERT_TRUE (store->authority_put_gate.reached.task ().result_for (wait_budget));
        ASSERT_EQ (authority_state (), fw::runtime::actor_authority_state_t::closing);
        call->complete (fw::result_t<void>::success ());
        ASSERT_TRUE (fw::test::host_lifecycle::wait_until (
          [&] {
              return node->lane.run_sync ([&] {
                  const auto operation = node->actor_destroy (
                    std::string (actor_type) + ":" + actor_id, actor ().object_generation ());
                  return operation && !operation->accepted_turns.empty ();
              });
          },
          wait_budget))
          << "The second destroy did not join the first";
        EXPECT_FALSE (turn.result_for (50ms)) << "The second destroy did not wait for the reply";
        EXPECT_FALSE (destroying.await_ready ());

        store->authority_put_gate.release ();
        first = destroying.result_for (wait_budget);
        ASSERT_TRUE (first);
        const auto joined = turn.result_for (wait_budget);
        ASSERT_TRUE (joined && *joined);
        second = joined->value ();
    }

    void expect_ended_and_replaceable ()
    {
        ASSERT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
        EXPECT_FALSE (fw::detail::spot_node_runtime_t (owner_node ()).actor_spot (actor ()));
        ASSERT_NO_FATAL_FAILURE (expect_authority_missing_in_store ());
        const auto created =
          manager.create (actor ().actor_id (), actor_type).async ().result_for (wait_budget);
        ASSERT_TRUE (created && *created);
        const auto *replacement = std::get_if<fw::actor_create_created_t> (&created->value ());
        ASSERT_NE (replacement, nullptr);
        EXPECT_GT (replacement->actor.object_generation (), actor ().object_generation ());
    }

    void expect_authority_missing_in_store ()
    {
        const auto key = store->authority_key.load ();
        const auto read = store->inner->read (*key).result_for (wait_budget);
        ASSERT_TRUE (read.has_value ()) << "Authority Store read did not finish";
        ASSERT_TRUE (*read) << "Authority Store read failed (error kind "
                            << static_cast<int> (read->error_kind ()) << ") "
                            << read->error ()->what ();
        EXPECT_TRUE (std::holds_alternative<fw::store_missing_t> (read->value ()))
          << "Authority key " << testing::PrintToString (key->value) << " remains at StoreVersion "
          << std::get<fw::store_found_t> (read->value ()).value.version.value;
    }

    std::shared_ptr<actor_destroy_store_t> store = std::make_shared<actor_destroy_store_t> ();
    const std::shared_ptr<observations_t> observations = std::make_shared<observations_t> ();
    const std::shared_ptr<fw::task_completion_source_t<void>> disconnect_relayed =
      fw::detail::make_task_completion_source<void> ();
    const std::shared_ptr<dispatch_errors_t> disconnect_errors =
      std::make_shared<dispatch_errors_t> ();
    host_t owner;
    std::optional<fw::service_provider_t> services;
    fw::actor_manager_t manager;
    const fw::actor_ref_t &actor () const { return *actor_reference; }
    std::optional<fw::actor_ref_t> actor_reference;
    fw::authority_snapshot_t before_destroy;
};
} // namespace

TEST_F (ActorDestroyContract, ActorSpotCanBeReadOnSpotLane)
{
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ()).front ();
    const auto &node = registration->spot_state;
    const fw::detail::spot_node_runtime_t spots (node);
    const auto entry = spots.resolve_entry_spot_id ();
    ASSERT_TRUE (entry.has_value ());

    const auto actual = node->lane
                          .run ([&] {
                              EXPECT_TRUE (node->lane.is_on_lane ());
                              return spots.actor_spot (actor ());
                          })
                          .get ();
    EXPECT_EQ (entry, actual);
}

TEST_F (ActorDestroyContract, BoundSessionCanReadCleanupOnSpotLane)
{
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ()).front ();
    const auto &node = registration->spot_state;
    auto session = services->get_required<fw::detail::actor_gateway_runtime_t> ()
                     .actor_context (actor ())
                     .bound_session ();
    const auto read_error = [&] {
        return node->lane
          .run ([&] {
              EXPECT_TRUE (node->lane.is_on_lane ());
              return session.send (view_t{1}).async ().result ().error_kind ();
          })
          .get ();
    };
    EXPECT_EQ (read_error (), fw::framework_error_kind_t::invalid_operation);

    store->pass_authority_deletes = true;
    const auto destroyed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    ASSERT_TRUE (destroy_completed (node, actor (), wait_budget));
    EXPECT_EQ (read_error (), fw::framework_error_kind_t::not_found);
}

TEST_F (ActorDestroyContract, GetOrCreateWaitsForNewIncarnation)
{
    release_gate_t release{store->authority_delete_gate.released};
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto creating =
      contend_for_creation (manager.get_or_create (actor ().actor_id (), actor_type));
    ASSERT_NO_FATAL_FAILURE (expect_authority_reread_before_completion (creating));
    store->authority_delete_gate.release ();
    const auto destroyed = destroying.result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    const auto created = creating.result_for (wait_budget);
    ASSERT_TRUE (created && *created);
    const auto *new_actor = std::get_if<fw::actor_create_created_t> (&created->value ());
    ASSERT_NE (new_actor, nullptr);
    EXPECT_GT (new_actor->actor.object_generation (), actor ().object_generation ());
}

TEST_F (ActorDestroyContract, ExclusiveCreateReportsAlreadyExistsUntilDeletion)
{
    release_gate_t release{store->authority_delete_gate.released};
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    ASSERT_EQ (authority_state (), fw::runtime::actor_authority_state_t::closing);
    const auto duplicate =
      manager.create (actor ().actor_id (), actor_type).async ().result_for (wait_budget);
    ASSERT_TRUE (duplicate);
    ASSERT_FALSE (*duplicate);
    EXPECT_EQ (duplicate->error_kind (), fw::framework_error_kind_t::already_exists);

    store->authority_delete_gate.release ();
    const auto destroyed = destroying.result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    ASSERT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
    const auto created =
      manager.create (actor ().actor_id (), actor_type).async ().result_for (wait_budget);
    ASSERT_TRUE (created && *created);
    const auto *replacement = std::get_if<fw::actor_create_created_t> (&created->value ());
    ASSERT_NE (replacement, nullptr);
    EXPECT_GT (replacement->actor.object_generation (), actor ().object_generation ());
    const auto found = manager.find (actor ().actor_id ()).result_for (wait_budget);
    ASSERT_TRUE (found && *found && found->value ());
    EXPECT_EQ (found->value ()->actor_id (), replacement->actor.actor_id ());
    EXPECT_EQ (found->value ()->object_generation (), replacement->actor.object_generation ());
    EXPECT_EQ (found->value ()->node_rid ().value (), replacement->actor.node_rid ().value ());
    EXPECT_EQ (found->value ()->mesh_name (), replacement->actor.mesh_name ());
}

TEST_F (ActorDestroyContract, ExclusiveCreateWaitsForCreatingActorToBecomeReady)
{
    store->pass_authority_deletes = true;
    const auto destroyed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    ASSERT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));

    release_gate_t release{store->authority_put_gate.released};
    // Hold the CAS that publishes Ready. The first Create's reservation is already visible.
    store->hold_next_authority_put = authority_put_hold_t::before_write;
    const auto winner = manager.create (actor ().actor_id (), actor_type).async ();
    ASSERT_TRUE (store->authority_put_gate.reached.task ().result_for (wait_budget));
    ASSERT_EQ (authority_state (), fw::runtime::actor_authority_state_t::creating);
    const auto contender = contend_for_creation (manager.create (actor ().actor_id (), actor_type));
    ASSERT_NO_FATAL_FAILURE (expect_authority_reread_before_completion (contender));

    store->authority_put_gate.release ();
    const auto created = winner.result_for (wait_budget);
    ASSERT_TRUE (created && *created);
    EXPECT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created->value ()));
    const auto duplicate = contender.result_for (wait_budget);
    ASSERT_TRUE (duplicate);
    ASSERT_FALSE (*duplicate);
    EXPECT_EQ (duplicate->error_kind (), fw::framework_error_kind_t::already_exists);
}

TEST_F (ActorDestroyContract, ExclusiveCreateReturnsAlreadyExistsForReadyActor)
{
    const auto duplicate =
      manager.create (actor ().actor_id (), actor_type).async ().result_for (wait_budget);
    ASSERT_TRUE (duplicate);
    ASSERT_FALSE (*duplicate);
    EXPECT_EQ (duplicate->error_kind (), fw::framework_error_kind_t::already_exists);
}

TEST_F (ActorDestroyContract, FindOmitsClosingAuthority)
{
    release_gate_t release{store->authority_delete_gate.released};
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto authority = services->get_required<fw::location_repository_t> ()
                             .read_authority (fw::runtime::actor_authority_key (actor_id))
                             .result ()
                             .value ();
    const auto &closing = std::get<fw::authority_snapshot_t> (authority);
    const auto payload = fw::runtime::decode_canonical_authority_payload (closing.payload);
    ASSERT_TRUE (payload && !payload->body.empty ());
    EXPECT_EQ (payload->body.front (), std::byte{3});
    EXPECT_TRUE (closing.same_incarnation (before_destroy));
    EXPECT_EQ (closing.owner.lease_generation, before_destroy.owner.lease_generation);
    EXPECT_NE (closing.store_version, before_destroy.store_version);
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found);
    EXPECT_FALSE (found->value ().has_value ());
    store->authority_delete_gate.release ();
    const auto destroyed = destroying.result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
}

TEST_F (ActorDestroyContract, ClosingCasFailureRestoresActorAndAllowsDestroy)
{
    release_gate_t release{store->authority_delete_gate.released};
    // After Entry handoff, the first Put on this authority is the Closing CAS.
    store->reject_next_authority_put = true;
    const auto failed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (failed && !*failed);
    ASSERT_FALSE (store->reject_next_authority_put.load ());

    const auto authority = services->get_required<fw::location_repository_t> ()
                             .read_authority (fw::runtime::actor_authority_key (actor_id))
                             .result_for (wait_budget);
    ASSERT_TRUE (authority && *authority);
    const auto *ready = std::get_if<fw::authority_snapshot_t> (&authority->value ());
    ASSERT_NE (ready, nullptr);
    const auto payload = fw::runtime::decode_canonical_authority_payload (ready->payload);
    ASSERT_TRUE (payload && !payload->body.empty ());
    EXPECT_EQ (payload->body.front (), std::byte{0});
    EXPECT_EQ (ready->store_version, before_destroy.store_version);

    const auto probe = services->get_required<fw::actor_client_t> ()
                         .request (actor ().actor_id (), probe_t{23})
                         .async<probe_t> ()
                         .result_for (wait_budget);
    EXPECT_TRUE (probe && *probe && probe->value ().value == 23);

    store->authority_delete_gate.release ();
    const auto destroyed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
}

TEST_F (ActorDestroyContract, RequestDuringClosingCasIsUnavailableAndServedAfterCasFailure)
{
    release_gate_t release{store->authority_delete_gate.released};
    release_gate_t release_put{store->authority_put_gate.released};
    // After Entry handoff, the first Put on this authority is the Closing CAS.
    store->hold_next_authority_put = authority_put_hold_t::before_write;
    store->reject_next_authority_put = true;
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_put_gate.reached.task ().result_for (wait_budget));

    auto &client = services->get_required<fw::actor_client_t> ();
    const auto during =
      client.request (actor ().actor_id (), probe_t{29}).async<probe_t> ().result_for (wait_budget);
    ASSERT_TRUE (during);
    ASSERT_FALSE (*during);
    EXPECT_EQ (during->error_kind (), fw::framework_error_kind_t::unavailable);

    store->authority_put_gate.release ();
    const auto failed = destroying.result_for (wait_budget);
    ASSERT_TRUE (failed && !*failed);
    const auto after =
      client.request (actor ().actor_id (), probe_t{31}).async<probe_t> ().result_for (wait_budget);
    ASSERT_TRUE (after && *after);
    EXPECT_EQ (after->value ().value, 31);
}

TEST_F (ActorDestroyContract, DisconnectDuringClosingCasIsDeliveredOnceAfterCasFailure)
{
    release_gate_t release{store->authority_delete_gate.released};
    release_gate_t release_put{store->authority_put_gate.released};
    store->hold_next_authority_put = authority_put_hold_t::before_write;
    store->reject_next_authority_put = true;
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_put_gate.reached.task ().result_for (wait_budget));
    const auto notified = notify_session_disconnected (*services);
    ASSERT_NO_FATAL_FAILURE (expect_disconnect_held (notified));

    store->authority_put_gate.release ();
    const auto failed = destroying.result_for (wait_budget);
    ASSERT_TRUE (failed && !*failed);
    const auto delivered = notified.result_for (wait_budget);
    EXPECT_TRUE (delivered && *delivered) << failure_of (notified);
    const auto after = services->get_required<fw::actor_client_t> ()
                         .request (actor ().actor_id (), probe_t{31})
                         .async<probe_t> ()
                         .result_for (wait_budget);
    ASSERT_TRUE (after && *after);
    EXPECT_EQ (after->value ().value, 31);
    EXPECT_EQ (disconnect_callbacks (), 1);
}

TEST_F (ActorDestroyContract, DisconnectDuringClosingCasIsDeliveredWhenTheStoredCasReportsFailure)
{
    release_gate_t release{store->authority_delete_gate.released};
    release_gate_t release_put{store->authority_put_gate.released};
    store->hold_next_authority_put = authority_put_hold_t::before_write_then_fail_after_write;
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_put_gate.reached.task ().result_for (wait_budget));
    const auto notified = notify_session_disconnected (*services);
    ASSERT_NO_FATAL_FAILURE (expect_disconnect_held (notified));

    store->authority_put_gate.release ();
    const auto failed = destroying.result_for (wait_budget);
    ASSERT_TRUE (failed && !*failed);
    ASSERT_EQ (authority_state (), fw::runtime::actor_authority_state_t::closing);
    const auto delivered = notified.result_for (wait_budget);
    EXPECT_TRUE (delivered && *delivered) << failure_of (notified);
    EXPECT_EQ (disconnect_callbacks (), 1);
}

TEST_F (ActorDestroyContract, DisconnectDuringClosingCasIsDroppedAfterCasSuccess)
{
    release_gate_t release{store->authority_delete_gate.released};
    release_gate_t release_put{store->authority_put_gate.released};
    store->hold_next_authority_put = authority_put_hold_t::before_write;
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_put_gate.reached.task ().result_for (wait_budget));
    const auto notified = notify_session_disconnected (*services);
    ASSERT_NO_FATAL_FAILURE (expect_disconnect_held (notified));

    store->authority_put_gate.release ();
    const auto accepted = destroying.result_for (wait_budget);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    store->authority_delete_gate.release ();
    EXPECT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
    expect_disconnect_dropped (notified);
}

TEST_F (ActorDestroyContract, RemoteDisconnectAfterAcceptanceIsDropped)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_caller (caller));
    release_gate_t release{store->authority_delete_gate.released};
    const auto accepted = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    expect_disconnect_dropped (notify_session_disconnected (*caller.services));

    store->authority_delete_gate.release ();
    ASSERT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
    expect_disconnect_dropped (notify_session_disconnected (*caller.services));
}

TEST_F (ActorDestroyContract, RemoteDisconnectForAnActorThatNeverCameIsNotFound)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_caller (caller));
    const auto notified = notify_session_disconnected (*caller.services, "never-came");
    const auto result = notified.result_for (wait_budget);
    ASSERT_TRUE (result);
    ASSERT_FALSE (*result) << "The notification of an unknown Actor was dropped";
    EXPECT_EQ (result->error_kind (), fw::framework_error_kind_t::not_found);
    EXPECT_EQ (disconnect_callbacks (), 0);
}

TEST_F (ActorDestroyContract, OwnerDestroyJoinsAcceptance)
{
    release_gate_t release{store->authority_delete_gate.released};
    const auto first = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (first && *first && first->value ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto second = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (second && *second && second->value ());
    EXPECT_EQ (authority_state (), fw::runtime::actor_authority_state_t::closing);
    store->authority_delete_gate.release ();
    EXPECT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
    expect_authority_missing_in_store ();
}

TEST_F (ActorDestroyContract, OwnerDestroyThatReadClosingSharesTheFirstSuccess)
{
    std::optional<fw::result_t<bool>> first;
    std::optional<fw::result_t<bool>> second;
    ASSERT_NO_FATAL_FAILURE (
      join_before_the_first_cas_reply (authority_put_hold_t::after_write, first, second));
    ASSERT_TRUE (*first && *second);
    EXPECT_TRUE (first->value ());
    EXPECT_TRUE (second->value ());
    expect_ended_and_replaceable ();
}

TEST_F (ActorDestroyContract, OwnerDestroyThatReadClosingSharesTheFirstFailure)
{
    std::optional<fw::result_t<bool>> first;
    std::optional<fw::result_t<bool>> second;
    ASSERT_NO_FATAL_FAILURE (
      join_before_the_first_cas_reply (authority_put_hold_t::after_write_then_fail, first, second));
    ASSERT_FALSE (*first);
    ASSERT_FALSE (*second) << "The joined destroy did not receive the failure of the first step";
    EXPECT_EQ (first->error_kind (), second->error_kind ());
    ASSERT_TRUE (first->error () && second->error ());
    EXPECT_STREQ (first->error ()->what (), second->error ()->what ());
    ASSERT_EQ (authority_state (), fw::runtime::actor_authority_state_t::closing);

    const auto next = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (next && *next && next->value ());
    expect_ended_and_replaceable ();
}

TEST_F (ActorDestroyContract, OwnerDestroyAfterAStoredCasReportedFailureEndsTheActor)
{
    ASSERT_NO_FATAL_FAILURE (store_closing_but_report_failure ());
    const auto second = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (second && *second && second->value ());
    expect_ended_and_replaceable ();
}

TEST_F (ActorDestroyContract, EntrySpotDestroyAfterAStoredCasReportedFailureEndsTheActor)
{
    ASSERT_NO_FATAL_FAILURE (store_closing_but_report_failure ());
    {
        const auto node = owner_node ();
        const auto entry_id = fw::detail::spot_node_runtime_t (node).resolve_entry_spot_id ();
        ASSERT_TRUE (entry_id);
        const auto [entry, member] = node->lane.run_sync ([&] {
            const auto context = fw::detail::spot_context_access_t::state (
              node->spot_contexts_by_id.at (std::string (*entry_id)));
            return std::pair{std::static_pointer_cast<entry_t> (context->spot_instance),
                             std::static_pointer_cast<actor_t> (node->actor_instances.at (
                               std::string (actor_type) + ":" + actor_id))};
        });
        ASSERT_TRUE (entry && member);
        const auto second = entry->context ().destroy_actor (*member).result_for (wait_budget);
        ASSERT_TRUE (second);
        ASSERT_TRUE (*second) << second->error ()->what ();
    }
    expect_ended_and_replaceable ();
}

TEST_F (ActorDestroyContract, OwnerDestroyThatReadClosingIsAcceptedWhenTheDestroyEnds)
{
    release_gate_t release{store->authority_delete_gate.released};
    release_gate_t release_read{store->authority_reread_gate.released};
    const auto first = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (first && *first && first->value ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));

    // The first read of the second call finds Closing. Hold its next one until the destroy ends.
    store->hold_authority_reread = true;
    store->authority_reads = 0;
    const auto second = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_reread_gate.reached.task ().result_for (wait_budget));
    store->authority_delete_gate.release ();
    ASSERT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
    store->authority_reread_gate.release ();
    const auto accepted = second.result_for (wait_budget);
    ASSERT_TRUE (accepted && *accepted);
    EXPECT_TRUE (accepted->value ()) << "A call that read Closing did not report the acceptance";
}

TEST_F (ActorDestroyContract, FailedRemovalKeepsClosingAndTheCallResult)
{
    release_gate_t release{store->authority_delete_gate.released};
    store->reject_delete = true;
    const auto accepted = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    store->authority_delete_gate.release ();
    EXPECT_FALSE (destroy_completed (owner_node (), actor (), wait_budget));

    // The incarnation stays Closing: it is accepted, hidden, and blocks a new one.
    EXPECT_EQ (authority_state (), fw::runtime::actor_authority_state_t::closing);
    const auto later = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (later && *later && later->value ());
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found);
    EXPECT_FALSE (found->value ().has_value ());
    const auto creating = manager.get_or_create (fw::actor_id_t (actor_id), actor_type)
                            .timeout (200ms)
                            .async ()
                            .result_for (wait_budget);
    ASSERT_TRUE (creating);
    ASSERT_FALSE (*creating);
    EXPECT_EQ (creating->error_kind (), fw::framework_error_kind_t::deadline_exceeded);
}

TEST_F (ActorDestroyContract, OwnTurnReturnsAtAcceptanceAndTheStepsFollowTheTurn)
{
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ()).front ();
    const auto returned = fw::detail::make_task_completion_source<void> ();
    const auto finish_turn = fw::detail::make_task_completion_source<void> ();
    release_gate_t release_turn{*finish_turn};
    release_gate_t release_delete{store->authority_delete_gate.released};
    const auto turn =
      fw::detail::spot_node_runtime_t (registration->spot_state)
        .run_actor_turn (
          actor (),
          [manager = manager, ref = actor (), returned,
           finish_turn] (fw::actor_t &, std::stop_token) mutable -> fw::task_t<fw::result_t<bool>> {
              const auto destroyed = co_await manager.destroy (ref);
              returned->complete (fw::result_t<void>::success ());
              co_await finish_turn->task ();
              co_return fw::result_t<bool>::success (destroyed);
          });
    ASSERT_TRUE (returned->task ().result_for (wait_budget));
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found);
    EXPECT_FALSE (found->value ().has_value ());
    EXPECT_FALSE (store->authority_delete_gate.reached.task ().await_ready ());
    const auto second = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (second && *second && second->value ());
    EXPECT_FALSE (store->authority_delete_gate.reached.task ().await_ready ());
    finish_turn->complete (fw::result_t<void>::success ());
    const auto turn_result = turn.result_for (wait_budget);
    ASSERT_TRUE (turn_result && *turn_result && turn_result->value ()
                 && turn_result->value ().value ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    store->authority_delete_gate.release ();
    EXPECT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
}

// The cases below follow the observation table of a call from another node (spec §6.8).
TEST_F (ActorDestroyContract, RemoteDestroyReturnsWhenItObservesClosing)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_caller (caller));
    release_gate_t release{store->authority_delete_gate.released};
    const auto destroyed = caller.manager ().destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed) << "The destroy call did not return at the observed Closing";
    ASSERT_TRUE (*destroyed && destroyed->value ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    EXPECT_EQ (authority_state (), fw::runtime::actor_authority_state_t::closing);
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found);
    EXPECT_FALSE (found->value ().has_value ());
    store->authority_delete_gate.release ();
    EXPECT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
    expect_authority_missing_in_store ();
}

TEST_F (ActorDestroyContract, RemoteDestroyEndsAtItsDeadlineWhileTheAuthorityStaysReady)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_caller (caller, 3s));
    release_gate_t release_put{store->authority_put_gate.released};
    // After Entry handoff, the first Put on this authority is the owner's Closing CAS.
    store->hold_next_authority_put = authority_put_hold_t::before_write;
    store->reject_next_authority_put = true;
    const auto destroying = caller.manager ().destroy (actor ());
    ASSERT_TRUE (store->authority_put_gate.reached.task ().result_for (wait_budget));
    const auto ended = destroying.result_for (wait_budget);
    ASSERT_TRUE (ended);
    ASSERT_FALSE (*ended);
    EXPECT_EQ (ended->error_kind (), fw::framework_error_kind_t::deadline_exceeded);
    EXPECT_EQ (current_authority ().store_version, before_destroy.store_version);
}

TEST_F (ActorDestroyContract, RemoteDestroyOfAMissingActorReturnsFalse)
{
    store->pass_authority_deletes = true;
    const auto destroyed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    ASSERT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_unconnected_caller (caller));
    const auto missing = caller.manager ().destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (missing && *missing);
    EXPECT_FALSE (missing->value ());
}

TEST_F (ActorDestroyContract, RemoteDestroyOfAnotherGenerationIsInvalid)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_unconnected_caller (caller));
    const auto other = fw::detail::actor_ref_access_t::make (
      actor ().node_rid (), actor_type, actor_id, actor ().object_generation () + 1);
    expect_destroy_error (caller, other, fw::framework_error_kind_t::invalid_operation,
                          "ActorRef does not match the current actor incarnation");
    EXPECT_EQ (current_authority ().store_version, before_destroy.store_version);
}

TEST_F (ActorDestroyContract, RemoteDestroyOfASealedActorIsUnavailable)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_unconnected_caller (caller));
    std::ifstream fixture (
      zlink::framework::test::wire_golden ("authority-relocation-state-v1.json"));
    const auto golden = nlohmann::json::parse (fixture);
    const auto slot =
      zlink::framework::tests::from_hex (golden.at ("valid").at (0).at ("hex").get<std::string> ());
    auto &repository = services->get_required<fw::location_repository_t> ();
    const auto key = fw::runtime::actor_authority_key (actor_id);
    const auto sealed = repository
                          .compare_exchange_authority (
                            key, before_destroy.store_version,
                            fw::authority_put_t{zlink::framework::tests::with_relocation_slot (
                              before_destroy.payload, {slot.begin () + 5, slot.end ()})})
                          .result_for (wait_budget);
    ASSERT_TRUE (sealed && *sealed);
    ASSERT_TRUE (std::holds_alternative<fw::authority_stored_t> (sealed->value ()));
    const auto version = current_authority ().store_version;
    expect_destroy_error (caller, actor (), fw::framework_error_kind_t::unavailable,
                          "Actor creation or transfer is in progress");
    EXPECT_EQ (current_authority ().store_version, version);
    // The host stops with the authority that its Actor owns.
    const auto restored =
      repository
        .compare_exchange_authority (key, version, fw::authority_put_t{before_destroy.payload})
        .result_for (wait_budget);
    EXPECT_TRUE (restored && *restored);
}

TEST_F (ActorDestroyContract, RemoteDestroyOfAClosingActorNeedsNoCommand)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_unconnected_caller (caller));
    release_gate_t release{store->authority_delete_gate.released};
    const auto accepted = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto version = current_authority ().store_version;
    const auto joined = caller.manager ().destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (joined);
    ASSERT_TRUE (*joined) << joined->error ()->what ();
    EXPECT_TRUE (joined->value ());
    // The owner lease is valid, so the caller releases nothing.
    EXPECT_EQ (current_authority ().store_version, version);
}

TEST_F (ActorDestroyContract, RemoteDestroyReleasesClosingAfterOwnerLeaseEnds)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_unconnected_caller (caller));
    release_gate_t release{store->authority_delete_gate.released};
    const auto accepted = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    // The owner published Closing and stops before removing the authority.
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    store->pass_authority_deletes = true;
    release_gate_t release_put{store->authority_put_gate.released};
    release_gate_t release_descriptor{store->descriptor_gate.released};
    ASSERT_NO_FATAL_FAILURE (end_owner_lease_for_good ());

    const auto released = caller.manager ().destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (released && *released && released->value ());
    expect_authority_missing_in_store ();
}

TEST_F (ActorDestroyContract, RemoteDestroyOfAReadyActorWithAnEndedOwnerLeaseIsUnavailable)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_unconnected_caller (caller));
    // The held Delete keeps the record that the owner cleans up after it loses the lease.
    release_gate_t release{store->authority_delete_gate.released};
    release_gate_t release_put{store->authority_put_gate.released};
    release_gate_t release_descriptor{store->descriptor_gate.released};
    ASSERT_NO_FATAL_FAILURE (end_owner_lease_for_good ());
    expect_destroy_error (caller, actor (), fw::framework_error_kind_t::unavailable,
                          "Actor owner lease is not valid");
    const auto key = store->authority_key.load ();
    const auto record = store->inner->read (*key).result_for (wait_budget);
    ASSERT_TRUE (record && *record);
    const auto *found = std::get_if<fw::store_found_t> (&record->value ());
    ASSERT_NE (found, nullptr);
    EXPECT_EQ (found->value.version.value, before_destroy.store_version);
}

TEST_F (ActorDestroyContract, OwnerDescriptorRepublicationDoesNotHideAuthorityRemoval)
{
    host_t caller;
    configure (caller, std::make_shared<observations_t> (), second_rid, store,
               std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
    caller.start ();
    ASSERT_TRUE (ready (caller));
    auto caller_services = caller.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (caller_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    auto &remote = caller_services.get_required<fw::actor_manager_t> ();
    release_gate_t release_delete{store->authority_delete_gate.released};
    release_gate_t release_descriptor{store->descriptor_gate.released};
    const auto accepted = remote.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));

    store->pass_authority_deletes = true;
    store->republishing_owner.store (
      std::make_shared<const fw::location_owner_token_t> (before_destroy.owner));
    const auto ended = end_owner_lease ().result_for (wait_budget);
    ASSERT_TRUE (ended && *ended);
    ASSERT_TRUE (std::holds_alternative<fw::store_write_applied_t> (ended->value ()));
    ASSERT_TRUE (store->descriptor_gate.reached.task ().result_for (wait_budget));
    const auto removed = remote.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (removed && *removed && removed->value ());

    auto &repository = services->get_required<fw::location_repository_t> ();
    const auto key = fw::runtime::actor_authority_key (actor_id);
    const auto closed = repository.read_authority (key).result_for (wait_budget);
    ASSERT_TRUE (closed.has_value ());
    ASSERT_FALSE (*closed);
    EXPECT_EQ (closed->error_kind (), fw::framework_error_kind_t::shutting_down);
    ASSERT_NE (closed->error (), nullptr);
    expect_authority_missing_in_store ();

    store->descriptor_gate.release ();
    ASSERT_TRUE (store->owner_renewing.task ().result_for (wait_budget));
    const auto reopened = repository.read_authority (key).result_for (wait_budget);
    ASSERT_TRUE (reopened.has_value ());
    ASSERT_TRUE (*reopened) << "Authority read after republication failed (error kind "
                            << static_cast<int> (reopened->error_kind ()) << ") "
                            << reopened->error ()->what ();
    EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (reopened->value ()));
}

TEST_F (ActorDestroyContract, RemoteDestroyWithoutAdmittedOwnerIsUnavailable)
{
    caller_t caller;
    ASSERT_NO_FATAL_FAILURE (start_unconnected_caller (caller));
    release_gate_t release{store->authority_delete_gate.released};
    expect_destroy_error (caller, actor (), fw::framework_error_kind_t::unavailable,
                          "Actor owner is not RouteMesh-admitted");

    const auto authority = services->get_required<fw::location_repository_t> ()
                             .read_authority (fw::runtime::actor_authority_key (actor_id))
                             .result_for (wait_budget);
    ASSERT_TRUE (authority && *authority);
    const auto *current = std::get_if<fw::authority_snapshot_t> (&authority->value ());
    ASSERT_NE (current, nullptr);
    EXPECT_EQ (current->store_version, before_destroy.store_version);

    const auto probe = services->get_required<fw::actor_client_t> ()
                         .request (actor ().actor_id (), probe_t{23})
                         .async<probe_t> ()
                         .result_for (wait_budget);
    ASSERT_TRUE (probe && *probe);
    EXPECT_EQ (probe->value ().value, 23);
}

TEST_F (ActorDestroyContract, StaleRefCannotDestroyReplacement)
{
    store->authority_delete_gate.release ();
    const auto destroyed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    ASSERT_TRUE (destroy_completed (owner_node (), actor (), wait_budget));
    const auto missing = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (missing && *missing);
    EXPECT_FALSE (missing->value ());
    const auto created = manager.get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .async ()
                           .result_for (wait_budget);
    ASSERT_TRUE (created && *created);
    const auto replacement = std::get<fw::actor_create_created_t> (created->value ()).actor;
    ASSERT_GT (replacement.object_generation (), actor ().object_generation ());
    const auto stale = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (stale);
    ASSERT_FALSE (*stale);
    EXPECT_EQ (stale->error_kind (), fw::framework_error_kind_t::invalid_operation);
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found && found->value ());
    EXPECT_EQ (found->value ()->object_generation (), replacement.object_generation ());
}
} // namespace zlink::framework::test::actor_maintenance_join

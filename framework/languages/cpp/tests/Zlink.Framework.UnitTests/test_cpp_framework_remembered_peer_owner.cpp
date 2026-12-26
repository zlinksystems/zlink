/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/in_memory_location_repository_test_access.hpp"
#include "../support/instance_spot_activation_messages.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/stateful_ingress_fixture.hpp"

#include "runtime/actors/actor_client.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/execution_right.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/owner_lease_read_order.hpp"
#include "runtime/locations/peer_owner_tracker.hpp"
#include "runtime/locations/route_cache_policy.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{
using namespace std::chrono_literals;
namespace fw = zlink::framework;
namespace rt = fw::runtime;
namespace host = rt::host;
namespace mesh = rt::mesh;
namespace protocol = rt::protocol;
namespace sf = rt::stateful;

class controllable_repository_t final : public rt::in_memory_location_repository_t
{
  public:
    controllable_repository_t () { configure_release_wait (0ms); }

    void reset_counts () noexcept
    {
        reads.store (0, std::memory_order_relaxed);
        failed_reads.store (0, std::memory_order_relaxed);
        authority_reads.store (0, std::memory_order_relaxed);
    }

    void hold_all (bool value)
    {
        std::vector<std::function<void ()>> release;
        {
            const std::lock_guard lock (_hold_mutex);
            _hold = value;
            if (!value) {
                release.swap (_held);
                for (auto &fn : _held_leases)
                    release.push_back (std::move (fn));
                _held_leases.clear ();
            }
        }
        for (auto &fn : release)
            fn ();
    }

    void hold_leases (bool value)
    {
        std::vector<std::function<void ()>> release;
        {
            const std::lock_guard lock (_hold_mutex);
            _hold_leases = value;
            if (!value)
                release.swap (_held_leases);
        }
        for (auto &fn : release)
            fn ();
    }

    bool wait_for_held_completed (int expected, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_hold_mutex);
        return _held_cv.wait_for (lock, timeout, [&] { return _held_completed >= expected; });
    }

    void fail_all (bool value) noexcept { _fail.store (value, std::memory_order_release); }

    fw::task_t<fw::location_page_t<fw::mesh_node_descriptor_t>>
    list_mesh_nodes_core (std::string mesh_name, fw::location_page_request_t page = {}) override
    {
        reads.fetch_add (1, std::memory_order_relaxed);
        if (_fail.load (std::memory_order_acquire)) {
            failed_reads.fetch_add (1, std::memory_order_relaxed);
            return failed_task<fw::location_page_t<fw::mesh_node_descriptor_t>> ();
        }
        if (auto held =
              maybe_hold<fw::location_page_t<fw::mesh_node_descriptor_t>> ([this, mesh_name, page] {
                  return rt::in_memory_location_repository_t::list_mesh_nodes_core (mesh_name,
                                                                                    page);
              })) {
            return std::move (*held);
        }
        return rt::in_memory_location_repository_t::list_mesh_nodes_core (std::move (mesh_name),
                                                                          std::move (page));
    }

    fw::task_t<fw::owner_lease_read_result_t>
    read_owner_lease (std::string owner_id, fw::location_store_cancellation_t cancel = {}) override
    {
        reads.fetch_add (1, std::memory_order_relaxed);
        if (on_read_owner_lease)
            return on_read_owner_lease (std::move (owner_id));
        if (_fail.load (std::memory_order_acquire)) {
            failed_reads.fetch_add (1, std::memory_order_relaxed);
            return failed_task<fw::owner_lease_read_result_t> ();
        }
        if (auto held = maybe_hold<fw::owner_lease_read_result_t> (
              [this, owner_id, cancel] {
                  return rt::in_memory_location_repository_t::read_owner_lease (owner_id, cancel);
              },
              true)) {
            return std::move (*held);
        }
        return rt::in_memory_location_repository_t::read_owner_lease (std::move (owner_id), cancel);
    }

    fw::task_t<fw::authority_read_result_t>
    read_authority_core (fw::authority_key_t key,
                         fw::location_store_cancellation_t cancel = {}) override
    {
        reads.fetch_add (1, std::memory_order_relaxed);
        authority_reads.fetch_add (1, std::memory_order_relaxed);
        if (on_read_authority)
            return on_read_authority (std::move (key));
        if (_fail.load (std::memory_order_acquire)) {
            failed_reads.fetch_add (1, std::memory_order_relaxed);
            return failed_task<fw::authority_read_result_t> ();
        }
        if (auto held = maybe_hold<fw::authority_read_result_t> ([this, key, cancel] {
                return rt::in_memory_location_repository_t::read_authority_core (key, cancel);
            })) {
            return std::move (*held);
        }
        return rt::in_memory_location_repository_t::read_authority_core (std::move (key), cancel);
    }

    std::atomic<int> reads{0};
    std::atomic<int> failed_reads{0};
    std::atomic<int> authority_reads{0};
    std::function<fw::task_t<fw::owner_lease_read_result_t> (std::string)> on_read_owner_lease;
    std::function<fw::task_t<fw::authority_read_result_t> (fw::authority_key_t)> on_read_authority;

  private:
    template <typename T> static fw::task_t<T> failed_task ()
    {
        return fw::task_t<T> (fw::result_t<T>::failure (fw::framework_error_kind_t::unavailable,
                                                        "simulated store outage"));
    }

    template <typename T>
    std::optional<fw::task_t<T>> maybe_hold (std::function<fw::task_t<T> ()> resume,
                                             bool lease_only = false)
    {
        const std::lock_guard lock (_hold_mutex);
        if (!_hold && !(lease_only && _hold_leases))
            return std::nullopt;
        auto completion = std::make_shared<fw::task_completion_source_t<T>> ();
        auto task = completion->task ();
        auto &queue = lease_only && !_hold ? _held_leases : _held;
        queue.push_back ([this, completion, resume = std::move (resume)] () mutable {
            auto pending = std::make_shared<fw::task_t<T>> (resume ());
            fw::detail::observe_task_terminal (
              *pending, [this, pending, completion] (const fw::result_t<T> &result) {
                  completion->complete (result);
                  {
                      const std::lock_guard lock (_hold_mutex);
                      ++_held_completed;
                  }
                  _held_cv.notify_all ();
              });
        });
        return std::move (task);
    }

    std::atomic<bool> _fail{false};
    std::mutex _hold_mutex;
    std::condition_variable _held_cv;
    bool _hold = false;
    bool _hold_leases = false;
    int _held_completed = 0;
    std::vector<std::function<void ()>> _held;
    std::vector<std::function<void ()>> _held_leases;
};

fw::mesh_node_descriptor_t register_peer (controllable_repository_t &store,
                                          const std::string &mesh_name,
                                          const std::string &rid_name,
                                          std::uint64_t generation,
                                          const std::string &owner_id,
                                          fw::location_owner_token_t &owner_out)
{
    owner_out = std::get<fw::owner_lease_claimed_t> (
                  store.claim_owner_lease (owner_id, 60s).result ().value ())
                  .token;
    const auto rid = zlink::routing_id_t::from (rid_name);
    fw::mesh_node_descriptor_t descriptor{.mesh_name = mesh_name,
                                          .rid = rid,
                                          .lifecycle_generation = generation,
                                          .descriptor_revision = 1,
                                          .endpoint = "tcp://127.0.0.1:0",
                                          .object_role = fw::object_role_t::server,
                                          .state = fw::framework_runtime_state_t::serving,
                                          .security_identity = "test",
                                          .owner_id = owner_out.owner_id,
                                          .lease_generation = owner_out.lease_generation};
    EXPECT_EQ (store.update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               fw::location_write_status_t::stored);
    return descriptor;
}

void seed_actor_and_spot (controllable_repository_t &store,
                          const std::string &mesh_name,
                          const fw::mesh_node_descriptor_t &owner_desc,
                          const fw::location_owner_token_t &owner,
                          const std::string &actor_id,
                          const std::string &spot_id)
{
    const auto node_rid = fw::node_rid_t::from_string (owner_desc.rid.to_string ());
    const auto actor_payload = rt::encode_actor_authority_payload (
      {.stable_type = "worker-actor",
       .actor_id = actor_id,
       .current_spot_id = spot_id,
       .current_spot_generation = 1,
       .current_spot_kind = rt::actor_authority_spot_kind_t::user,
       .owner_id = owner.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
       .mesh_name = mesh_name,
       .node_rid = node_rid,
       .node_generation = owner_desc.lifecycle_generation});
    rt::in_memory_location_repository_test_access_t::seed (
      store, rt::actor_authority_key (actor_id),
      fw::authority_snapshot_t{
        .store_version = "1",
        .payload = actor_payload,
        .object_generation = 1,
        .authority_owner_generation = 1,
        .owner = owner,
        .allocation = {.state = fw::placement_allocation_state_t::active,
                       .object_kind = fw::placement_object_kind_t::actor,
                       .stable_type = "worker-actor",
                       .target = {mesh_name, node_rid, owner_desc.lifecycle_generation, owner}}});

    const auto spot_payload = rt::encode_user_spot_authority_payload (
      {.state = rt::user_spot_authority_state_t::ready,
       .stable_type = "room-spot",
       .spot_id = spot_id,
       .owner_id = owner.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
       .mesh_name = mesh_name,
       .node_rid = node_rid,
       .node_generation = owner_desc.lifecycle_generation});
    rt::in_memory_location_repository_test_access_t::seed (
      store, rt::spot_authority_key (spot_id),
      fw::authority_snapshot_t{
        .store_version = "1",
        .payload = spot_payload,
        .object_generation = 1,
        .authority_owner_generation = 1,
        .owner = owner,
        .allocation = {.state = fw::placement_allocation_state_t::active,
                       .object_kind = fw::placement_object_kind_t::user_spot,
                       .stable_type = "room-spot",
                       .target = {mesh_name, node_rid, owner_desc.lifecycle_generation, owner}}});
}

} // namespace

TEST (RememberedPeerOwner, ConnectedPeer_ActorSpotInstanceSession_SurviveStoreOutage)
{
    controllable_repository_t store;
    fw::location_owner_token_t peer_owner;
    const auto peer =
      register_peer (store, "mesh-outage", "peer-outage", 3, "owner-peer", peer_owner);
    seed_actor_and_spot (store, "mesh-outage", peer, peer_owner, "actor-1", "spot-1");

    fw::location_options_t options;
    options.route_cache_max_age = 15s;
    options.owner_lease_renew_interval = 5s;
    auto tracker = std::make_shared<rt::peer_owner_tracker_t> (store);
    store.set_peer_owner_observer (tracker);
    rt::live_location_reader_t reader (store, options, tracker);
    rt::store_location_resolvers_t resolvers (reader, options);

    const auto connected = [peer] (const zlink::routing_id_t &rid, std::uint64_t gen) {
        return rid == peer.rid && gen == peer.lifecycle_generation;
    };
    (void) reader
      .poll_mesh_sources ("mesh-outage", std::chrono::steady_clock::time_point::max (), {},
                          connected)
      .result ()
      .value ();
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-1").result ().value ());
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-outage", "spot-1").result ().value ());

    store.fail_all (true);
    store.reset_counts ();

    // Peer owner lookup (source request & Session-Actor bind) and cached Actor/Spot routes all
    // succeed with zero Store reads during outage.
    const auto source =
      reader.request_source ("mesh-outage", peer.rid.to_bytes (), 3).result ().value ();
    ASSERT_TRUE (source);
    EXPECT_EQ (source->owner_id, peer_owner.owner_id);
    EXPECT_EQ (source->lease_generation, peer_owner.lease_generation);
    EXPECT_TRUE (resolvers.resolve_actor_address ("actor-1").result ().value ());
    EXPECT_TRUE (resolvers.resolve_spot_address ("mesh-outage", "spot-1").result ().value ());
    EXPECT_EQ (store.reads.load (std::memory_order_relaxed), 0);
}

TEST (RememberedPeerOwner, SilentAutomaticAndManualPeers_NoMessageTriggeredReads)
{
    controllable_repository_t store;
    fw::location_owner_token_t auto_owner;
    fw::location_owner_token_t manual_owner;
    const auto auto_peer =
      register_peer (store, "mesh-silent", "auto-peer", 1, "owner-auto", auto_owner);
    const auto manual_peer =
      register_peer (store, "mesh-silent", "manual-peer", 2, "owner-manual", manual_owner);

    auto tracker = std::make_shared<rt::peer_owner_tracker_t> (store);
    store.set_peer_owner_observer (tracker);
    rt::live_location_reader_t reader (store, {}, tracker);

    // Admission prefetch warms both peers with no prior application messages.
    reader.prefetch_request_source ("mesh-silent", auto_peer.rid.to_bytes (), 1);
    reader.prefetch_request_source ("mesh-silent", manual_peer.rid.to_bytes (), 2);

    store.fail_all (true);
    store.reset_counts ();

    const auto got_auto =
      reader.request_source ("mesh-silent", auto_peer.rid.to_bytes (), 1).result ().value ();
    const auto got_manual =
      reader.request_source ("mesh-silent", manual_peer.rid.to_bytes (), 2).result ().value ();
    ASSERT_TRUE (got_auto);
    ASSERT_TRUE (got_manual);
    EXPECT_EQ (got_auto->owner_id, auto_owner.owner_id);
    EXPECT_EQ (got_manual->owner_id, manual_owner.owner_id);
    EXPECT_EQ (store.reads.load (std::memory_order_relaxed), 0);
}

TEST (RememberedPeerOwner, MessagesDoNotWaitForDelayedStoreReads)
{
    controllable_repository_t store;
    fw::location_owner_token_t peer_owner;
    const auto peer =
      register_peer (store, "mesh-delay", "peer-delay", 4, "owner-delay", peer_owner);
    seed_actor_and_spot (store, "mesh-delay", peer, peer_owner, "actor-delay", "spot-delay");

    fw::location_options_t options;
    options.route_cache_max_age = 15s;
    auto tracker = std::make_shared<rt::peer_owner_tracker_t> (store);
    rt::live_location_reader_t reader (store, options, tracker);
    rt::store_location_resolvers_t resolvers (reader, options);

    ASSERT_TRUE (reader.request_source ("mesh-delay", peer.rid.to_bytes (), 4).result ().value ());
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-delay").result ().value ());
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-delay", "spot-delay").result ().value ());

    store.hold_all (true);
    store.reset_counts ();

    // Starts a hung Store read for an unrelated peer; remembered peer and routes finish at once.
    auto unrelated = reader.request_source (
      "mesh-delay", zlink::routing_id_t::from ("missing-peer").to_bytes (), 9);
    const auto got_peer =
      reader.request_source ("mesh-delay", peer.rid.to_bytes (), 4).result ().value ();
    ASSERT_TRUE (got_peer);
    EXPECT_TRUE (resolvers.resolve_actor_address ("actor-delay").result ().value ());
    EXPECT_TRUE (resolvers.resolve_spot_address ("mesh-delay", "spot-delay").result ().value ());
    EXPECT_EQ (store.reads.load (std::memory_order_relaxed), 1);

    store.hold_all (false);
    (void) unrelated.result ();
}

TEST (RememberedPeerOwner, SelfMessagesAndBind_UseHeldLeaseWithoutStoreReads)
{
    controllable_repository_t store;
    const auto self_rid = zlink::routing_id_t::from ("self-host").to_bytes ();
    auto tracker = std::make_shared<rt::peer_owner_tracker_t> (
      store, rt::peer_owner_tracker_t::store_time_reached_t{}, [] {
          return std::make_shared<const fw::location_owner_token_t> (
            fw::location_owner_token_t{"self-owner", 7});
      });

    store.fail_all (true);
    store.reset_counts ();

    const auto self_token = tracker->resolve_self (self_rid, 5);
    ASSERT_TRUE (self_token);
    EXPECT_EQ (self_token->owner_id, "self-owner");
    EXPECT_EQ (self_token->lease_generation, 7);
    EXPECT_EQ (store.reads.load (std::memory_order_relaxed), 0);
}

TEST (RememberedPeerOwner, ExpiredRouteCache_RetainsKnownTargetsAndPreservesOneWayOrder)
{
    controllable_repository_t store;
    fw::location_owner_token_t peer_owner;
    const auto peer =
      register_peer (store, "mesh-cache", "peer-cache", 2, "owner-cache", peer_owner);
    seed_actor_and_spot (store, "mesh-cache", peer, peer_owner, "actor-cache", "spot-cache");

    fw::location_options_t options;
    options.route_cache_max_age = 40ms;
    options.owner_lease_renew_interval = 5s;
    auto tracker = std::make_shared<rt::peer_owner_tracker_t> (store);
    rt::live_location_reader_t reader (store, options, tracker);
    rt::store_location_resolvers_t resolvers (reader, options);

    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-cache").result ().value ());
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-cache", "spot-cache").result ().value ());

    std::this_thread::sleep_for (80ms);
    store.fail_all (true);
    store.reset_counts ();

    // Expired entries attempt one Store read, retain known targets on communication failure, and
    // suppress further retries during owner_lease_renew_interval.
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-cache").result ().value ());
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-cache", "spot-cache").result ().value ());
    EXPECT_GT (store.failed_reads.load (std::memory_order_relaxed), 0);

    const auto reads_after_retry = store.reads.load (std::memory_order_relaxed);
    for (int i = 0; i < 5; ++i) {
        ASSERT_TRUE (resolvers.resolve_actor_address ("actor-cache").result ().value ());
        ASSERT_TRUE (
          resolvers.resolve_spot_address ("mesh-cache", "spot-cache").result ().value ());
    }
    EXPECT_EQ (store.reads.load (std::memory_order_relaxed), reads_after_retry);

    // Unknown target still fails with Unavailable during Store outage.
    const auto unknown = resolvers.resolve_actor_address ("unknown-actor").result ();
    EXPECT_FALSE (unknown.has_value ());
    EXPECT_EQ (fw::detail::failure_kind (unknown), fw::framework_error_kind_t::unavailable);
}

TEST (RememberedPeerOwner, ExpiredRouteCache_RealActorClientPreservesOneWayOrderDuringOutage)
{
    controllable_repository_t store;
    const auto core_context = std::make_shared<zlink::context_t> ();
    const auto make_runtime = [core_context] (std::string rid) {
        auto state = fw::test::runtime_failure_fixture<fw::detail::mesh_node_builder_state_t> (
          "mesh-oneway-order");
        state->listen_endpoint = "tcp://127.0.0.1:0";
        state->routing_id = zlink::routing_id_t::from (std::move (rid));
        state->core_context = core_context;
        return std::make_shared<fw::detail::mesh_node_runtime_t> (state);
    };
    auto source = make_runtime ("oneway-order-source");
    auto target = make_runtime ("oneway-order-target");
    target->configure_stateful_dispatch (
      [] (sf::accepted_record_authority_query_t query)
        -> fw::task_t<std::optional<sf::accepted_record_authority_t>> {
          co_return sf::accepted_record_authority_t{
            {"oneway-source-owner", 1, query.source_node_routing_id, query.source_node_generation},
            1};
      });
    target->start ().result ().value ();
    source->start ().result ().value ();

    const auto target_owner =
      std::get<fw::owner_lease_claimed_t> (
        store.claim_owner_lease ("oneway-target-owner", 60s).result ().value ())
        .token;
    const auto target_status = target->status ();
    const fw::mesh_node_descriptor_t target_desc{.mesh_name = "mesh-oneway-order",
                                                 .rid = target_status.routing_id (),
                                                 .lifecycle_generation =
                                                   target_status.lifecycle_generation (),
                                                 .descriptor_revision = 1,
                                                 .endpoint = target_status.local_endpoint (),
                                                 .object_role = fw::object_role_t::server,
                                                 .state = fw::framework_runtime_state_t::serving,
                                                 .security_identity = "oneway-order-test",
                                                 .owner_id = target_owner.owner_id,
                                                 .lease_generation = target_owner.lease_generation};
    ASSERT_EQ (store.update_mesh_node (target_desc, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               fw::location_write_status_t::stored);
    seed_actor_and_spot (store, "mesh-oneway-order", target_desc, target_owner, "actor-order",
                         "spot-order");

    source->connect_peer (target_status.routing_id (), target_status.local_endpoint (),
                          target_status.lifecycle_generation ());
    const auto discard = [] (const host::ready_record_t &, const host::receive_record_t &,
                             std::vector<zlink::message_t>, auto) {};
    const auto connect_deadline = std::chrono::steady_clock::now () + 5s;
    while (!source->has_admitted_peer (target_status.routing_id (),
                                       target_status.lifecycle_generation ())
           && std::chrono::steady_clock::now () < connect_deadline) {
        (void) source->dispatch_ready (discard).result ();
        (void) target->dispatch_ready (discard).result ();
        std::this_thread::sleep_for (1ms);
    }
    ASSERT_TRUE (source->has_admitted_peer (target_status.routing_id (),
                                            target_status.lifecycle_generation ()));

    fw::location_options_t options;
    options.route_cache_max_age = 40ms;
    options.owner_lease_renew_interval = 5s;
    auto tracker = std::make_shared<rt::peer_owner_tracker_t> (store);
    auto reader = std::make_shared<rt::live_location_reader_t> (store, options, tracker);
    fw::serializer_registry_t serializers;
    serializers.add<std::string> (
      [] (const std::string &value) { return fw::encoded_payload_t::from_string (value); },
      [] (const fw::encoded_payload_t &value) { return value.to_string (); }, "application/json");
    auto client = rt::make_actor_client (reader, serializers, {source}, {}, options);

    const auto collect_actor_payloads = [&target] (std::size_t expected_count,
                                                   std::chrono::milliseconds budget) {
        std::vector<std::string> payloads;
        const auto deadline = std::chrono::steady_clock::now () + budget;
        while (payloads.size () < expected_count && std::chrono::steady_clock::now () < deadline) {
            const auto pumped = target->native_node ()
                                  .transport ()
                                  .pump_one (mesh::service_liveness_registry_t::clock_t::now ())
                                  .result ()
                                  .value ();
            EXPECT_NE (pumped, mesh::raw_mesh_pump_result_t::protocol_error);
            while (auto claim = target->native_node ().transport ().mailbox ().try_claim (
                     mesh::service_mailbox_domain_t::application, 16, 1024 * 1024)) {
                for (const auto &slot : claim->records) {
                    const auto &record = *slot;
                    if (record.service_header ().kind == protocol::service_command_t::kActorSend) {
                        auto parts =
                          protocol::decode_service_multipart (record.parts ().back ().copy ());
                        EXPECT_FALSE (parts.empty ());
                        if (!parts.empty ()) {
                            const auto bytes = protocol::message_bytes (parts.back ());
                            payloads.emplace_back (reinterpret_cast<const char *> (bytes.data ()),
                                                   bytes.size ());
                        }
                    }
                }
                EXPECT_TRUE (target->native_node ().transport ().mailbox ().release (*claim));
            }
            if (payloads.size () < expected_count)
                std::this_thread::sleep_for (1ms);
        }
        return payloads;
    };

    // Warm the actor route cache with one initial send.
    ASSERT_TRUE (
      client->send (fw::actor_id_t ("actor-order"), std::string ("warmup")).async ().result ());
    ASSERT_EQ (collect_actor_payloads (1, 2s), std::vector<std::string>{"warmup"});

    // The first failed read establishes the outage for the following sends.
    std::this_thread::sleep_for (80ms);
    store.fail_all (true);
    store.reset_counts ();
    for (int seq = 1; seq <= 5; ++seq) {
        ASSERT_TRUE (
          client->send (fw::actor_id_t ("actor-order"), std::to_string (seq)).async ().result ());
    }
    EXPECT_EQ (collect_actor_payloads (5, 2s), (std::vector<std::string>{"1", "2", "3", "4", "5"}));
    // Verify no duplicate/extra frame arrives after the 5 sequential sends.
    EXPECT_TRUE (collect_actor_payloads (1, 20ms).empty ());
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 1);
    EXPECT_EQ (store.failed_reads.load (std::memory_order_relaxed), 1);

    // A pending foreground send owns its reader even after the caller drops the client.
    store.fail_all (false);
    store.hold_all (true);
    auto pending = client->send (fw::actor_id_t ("actor-late"), std::string ("late")).async ();
    std::weak_ptr<rt::live_location_reader_t> weak_reader = reader;
    client.reset ();
    reader.reset ();
    EXPECT_FALSE (weak_reader.expired ());
    store.hold_all (false);
    EXPECT_FALSE (pending.result ().has_value ());
    EXPECT_TRUE (store.wait_for_held_completed (1, 2s));
    EXPECT_TRUE (collect_actor_payloads (1, 20ms).empty ());
    source->stop ();
    target->stop ();
}

TEST (RememberedPeerOwner,
      ExpiredRouteCache_FirstOneWayReachesNewOwnerAfterForwardingExpires)
{
    controllable_repository_t store;
    const auto core_context = std::make_shared<zlink::context_t> ();
    const auto make_runtime = [core_context] (std::string rid) {
        auto state = fw::test::runtime_failure_fixture<fw::detail::mesh_node_builder_state_t> (
          "mesh-actor-move");
        state->listen_endpoint = "tcp://127.0.0.1:0";
        state->routing_id = zlink::routing_id_t::from (std::move (rid));
        state->core_context = core_context;
        return std::make_shared<fw::detail::mesh_node_runtime_t> (state);
    };
    auto source = make_runtime ("actor-move-source");
    auto target_a = make_runtime ("actor-move-target-a");
    auto target_b = make_runtime ("actor-move-target-b");
    const auto accept_any = [] (sf::accepted_record_authority_query_t query)
      -> fw::task_t<std::optional<sf::accepted_record_authority_t>> {
        co_return sf::accepted_record_authority_t{{"actor-move-source-owner", 1,
                                                   query.source_node_routing_id,
                                                   query.source_node_generation},
                                                  1};
    };
    target_a->configure_stateful_dispatch (accept_any);
    target_b->configure_stateful_dispatch (accept_any);
    target_a->start ().result ().value ();
    target_b->start ().result ().value ();
    source->start ().result ().value ();

    const auto owner_a = std::get<fw::owner_lease_claimed_t> (
                           store.claim_owner_lease ("actor-move-owner-a", 60s).result ().value ())
                           .token;
    const auto owner_b = std::get<fw::owner_lease_claimed_t> (
                           store.claim_owner_lease ("actor-move-owner-b", 60s).result ().value ())
                           .token;
    const auto make_desc = [] (const fw::detail::mesh_node_runtime_t &node,
                               const fw::location_owner_token_t &owner) {
        const auto status = node.status ();
        return fw::mesh_node_descriptor_t{.mesh_name = "mesh-actor-move",
                                          .rid = status.routing_id (),
                                          .lifecycle_generation = status.lifecycle_generation (),
                                          .descriptor_revision = 1,
                                          .endpoint = status.local_endpoint (),
                                          .object_role = fw::object_role_t::server,
                                          .state = fw::framework_runtime_state_t::serving,
                                          .security_identity = "actor-move-test",
                                          .owner_id = owner.owner_id,
                                          .lease_generation = owner.lease_generation};
    };
    const auto desc_a = make_desc (*target_a, owner_a);
    const auto desc_b = make_desc (*target_b, owner_b);
    ASSERT_EQ (store.update_mesh_node (desc_a, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               fw::location_write_status_t::stored);
    ASSERT_EQ (store.update_mesh_node (desc_b, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               fw::location_write_status_t::stored);
    seed_actor_and_spot (store, "mesh-actor-move", desc_a, owner_a, "actor-move", "spot-move");

    const auto discard = [] (const host::ready_record_t &, const host::receive_record_t &,
                             std::vector<zlink::message_t>, auto) {};
    const auto connect_and_wait = [&] (const std::shared_ptr<fw::detail::mesh_node_runtime_t> &t) {
        const auto s = t->status ();
        source->connect_peer (s.routing_id (), s.local_endpoint (), s.lifecycle_generation ());
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!source->has_admitted_peer (s.routing_id (), s.lifecycle_generation ())
               && std::chrono::steady_clock::now () < deadline) {
            (void) source->dispatch_ready (discard).result ();
            (void) t->dispatch_ready (discard).result ();
            std::this_thread::sleep_for (1ms);
        }
        ASSERT_TRUE (source->has_admitted_peer (s.routing_id (), s.lifecycle_generation ()));
    };
    connect_and_wait (target_a);
    connect_and_wait (target_b);

    fw::location_options_t options;
    options.route_cache_max_age = 40ms;
    options.owner_lease_renew_interval = 5s;
    auto tracker = std::make_shared<rt::peer_owner_tracker_t> (store);
    auto reader = std::make_shared<rt::live_location_reader_t> (store, options, tracker);
    fw::serializer_registry_t serializers;
    serializers.add<std::string> (
      [] (const std::string &value) { return fw::encoded_payload_t::from_string (value); },
      [] (const fw::encoded_payload_t &value) { return value.to_string (); }, "application/json");
    auto client = rt::make_actor_client (reader, serializers, {source}, {}, options);

    const auto collect = [] (const std::shared_ptr<fw::detail::mesh_node_runtime_t> &node,
                             std::size_t expected_count, std::chrono::milliseconds budget) {
        std::vector<std::string> payloads;
        const auto deadline = std::chrono::steady_clock::now () + budget;
        while (payloads.size () < expected_count && std::chrono::steady_clock::now () < deadline) {
            const auto pumped = node->native_node ()
                                  .transport ()
                                  .pump_one (mesh::service_liveness_registry_t::clock_t::now ())
                                  .result ()
                                  .value ();
            EXPECT_NE (pumped, mesh::raw_mesh_pump_result_t::protocol_error);
            while (auto claim = node->native_node ().transport ().mailbox ().try_claim (
                     mesh::service_mailbox_domain_t::application, 16, 1024 * 1024)) {
                for (const auto &slot : claim->records) {
                    const auto &record = *slot;
                    if (record.service_header ().kind == protocol::service_command_t::kActorSend) {
                        auto parts =
                          protocol::decode_service_multipart (record.parts ().back ().copy ());
                        if (!parts.empty ()) {
                            const auto bytes = protocol::message_bytes (parts.back ());
                            payloads.emplace_back (reinterpret_cast<const char *> (bytes.data ()),
                                                   bytes.size ());
                        }
                    }
                }
                EXPECT_TRUE (node->native_node ().transport ().mailbox ().release (*claim));
            }
            if (payloads.size () < expected_count)
                std::this_thread::sleep_for (1ms);
        }
        return payloads;
    };

    // Warm route cache on target A.
    ASSERT_TRUE (
      client->send (fw::actor_id_t ("actor-move"), std::string ("warmup")).async ().result ());
    ASSERT_EQ (collect (target_a, 1, 2s), std::vector<std::string>{"warmup"});

    // Suspend an expired read of A before a concurrent send observes B.
    std::this_thread::sleep_for (80ms);
    fw::task_completion_source_t<fw::authority_read_result_t> prior_read;
    store.on_read_authority = [&prior_read] (fw::authority_key_t) { return prior_read.task (); };
    auto prior_send =
      client->send (fw::actor_id_t ("actor-move"), std::string ("before-move")).async ();
    EXPECT_FALSE (prior_send.await_ready ());
    EXPECT_EQ (rt::actor_client_test_access_t::in_flight_attempt_count (*client), 1U);
    store.on_read_authority = nullptr;

    const auto node_rid_b = fw::node_rid_t::from_string (desc_b.rid.to_string ());
    const auto actor_payload_b = rt::encode_actor_authority_payload (
      {.stable_type = "worker-actor",
       .actor_id = "actor-move",
       .current_spot_id = "spot-move",
       .current_spot_generation = 1,
       .current_spot_kind = rt::actor_authority_spot_kind_t::user,
       .owner_id = owner_b.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (owner_b.lease_generation),
       .mesh_name = "mesh-actor-move",
       .node_rid = node_rid_b,
       .node_generation = desc_b.lifecycle_generation});
    rt::in_memory_location_repository_test_access_t::seed (
      store, rt::actor_authority_key ("actor-move"),
      fw::authority_snapshot_t{.store_version = "2",
                               .payload = actor_payload_b,
                               .object_generation = 1,
                               .authority_owner_generation = 2,
                               .owner = owner_b,
                               .allocation = {.state = fw::placement_allocation_state_t::active,
                                              .object_kind = fw::placement_object_kind_t::actor,
                                              .stable_type = "worker-actor",
                                              .target = {"mesh-actor-move", node_rid_b,
                                                         desc_b.lifecycle_generation, owner_b}}});

    store.hold_leases (true);
    auto first_after_move =
      client->send (fw::actor_id_t ("actor-move"), std::string ("after-move-1")).async ();
    // B is waiting for admission. The earlier read can no longer fall back to A.
    EXPECT_FALSE (first_after_move.await_ready ());
    EXPECT_FALSE (rt::actor_client_test_access_t::cached (*client, "actor-move"));
    prior_read.complete (fw::result_t<fw::authority_read_result_t>::failure (
      fw::framework_error_kind_t::unavailable, "simulated outage"));
    EXPECT_FALSE (prior_send.result ().has_value ());
    EXPECT_EQ (rt::actor_client_test_access_t::in_flight_attempt_count (*client), 0U);
    EXPECT_TRUE (collect (target_a, 1, 30ms).empty ());
    EXPECT_TRUE (collect (target_b, 1, 30ms).empty ());
    store.hold_leases (false);
    EXPECT_TRUE (store.wait_for_held_completed (1, 2s));
    ASSERT_TRUE (first_after_move.result ().has_value ());
    EXPECT_EQ (collect (target_b, 1, 2s), std::vector<std::string>{"after-move-1"});
    EXPECT_TRUE (collect (target_a, 1, 20ms).empty ());

    // A missing authority blocks the first send after expiry.
    std::this_thread::sleep_for (80ms);
    const auto deleted = store
                           .compare_exchange_authority (rt::actor_authority_key ("actor-move"), "2",
                                                        fw::authority_delete_t{})
                           .result ()
                           .value ();
    ASSERT_TRUE (std::holds_alternative<fw::authority_deleted_t> (deleted));
    const auto after_delete =
      client->send (fw::actor_id_t ("actor-move"), std::string ("after-delete")).async ().result ();
    EXPECT_FALSE (after_delete.has_value ());
    EXPECT_TRUE (collect (target_b, 1, 30ms).empty ());

    source->stop ();
    target_a->stop ();
    target_b->stop ();
}

TEST (RememberedPeerOwner, ExistingInstanceSpot_MessageDuringStoreOutage)
{
    auto store = std::make_shared<controllable_repository_t> ();
    const auto rid = zlink::routing_id_t::from ("ready-instance-host");
    const auto owner = std::get<fw::owner_lease_claimed_t> (
                         store->claim_owner_lease ("ready-instance-owner", 60s).result ().value ())
                         .token;

    auto target = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "instance-mesh",
                              .node_routing_id = rid.to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});

    auto gate = std::make_shared<rt::serial_execution_queue_t> (rt::infrastructure_executor ());
    struct test_callbacks_t
    {
        static fw::task_t<std::optional<sf::accepted_record_authority_t>>
        resolve_authority (fw::location_owner_token_t owner,
                           sf::accepted_record_authority_query_t query)
        {
            co_return sf::accepted_record_authority_t{
              {owner.owner_id, static_cast<std::uint64_t> (owner.lease_generation),
               query.source_node_routing_id, query.source_node_generation},
              static_cast<std::uint64_t> (owner.lease_generation)};
        }

        static fw::task_t<std::shared_ptr<rt::serial_execution_queue_t>>
        relocation_gate (std::shared_ptr<rt::serial_execution_queue_t> queue)
        {
            co_return queue;
        }

        static fw::task_t<std::shared_ptr<rt::serial_application_target_t>> native_target ()
        {
            co_return std::shared_ptr<rt::serial_application_target_t>{};
        }

        static fw::task_t<bool> prepare () { co_return true; }

        static fw::task_t<host::instance_spot_activation_result_t>
        dispatch (std::shared_ptr<std::atomic<int>> accepted, std::function<void ()> accept)
        {
            accepted->fetch_add (1, std::memory_order_relaxed);
            if (accept)
                accept ();
            co_return host::instance_spot_activation_result_t{};
        }
    };
    auto accepted_counter = std::make_shared<std::atomic<int>> (0);
    target->configure_stateful_dispatch (
      [owner] (const sf::accepted_record_authority_query_t &query) {
          return test_callbacks_t::resolve_authority (owner, query);
      });
    target->configure_relocation_gate (
      [gate] (const sf::object_ref_t &) { return test_callbacks_t::relocation_gate (gate); },
      [] (std::string, std::optional<protocol::spot_route_fence_t>) {
          return test_callbacks_t::native_target ();
      },
      [] (const host::ready_record_t &, host::receive_record_t &, std::vector<zlink::message_t>,
          rt::application_job_queue_t::permit_t) {});
    target->configure_instance_spot_operations (
      store, [owner] { return owner; },
      {.prepare = [] (const auto &, const auto &, auto &) { return test_callbacks_t::prepare (); },
       .dispatch =
         [accepted_counter] (auto, auto, auto accept) {
             return test_callbacks_t::dispatch (accepted_counter, std::move (accept));
         },
       .matches_local =
         [] (const protocol::instance_spot_activation_header_t &req,
             const fw::authority_snapshot_t &snap) {
             return req.target.spot_id == "room-ready" && req.target.stable_type == "room-type"
                    && req.target.mesh_name == "instance-mesh" && snap.object_generation != 0
                    && snap.authority_owner_generation != 0;
         }});
    target->start ();

    const sf::object_ref_t reserved_ref{
      sf::object_kind_t::instance_spot, "room-ready", 1, 1, "instance-mesh", rid.to_string ()};
    const auto created = target->objects ()
                           .begin_reserved_object_async (reserved_ref, "room-type", {})
                           .result ()
                           .value ();
    ASSERT_EQ (created.status, sf::create_status_t::reserved);
    ASSERT_EQ (target->objects ().commit_create_async (created.attempt).result ().value (),
               sf::stateful_error_t::none);
    const auto ready =
      target->objects ()
        .find_async (sf::object_kind_t::instance_spot, "room-ready", sf::object_state_t::ready)
        .result ()
        .value ();
    ASSERT_TRUE (ready);
    EXPECT_EQ (ready->object_generation, 1U);
    EXPECT_EQ (ready->authority_owner_generation, 1U);

    protocol::instance_spot_activation_header_t header{
      .target = {.target_node_routing_id = rid.to_bytes (),
                 .target_node_generation = 1,
                 .spot_id = "room-ready",
                 .mesh_name = "instance-mesh",
                 .stable_type = "room-type",
                 .object_generation = ready->object_generation,
                 .authority_owner_generation = ready->authority_owner_generation,
                 .owner_id = owner.owner_id,
                 .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
                 .instance_intent = false},
      .source_node_generation = 1,
      .source_node_routing_id = rid.to_bytes (),
      .request = false};
    protocol::instance_activation_message_t command{header, {}, {"probe", "application/json", {1}}};
    auto original = mesh::service_mailbox_record_t::from_parts (
      mesh::service_mailbox_t::application_owner (host::owner_kind_t::spot, "room-ready"),
      mesh::service_mailbox_domain_t::application,
      fw::test::stateful_route_frames (
        protocol::spot_message_header_t{{1, 1},
                                        0,
                                        std::nullopt,
                                        "source-spot",
                                        {"room-ready", ready->object_generation, rid.to_bytes (), 1,
                                         ready->authority_owner_generation,
                                         static_cast<std::uint64_t> (owner.lease_generation)}},
        command.application_payload),
      rid.to_bytes (), std::nullopt, 1);
    auto slot =
      fw::test::publish_stateful_claim (target->transport (), *ready, std::move (original));

    store->fail_all (true);
    store->reset_counts ();

    std::optional<host::instance_spot_activation_result_t> terminal;
    ASSERT_TRUE (host::public_host_runtime_test_access_t::activate_claimed (
                   *target, std::move (command), std::move (slot),
                   [&] (auto result) { terminal = std::move (result); })
                   .result ());

    // Store read_authority was completely bypassed by the ready Instance Spot fast path.
    EXPECT_EQ (store->authority_reads.load (std::memory_order_relaxed), 0);
    EXPECT_EQ (store->reads.load (std::memory_order_relaxed), 0);

    target->close ();
}

TEST (RememberedPeerOwner, ActorForegroundCommFailureRechecksConfirmedTimeAndStoreEpoch)
{
    controllable_repository_t store;
    const auto core_context = std::make_shared<zlink::context_t> ();
    const auto make_runtime = [core_context] (std::string rid) {
        auto state = fw::test::runtime_failure_fixture<fw::detail::mesh_node_builder_state_t> (
          "mesh-actor-fg");
        state->listen_endpoint = "tcp://127.0.0.1:0";
        state->routing_id = zlink::routing_id_t::from (std::move (rid));
        state->core_context = core_context;
        return std::make_shared<fw::detail::mesh_node_runtime_t> (state);
    };
    auto source = make_runtime ("actor-fg-source");
    auto target = make_runtime ("actor-fg-target");
    target->configure_stateful_dispatch (
      [] (sf::accepted_record_authority_query_t query)
        -> fw::task_t<std::optional<sf::accepted_record_authority_t>> {
          co_return sf::accepted_record_authority_t{{"actor-fg-source-owner", 1,
                                                     query.source_node_routing_id,
                                                     query.source_node_generation},
                                                    1};
      });
    target->start ().result ().value ();
    source->start ().result ().value ();

    fw::location_owner_token_t owner;
    const auto desc =
      register_peer (store, "mesh-actor-fg", "actor-fg-target",
                     target->status ().lifecycle_generation (), "actor-fg-owner", owner);
    seed_actor_and_spot (store, "mesh-actor-fg", desc, owner, "actor-fg", "spot-fg");

    const auto target_status = target->status ();
    source->connect_peer (target_status.routing_id (), target_status.local_endpoint (),
                          target_status.lifecycle_generation ());
    const auto discard = [] (const host::ready_record_t &, const host::receive_record_t &,
                             std::vector<zlink::message_t>, auto) {};
    const auto connect_deadline = std::chrono::steady_clock::now () + 5s;
    while (!source->has_admitted_peer (target_status.routing_id (),
                                       target_status.lifecycle_generation ())
           && std::chrono::steady_clock::now () < connect_deadline) {
        (void) source->dispatch_ready (discard).result ();
        (void) target->dispatch_ready (discard).result ();
        std::this_thread::sleep_for (1ms);
    }
    ASSERT_TRUE (source->has_admitted_peer (target_status.routing_id (),
                                            target_status.lifecycle_generation ()));

    const auto base = std::chrono::system_clock::time_point{std::chrono::seconds{10}};
    const auto expires_at = std::chrono::system_clock::time_point{std::chrono::seconds{100}};
    std::atomic<std::int64_t> confirmed_sec{10};
    auto tracker = std::make_shared<rt::peer_owner_tracker_t> (store);

    fw::location_options_t options;
    options.route_cache_max_age = 30ms;
    options.owner_lease_renew_interval = 10s;
    auto reader = std::make_shared<rt::live_location_reader_t> (store, options, tracker);
    reader->configure_confirmed_store_time (
      [&confirmed_sec] () -> std::optional<std::chrono::system_clock::time_point> {
          return std::chrono::system_clock::time_point{
            std::chrono::seconds{confirmed_sec.load (std::memory_order_acquire)}};
      });
    fw::serializer_registry_t serializers;
    serializers.add<std::string> (
      [] (const std::string &value) { return fw::encoded_payload_t::from_string (value); },
      [] (const fw::encoded_payload_t &value) { return value.to_string (); }, "application/json");
    auto client = rt::make_actor_client (reader, serializers, {source}, {}, options);

    store.on_read_owner_lease = [owner, base, expires_at] (std::string) {
        return fw::task_t<fw::owner_lease_read_result_t> (
          fw::result_t<fw::owner_lease_read_result_t>::success (
            fw::owner_lease_found_t{owner, expires_at, base}));
    };

    // 1. Warm via send, expire, advance confirmed_store_time to ExpiresAt without touching actor-fg.
    ASSERT_TRUE (
      client->send (fw::actor_id_t ("actor-fg"), std::string ("warmup-1")).async ().result ());
    ASSERT_TRUE (rt::actor_client_test_access_t::cached (*client, "actor-fg"));
    std::this_thread::sleep_for (60ms);

    auto hang_time = std::make_shared<fw::task_completion_source_t<fw::authority_read_result_t>> ();
    std::promise<void> request_read;
    store.authority_reads.store (0);
    store.on_read_authority = [&store, &request_read, hang_time] (fw::authority_key_t) {
        if (store.authority_reads.load () == 1) {
            request_read.set_value ();
            return hang_time->task ();
        }
        return fw::task_t<fw::authority_read_result_t> (
          fw::result_t<fw::authority_read_result_t>::failure (
            fw::framework_error_kind_t::unavailable, "simulated outage"));
    };
    auto time_req =
      client->request (fw::actor_id_t ("actor-fg"), std::string ("req-time")).async_message ();
    // A concurrent send can use the route only after its own Store read fails. The pending
    // request still owns its attempt and must recheck the lease when its read completes.
    ASSERT_EQ (request_read.get_future ().wait_for (2s), std::future_status::ready);
    EXPECT_EQ (rt::actor_client_test_access_t::in_flight_attempt_count (*client), 1U);
    EXPECT_TRUE (
      client->send (fw::actor_id_t ("actor-fg"), std::string ("during-outage")).async ().result ());
    EXPECT_EQ (store.authority_reads.load (), 2);
    EXPECT_EQ (rt::actor_client_test_access_t::in_flight_attempt_count (*client), 1U);
    confirmed_sec.store (100, std::memory_order_release);
    hang_time->complete (fw::result_t<fw::authority_read_result_t>::failure (
      fw::framework_error_kind_t::unavailable, "simulated outage"));
    EXPECT_FALSE (time_req.result ().has_value ());
    EXPECT_FALSE (rt::actor_client_test_access_t::cached (*client, "actor-fg"));
    EXPECT_EQ (rt::actor_client_test_access_t::in_flight_attempt_count (*client), 0U);

    // 2. Warm again, expire, bump Store epoch outside the cache table while read is suspended.
    confirmed_sec.store (10, std::memory_order_release);
    store.on_read_authority = nullptr;
    ASSERT_TRUE (
      client->send (fw::actor_id_t ("actor-fg"), std::string ("warmup-2")).async ().result ());
    ASSERT_TRUE (rt::actor_client_test_access_t::cached (*client, "actor-fg"));
    std::this_thread::sleep_for (60ms);

    auto hang_epoch =
      std::make_shared<fw::task_completion_source_t<fw::authority_read_result_t>> ();
    store.on_read_authority = [hang_epoch] (fw::authority_key_t) { return hang_epoch->task (); };
    auto epoch_req =
      client->request (fw::actor_id_t ("actor-fg"), std::string ("req-epoch")).async_message ();
    tracker->store_replaced ();
    hang_epoch->complete (fw::result_t<fw::authority_read_result_t>::failure (
      fw::framework_error_kind_t::unavailable, "simulated outage"));
    EXPECT_FALSE (epoch_req.result ().has_value ());
    EXPECT_FALSE (rt::actor_client_test_access_t::cached (*client, "actor-fg"));
    EXPECT_EQ (rt::actor_client_test_access_t::in_flight_attempt_count (*client), 0U);

    source->stop ();
    target->stop ();
}

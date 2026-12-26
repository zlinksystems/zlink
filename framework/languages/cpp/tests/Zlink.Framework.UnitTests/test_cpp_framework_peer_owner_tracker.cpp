/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/owner_lease_read_order.hpp"
#include "runtime/locations/peer_owner_tracker.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/route_cache_policy.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/locations/store_observation.hpp"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace
{
using namespace std::chrono_literals;
using namespace zlink::framework;
using namespace zlink::framework::runtime;

std::vector<std::byte> to_bytes (const std::string &text)
{
    const auto *first = reinterpret_cast<const std::byte *> (text.data ());
    return {first, first + text.size ()};
}

std::chrono::system_clock::time_point at_sec (std::int64_t seconds)
{
    return std::chrono::system_clock::time_point{std::chrono::seconds{seconds}};
}

std::string owner_lease_key (const std::string &owner_id)
{
    std::string key{"owner-lease", 11};
    key.push_back ('\0');
    key.append (owner_id);
    return key;
}

std::string mesh_node_key (const std::string &mesh_name, const zlink::routing_id_t &rid)
{
    std::string key{"mesh-node", 9};
    key.push_back ('\0');
    key.append (mesh_name);
    key.push_back ('\0');
    key.append (rid.to_hex ());
    return key;
}

mesh_node_descriptor_t make_descriptor (const std::string &mesh_name,
                                        const std::string &rid_text,
                                        std::uint64_t generation,
                                        const std::string &owner_id,
                                        std::int64_t lease_generation)
{
    return mesh_node_descriptor_t{.mesh_name = mesh_name,
                                  .rid = zlink::routing_id_t::from (rid_text),
                                  .lifecycle_generation = generation,
                                  .descriptor_revision = 1,
                                  .endpoint = "tcp://127.0.0.1:7000",
                                  .state = framework_runtime_state_t::serving,
                                  .security_identity = "test",
                                  .owner_id = owner_id,
                                  .lease_generation = lease_generation};
}

std::vector<std::byte> encode_mesh_record_json (const mesh_node_descriptor_t &descriptor)
{
    nlohmann::json payload = {
      {"meshName", descriptor.mesh_name},
      {"routingIdHex", descriptor.rid.to_hex ()},
      {"lifecycleGeneration", std::to_string (descriptor.lifecycle_generation)},
      {"descriptorRevision", std::to_string (descriptor.descriptor_revision)},
      {"endpoint", descriptor.endpoint},
      {"channelWeights", nlohmann::json::object ()},
      {"applicationVersion", "0"},
      {"objectCapabilities", nlohmann::json::array ()},
      {"objectRole", "server"},
      {"placementWeight", 100},
      {"capacity",
       {{"actors", {{"active", 0}, {"reserved", 0}, {"limit", 0}}},
        {"spots", {{"active", 0}, {"reserved", 0}, {"limit", 0}}},
        {"spotTypes", nlohmann::json::array ()}}},
      {"activationConcurrency", {{"active", 0}, {"limit", 1}}},
      {"state", "serving"},
      {"securityIdentity", descriptor.security_identity},
      {"ownerId", descriptor.owner_id},
      {"leaseGeneration", std::to_string (descriptor.lease_generation)},
      {"updatedAtEpochMs", "1000"}};
    nlohmann::json record = {
      {"recordVersion", 1},
      {"ownerId", descriptor.owner_id},
      {"leaseGeneration", std::to_string (descriptor.lease_generation)},
      {"descriptorRevision", std::to_string (descriptor.descriptor_revision)},
      {"descriptor", std::move (payload)}};
    return to_bytes (record.dump ());
}

std::vector<std::byte> encode_owner_lease_json (const std::string &owner_id,
                                                std::int64_t lease_generation)
{
    nlohmann::json record = {{"recordVersion", 1},
                             {"ownerId", owner_id},
                             {"leaseGeneration", std::to_string (lease_generation)}};
    return to_bytes (record.dump ());
}

class recording_peer_owner_observer_t final : public peer_owner_observer_t
{
  public:
    std::uint64_t store_epoch () const noexcept override
    {
        return epoch.load (std::memory_order_acquire);
    }

    void on_owner_lease_read (const std::string &owner_id,
                              owner_lease_read_order_t::read_identity_t read_identity,
                              const owner_lease_read_result_t &result) override
    {
        const std::lock_guard lock (mutex);
        lease_events.push_back ({owner_id, read_identity, result});
    }

    void on_mesh_nodes_read (owner_lease_read_order_t::read_identity_t read_identity,
                             const std::vector<mesh_node_descriptor_t> &descriptors) override
    {
        const std::lock_guard lock (mutex);
        mesh_events.push_back ({read_identity, descriptors});
    }

    struct lease_event_t
    {
        std::string owner_id;
        owner_lease_read_order_t::read_identity_t read_identity;
        owner_lease_read_result_t result;
    };

    struct mesh_event_t
    {
        owner_lease_read_order_t::read_identity_t read_identity;
        std::vector<mesh_node_descriptor_t> descriptors;
    };

    std::atomic<std::uint64_t> epoch{3};
    std::mutex mutex;
    std::vector<lease_event_t> lease_events;
    std::vector<mesh_event_t> mesh_events;
};

class scripted_location_store_t final : public location_store_t
{
  public:
    task_t<store_read_result_t> read (store_key_t key) override
    {
        if (on_read)
            return on_read (std::move (key));
        return task_t<store_read_result_t> (
          result_t<store_read_result_t>::success (store_missing_t{at_sec (10)}));
    }

    task_t<store_write_result_t> write (store_write_request_t) override
    {
        return task_t<store_write_result_t> (
          result_t<store_write_result_t>::success (store_write_conflict_t{at_sec (10)}));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        if (on_scan)
            return on_scan (std::move (request));
        return task_t<store_scan_result_t> (result_t<store_scan_result_t>::success (
          store_scan_page_t{{}, std::nullopt, at_sec (10)}));
    }

    std::function<task_t<store_read_result_t> (store_key_t)> on_read;
    std::function<task_t<store_scan_result_t> (store_scan_request_t)> on_scan;
};

class controlled_repository_t final : public in_memory_location_repository_t
{
  public:
    controlled_repository_t () { configure_release_wait (0ms); }

    task_t<location_page_t<mesh_node_descriptor_t>>
    list_mesh_nodes_core (std::string mesh_name, location_page_request_t page = {}) override
    {
        descriptor_reads.fetch_add (1, std::memory_order_relaxed);
        if (on_list_mesh_nodes)
            return on_list_mesh_nodes (std::move (mesh_name), std::move (page));
        return in_memory_location_repository_t::list_mesh_nodes_core (std::move (mesh_name),
                                                                      std::move (page));
    }

    task_t<owner_lease_read_result_t>
    read_owner_lease (std::string owner_id,
                      location_store_cancellation_t cancellation = {}) override
    {
        lease_reads.fetch_add (1, std::memory_order_relaxed);
        if (on_read_owner_lease)
            return on_read_owner_lease (std::move (owner_id));
        return in_memory_location_repository_t::read_owner_lease (std::move (owner_id),
                                                                  cancellation);
    }

    std::atomic<int> descriptor_reads{0};
    std::atomic<int> lease_reads{0};
    std::function<task_t<location_page_t<mesh_node_descriptor_t>> (std::string,
                                                                   location_page_request_t)>
      on_list_mesh_nodes;
    std::function<task_t<owner_lease_read_result_t> (std::string)> on_read_owner_lease;
};

template <typename T> task_t<T> ready_task (T value)
{
    return task_t<T> (result_t<T>::success (std::move (value)));
}

} // namespace

TEST (PeerOwnerTracker, StoreObservationObservesOwnerLeaseReadScanAndMeshNode)
{
    const auto descriptor = make_descriptor ("mesh-a", "peer-a", 7, "owner-a", 2);
    scripted_location_store_t raw_store;
    raw_store.on_read = [descriptor] (store_key_t key) {
        if (key.value == owner_lease_key ("owner-a")) {
            return ready_task<store_read_result_t> (store_found_t{
              {encode_owner_lease_json ("owner-a", 2), {"v1"}, at_sec (30), at_sec (10)}});
        }
        if (key.value == owner_lease_key ("owner-bad")) {
            return ready_task<store_read_result_t> (
              store_found_t{{to_bytes ("{not-json"), {"v1"}, at_sec (30), at_sec (10)}});
        }
        return ready_task<store_read_result_t> (store_missing_t{at_sec (11)});
    };
    raw_store.on_scan = [descriptor] (store_scan_request_t request) {
        store_scan_page_t page;
        page.store_now = at_sec (12);
        if (request.prefix.starts_with (store_observation_t::owner_lease_prefix)) {
            page.items.push_back (
              {{owner_lease_key ("owner-a")},
               {encode_owner_lease_json ("owner-a", 2), {"v1"}, at_sec (40), at_sec (12)}});
            page.items.push_back ({{owner_lease_key ("owner-bad")},
                                   {to_bytes ("{not-json"), {"v1"}, at_sec (40), at_sec (12)}});
        } else if (request.prefix.starts_with (store_observation_t::mesh_node_prefix)) {
            page.items.push_back (
              {{mesh_node_key ("mesh-a", descriptor.rid)},
               {encode_mesh_record_json (descriptor), {"v1"}, std::nullopt, at_sec (12)}});
        }
        return ready_task<store_scan_result_t> (std::move (page));
    };

    provider_location_repository_t repository (raw_store);
    auto observer = std::make_shared<recording_peer_owner_observer_t> ();
    repository.set_peer_owner_observer (observer);

    // Valid owner-lease read and missing owner-lease read.
    const auto live_lease = repository.read_owner_lease ("owner-a").result ().value ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_found_t> (live_lease));
    const auto missing_lease = repository.read_owner_lease ("owner-missing").result ().value ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_missing_t> (missing_lease));
    // Corrupt record is reported by the reader while observation swallows the decode error.
    EXPECT_FALSE (repository.read_owner_lease ("owner-bad").result ().has_value ());

    // Mesh-node scan notifies observer with decoded descriptors.
    const auto page = repository.list_mesh_nodes_core ("mesh-a").result ().value ();
    ASSERT_EQ (page.items.size (), 1U);

    // Direct store_observation_t owner-lease scan path swallows corrupt item and emits valid item.
    store_observation_t observation (
      [] (const store_key_t &) { return store_observation_t::counter_t::none; },
      {[] (const store_found_t &found) -> std::optional<owner_lease_found_t> {
           const auto parsed =
             nlohmann::json::parse (reinterpret_cast<const char *> (found.value.bytes.data ()),
                                    reinterpret_cast<const char *> (found.value.bytes.data ()
                                                                    + found.value.bytes.size ()));
           return owner_lease_found_t{
             {parsed.at ("ownerId").get<std::string> (),
              std::stoll (parsed.at ("leaseGeneration").get<std::string> ())},
             *found.value.expires_at,
             found.value.store_now};
       },
       nullptr});
    observation.observe_peer_owners (observer);
    store_scan_request_t scan_request{std::string (store_observation_t::owner_lease_prefix),
                                      std::nullopt, 16};
    const auto asked = observation.scan_started (scan_request);
    store_scan_page_t scan_page;
    scan_page.store_now = at_sec (15);
    scan_page.items.push_back ({{owner_lease_key ("owner-bad")},
                                {to_bytes ("{not-json"), {"v1"}, at_sec (45), at_sec (15)}});
    scan_page.items.push_back (
      {{owner_lease_key ("owner-a")},
       {encode_owner_lease_json ("owner-a", 3), {"v2"}, at_sec (45), at_sec (15)}});
    observation.answered (asked, scan_page);

    const std::lock_guard lock (observer->mutex);
    ASSERT_EQ (observer->lease_events.size (), 3U);
    EXPECT_EQ (observer->lease_events[0].owner_id, "owner-a");
    EXPECT_TRUE (std::holds_alternative<owner_lease_found_t> (observer->lease_events[0].result));
    EXPECT_EQ (observer->lease_events[1].owner_id, "owner-missing");
    EXPECT_TRUE (std::holds_alternative<owner_lease_missing_t> (observer->lease_events[1].result));
    EXPECT_EQ (observer->lease_events[2].owner_id, "owner-a");
    EXPECT_EQ (std::get<owner_lease_found_t> (observer->lease_events[2].result).lease_expires_at,
               at_sec (45));
    ASSERT_EQ (observer->mesh_events.size (), 1U);
    EXPECT_EQ (observer->mesh_events[0].descriptors.size (), 1U);
    EXPECT_EQ (observer->mesh_events[0].descriptors[0].owner_id, "owner-a");
}

TEST (PeerOwnerTracker, ReadOrderDropsStaleResponses)
{
    controlled_repository_t store;
    peer_owner_tracker_t tracker (store);
    const auto desc_old = make_descriptor ("mesh-a", "peer-a", 1, "owner-a", 1);
    const auto desc_new = make_descriptor ("mesh-a", "peer-a", 1, "owner-a", 2);
    const auto connected = [] (const zlink::routing_id_t &, std::uint64_t) { return true; };

    const auto old_id = owner_lease_read_order_t::begin (tracker.store_epoch ());
    const auto new_id = owner_lease_read_order_t::begin (tracker.store_epoch ());
    const auto old_lease_id = owner_lease_read_order_t::begin (tracker.store_epoch ());
    const auto new_lease_id = owner_lease_read_order_t::begin (tracker.store_epoch ());

    // Newer descriptor + lease arrive first.
    tracker.observe_descriptors ("mesh-a", new_id, {desc_new}, connected);
    tracker.on_owner_lease_read ("owner-a", new_lease_id,
                                 owner_lease_found_t{{"owner-a", 2}, at_sec (50), at_sec (10)});

    // Late older descriptor + lease arrive afterwards and must be ignored.
    tracker.observe_descriptors ("mesh-a", old_id, {desc_old}, connected);
    tracker.on_owner_lease_read ("owner-a", old_lease_id, owner_lease_missing_t{});

    const auto cached = tracker.cached ("mesh-a", desc_new.rid.to_bytes (), 1);
    ASSERT_TRUE (cached);
    EXPECT_EQ (cached->owner_id, "owner-a");
    EXPECT_EQ (cached->lease_generation, 2);
}

TEST (PeerOwnerTracker, MultiPageMeshListUsesFirstPageOrder)
{
    const auto page1_desc = make_descriptor ("mesh-a", "peer-1", 1, "owner-1", 1);
    const auto page2_desc = make_descriptor ("mesh-a", "peer-2", 2, "owner-2", 1);
    scripted_location_store_t raw_store;
    raw_store.on_scan = [page1_desc, page2_desc] (store_scan_request_t request) {
        store_scan_page_t page;
        page.store_now = at_sec (10);
        if (!request.cursor) {
            page.items.push_back (
              {{mesh_node_key ("mesh-a", page1_desc.rid)},
               {encode_mesh_record_json (page1_desc), {"v1"}, std::nullopt, at_sec (10)}});
            page.next_cursor = store_scan_cursor_t{"page-2-cursor"};
        } else {
            EXPECT_EQ (request.cursor->value, "page-2-cursor");
            page.items.push_back (
              {{mesh_node_key ("mesh-a", page2_desc.rid)},
               {encode_mesh_record_json (page2_desc), {"v1"}, std::nullopt, at_sec (10)}});
        }
        return ready_task<store_scan_result_t> (std::move (page));
    };

    provider_location_repository_t repository (raw_store);
    auto observer = std::make_shared<recording_peer_owner_observer_t> ();
    repository.set_peer_owner_observer (observer);

    const auto first = repository.list_mesh_nodes_core ("mesh-a").result ().value ();
    ASSERT_TRUE (first.continuation_token.has_value ());
    const auto interleaved = owner_lease_read_order_t::begin (observer->store_epoch ());
    const auto second = repository.list_mesh_nodes_core ("mesh-a", {128, first.continuation_token})
                          .result ()
                          .value ();
    ASSERT_FALSE (second.continuation_token.has_value ());

    const std::lock_guard lock (observer->mutex);
    ASSERT_EQ (observer->mesh_events.size (), 2U);
    EXPECT_EQ (observer->mesh_events[0].read_identity, observer->mesh_events[1].read_identity);
    EXPECT_LT (observer->mesh_events[1].read_identity.sequence, interleaved.sequence);
}

TEST (PeerOwnerTracker, SingleflightPerPeerDoesNotBlockOtherPeer)
{
    const auto peer_a = make_descriptor ("mesh-a", "peer-a", 1, "owner-a", 1);
    const auto peer_b = make_descriptor ("mesh-a", "peer-b", 2, "owner-b", 1);
    auto hang_a = std::make_shared<task_completion_source_t<owner_lease_read_result_t>> ();
    controlled_repository_t store;
    store.on_list_mesh_nodes = [peer_a, peer_b] (std::string, location_page_request_t) {
        location_page_t<mesh_node_descriptor_t> page;
        page.items.push_back (peer_a);
        page.items.push_back (peer_b);
        return ready_task (std::move (page));
    };
    std::atomic<int> owner_a_calls{0};
    store.on_read_owner_lease = [hang_a, &owner_a_calls] (std::string owner_id) {
        if (owner_id == "owner-a") {
            owner_a_calls.fetch_add (1, std::memory_order_relaxed);
            return hang_a->task ();
        }
        return ready_task<owner_lease_read_result_t> (
          owner_lease_found_t{{"owner-b", 1}, at_sec (60), at_sec (10)});
    };

    peer_owner_tracker_t tracker (store);
    auto first_a = tracker.resolve ("mesh-a", peer_a.rid.to_bytes (), 1);
    auto second_a = tracker.resolve ("mesh-a", peer_a.rid.to_bytes (), 1);

    // Peer B resolves immediately even though peer A's lease read is still in flight.
    const auto resolved_b =
      tracker.resolve ("mesh-a", peer_b.rid.to_bytes (), 2).result ().value ();
    ASSERT_TRUE (resolved_b);
    EXPECT_EQ (resolved_b->owner_id, "owner-b");
    EXPECT_EQ (owner_a_calls.load (std::memory_order_relaxed), 1);

    hang_a->complete (result_t<owner_lease_read_result_t>::success (
      owner_lease_found_t{{"owner-a", 1}, at_sec (60), at_sec (10)}));
    const auto resolved_a1 = first_a.result ().value ();
    const auto resolved_a2 = second_a.result ().value ();
    ASSERT_TRUE (resolved_a1);
    ASSERT_TRUE (resolved_a2);
    EXPECT_EQ (resolved_a1->owner_id, "owner-a");
    EXPECT_EQ (resolved_a2->owner_id, "owner-a");
    EXPECT_EQ (owner_a_calls.load (std::memory_order_relaxed), 1);
}

TEST (PeerOwnerTracker, LeaseTokenMismatchRereadsDescriptorOnce)
{
    const auto peer = make_descriptor ("mesh-a", "peer-a", 1, "owner-a", 1);
    controlled_repository_t store;
    store.on_list_mesh_nodes = [peer] (std::string, location_page_request_t) {
        location_page_t<mesh_node_descriptor_t> page;
        page.items.push_back (peer);
        return ready_task (std::move (page));
    };
    store.on_read_owner_lease = [] (std::string owner_id) {
        // Always reports generation 2 while descriptor stays at generation 1.
        return ready_task<owner_lease_read_result_t> (
          owner_lease_found_t{{std::move (owner_id), 2}, at_sec (60), at_sec (10)});
    };

    peer_owner_tracker_t tracker (store);
    const auto resolved = tracker.resolve ("mesh-a", peer.rid.to_bytes (), 1).result ().value ();
    EXPECT_FALSE (resolved);
    // Initial descriptor read + exactly one reread after lease token mismatch.
    EXPECT_EQ (store.descriptor_reads.load (std::memory_order_relaxed), 2);
}

TEST (PeerOwnerTracker, StoreReplacedInvalidatesAndUnblocksWaiters)
{
    const auto peer_a = make_descriptor ("mesh-a", "peer-a", 1, "owner-a", 1);
    const auto peer_b = make_descriptor ("mesh-a", "peer-b", 2, "owner-b", 1);
    auto hang_b = std::make_shared<task_completion_source_t<owner_lease_read_result_t>> ();
    controlled_repository_t store;
    store.on_list_mesh_nodes = [peer_a, peer_b] (std::string, location_page_request_t) {
        location_page_t<mesh_node_descriptor_t> page;
        page.items.push_back (peer_a);
        page.items.push_back (peer_b);
        return ready_task (std::move (page));
    };
    store.on_read_owner_lease = [hang_b] (std::string owner_id) {
        if (owner_id == "owner-a")
            return ready_task<owner_lease_read_result_t> (
              owner_lease_found_t{{"owner-a", 1}, at_sec (60), at_sec (10)});
        return hang_b->task ();
    };

    peer_owner_tracker_t tracker (store);
    const auto cached_a = tracker.resolve ("mesh-a", peer_a.rid.to_bytes (), 1).result ().value ();
    ASSERT_TRUE (cached_a);
    const auto initial_epoch = tracker.store_epoch ();
    auto waiting_b = tracker.resolve ("mesh-a", peer_b.rid.to_bytes (), 2);

    tracker.store_replaced ();

    EXPECT_EQ (tracker.store_epoch (), initial_epoch + 1);
    EXPECT_FALSE (tracker.cached ("mesh-a", peer_a.rid.to_bytes (), 1));
    EXPECT_FALSE (waiting_b.result ().value ());
}

TEST (PeerOwnerTracker, SelfUsesHeldLeaseWithoutStoreRead)
{
    controlled_repository_t store;
    peer_owner_tracker_t tracker (store, {}, [] {
        return std::make_shared<const location_owner_token_t> (
          location_owner_token_t{"local-owner", 9});
    });
    const auto self = tracker.resolve_self (zlink::routing_id_t::from ("self-node").to_bytes (), 4);
    ASSERT_TRUE (self);
    EXPECT_EQ (self->owner_id, "local-owner");
    EXPECT_EQ (self->lease_generation, 9);
    EXPECT_EQ (store.descriptor_reads.load (std::memory_order_relaxed), 0);
    EXPECT_EQ (store.lease_reads.load (std::memory_order_relaxed), 0);
}

TEST (PeerOwnerTracker, AdmissionPrefetchAndPollingRefreshManualPeer)
{
    const auto manual_peer = make_descriptor ("mesh-a", "manual-peer", 5, "owner-manual", 1);
    auto lease_gate = std::make_shared<task_completion_source_t<owner_lease_read_result_t>> ();
    std::atomic<std::int64_t> confirmed_time{10};
    controlled_repository_t store;
    store.on_list_mesh_nodes = [manual_peer] (std::string, location_page_request_t) {
        location_page_t<mesh_node_descriptor_t> page;
        page.items.push_back (manual_peer);
        return ready_task (std::move (page));
    };
    std::atomic<bool> use_gate{true};
    std::atomic<std::int64_t> current_expiry{20};
    store.on_read_owner_lease = [lease_gate, &use_gate, &current_expiry] (std::string owner_id) {
        if (use_gate.load (std::memory_order_acquire))
            return lease_gate->task ();
        return ready_task<owner_lease_read_result_t> (owner_lease_found_t{
          {std::move (owner_id), 1}, at_sec (current_expiry.load ()), at_sec (15)});
    };

    auto tracker = std::make_shared<peer_owner_tracker_t> (
      store, [&confirmed_time] (std::chrono::system_clock::time_point expires_at) {
          return at_sec (confirmed_time.load (std::memory_order_acquire)) >= expires_at;
      });
    live_location_reader_t reader (store, {}, tracker);

    // Prefetch returns without waiting on the blocked lease read.
    reader.prefetch_request_source ("mesh-a", manual_peer.rid.to_bytes (), 5);
    EXPECT_EQ (store.descriptor_reads.load (std::memory_order_relaxed), 1);
    EXPECT_FALSE (reader.cached_request_source ("mesh-a", manual_peer.rid.to_bytes (), 5));

    lease_gate->complete (result_t<owner_lease_read_result_t>::success (
      owner_lease_found_t{{"owner-manual", 1}, at_sec (20), at_sec (10)}));
    EXPECT_TRUE (reader.cached_request_source ("mesh-a", manual_peer.rid.to_bytes (), 5));

    // Polling refreshes the connected manual peer's ExpiresAt from 20s to 50s.
    use_gate.store (false, std::memory_order_release);
    current_expiry.store (50, std::memory_order_release);
    const auto manual_connected = [manual_peer] (const zlink::routing_id_t &rid,
                                                 std::uint64_t gen) {
        return rid == manual_peer.rid && gen == manual_peer.lifecycle_generation;
    };
    (void) reader
      .poll_mesh_sources ("mesh-a", std::chrono::steady_clock::time_point::max (), {},
                          manual_connected)
      .result ()
      .value ();

    confirmed_time.store (25, std::memory_order_release);
    EXPECT_TRUE (reader.cached_request_source ("mesh-a", manual_peer.rid.to_bytes (), 5));
    confirmed_time.store (50, std::memory_order_release);
    EXPECT_FALSE (reader.cached_request_source ("mesh-a", manual_peer.rid.to_bytes (), 5));
}

TEST (PeerOwnerTracker, RouteCachePolicy_RetainsOnOutageAndRetriesAtRenewInterval)
{
    location_options_t options;
    options.route_cache_max_age = 100ms;
    options.owner_lease_renew_interval = 500ms;
    const auto t0 = std::chrono::steady_clock::now ();
    auto entry =
      route_cache_policy_t::make_entry (t0, options.route_cache_max_age, at_sec (30), "10", 1);

    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 50ms, options, 1, at_sec (10)),
               route_cache_action_t::hit);
    // Past RouteCacheMaxAge -> revalidate once.
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 150ms, options, 1, at_sec (10)),
               route_cache_action_t::revalidate);
    route_cache_policy_t::record_retry_started (entry);
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 160ms, options, 1, at_sec (10)),
               route_cache_action_t::use_retained_during_outage);
    // Communication failure retains entry and throttles retries for owner_lease_renew_interval.
    route_cache_policy_t::record_retry_failed (entry, t0 + 160ms);
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 300ms, options, 1, at_sec (10)),
               route_cache_action_t::use_retained_during_outage);
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 700ms, options, 1, at_sec (10)),
               route_cache_action_t::revalidate);
    // Confirmed Store time reaching owner_lease_expires_at evicts immediately.
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 50ms, options, 1, at_sec (30)),
               route_cache_action_t::evict);
    // Recovery generation mismatch and disabled cache evict immediately.
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 50ms, options, 2, at_sec (10)),
               route_cache_action_t::evict);
    location_options_t disabled = options;
    disabled.route_cache_max_age = 0ms;
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 50ms, disabled, 1, at_sec (10)),
               route_cache_action_t::evict);
    // StoreVersion comparison and communication failure classification.
    EXPECT_TRUE (route_cache_policy_t::is_higher_store_version ("10", "11"));
    EXPECT_FALSE (route_cache_policy_t::is_higher_store_version ("10", "10"));
    EXPECT_FALSE (route_cache_policy_t::is_higher_store_version ("10", "9"));
    EXPECT_TRUE (route_cache_policy_t::is_higher_store_version ("opaque-a", "opaque-b"));
    EXPECT_TRUE (
      route_cache_policy_t::is_communication_failure (framework_error_kind_t::unavailable));
    EXPECT_TRUE (
      route_cache_policy_t::is_communication_failure (framework_error_kind_t::deadline_exceeded));
    EXPECT_FALSE (
      route_cache_policy_t::is_communication_failure (framework_error_kind_t::not_found));
    EXPECT_FALSE (
      route_cache_policy_t::is_communication_failure (framework_error_kind_t::data_lost));
}

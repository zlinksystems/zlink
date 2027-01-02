/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/auto_connect_cache_test_access.hpp"
#include "../support/in_memory_location_repository_test_access.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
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
#include <thread>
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

    void observe_routes (store_location_resolvers_t &resolvers)
    {
        auto access = std::make_shared<location_repository_t::access_t> ();
        access->admit = [] { return true; };
        access->observe_route = [&resolvers] (authority_key_t key,
                                              std::optional<std::string> version,
                                              std::optional<std::uint64_t> read_sequence) {
            resolvers.observe_authority_version (key, std::move (version), read_sequence);
        };
        configure_access (access);
    }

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

    task_t<authority_read_result_t>
    read_authority_core (authority_key_t key,
                         location_store_cancellation_t cancellation = {}) override
    {
        authority_reads.fetch_add (1, std::memory_order_relaxed);
        if (on_read_authority)
            return on_read_authority (std::move (key));
        return in_memory_location_repository_t::read_authority_core (std::move (key), cancellation);
    }

    std::atomic<int> descriptor_reads{0};
    std::atomic<int> lease_reads{0};
    std::atomic<int> authority_reads{0};
    std::function<task_t<location_page_t<mesh_node_descriptor_t>> (std::string,
                                                                   location_page_request_t)>
      on_list_mesh_nodes;
    std::function<task_t<owner_lease_read_result_t> (std::string)> on_read_owner_lease;
    std::function<task_t<authority_read_result_t> (authority_key_t)> on_read_authority;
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

TEST (PeerOwnerTracker, AutomaticSelectionObservation)
{
    controlled_repository_t store;
    auto now = at_sec (10);
    peer_owner_tracker_t tracker (store, [&] (auto expires) { return now >= expires; });
    std::vector<mesh_node_descriptor_t> rows;
    for (int i = 0; i < 1000; ++i)
        rows.push_back (make_descriptor ("mesh-a", "peer-" + std::to_string (i), 1, "owner-a", 1));
    const auto read = [&] { return owner_lease_read_order_t::begin (tracker.store_epoch ()); };
    bool admitted = true;
    const auto connected = [&] (const auto &, auto) { return admitted; };
    const auto rid = rows.front ().rid.to_bytes ();
    auto excluded = tracker.channel_exclusion ("mesh-a", rid, 1);
    tracker.observe_descriptors ("mesh-a", read (), rows, connected);
    const owner_lease_found_t lease{{"owner-a", 1}, at_sec (50), at_sec (10)};
    tracker.on_owner_lease_read ("owner-a", read (), lease);
    for (const auto &row : rows)
        EXPECT_FALSE (tracker.channel_exclusion ("mesh-a", row.rid.to_bytes (), 1) ());
    EXPECT_EQ (0, store.lease_reads.load ());
    EXPECT_EQ (0, store.descriptor_reads.load ());
    EXPECT_EQ (0, store.authority_reads.load ());
    const auto earlier = read ();
    tracker.on_owner_lease_read ("owner-a", read (), owner_lease_missing_t{});
    EXPECT_TRUE (excluded ());
    tracker.on_owner_lease_read ("owner-a", earlier, lease);
    EXPECT_TRUE (excluded ());
    EXPECT_FALSE (tracker.channel_exclusion ("mesh-a", rid, 2) ());
    tracker.on_owner_lease_read ("owner-a", read (),
                                 owner_lease_found_t{{"owner-a", 2}, at_sec (50), at_sec (10)});
    EXPECT_TRUE (excluded ());
    tracker.on_owner_lease_read ("owner-a", read (), lease);
    EXPECT_FALSE (excluded ());
    tracker.observe_descriptors ("mesh-a", read (), {}, connected);
    EXPECT_FALSE (excluded ());
    now = at_sec (50);
    EXPECT_TRUE (excluded ());
    now = at_sec (10);
    EXPECT_FALSE (excluded ());
    const auto full_scan = read ();
    tracker.observe_descriptors ("mesh-a", full_scan, {}, connected);
    tracker.confirm_absence ("mesh-a", full_scan);
    EXPECT_TRUE (excluded ());
    admitted = false;
    tracker.observe_descriptors ("mesh-a", read (), {}, connected);
    EXPECT_FALSE (excluded ());
}

TEST (PeerOwnerTracker, OwnerObservationRevision)
{
    controlled_repository_t store;
    peer_owner_tracker_t tracker (store);
    const auto read = [&] { return owner_lease_read_order_t::begin (tracker.store_epoch ()); };
    const auto connected = [] (const auto &, auto) { return true; };
    auto row = make_descriptor ("mesh-a", "peer", 1, "owner", 1);
    tracker.observe_descriptors ("mesh-a", read (), {row}, connected);
    tracker.on_owner_lease_read ("owner", read (),
                                 owner_lease_found_t{{"owner", 1}, at_sec (50), at_sec (10)});
    const auto lease_read = read ();
    tracker.observe_descriptors ("mesh-a", read (), {row}, connected);
    tracker.on_owner_lease_read ("owner", lease_read, owner_lease_missing_t{});
    EXPECT_TRUE (tracker.channel_exclusion ("mesh-a", row.rid.to_bytes (), 1) ());
    const auto pending = read ();
    row.lease_generation = 2;
    tracker.observe_descriptors ("mesh-a", read (), {row}, connected);
    tracker.on_owner_lease_read ("owner", pending,
                                 owner_lease_found_t{{"owner", 1}, at_sec (50), at_sec (10)});
    EXPECT_FALSE (tracker.channel_exclusion ("mesh-a", row.rid.to_bytes (), 1) ());
    tracker.on_owner_lease_read ("owner", read (), owner_lease_missing_t{});
    EXPECT_TRUE (tracker.channel_exclusion ("mesh-a", row.rid.to_bytes (), 1) ());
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
        if (!request.prefix.starts_with (store_observation_t::mesh_node_prefix))
            return ready_task<store_scan_result_t> (std::move (page));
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
    EXPECT_NE (entry.entry_id, 0U);

    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 50ms, options, 1, at_sec (10)),
               route_cache_action_t::hit);
    // Past RouteCacheMaxAge -> revalidate once.
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 150ms, options, 1, at_sec (10)),
               route_cache_action_t::revalidate);
    const auto attempt_1 = route_cache_policy_t::record_retry_started (entry);
    EXPECT_NE (attempt_1, 0U);
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 160ms, options, 1, at_sec (10)),
               route_cache_action_t::read_store);
    // A concurrent lookup must read the Store without replacing the first attempt.
    route_cache_table_t<int> table;
    ASSERT_TRUE (table.commit ("actor", 1, t0, 100ms, at_sec (30), "10", 1, 1, 1));
    const auto pending = table.lookup ("actor", t0 + 150ms, options, 1, at_sec (10));
    ASSERT_TRUE (pending.handle);
    const auto concurrent = table.lookup ("actor", t0 + 160ms, options, 1, at_sec (10));
    EXPECT_EQ (concurrent.action, route_cache_action_t::read_store);
    EXPECT_FALSE (concurrent.value);
    EXPECT_FALSE (concurrent.handle);
    EXPECT_EQ (concurrent.handle.entry_id, pending.handle.entry_id);
    EXPECT_EQ (concurrent.handle.recovery_generation, pending.handle.recovery_generation);
    EXPECT_EQ (concurrent.handle.attempt_id, 0U);
    EXPECT_EQ (
      table.record_retry_failed ("actor", concurrent.handle, t0 + 170ms, options, 1, at_sec (29)),
      1);
    EXPECT_EQ (table.in_flight_attempt_count (), 1U);
    EXPECT_EQ (table.at_for_test ("actor").meta.active_attempt_id, pending.handle.attempt_id);
    EXPECT_EQ (table.lookup ("actor", t0 + 669ms, options, 1, at_sec (29)).action,
               route_cache_action_t::use_retained_during_outage);
    EXPECT_EQ (table.lookup ("actor", t0 + 670ms, options, 1, at_sec (29)).action,
               route_cache_action_t::read_store);
    EXPECT_TRUE (table.release_retry ("actor", pending.handle));
    ASSERT_TRUE (table.commit ("actor", 2, t0 + 700ms, 100ms, at_sec (30), "10", 1, 1, 2));
    EXPECT_FALSE (
      table.record_retry_failed ("actor", concurrent.handle, t0 + 710ms, options, 1, at_sec (29)));

    const auto before_recovery = table.lookup ("actor", t0 + 810ms, options, 1, at_sec (29));
    const auto other_read = table.lookup ("actor", t0 + 820ms, options, 1, at_sec (29));
    ASSERT_TRUE (before_recovery.handle);
    ASSERT_EQ (other_read.action, route_cache_action_t::read_store);
    EXPECT_FALSE (
      table.record_retry_failed ("actor", other_read.handle, t0 + 830ms, options, 2, at_sec (29)));
    EXPECT_FALSE (table.contains ("actor"));
    EXPECT_EQ (table.in_flight_attempt_count (), 0U);

    // Mismatched attempt_id must not clear the active attempt.
    EXPECT_FALSE (route_cache_policy_t::record_retry_failed (entry, attempt_1 + 1, t0 + 160ms));
    EXPECT_FALSE (route_cache_policy_t::clear_retry_in_flight (entry, attempt_1 + 1));
    EXPECT_EQ (entry.active_attempt_id, attempt_1);
    // Non-communication release clears in-flight without imposing renew-interval backoff.
    EXPECT_TRUE (route_cache_policy_t::clear_retry_in_flight (entry, attempt_1));
    EXPECT_EQ (route_cache_policy_t::evaluate (entry, t0 + 161ms, options, 1, at_sec (10)),
               route_cache_action_t::revalidate);
    // Communication failure retains entry and throttles retries for owner_lease_renew_interval.
    const auto attempt_2 = route_cache_policy_t::record_retry_started (entry);
    EXPECT_NE (attempt_2, attempt_1);
    EXPECT_TRUE (route_cache_policy_t::record_retry_failed (entry, attempt_2, t0 + 170ms));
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
    // StoreVersion is opaque (§3.3): equality only, no numeric ordering.
    EXPECT_TRUE (route_cache_policy_t::store_versions_equal ("10", "10"));
    EXPECT_FALSE (route_cache_policy_t::store_versions_equal ("10", "9"));
    EXPECT_FALSE (route_cache_policy_t::store_versions_equal ("10", "11"));
    EXPECT_FALSE (route_cache_policy_t::store_versions_equal ("opaque-a", "opaque-b"));
    EXPECT_TRUE (
      route_cache_policy_t::is_communication_failure (framework_error_kind_t::unavailable));
    EXPECT_TRUE (
      route_cache_policy_t::is_communication_failure (framework_error_kind_t::deadline_exceeded));
    EXPECT_FALSE (
      route_cache_policy_t::is_communication_failure (framework_error_kind_t::not_found));
    EXPECT_FALSE (
      route_cache_policy_t::is_communication_failure (framework_error_kind_t::data_lost));
    EXPECT_FALSE (
      route_cache_policy_t::is_communication_failure (framework_error_kind_t::internal_failure));
}

namespace
{
authority_snapshot_t
make_ready_spot_authority (const std::string &spot_id,
                           const location_owner_token_t &owner,
                           const std::string &store_version,
                           user_spot_authority_state_t state = user_spot_authority_state_t::ready,
                           std::uint64_t authority_owner_generation = 1)
{
    const auto node_rid =
      node_rid_t::from_string (zlink::routing_id_t::from ("peer-s").to_string ());
    return authority_snapshot_t{
      .store_version = store_version,
      .payload = encode_user_spot_authority_payload (
        {.state = state,
         .stable_type = "room",
         .spot_id = spot_id,
         .owner_id = owner.owner_id,
         .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
         .mesh_name = "mesh-a",
         .node_rid = node_rid,
         .node_generation = 1}),
      .object_generation = 1,
      .authority_owner_generation = authority_owner_generation,
      .owner = owner,
      .allocation = {.state = placement_allocation_state_t::active,
                     .object_kind = placement_object_kind_t::user_spot,
                     .stable_type = "room",
                     .target = {"mesh-a", node_rid, 1, owner}}};
}

authority_snapshot_t make_ready_actor_authority (const std::string &actor_id,
                                                 const std::string &spot_id,
                                                 const location_owner_token_t &owner,
                                                 const std::string &store_version)
{
    const auto node_rid =
      node_rid_t::from_string (zlink::routing_id_t::from ("peer-a").to_string ());
    return authority_snapshot_t{
      .store_version = store_version,
      .payload = encode_actor_authority_payload (
        {.stable_type = "worker",
         .actor_id = actor_id,
         .current_spot_id = spot_id,
         .current_spot_generation = 1,
         .current_spot_kind = actor_authority_spot_kind_t::user,
         .owner_id = owner.owner_id,
         .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
         .mesh_name = "mesh-a",
         .node_rid = node_rid,
         .node_generation = 1}),
      .object_generation = 1,
      .authority_owner_generation = 1,
      .owner = owner,
      .allocation = {.state = placement_allocation_state_t::active,
                     .object_kind = placement_object_kind_t::actor,
                     .stable_type = "worker",
                     .target = {"mesh-a", node_rid, 1, owner}}};
}
} // namespace

TEST (PeerOwnerTracker, RouteCache_ConcurrentReadsCheckCurrentAuthorityAndLeaseOnFailure)
{
    enum class outcome_t
    {
        outage,
        moved,
        expired
    };
    for (const bool actor : {false, true}) {
        for (const auto outcome : {outcome_t::outage, outcome_t::moved, outcome_t::expired}) {
            SCOPED_TRACE (actor ? "Actor" : "Spot");
            SCOPED_TRACE (static_cast<int> (outcome));
            controlled_repository_t store;
            const location_owner_token_t owner_a{"owner-a", 1};
            const location_owner_token_t owner_b{"owner-b", 1};
            const auto snapshot = [actor] (const location_owner_token_t &owner,
                                           const std::string &version) {
                return actor ? make_ready_actor_authority ("actor", "spot", owner, version)
                             : make_ready_spot_authority ("spot", owner, version);
            };
            store.on_read_authority = [&] (authority_key_t) {
                return ready_task<authority_read_result_t> (snapshot (owner_a, "A"));
            };
            store.on_read_owner_lease = [owner_a] (std::string) {
                return ready_task<owner_lease_read_result_t> (
                  owner_lease_found_t{owner_a, at_sec (100), at_sec (10)});
            };
            location_options_t options;
            options.route_cache_max_age = 1ms;
            options.owner_lease_renew_interval = 10s;
            std::atomic<std::int64_t> confirmed{10};
            live_location_reader_t reader (store, options);
            reader.configure_confirmed_store_time ([&] { return at_sec (confirmed.load ()); });
            store_location_resolvers_t resolvers (reader, options);
            const auto resolve = [&] {
                return actor ? resolvers.resolve_actor_address ("actor")
                             : resolvers.resolve_spot_address ("mesh-a", "spot");
            };
            const auto attempts = [&] {
                return actor
                         ? auto_connect_cache_test_access_t::actor_in_flight_attempts (resolvers)
                         : auto_connect_cache_test_access_t::spot_in_flight_attempts (resolvers);
            };
            const auto warm = resolve ().result ().value ();
            ASSERT_TRUE (warm);
            ASSERT_EQ (warm->store_version, "A");
            std::this_thread::sleep_for (2ms);

            task_completion_source_t<authority_read_result_t> first_read;
            task_completion_source_t<authority_read_result_t> second_read;
            task_completion_source_t<owner_lease_read_result_t> lease_b;
            store.authority_reads.store (0);
            store.lease_reads.store (0);
            store.on_read_authority = [&] (authority_key_t) {
                if (store.authority_reads.load () == 1)
                    return first_read.task ();
                if (outcome == outcome_t::moved)
                    return ready_task<authority_read_result_t> (snapshot (owner_b, "B"));
                return second_read.task ();
            };
            store.on_read_owner_lease = [&] (std::string) { return lease_b.task (); };
            auto first = resolve ();
            if (!actor) {
                // Spot single-flight coalesces concurrent reads within route_cache_max_age (1ms).
                // Let the first in-flight read exceed max_age so the second starts a distinct read.
                std::this_thread::sleep_for (2ms);
            }
            auto second = resolve ();
            EXPECT_FALSE (first.await_ready ());
            EXPECT_FALSE (second.await_ready ());
            EXPECT_EQ (store.authority_reads.load (), 2);
            EXPECT_EQ (attempts (), 1U);
            const auto failure = [] {
                return result_t<authority_read_result_t>::failure (
                  framework_error_kind_t::unavailable, "simulated outage");
            };
            if (outcome == outcome_t::moved) {
                EXPECT_EQ (store.lease_reads.load (), 1);
                first_read.complete (failure ());
                EXPECT_FALSE (first.result ().has_value ());
                lease_b.complete (result_t<owner_lease_read_result_t>::success (
                  owner_lease_found_t{owner_b, at_sec (120), at_sec (20)}));
                const auto moved = second.result ().value ();
                ASSERT_TRUE (moved);
                EXPECT_EQ (moved->store_version, "B");
            } else {
                confirmed.store (outcome == outcome_t::expired ? 100 : 99);
                second_read.complete (failure ());
                const auto result = second.result ();
                EXPECT_EQ (attempts (), 1U);
                if (outcome == outcome_t::outage) {
                    EXPECT_TRUE (result && result.value ()
                                 && result.value ()->store_version == "A");
                    const auto next = resolve ().result ();
                    EXPECT_TRUE (next && next.value () && next.value ()->store_version == "A");
                    EXPECT_EQ (store.authority_reads.load (), 2);
                } else {
                    EXPECT_FALSE (result.has_value ());
                }
                first_read.complete (failure ());
                const auto original = first.result ();
                if (outcome == outcome_t::outage)
                    EXPECT_TRUE (original && original.value ()
                                 && original.value ()->store_version == "A");
                else
                    EXPECT_FALSE (original.has_value ());
            }
            EXPECT_EQ (attempts (), 0U);
        }
    }
}

TEST (PeerOwnerTracker, RouteCache_NonCommunicationErrorAndNonReadyResponsesDoNotStickRetry)
{
    controlled_repository_t store;
    const auto owner = std::get<owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-err", 60s).result ().value ())
                         .token;
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-err"), make_ready_spot_authority ("spot-err", owner, "1"));
    in_memory_location_repository_test_access_t::seed (
      store, actor_authority_key ("actor-err"),
      make_ready_actor_authority ("actor-err", "spot-err", owner, "1"));

    location_options_t options;
    options.route_cache_max_age = 30ms;
    options.owner_lease_renew_interval = 10s;
    store_location_resolvers_t resolvers (store, options);

    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-a", "spot-err").result ().value ());
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-err").result ().value ());
    std::this_thread::sleep_for (60ms);

    // First revalidation hits internal_failure -> retry flag must be released immediately.
    store.authority_reads.store (0, std::memory_order_relaxed);
    store.on_read_authority = [] (authority_key_t) {
        return task_t<authority_read_result_t> (result_t<authority_read_result_t>::failure (
          framework_error_kind_t::internal_failure, "simulated decode failure"));
    };
    EXPECT_EQ (
      detail::failure_kind (resolvers.resolve_spot_address ("mesh-a", "spot-err").result ()),
      framework_error_kind_t::internal_failure);
    EXPECT_EQ (detail::failure_kind (resolvers.resolve_actor_address ("actor-err").result ()),
               framework_error_kind_t::internal_failure);
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 2);

    // Second call immediately re-queries Store (not stuck on retry_in_flight or renew backoff).
    store.on_read_authority = nullptr;
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-a", "spot-err").result ().value ());
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-err").result ().value ());
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 4);

    // Non-Ready Spot response (closing) evicts the previously cached Ready entry.
    std::this_thread::sleep_for (60ms);
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-err"),
      make_ready_spot_authority ("spot-err", owner, "2", user_spot_authority_state_t::closing));
    const auto closing = resolvers.resolve_spot_address ("mesh-a", "spot-err").result ().value ();
    ASSERT_TRUE (closing);
    EXPECT_EQ (closing->authority_state, user_spot_authority_state_t::closing);

    // Next call must query Store again because closing evicted the Ready cache entry.
    store.authority_reads.store (0, std::memory_order_relaxed);
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-err"),
      make_ready_spot_authority ("spot-err", owner, "3", user_spot_authority_state_t::ready));
    const auto ready_again =
      resolvers.resolve_spot_address ("mesh-a", "spot-err").result ().value ();
    ASSERT_TRUE (ready_again);
    EXPECT_EQ (ready_again->store_version, "3");
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 1);

    // generation == 0 response evicts cached Ready entry as well.
    std::this_thread::sleep_for (60ms);
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-err"),
      make_ready_spot_authority ("spot-err", owner, "4", user_spot_authority_state_t::ready, 0));
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-a", "spot-err").result ().value ());
    store.authority_reads.store (0, std::memory_order_relaxed);
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-err"),
      make_ready_spot_authority ("spot-err", owner, "5", user_spot_authority_state_t::ready, 1));
    const auto recovered = resolvers.resolve_spot_address ("mesh-a", "spot-err").result ().value ();
    ASSERT_TRUE (recovered);
    EXPECT_EQ (recovered->store_version, "5");
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 1);
}

TEST (PeerOwnerTracker, RouteCache_ConfirmedInvalidLeaseAndNewAuthorityLeaseFailureEvict)
{
    controlled_repository_t store;
    const auto owner = std::get<owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-inv", 60s).result ().value ())
                         .token;
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-inv"), make_ready_spot_authority ("spot-inv", owner, "1"));
    in_memory_location_repository_test_access_t::seed (
      store, actor_authority_key ("actor-inv"),
      make_ready_actor_authority ("actor-inv", "spot-inv", owner, "1"));

    location_options_t options;
    options.route_cache_max_age = 30ms;
    options.owner_lease_renew_interval = 10s;
    live_location_reader_t reader (store, options);
    store_location_resolvers_t resolvers (reader, options);

    // Verify owner_lease_window returns distinct invalid reasons.
    store.on_read_owner_lease = [] (std::string) {
        return ready_task<owner_lease_read_result_t> (owner_lease_missing_t{});
    };
    const auto missing_win = reader.owner_lease_window (owner).result ().value ();
    ASSERT_TRUE (
      std::holds_alternative<live_location_reader_t::owner_lease_invalid_t> (missing_win));
    EXPECT_EQ (std::get<live_location_reader_t::owner_lease_invalid_t> (missing_win).reason,
               live_location_reader_t::owner_lease_invalid_reason_t::missing);
    store.on_read_owner_lease = [owner] (std::string) {
        return ready_task<owner_lease_read_result_t> (owner_lease_found_t{
          {owner.owner_id, owner.lease_generation + 1}, at_sec (60), at_sec (10)});
    };
    const auto wrong_win = reader.owner_lease_window (owner).result ().value ();
    ASSERT_TRUE (std::holds_alternative<live_location_reader_t::owner_lease_invalid_t> (wrong_win));
    EXPECT_EQ (std::get<live_location_reader_t::owner_lease_invalid_t> (wrong_win).reason,
               live_location_reader_t::owner_lease_invalid_reason_t::token_mismatch);

    // Warm both caches with a live lease.
    store.on_read_owner_lease = nullptr;
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-a", "spot-inv").result ().value ());
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-inv").result ().value ());
    std::this_thread::sleep_for (60ms);

    // Confirmed Missing lease must evict and fail (never reuse old route or throttle retry).
    store.on_read_owner_lease = [] (std::string) {
        return ready_task<owner_lease_read_result_t> (owner_lease_missing_t{});
    };
    const auto spot_res = resolvers.resolve_spot_address ("mesh-a", "spot-inv").result ();
    const auto actor_res = resolvers.resolve_actor_address ("actor-inv").result ();
    EXPECT_FALSE (spot_res.has_value ());
    EXPECT_EQ (detail::failure_kind (spot_res), framework_error_kind_t::unavailable);
    EXPECT_FALSE (actor_res.has_value ());
    EXPECT_EQ (detail::failure_kind (actor_res), framework_error_kind_t::unavailable);
    EXPECT_EQ (auto_connect_cache_test_access_t::spot_in_flight_attempts (resolvers), 0U);
    EXPECT_EQ (auto_connect_cache_test_access_t::actor_in_flight_attempts (resolvers), 0U);

    // Immediately re-resolving with a live lease succeeds (not throttled).
    store.on_read_owner_lease = nullptr;
    store.authority_reads.store (0, std::memory_order_relaxed);
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-a", "spot-inv").result ().value ());
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-inv").result ().value ());
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 2);

    // Revalidation reads new authority v2, then lease lookup fails with comm error -> must evict
    // v1 immediately rather than continuing to return v1.
    std::this_thread::sleep_for (60ms);
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-inv"), make_ready_spot_authority ("spot-inv", owner, "2"));
    in_memory_location_repository_test_access_t::seed (
      store, actor_authority_key ("actor-inv"),
      make_ready_actor_authority ("actor-inv", "spot-inv", owner, "2"));
    store.on_read_owner_lease = [] (std::string) {
        return task_t<owner_lease_read_result_t> (result_t<owner_lease_read_result_t>::failure (
          framework_error_kind_t::unavailable, "simulated lease outage"));
    };
    EXPECT_FALSE (resolvers.resolve_spot_address ("mesh-a", "spot-inv").result ().has_value ());
    EXPECT_FALSE (resolvers.resolve_actor_address ("actor-inv").result ().has_value ());
    EXPECT_EQ (auto_connect_cache_test_access_t::spot_in_flight_attempts (resolvers), 0U);
    EXPECT_EQ (auto_connect_cache_test_access_t::actor_in_flight_attempts (resolvers), 0U);

    // Entry was evicted, so next call immediately queries Store again.
    store.on_read_owner_lease = nullptr;
    store.authority_reads.store (0, std::memory_order_relaxed);
    const auto spot_v2 = resolvers.resolve_spot_address ("mesh-a", "spot-inv").result ().value ();
    ASSERT_TRUE (spot_v2);
    EXPECT_EQ (spot_v2->store_version, "2");
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 1);

    // Overlapping revalidation on the same key: old guard finishing after eviction must drop only
    // its own attempt record and must not disturb the newer attempt protecting v3.
    std::this_thread::sleep_for (60ms);
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-inv"), make_ready_spot_authority ("spot-inv", owner, "3"));
    auto hang_lease_1 = std::make_shared<task_completion_source_t<owner_lease_read_result_t>> ();
    store.on_read_owner_lease = [hang_lease_1] (std::string) { return hang_lease_1->task (); };
    auto reval_1 = resolvers.resolve_spot_address ("mesh-a", "spot-inv");
    EXPECT_EQ (auto_connect_cache_test_access_t::spot_in_flight_attempts (resolvers), 1U);

    // Invalidate v2 so the next lookup starts a separate read instead of joining.
    resolvers.invalidate_spot_address ("spot-inv");
    store.on_read_owner_lease = nullptr;
    const auto spot_v3 = resolvers.resolve_spot_address ("mesh-a", "spot-inv").result ().value ();
    ASSERT_TRUE (spot_v3);
    EXPECT_EQ (spot_v3->store_version, "3");

    std::this_thread::sleep_for (60ms);
    auto hang_lease_2 = std::make_shared<task_completion_source_t<owner_lease_read_result_t>> ();
    store.on_read_owner_lease = [hang_lease_2] (std::string) { return hang_lease_2->task (); };
    auto reval_2 = resolvers.resolve_spot_address ("mesh-a", "spot-inv");
    EXPECT_EQ (auto_connect_cache_test_access_t::spot_in_flight_attempts (resolvers), 2U);

    hang_lease_1->complete (result_t<owner_lease_read_result_t>::failure (
      framework_error_kind_t::unavailable, "stale attempt lease failure"));
    EXPECT_FALSE (reval_1.result ().has_value ());
    EXPECT_EQ (auto_connect_cache_test_access_t::spot_in_flight_attempts (resolvers), 1U);

    hang_lease_2->complete (result_t<owner_lease_read_result_t>::success (
      owner_lease_found_t{owner, at_sec (60), at_sec (10)}));
    const auto reval_2_res = reval_2.result ().value ();
    ASSERT_TRUE (reval_2_res);
    EXPECT_EQ (reval_2_res->store_version, "3");
    EXPECT_EQ (auto_connect_cache_test_access_t::spot_in_flight_attempts (resolvers), 0U);
}

TEST (PeerOwnerTracker, RouteCache_OpaqueStoreVersionAndReadOrder)
{
    controlled_repository_t store;
    const auto owner = std::get<owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-ver", 60s).result ().value ())
                         .token;
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-ver"), make_ready_spot_authority ("spot-ver", owner, "10"));
    location_options_t options;
    options.route_cache_max_age = 10s;
    store_location_resolvers_t resolvers (store, options);

    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-a", "spot-ver").result ().value ());

    // Reverse numeric string "9" with newer read sequence MUST evict "10" (§3.3).
    const auto newer_seq = owner_lease_read_order_t::begin (0).sequence;
    resolvers.observe_authority_version (spot_authority_key ("spot-ver"), "9", newer_seq);
    store.authority_reads.store (0, std::memory_order_relaxed);
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-ver"),
      make_ready_spot_authority ("spot-ver", owner, "opaque-new"));
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-a", "spot-ver").result ().value ());
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 1);

    // Delayed non-numeric "opaque-old" with OLDER read sequence must NOT evict "opaque-new".
    const auto older_seq = newer_seq; // started before "opaque-new" was resolved.
    resolvers.observe_authority_version (spot_authority_key ("spot-ver"), "opaque-old", older_seq);
    store.authority_reads.store (0, std::memory_order_relaxed);
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-a", "spot-ver").result ().value ());
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 0);

    // Newer non-numeric "opaque-next" evicts "opaque-new".
    const auto latest_seq = owner_lease_read_order_t::begin (0).sequence;
    resolvers.observe_authority_version (spot_authority_key ("spot-ver"), "opaque-next",
                                         latest_seq);
    ASSERT_TRUE (resolvers.resolve_spot_address ("mesh-a", "spot-ver").result ().value ());
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 1);
}

TEST (PeerOwnerTracker, RealProviderObservation_LeaseTokenMismatchRereadsDescriptorOnce)
{
    const auto peer = make_descriptor ("mesh-a", "peer-real", 1, "owner-real", 1);
    std::atomic<int> descriptor_scans{0};
    std::atomic<int> lease_reads{0};
    scripted_location_store_t raw_store;
    raw_store.on_scan = [peer, &descriptor_scans] (store_scan_request_t request) {
        store_scan_page_t page;
        page.store_now = at_sec (10);
        if (!request.prefix.starts_with (store_observation_t::mesh_node_prefix))
            return ready_task<store_scan_result_t> (std::move (page));
        descriptor_scans.fetch_add (1, std::memory_order_relaxed);
        page.items.push_back (
          {{mesh_node_key ("mesh-a", peer.rid)},
           {encode_mesh_record_json (peer), {"v1"}, std::nullopt, at_sec (10)}});
        return ready_task<store_scan_result_t> (std::move (page));
    };
    raw_store.on_read = [&lease_reads] (store_key_t key) {
        if (key.value == owner_lease_key ("owner-real")) {
            lease_reads.fetch_add (1, std::memory_order_relaxed);
            // Lease reports generation 2 while descriptor stays at generation 1.
            return ready_task<store_read_result_t> (store_found_t{
              {encode_owner_lease_json ("owner-real", 2), {"v2"}, at_sec (60), at_sec (10)}});
        }
        return ready_task<store_read_result_t> (store_missing_t{at_sec (10)});
    };

    provider_location_repository_t repository (raw_store);
    auto tracker = std::make_shared<peer_owner_tracker_t> (repository);
    repository.set_peer_owner_observer (tracker);

    const auto resolved = tracker->resolve ("mesh-a", peer.rid.to_bytes (), 1).result ().value ();
    EXPECT_FALSE (resolved);
    // Initial descriptor scan + exactly one reread even though store_observation_t applied the
    // mismatching lease response under a newer read sequence first.
    EXPECT_EQ (descriptor_scans.load (std::memory_order_relaxed), 2);
    EXPECT_EQ (lease_reads.load (std::memory_order_relaxed), 2);
}

TEST (PeerOwnerTracker, MultiPageLeaseAndMeshScansIgnoreStaleSecondPageAndUnknownCursor)
{
    const auto peer = make_descriptor ("mesh-a", "peer-scan", 1, "owner-scan", 1);
    const auto connected = [] (const zlink::routing_id_t &, std::uint64_t) { return true; };

    // 1. Two-page owner-lease\0 scan with interleaved Missing.
    {
        controlled_repository_t dummy_store;
        auto tracker = std::make_shared<peer_owner_tracker_t> (dummy_store);
        const auto init_desc_id = owner_lease_read_order_t::begin (tracker->store_epoch ());
        const auto init_lease_id = owner_lease_read_order_t::begin (tracker->store_epoch ());
        tracker->observe_descriptors ("mesh-a", init_desc_id, {peer}, connected);
        tracker->on_owner_lease_read (
          "owner-scan", init_lease_id,
          owner_lease_found_t{{"owner-scan", 1}, at_sec (60), at_sec (10)});
        ASSERT_TRUE (tracker->cached ("mesh-a", peer.rid.to_bytes (), 1));

        store_observation_t observation (
          [] (const store_key_t &) { return store_observation_t::counter_t::none; },
          {[] (const store_found_t &found) -> std::optional<owner_lease_found_t> {
               return owner_lease_found_t{
                 {"owner-scan", 1}, *found.value.expires_at, found.value.store_now};
           },
           nullptr});
        observation.observe_peer_owners (tracker);

        const store_scan_request_t page1_req{std::string (store_observation_t::owner_lease_prefix),
                                             std::nullopt, 1};
        const auto page1_asked = observation.scan_started (page1_req);
        store_scan_page_t page1{{}, store_scan_cursor_t{"lease-c2"}, at_sec (11)};
        observation.answered (page1_asked, page1);

        // Interleaved single-key Missing read invalidates the lease.
        const store_key_t lease_key{owner_lease_key ("owner-scan")};
        const auto missing_asked = observation.read_started (lease_key);
        observation.answered (missing_asked, lease_key, store_missing_t{at_sec (12)});
        EXPECT_FALSE (tracker->cached ("mesh-a", peer.rid.to_bytes (), 1));

        // Second page from old snapshot must carry page 1's sequence and MUST NOT restore lease.
        const store_scan_request_t page2_req{std::string (store_observation_t::owner_lease_prefix),
                                             store_scan_cursor_t{"lease-c2"}, 1};
        const auto page2_asked = observation.scan_started (page2_req);
        store_scan_page_t page2;
        page2.store_now = at_sec (13);
        page2.items.push_back (
          {{owner_lease_key ("owner-scan")},
           {encode_owner_lease_json ("owner-scan", 1), {"v1"}, at_sec (60), at_sec (13)}});
        observation.answered (page2_asked, page2);
        EXPECT_FALSE (tracker->cached ("mesh-a", peer.rid.to_bytes (), 1));

        // Unknown continuation cursor must be ignored completely.
        const auto unknown_asked =
          observation.scan_started ({std::string (store_observation_t::owner_lease_prefix),
                                     store_scan_cursor_t{"unknown-cursor"}, 1});
        observation.answered (unknown_asked, page2);
        EXPECT_FALSE (tracker->cached ("mesh-a", peer.rid.to_bytes (), 1));
    }

    // 2. Two-page owner-lease\0 scan and mesh-node\0 scan with interleaved store_replaced.
    {
        scripted_location_store_t raw_store;
        const auto new_desc = make_descriptor ("mesh-a", "peer-scan", 1, "owner-scan", 2);
        raw_store.on_scan = [peer, new_desc] (store_scan_request_t req) {
            store_scan_page_t page;
            page.store_now = at_sec (10);
            if (req.prefix.starts_with (store_observation_t::mesh_node_prefix)) {
                if (!req.cursor) {
                    page.next_cursor = store_scan_cursor_t{"mesh-c2"};
                } else {
                    page.items.push_back (
                      {{mesh_node_key ("mesh-a", peer.rid)},
                       {encode_mesh_record_json (peer), {"v1"}, std::nullopt, at_sec (10)}});
                }
            }
            return ready_task<store_scan_result_t> (std::move (page));
        };
        provider_location_repository_t repository (raw_store);
        auto tracker = std::make_shared<peer_owner_tracker_t> (repository);
        repository.set_peer_owner_observer (tracker);

        const auto p1 = repository.list_mesh_nodes_core ("mesh-a").result ().value ();
        ASSERT_TRUE (p1.continuation_token.has_value ());
        tracker->store_replaced ();

        // Populate new epoch with generation 2; stale page 2 (generation 1) from old epoch must
        // not overwrite it.
        const auto new_desc_id = owner_lease_read_order_t::begin (tracker->store_epoch ());
        const auto new_lease_id = owner_lease_read_order_t::begin (tracker->store_epoch ());
        tracker->observe_descriptors ("mesh-a", new_desc_id, {new_desc}, connected);
        tracker->on_owner_lease_read (
          "owner-scan", new_lease_id,
          owner_lease_found_t{{"owner-scan", 2}, at_sec (60), at_sec (10)});
        (void) repository.list_mesh_nodes_core ("mesh-a", {128, p1.continuation_token})
          .result ()
          .value ();
        // Unknown mesh cursor must also be ignored.
        (void) repository
          .list_mesh_nodes_core ("mesh-a", {128, std::optional<std::string>{"unknown-mesh-cursor"}})
          .result ()
          .value ();

        const auto cached = tracker->cached ("mesh-a", peer.rid.to_bytes (), 1);
        ASSERT_TRUE (cached);
        EXPECT_EQ (cached->lease_generation, 2);
    }
}

TEST (PeerOwnerTracker, OwnerIndexRemainsConsistentAcrossABATransitions)
{
    controlled_repository_t store;
    peer_owner_tracker_t tracker (store);
    const auto desc_a = make_descriptor ("mesh-a", "peer-aba", 1, "owner-A", 1);
    const auto desc_b = make_descriptor ("mesh-a", "peer-aba", 1, "owner-B", 1);
    const auto connected = [] (const zlink::routing_id_t &, std::uint64_t) { return true; };

    tracker.observe_descriptors ("mesh-a", owner_lease_read_order_t::begin (tracker.store_epoch ()),
                                 {desc_a}, connected);

    std::atomic<bool> start{false};
    std::vector<std::thread> workers;
    workers.reserve (4);
    for (int t = 0; t < 4; ++t) {
        workers.emplace_back ([&] {
            while (!start.load (std::memory_order_acquire))
                std::this_thread::yield ();
            for (int i = 0; i < 200; ++i) {
                const auto seq_b = owner_lease_read_order_t::begin (tracker.store_epoch ());
                tracker.on_mesh_nodes_read (seq_b, {desc_b});
                const auto seq_a = owner_lease_read_order_t::begin (tracker.store_epoch ());
                tracker.on_mesh_nodes_read (seq_a, {desc_a});
            }
        });
    }
    start.store (true, std::memory_order_release);
    for (auto &worker : workers)
        worker.join ();

    // Stabilize descriptor on owner-A and verify owner-A lease Missing invalidates it.
    tracker.on_mesh_nodes_read (owner_lease_read_order_t::begin (tracker.store_epoch ()), {desc_a});
    tracker.on_owner_lease_read ("owner-A",
                                 owner_lease_read_order_t::begin (tracker.store_epoch ()),
                                 owner_lease_found_t{{"owner-A", 1}, at_sec (60), at_sec (10)});
    ASSERT_TRUE (tracker.cached ("mesh-a", desc_a.rid.to_bytes (), 1));
    tracker.on_owner_lease_read (
      "owner-A", owner_lease_read_order_t::begin (tracker.store_epoch ()), owner_lease_missing_t{});
    EXPECT_FALSE (tracker.cached ("mesh-a", desc_a.rid.to_bytes (), 1));
}

TEST (PeerOwnerTracker, RouteCacheTable_StaleHandleCannotOverwriteOrResurrectOrClearNewAttempt)
{
    location_options_t options;
    options.route_cache_max_age = 100ms;
    options.owner_lease_renew_interval = 500ms;
    const auto t0 = std::chrono::steady_clock::now ();
    route_cache_table_t<std::string> table;

    // Seed v1 (entry_id = e1), start revalidation attempt a1.
    ASSERT_TRUE (
      table.commit ("k", "v1", t0, options.route_cache_max_age, at_sec (60), "1", 0, 0, 1));
    const auto lookup_v1 = table.lookup ("k", t0 + 150ms, options, 0, at_sec (10));
    ASSERT_EQ (lookup_v1.action, route_cache_action_t::revalidate);
    ASSERT_TRUE (lookup_v1.handle);

    // 1. Delete v1 while a1 is in flight -> late a1 completion must NOT resurrect it,
    // and the rejected commit retires a1's attempt tracking.
    table.erase ("k", 2);
    EXPECT_FALSE (table.commit ("k", "v2-late", t0 + 160ms, options.route_cache_max_age,
                                at_sec (60), "2", 0, 0, 2, lookup_v1.handle));
    EXPECT_FALSE (table.contains ("k"));
    EXPECT_EQ (table.in_flight_attempt_count (), 0U);

    // 2. Start a1b on e2, erase e2 while a1b is still in flight, re-insert with the SAME version
    // ("1") as e3, and start a2 on e3.
    ASSERT_TRUE (table.commit ("k", "v1-e2", t0 + 165ms, options.route_cache_max_age, at_sec (60),
                               "1", 0, 0, 3));
    const auto lookup_v1_b = table.lookup ("k", t0 + 290ms, options, 0, at_sec (10));
    ASSERT_EQ (lookup_v1_b.action, route_cache_action_t::revalidate);
    table.erase ("k", 3);
    ASSERT_TRUE (table.commit ("k", "v1-reinserted", t0 + 295ms, options.route_cache_max_age,
                               at_sec (60), "1", 0, 0, 4));
    const auto lookup_v1_new = table.lookup ("k", t0 + 420ms, options, 0, at_sec (10));
    ASSERT_EQ (lookup_v1_new.action, route_cache_action_t::revalidate);
    ASSERT_NE (lookup_v1_new.handle.entry_id, lookup_v1_b.handle.entry_id);

    // Stale handle from e2 must NOT evict, overwrite, fail, or release e3's active attempt.
    EXPECT_EQ (table.in_flight_attempt_count (), 2U);
    EXPECT_FALSE (table.evict_if_matches ("k", lookup_v1_b.handle));
    EXPECT_FALSE (
      table.record_retry_failed ("k", lookup_v1_b.handle, t0 + 430ms, options, 0, at_sec (10)));
    EXPECT_FALSE (table.release_retry ("k", lookup_v1_b.handle));
    EXPECT_EQ (table.in_flight_attempt_count (), 1U);
    EXPECT_FALSE (table.commit ("k", "v2-late", t0 + 430ms, options.route_cache_max_age,
                                at_sec (60), "2", 0, 0, 5, lookup_v1_b.handle));
    EXPECT_EQ (table.at_for_test ("k").value, "v1-reinserted");
    EXPECT_EQ (table.at_for_test ("k").meta.active_attempt_id, lookup_v1_new.handle.attempt_id);

    // 3. Same entry, different attempt_id: stale attempt 1 must NOT evict attempt 2.
    ASSERT_TRUE (table.release_retry ("k", lookup_v1_new.handle));
    EXPECT_EQ (table.in_flight_attempt_count (), 0U);
    const auto lookup_v1_attempt2 = table.lookup ("k", t0 + 435ms, options, 0, at_sec (10));
    ASSERT_EQ (lookup_v1_attempt2.action, route_cache_action_t::revalidate);
    EXPECT_EQ (lookup_v1_attempt2.handle.entry_id, lookup_v1_new.handle.entry_id);
    EXPECT_NE (lookup_v1_attempt2.handle.attempt_id, lookup_v1_new.handle.attempt_id);
    EXPECT_FALSE (table.evict_if_matches ("k", lookup_v1_new.handle));
    EXPECT_TRUE (table.contains ("k"));
    EXPECT_EQ (table.at_for_test ("k").meta.active_attempt_id,
               lookup_v1_attempt2.handle.attempt_id);
    EXPECT_EQ (table.in_flight_attempt_count (), 1U);

    // evict_if_matches removes the entry without releasing the attempt until release_retry runs.
    ASSERT_TRUE (
      table.commit ("ev", "v1", t0, options.route_cache_max_age, at_sec (60), "1", 0, 0, 30));
    const auto lookup_ev = table.lookup ("ev", t0 + 150ms, options, 0, at_sec (10));
    ASSERT_EQ (lookup_ev.action, route_cache_action_t::revalidate);
    EXPECT_TRUE (table.evict_if_matches ("ev", lookup_ev.handle));
    EXPECT_FALSE (table.contains ("ev"));
    EXPECT_EQ (table.in_flight_attempt_count (), 2U);
    EXPECT_FALSE (table.release_retry ("ev", lookup_ev.handle));
    EXPECT_EQ (table.in_flight_attempt_count (), 1U);

    // 4. Same-version refresh 1 -> 3 blocks delayed observation/commit of B at sequence 2.
    ASSERT_TRUE (
      table.commit ("same", "A", t0, options.route_cache_max_age, at_sec (60), "vA", 0, 0, 10));
    EXPECT_FALSE (table.observe_version ("same", 0, "vA", 12));
    EXPECT_FALSE (table.observe_version ("same", 0, "vB", 11));
    EXPECT_FALSE (table.commit ("same", "B", t0 + 10ms, options.route_cache_max_age, at_sec (60),
                                "vB", 0, 0, 11));
    EXPECT_TRUE (table.contains ("same"));
    EXPECT_EQ (table.at_for_test ("same").value, "A");

    // 5. Missing observation at sequence 2 blocks delayed initial commit of A at sequence 1.
    EXPECT_FALSE (table.observe_version ("miss-race", 0, std::nullopt, 20));
    EXPECT_FALSE (table.commit ("miss-race", "A", t0, options.route_cache_max_age, at_sec (60),
                                "vA", 0, 0, 19));
    EXPECT_FALSE (table.contains ("miss-race"));

    // 6. Recovery generation bump rejects stale commit from generation 0 and clears tombstones.
    EXPECT_FALSE (table.commit ("k", "v2-old-gen", t0 + 320ms, options.route_cache_max_age,
                                at_sec (60), "2", 0, 1, 5, lookup_v1_attempt2.handle));
    EXPECT_FALSE (table.commit ("k", "v3-old-gen", t0 + 320ms, options.route_cache_max_age,
                                at_sec (60), "3", 0, 1, 6));
    EXPECT_TRUE (table.commit ("miss-race", "A-recovered", t0 + 330ms, options.route_cache_max_age,
                               at_sec (60), "vA", 1, 1, 1));
}

TEST (PeerOwnerTracker, RouteCache_SelfObserveOnRevalidationPublishesBAndSameVersionSurvivesOutage)
{
    controlled_repository_t store;
    const auto owner_a = std::get<owner_lease_claimed_t> (
                           store.claim_owner_lease ("owner-self-a", 60s).result ().value ())
                           .token;
    const auto owner_b = std::get<owner_lease_claimed_t> (
                           store.claim_owner_lease ("owner-self-b", 60s).result ().value ())
                           .token;
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-self"),
      make_ready_spot_authority ("spot-self", owner_a, "opaque-a"));

    location_options_t options;
    options.route_cache_max_age = 30ms;
    options.owner_lease_renew_interval = 10s;
    store_location_resolvers_t resolvers (store, options);
    store.observe_routes (resolvers);

    // Initial resolve stores "opaque-a" (verifies store_version is not moved-from/empty).
    const auto first = resolvers.resolve_spot_address ("mesh-a", "spot-self").result ().value ();
    ASSERT_TRUE (first);
    EXPECT_EQ (first->store_version, "opaque-a");

    // Observing the same version with a newer sequence must NOT misclassify it as changed/evicted.
    const auto same_seq = owner_lease_read_order_t::begin (0).sequence;
    resolvers.observe_authority_version (spot_authority_key ("spot-self"), "opaque-a", same_seq);
    store.authority_reads.store (0, std::memory_order_relaxed);
    const auto same_hit = resolvers.resolve_spot_address ("mesh-a", "spot-self").result ().value ();
    ASSERT_TRUE (same_hit);
    EXPECT_EQ (same_hit->store_version, "opaque-a");
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 0);

    // Expire cache, update Store to "opaque-b", revalidate with live observe_route wired.
    std::this_thread::sleep_for (60ms);
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-self"),
      make_ready_spot_authority ("spot-self", owner_b, "opaque-b",
                                 user_spot_authority_state_t::ready, 2));
    const auto moved = resolvers.resolve_spot_address ("mesh-a", "spot-self").result ().value ();
    ASSERT_TRUE (moved);
    EXPECT_EQ (moved->store_version, "opaque-b");

    // Immediately fail all Store reads: B must already be cached and served without Store access.
    store.on_read_authority = [] (authority_key_t) {
        return task_t<authority_read_result_t> (result_t<authority_read_result_t>::failure (
          framework_error_kind_t::unavailable, "simulated outage"));
    };
    store.on_read_owner_lease = [] (std::string) {
        return task_t<owner_lease_read_result_t> (result_t<owner_lease_read_result_t>::failure (
          framework_error_kind_t::unavailable, "simulated outage"));
    };
    store.authority_reads.store (0, std::memory_order_relaxed);
    store.lease_reads.store (0, std::memory_order_relaxed);
    const auto cached_b = resolvers.resolve_spot_address ("mesh-a", "spot-self").result ().value ();
    ASSERT_TRUE (cached_b);
    EXPECT_EQ (cached_b->store_version, "opaque-b");
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 0);
    EXPECT_EQ (store.lease_reads.load (std::memory_order_relaxed), 0);
}

TEST (PeerOwnerTracker, RouteCache_ConcurrentReadyReadsOnlyPublishTheLatestObservation)
{
    enum class order_t
    {
        older_first,
        newer_first,
        newer_after_recovery
    };
    for (const auto order :
         {order_t::older_first, order_t::newer_first, order_t::newer_after_recovery}) {
        SCOPED_TRACE (static_cast<int> (order));
        const bool newer_first = order != order_t::older_first;
        controlled_repository_t store;
        const location_owner_token_t owner{"owner-race", 1};
        store.on_read_authority = [&] (authority_key_t) {
            // A different second version makes the cache winner visible in reverse order.
            const auto version = newer_first && store.authority_reads.load () == 2 ? "B" : "A";
            return ready_task<authority_read_result_t> (
              make_ready_spot_authority ("spot-race", owner, version));
        };
        location_options_t options;
        options.route_cache_max_age = 10s;
        store_location_resolvers_t resolvers (store, options);
        store.observe_routes (resolvers);

        task_completion_source_t<owner_lease_read_result_t> first_lease;
        task_completion_source_t<owner_lease_read_result_t> second_lease;
        store.on_read_owner_lease = [&] (std::string) {
            return store.lease_reads.load () == 1 ? first_lease.task () : second_lease.task ();
        };
        auto first = resolvers.resolve_spot_address ("mesh-a", "spot-race");
        ASSERT_EQ (store.lease_reads.load (), 1);
        if (order == order_t::newer_after_recovery)
            resolvers.invalidate_all_routes_after_store_recovery ();
        else
            auto_connect_cache_test_access_t::expire_pending_spot_read (resolvers, "spot-race");
        auto second = resolvers.resolve_spot_address ("mesh-a", "spot-race");
        ASSERT_EQ (store.lease_reads.load (), 2);

        const auto complete = [&] (auto &lease) {
            lease.complete (result_t<owner_lease_read_result_t>::success (
              owner_lease_found_t{owner, at_sec (60), at_sec (10)}));
        };
        if (newer_first) {
            complete (second_lease);
            const auto current = second.result ().value ();
            ASSERT_TRUE (current);
            EXPECT_EQ (current->store_version, "B");
        }
        complete (first_lease);
        const auto initial = first.result ();
        EXPECT_EQ (auto_connect_cache_test_access_t::has_live_spot (resolvers, "spot-race"),
                   newer_first);
        if (!newer_first) {
            complete (second_lease);
            const auto current = second.result ().value ();
            ASSERT_TRUE (current);
            EXPECT_EQ (current->store_version, "A");
        }
        if (order == order_t::newer_after_recovery) {
            ASSERT_FALSE (initial.has_value ());
            EXPECT_EQ (initial.error_kind (), framework_error_kind_t::unavailable);
        } else {
            ASSERT_TRUE (initial.has_value ());
            ASSERT_TRUE (initial.value ());
            EXPECT_EQ (initial.value ()->store_version, newer_first ? "B" : "A");
        }
        ASSERT_TRUE (auto_connect_cache_test_access_t::has_live_spot (resolvers, "spot-race"));
        const auto cached =
          resolvers.resolve_spot_address ("mesh-a", "spot-race").result ().value ();
        ASSERT_TRUE (cached);
        EXPECT_EQ (cached->store_version, newer_first ? "B" : "A");
        EXPECT_EQ (store.authority_reads.load (), 2);
        EXPECT_EQ (store.lease_reads.load (), 2);
    }
}

TEST (PeerOwnerTracker, RouteCache_ConcurrentInitialSpotMissDoesNotResurrectAfterMissing)
{
    controlled_repository_t store;
    const auto owner = std::get<owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-race", 60s).result ().value ())
                         .token;
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-race"), make_ready_spot_authority ("spot-race", owner, "1"));

    auto hang_lease = std::make_shared<task_completion_source_t<owner_lease_read_result_t>> ();
    store.on_read_owner_lease = [hang_lease] (std::string) { return hang_lease->task (); };

    location_options_t options;
    options.route_cache_max_age = 10s;
    store_location_resolvers_t resolvers (store, options);
    store.observe_routes (resolvers);

    // Lookup 1 reads authority "1" and suspends waiting for its owner lease.
    auto lookup_1 = resolvers.resolve_spot_address ("mesh-a", "spot-race");
    ASSERT_EQ (store.lease_reads.load (std::memory_order_relaxed), 1);

    // Delete the authority and run lookup 2, which observes Missing with a newer read sequence.
    const auto deleted =
      store.compare_exchange_authority (spot_authority_key ("spot-race"), "1", authority_delete_t{})
        .result ()
        .value ();
    ASSERT_TRUE (std::holds_alternative<authority_deleted_t> (deleted));
    const auto lookup_2 = resolvers.resolve_spot_address ("mesh-a", "spot-race").result ().value ();
    EXPECT_FALSE (lookup_2.has_value ());

    // Complete lookup 1's lease read; it must NOT resurrect "1" into the cache or return A.
    hang_lease->complete (result_t<owner_lease_read_result_t>::success (
      owner_lease_found_t{owner, at_sec (60), at_sec (10)}));
    const auto first = lookup_1.result ();
    ASSERT_FALSE (first.has_value ());
    EXPECT_EQ (first.error_kind (), framework_error_kind_t::unavailable);
    EXPECT_FALSE (auto_connect_cache_test_access_t::has_live_spot (resolvers, "spot-race"));

    store.authority_reads.store (0, std::memory_order_relaxed);
    const auto after = resolvers.resolve_spot_address ("mesh-a", "spot-race").result ().value ();
    EXPECT_FALSE (after.has_value ());
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 1);
}

TEST (PeerOwnerTracker, RouteCacheTable_LiveEntriesDoNotConsumeInvalidationHistory)
{
    route_cache_table_t<int> table;
    const auto now = std::chrono::steady_clock::now ();
    for (int i = 0; i < 50000; ++i)
        ASSERT_TRUE (table.commit (std::to_string (i), i, now, 1s, at_sec (60), "v", 0, 0, i + 1));
    table.erase ("1", 50001);
    table.erase ("2", 50002);
    EXPECT_TRUE (table.invalidated_after ("1", 50000));
    EXPECT_FALSE (table.publication_blocked_by_eviction ("cold", 50000));
    EXPECT_TRUE (table.commit ("cold", 1, now, 1s, at_sec (60), "v", 0, 0, 50000));
}

TEST (PeerOwnerTracker, RouteCacheTable_LastReleaseReturnsHistoryToInactiveBudget)
{
    route_cache_table_t<int> table;
    location_options_t options;
    options.route_cache_max_age = 100ms;
    const auto now = std::chrono::steady_clock::now ();
    const auto start = [&] (std::uint64_t seq) {
        EXPECT_TRUE (table.commit ("k", 1, now, 100ms, at_sec (60), "v", 0, 0, seq));
        auto lookup = table.lookup ("k", now + 150ms, options, 0, at_sec (10));
        EXPECT_TRUE (lookup.handle);
        table.erase ("k", seq + 1);
        return lookup.handle;
    };
    const auto first = start (1);
    const auto second = start (3);
    for (std::size_t i = 0; i < 3 * table.k_max_observed_sequences; ++i)
        table.erase (std::to_string (i), 5 + i);
    EXPECT_FALSE (table.release_retry ("k", first));
    EXPECT_TRUE (table.invalidated_after ("k", 3));
    EXPECT_FALSE (table.release_retry ("k", second));
    EXPECT_FALSE (table.invalidated_after ("k", 3));
    EXPECT_TRUE (table.publication_blocked_by_eviction ("k", 3));
    table.clear ();
    EXPECT_FALSE (table.publication_blocked_by_eviction ("k", 3));
}

TEST (PeerOwnerTracker, RouteCacheTable_ExplicitInvalidationOrdersColdReadsAcrossPruning)
{
    route_cache_table_t<std::string> table;
    const auto now = std::chrono::steady_clock::now ();
    const auto read = owner_lease_read_order_t::begin (0).sequence;
    table.erase ("cold");
    ASSERT_TRUE (table.invalidated_after ("cold", read));
    EXPECT_FALSE (table.commit ("cold", "old", now, 100ms, at_sec (60), "1", 0, 0, read));
    for (std::size_t i = 0; i < table.k_max_observed_sequences; ++i)
        table.erase ("unused-" + std::to_string (i));
    EXPECT_FALSE (table.invalidated_after ("cold", read));
    EXPECT_FALSE (table.commit ("cold", "old", now, 100ms, at_sec (60), "1", 0, 0, read));
    const auto fresh = owner_lease_read_order_t::begin (0).sequence;
    EXPECT_TRUE (table.commit ("cold", "new", now, 100ms, at_sec (60), "1", 0, 0, fresh));
}

TEST (PeerOwnerTracker, RouteCacheTable_PrunedTombstoneBlocksLateInitialAndProtectsInFlight)
{
    location_options_t options;
    options.route_cache_max_age = 100ms;
    options.owner_lease_renew_interval = 500ms;
    const auto t0 = std::chrono::steady_clock::now ();

    // 1. Sequence 1 (A lease pending) + sequence 2 (Missing) + 16,384 other Missing keys trigger
    // pruning; late sequence 1 commit/observe must NOT resurrect A.
    route_cache_table_t<std::string> table;
    EXPECT_FALSE (table.observe_version ("k", 0, std::nullopt, 2));
    for (std::size_t i = 0; i < route_cache_table_t<std::string>::k_max_observed_sequences; ++i) {
        EXPECT_FALSE (
          table.observe_version ("other-" + std::to_string (i), 0, std::nullopt, 3 + i));
    }
    EXPECT_FALSE (
      table.commit ("k", "A", t0, options.route_cache_max_age, at_sec (60), "vA", 0, 0, 1));
    EXPECT_FALSE (table.contains ("k"));
    EXPECT_FALSE (table.observe_version ("k", 0, "vA", 1));

    // 2. An in-flight revalidation that self-observed B must stay protected when pruning raises
    // the watermark past B's sequence, so B still commits cleanly.
    route_cache_table_t<std::string> reval_table;
    ASSERT_TRUE (
      reval_table.commit ("r", "A", t0, options.route_cache_max_age, at_sec (60), "vA", 0, 0, 1));
    const auto lookup_r = reval_table.lookup ("r", t0 + 150ms, options, 0, at_sec (10));
    ASSERT_EQ (lookup_r.action, route_cache_action_t::revalidate);
    ASSERT_TRUE (lookup_r.handle);
    EXPECT_TRUE (reval_table.observe_version ("r", 0, "vB", 10));
    EXPECT_FALSE (reval_table.contains ("r"));
    for (std::size_t i = 0; i < route_cache_table_t<std::string>::k_max_observed_sequences; ++i) {
        EXPECT_FALSE (
          reval_table.observe_version ("prune-" + std::to_string (i), 0, std::nullopt, 11 + i));
    }
    EXPECT_TRUE (reval_table.commit ("r", "B", t0 + 200ms, options.route_cache_max_age, at_sec (60),
                                     "vB", 0, 0, 10, lookup_r.handle));
    ASSERT_TRUE (reval_table.contains ("r"));
    EXPECT_EQ (reval_table.at_for_test ("r").value, "B");

    // 3. find_live_value enforces confirmed Store-time lease expiry and evicts expired entries.
    EXPECT_TRUE (
      reval_table.find_live_value ("r", t0 + 210ms, options, 0, at_sec (10)).has_value ());
    EXPECT_FALSE (
      reval_table.find_live_value ("r", t0 + 210ms, options, 0, at_sec (60)).has_value ());
    EXPECT_FALSE (reval_table.contains ("r"));
}

TEST (PeerOwnerTracker, RouteCache_RecoveryGenerationNeverRegressesAndKeepsNewerActorHit)
{
    location_options_t options;
    options.route_cache_max_age = 10s;
    options.owner_lease_renew_interval = 500ms;
    const auto t0 = std::chrono::steady_clock::now ();

    // Table-level regression check: older generation calls must not clear newer generation entries.
    route_cache_table_t<std::string> table;
    ASSERT_TRUE (
      table.commit ("k1", "v1", t0, options.route_cache_max_age, at_sec (60), "1", 0, 0, 1));
    ASSERT_TRUE (
      table.commit ("k2", "v2-gen1", t0, options.route_cache_max_age, at_sec (60), "2", 1, 1, 2));
    EXPECT_FALSE (table.observe_version ("k1", 0, std::nullopt, 3));
    EXPECT_EQ (table.lookup ("k2", t0 + 10ms, options, 0, at_sec (10)).action,
               route_cache_action_t::evict);
    EXPECT_FALSE (table.commit ("k1", "v1-late", t0 + 10ms, options.route_cache_max_age,
                                at_sec (60), "1", 0, 0, 4));
    EXPECT_FALSE (table.find_live_value ("k2", t0 + 10ms, options, 0, at_sec (10)).has_value ());
    const auto gen1_hit = table.lookup ("k2", t0 + 10ms, options, 1, at_sec (10));
    EXPECT_EQ (gen1_hit.action, route_cache_action_t::hit);
    ASSERT_TRUE (gen1_hit.value);
    EXPECT_EQ (*gen1_hit.value, "v2-gen1");

    // Resolver-level Actor check: K1 held in gen 0 -> Store replaced (gen 1) -> K2 cached in gen 1
    // -> K1 old-gen Missing completes -> Store outage -> K2 remains a gen 1 cache hit.
    controlled_repository_t store;
    const auto owner = std::get<owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-gen", 60s).result ().value ())
                         .token;
    in_memory_location_repository_test_access_t::seed (
      store, actor_authority_key ("actor-k1"),
      make_ready_actor_authority ("actor-k1", "spot-k1", owner, "1"));
    in_memory_location_repository_test_access_t::seed (
      store, actor_authority_key ("actor-k2"),
      make_ready_actor_authority ("actor-k2", "spot-k2", owner, "2"));

    auto hang_k1 = std::make_shared<task_completion_source_t<authority_read_result_t>> ();
    store.on_read_authority = [hang_k1] (authority_key_t key) {
        if (key.value == actor_authority_key ("actor-k1").value)
            return hang_k1->task ();
        return task_t<authority_read_result_t> (result_t<authority_read_result_t>::failure (
          framework_error_kind_t::unavailable, "unexpected read"));
    };

    store_location_resolvers_t resolvers (store, options);
    auto k1_pending = resolvers.resolve_actor_address ("actor-k1");
    resolvers.invalidate_all_routes_after_store_recovery ();

    store.on_read_authority = nullptr;
    const auto k2_initial = resolvers.resolve_actor_address ("actor-k2").result ().value ();
    ASSERT_TRUE (k2_initial);
    EXPECT_EQ (k2_initial->store_version, "2");

    hang_k1->complete (
      result_t<authority_read_result_t>::success (authority_missing_t{at_sec (10)}));
    const auto k1_done = k1_pending.result ().value ();
    EXPECT_FALSE (k1_done.has_value ());

    store.on_read_authority = [] (authority_key_t) {
        return task_t<authority_read_result_t> (result_t<authority_read_result_t>::failure (
          framework_error_kind_t::unavailable, "simulated outage"));
    };
    store.authority_reads.store (0, std::memory_order_relaxed);
    const auto k2_hit = resolvers.resolve_actor_address ("actor-k2").result ().value ();
    ASSERT_TRUE (k2_hit);
    EXPECT_EQ (k2_hit->store_version, "2");
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 0);
}

TEST (PeerOwnerTracker, RouteCache_EvictedExpiredSpotDoesNotReturnRetainedOnCommunicationFailure)
{
    controlled_repository_t store;
    const auto owner = std::get<owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-evict", 60s).result ().value ())
                         .token;
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-evict"),
      make_ready_spot_authority ("spot-evict", owner, "1"));

    location_options_t options;
    options.route_cache_max_age = 30ms;
    options.owner_lease_renew_interval = 10s;
    store_location_resolvers_t resolvers (store, options);

    const auto initial = resolvers.resolve_spot_address ("mesh-a", "spot-evict").result ().value ();
    ASSERT_TRUE (initial);
    EXPECT_EQ (initial->store_version, "1");

    std::this_thread::sleep_for (60ms);
    auto hang_read = std::make_shared<task_completion_source_t<authority_read_result_t>> ();
    store.on_read_authority = [hang_read] (authority_key_t) { return hang_read->task (); };

    auto reval_pending = resolvers.resolve_spot_address ("mesh-a", "spot-evict");
    // Evict A via a newer Missing observation before the hung read fails with unavailable.
    const auto missing_seq = owner_lease_read_order_t::begin (0).sequence;
    resolvers.observe_authority_version (spot_authority_key ("spot-evict"), std::nullopt,
                                         missing_seq);

    hang_read->complete (result_t<authority_read_result_t>::failure (
      framework_error_kind_t::unavailable, "simulated outage"));
    const auto reval_res = reval_pending.result ();
    EXPECT_FALSE (reval_res.has_value ());
    EXPECT_EQ (auto_connect_cache_test_access_t::spot_in_flight_attempts (resolvers), 0U);

    // Confirmed Store time advancing to ExpiresAt without touching the same key must evict and
    // fail the very first Spot/Actor foreground call when its read fails with unavailable.
    auto tracker = std::make_shared<peer_owner_tracker_t> (store);
    std::atomic<std::int64_t> confirmed_sec{10};
    live_location_reader_t reader (store, options, tracker);
    reader.configure_confirmed_store_time (
      [&confirmed_sec] () -> std::optional<std::chrono::system_clock::time_point> {
          return at_sec (confirmed_sec.load (std::memory_order_acquire));
      });
    store_location_resolvers_t observed_resolvers (reader, options);
    in_memory_location_repository_test_access_t::seed (
      store, spot_authority_key ("spot-time"), make_ready_spot_authority ("spot-time", owner, "1"));
    in_memory_location_repository_test_access_t::seed (
      store, actor_authority_key ("actor-time"),
      make_ready_actor_authority ("actor-time", "spot-time", owner, "1"));
    store.on_read_owner_lease = [owner] (std::string) {
        return ready_task<owner_lease_read_result_t> (
          owner_lease_found_t{owner, at_sec (100), at_sec (10)});
    };
    store.on_read_authority = nullptr;
    ASSERT_TRUE (
      observed_resolvers.resolve_spot_address ("mesh-a", "spot-time").result ().value ());
    ASSERT_TRUE (observed_resolvers.resolve_actor_address ("actor-time").result ().value ());

    std::this_thread::sleep_for (60ms);
    auto hang_spot_time = std::make_shared<task_completion_source_t<authority_read_result_t>> ();
    auto hang_actor_time = std::make_shared<task_completion_source_t<authority_read_result_t>> ();
    store.on_read_authority = [hang_spot_time, hang_actor_time] (authority_key_t key) {
        return key.value == spot_authority_key ("spot-time").value ? hang_spot_time->task ()
                                                                   : hang_actor_time->task ();
    };
    auto spot_time_pending = observed_resolvers.resolve_spot_address ("mesh-a", "spot-time");
    auto actor_time_pending = observed_resolvers.resolve_actor_address ("actor-time");
    confirmed_sec.store (100, std::memory_order_release);
    hang_spot_time->complete (result_t<authority_read_result_t>::failure (
      framework_error_kind_t::unavailable, "simulated outage"));
    hang_actor_time->complete (result_t<authority_read_result_t>::failure (
      framework_error_kind_t::unavailable, "simulated outage"));
    EXPECT_FALSE (spot_time_pending.result ().has_value ());
    EXPECT_FALSE (actor_time_pending.result ().has_value ());
    EXPECT_EQ (auto_connect_cache_test_access_t::spot_in_flight_attempts (observed_resolvers), 0U);
    EXPECT_EQ (auto_connect_cache_test_access_t::actor_in_flight_attempts (observed_resolvers), 0U);

    // Entries were evicted, so the next calls immediately query Store again.
    confirmed_sec.store (10, std::memory_order_release);
    store.on_read_authority = nullptr;
    store.authority_reads.store (0, std::memory_order_relaxed);
    ASSERT_TRUE (
      observed_resolvers.resolve_spot_address ("mesh-a", "spot-time").result ().value ());
    ASSERT_TRUE (observed_resolvers.resolve_actor_address ("actor-time").result ().value ());
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 2);

    // Store epoch change outside the cache table must also evict and fail the first call.
    std::this_thread::sleep_for (60ms);
    auto hang_spot_epoch = std::make_shared<task_completion_source_t<authority_read_result_t>> ();
    auto hang_actor_epoch = std::make_shared<task_completion_source_t<authority_read_result_t>> ();
    store.on_read_authority = [hang_spot_epoch, hang_actor_epoch] (authority_key_t key) {
        return key.value == spot_authority_key ("spot-time").value ? hang_spot_epoch->task ()
                                                                   : hang_actor_epoch->task ();
    };
    auto spot_epoch_pending = observed_resolvers.resolve_spot_address ("mesh-a", "spot-time");
    auto actor_epoch_pending = observed_resolvers.resolve_actor_address ("actor-time");
    tracker->store_replaced ();
    hang_spot_epoch->complete (result_t<authority_read_result_t>::failure (
      framework_error_kind_t::unavailable, "simulated outage"));
    hang_actor_epoch->complete (result_t<authority_read_result_t>::failure (
      framework_error_kind_t::unavailable, "simulated outage"));
    EXPECT_FALSE (spot_epoch_pending.result ().has_value ());
    EXPECT_FALSE (actor_epoch_pending.result ().has_value ());
    EXPECT_EQ (auto_connect_cache_test_access_t::spot_in_flight_attempts (observed_resolvers), 0U);
    EXPECT_EQ (auto_connect_cache_test_access_t::actor_in_flight_attempts (observed_resolvers), 0U);

    store.on_read_authority = nullptr;
    store.authority_reads.store (0, std::memory_order_relaxed);
    ASSERT_TRUE (
      observed_resolvers.resolve_spot_address ("mesh-a", "spot-time").result ().value ());
    ASSERT_TRUE (observed_resolvers.resolve_actor_address ("actor-time").result ().value ());
    EXPECT_EQ (store.authority_reads.load (std::memory_order_relaxed), 2);
}

TEST (PeerOwnerTracker, GracefulReleaseRetainsInboundSourceUntilEndedAdmissionRemovedOrExpiry)
{
    in_memory_location_repository_t store;
    std::atomic<std::int64_t> confirmed_sec{10};
    peer_owner_tracker_t tracker (
      store, [&confirmed_sec] (std::chrono::system_clock::time_point expires_at) {
          return at_sec (confirmed_sec.load (std::memory_order_acquire)) >= expires_at;
      });
    std::atomic<bool> route_retained{true};
    tracker.bind_route_retention (
      "mesh-a", [&route_retained] (const std::vector<std::uint8_t> &, std::uint64_t) {
          return route_retained.load (std::memory_order_acquire);
      });

    const auto desc = make_descriptor ("mesh-a", "peer-graceful", 1, "owner-g", 1);
    const auto rid_bytes = desc.rid.to_bytes ();
    const auto next_read = [&] { return owner_lease_read_order_t::begin (tracker.store_epoch ()); };
    const auto always_connected = [] (const zlink::routing_id_t &, std::uint64_t) { return true; };

    tracker.observe_descriptors ("mesh-a", next_read (), {desc}, always_connected);
    tracker.on_owner_lease_read ("owner-g", next_read (),
                                 owner_lease_found_t{{"owner-g", 1}, at_sec (50), at_sec (10)});
    ASSERT_TRUE (tracker.cached ("mesh-a", rid_bytes, 1));
    auto auto_excluded = tracker.channel_exclusion ("mesh-a", rid_bytes, 1, true);
    auto manual_excluded = tracker.channel_exclusion ("mesh-a", rid_bytes, 1, false);
    EXPECT_FALSE (auto_excluded ());
    EXPECT_FALSE (manual_excluded ());

    // Missing with store_now < expires_at and retained route enters graceful release:
    // inbound source stays usable, channel target selection excludes immediately.
    tracker.on_owner_lease_read ("owner-g", next_read (), owner_lease_missing_t{at_sec (20)});
    EXPECT_TRUE (tracker.cached ("mesh-a", rid_bytes, 1));
    EXPECT_TRUE (auto_excluded ());
    EXPECT_TRUE (manual_excluded ());

    // Ended-admission removal discards the gracefully-released value immediately.
    tracker.on_ended_admission_removed ("mesh-a", rid_bytes, 1);
    EXPECT_FALSE (tracker.cached ("mesh-a", rid_bytes, 1));

    // Re-verify as non-graceful: ended-admission removal must NOT discard a non-graceful value.
    tracker.on_owner_lease_read ("owner-g", next_read (),
                                 owner_lease_found_t{{"owner-g", 1}, at_sec (50), at_sec (25)});
    ASSERT_TRUE (tracker.cached ("mesh-a", rid_bytes, 1));
    tracker.on_ended_admission_removed ("mesh-a", rid_bytes, 1);
    EXPECT_TRUE (tracker.cached ("mesh-a", rid_bytes, 1));

    // Enter graceful release again, then advance confirmed Store time to ExpiresAt -> discards.
    tracker.on_owner_lease_read ("owner-g", next_read (), owner_lease_missing_t{at_sec (30)});
    ASSERT_TRUE (tracker.cached ("mesh-a", rid_bytes, 1));
    confirmed_sec.store (50, std::memory_order_release);
    EXPECT_FALSE (tracker.cached ("mesh-a", rid_bytes, 1));

    // Missing with store_now >= expires_at discards immediately.
    confirmed_sec.store (10, std::memory_order_release);
    tracker.on_owner_lease_read ("owner-g", next_read (),
                                 owner_lease_found_t{{"owner-g", 1}, at_sec (50), at_sec (10)});
    ASSERT_TRUE (tracker.cached ("mesh-a", rid_bytes, 1));
    tracker.on_owner_lease_read ("owner-g", next_read (), owner_lease_missing_t{at_sec (50)});
    EXPECT_FALSE (tracker.cached ("mesh-a", rid_bytes, 1));

    // Missing with a different owner token (Found) discards immediately even with retained route.
    tracker.on_owner_lease_read ("owner-g", next_read (),
                                 owner_lease_found_t{{"owner-g", 1}, at_sec (50), at_sec (10)});
    ASSERT_TRUE (tracker.cached ("mesh-a", rid_bytes, 1));
    tracker.on_owner_lease_read ("owner-g", next_read (),
                                 owner_lease_found_t{{"owner-g", 2}, at_sec (80), at_sec (20)});
    EXPECT_FALSE (tracker.cached ("mesh-a", rid_bytes, 1));

    // Missing without a retained route discards immediately.
    tracker.on_owner_lease_read ("owner-g", next_read (),
                                 owner_lease_found_t{{"owner-g", 1}, at_sec (50), at_sec (10)});
    ASSERT_TRUE (tracker.cached ("mesh-a", rid_bytes, 1));
    route_retained.store (false, std::memory_order_release);
    tracker.on_owner_lease_read ("owner-g", next_read (), owner_lease_missing_t{at_sec (20)});
    EXPECT_FALSE (tracker.cached ("mesh-a", rid_bytes, 1));
}

TEST (PeerOwnerTracker, GracefulLeaseReleaseDoesNotStoreAfterConcurrentEndedAdmissionRemoval)
{
    in_memory_location_repository_t store;
    peer_owner_tracker_t tracker (store,
                                  [] (std::chrono::system_clock::time_point) { return false; });

    std::atomic<int> calls{0};
    tracker.bind_route_retention (
      "mesh-a", [&] (const std::vector<std::uint8_t> &rid, std::uint64_t gen) {
          if (calls.fetch_add (1, std::memory_order_acq_rel) == 0) {
              // Deterministic interleaving: ended admission removal arrives between the
              // unlocked route-retention check and storing graceful_release under entry->mutex.
              tracker.on_ended_admission_removed ("mesh-a", rid, gen);
          }
          return true;
      });

    const auto desc = make_descriptor ("mesh-a", "peer-race", 1, "owner-race", 1);
    const auto rid_bytes = desc.rid.to_bytes ();
    const auto next_read = [&] { return owner_lease_read_order_t::begin (tracker.store_epoch ()); };
    const auto always_connected = [] (const zlink::routing_id_t &, std::uint64_t) { return true; };

    tracker.observe_descriptors ("mesh-a", next_read (), {desc}, always_connected);
    tracker.on_owner_lease_read ("owner-race", next_read (),
                                 owner_lease_found_t{{"owner-race", 1}, at_sec (50), at_sec (10)});
    ASSERT_TRUE (tracker.cached ("mesh-a", rid_bytes, 1));

    tracker.on_owner_lease_read ("owner-race", next_read (), owner_lease_missing_t{at_sec (20)});
    EXPECT_EQ (calls.load (std::memory_order_acquire), 1);
    // Even if route_retention still returns true (e.g., same RID+generation re-admitted),
    // the stale graceful-release value must NOT have been stored.
    EXPECT_FALSE (tracker.cached ("mesh-a", rid_bytes, 1));
}

TEST (PeerOwnerTracker, RouteCacheTable_CommitDoesNotMoveSoftExpiryBackwardAndClearsAttempt)
{
    location_options_t options;
    options.route_cache_max_age = 100ms;
    options.owner_lease_renew_interval = 500ms;
    const auto t0 = std::chrono::steady_clock::now ();
    const auto t2 = t0 + 50ms;

    route_cache_table_t<std::string> table;
    ASSERT_TRUE (
      table.commit ("k", "1", t2, options.route_cache_max_age, at_sec (60), "v1", 0, 0, 1));
    EXPECT_EQ (table.at_for_test ("k").meta.soft_expires_at, t2 + 100ms);

    // Expire and start a revalidation attempt.
    const auto lookup = table.lookup ("k", t2 + 120ms, options, 0, at_sec (10));
    ASSERT_EQ (lookup.action, route_cache_action_t::revalidate);
    ASSERT_TRUE (lookup.handle);
    EXPECT_EQ (table.in_flight_attempt_count (), 1U);
    EXPECT_NE (table.at_for_test ("k").meta.active_attempt_id, 0U);

    // A late-finishing read whose read_started_at (t0) is older than the cached entry's
    // soft_expires_at (t2 + 100ms) must not move soft_expires_at backward, AND must still
    // clear active_attempt_id and _in_flight_attempts so subsequent expiry revalidates.
    EXPECT_TRUE (table.commit ("k", "1", t0, options.route_cache_max_age, at_sec (60), "v1", 0, 0,
                               2, lookup.handle));
    EXPECT_EQ (table.at_for_test ("k").meta.soft_expires_at, t2 + 100ms);
    EXPECT_EQ (table.at_for_test ("k").meta.active_attempt_id, 0U);
    EXPECT_EQ (table.in_flight_attempt_count (), 0U);

    const auto after_expiry = table.lookup ("k", t2 + 120ms, options, 0, at_sec (10));
    EXPECT_EQ (after_expiry.action, route_cache_action_t::revalidate);
    EXPECT_TRUE (after_expiry.handle);
}

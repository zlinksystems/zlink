/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/spot_authority_fixture.hpp"
#include <zlink/json.hpp>
#include "../support/runtime_failure_fixture.hpp"
#include "../support/host_readiness.hpp"
#include "../support/location_reclaim_clock.hpp"
#include "../support/auto_connect_cache_test_access.hpp"

#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/location_auto_connect_host_service.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/client_server/client_server_location_runtime.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "../support/owner_lease_time_store.hpp"

#include <gtest/gtest.h>
#include <zlink/framework.hpp>

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "../support/store_location_resolver_repository_fixture.hpp"
#include "../support/store_location_resolver_user_spot_fixture.hpp"
#include "../support/auto_connect_cache_test_access.hpp"

namespace zlink::framework::test
{
void close_test_completion_owner ();
}

namespace
{
using namespace zlink::framework::test::store_location_resolvers;

using zlink::framework::actor_location_t;
using zlink::framework::location_kind_t;
using zlink::framework::location_object_entry_t;
using zlink::framework::location_object_filter_t;
using zlink::framework::location_options_t;
using zlink::framework::location_owner_token_t;
using zlink::framework::location_page_request_t;
using zlink::framework::location_page_t;
using zlink::framework::location_role_t;
using zlink::framework::location_runtime_query_t;
using zlink::framework::location_runtime_status_t;
using zlink::framework::location_service_summary_filter_t;
using zlink::framework::location_service_summary_t;
using zlink::framework::location_topology_entry_t;
using zlink::framework::location_topology_filter_t;
using zlink::framework::location_topology_state_t;
using zlink::framework::location_write_intent_t;
using zlink::framework::location_write_status_t;
using zlink::framework::route_kind_t;
using zlink::framework::route_location_key_t;
using zlink::framework::spot_location_t;
using zlink::framework::runtime::in_memory_location_repository_t;
using zlink::framework::runtime::in_memory_location_store_t;
using zlink::framework::runtime::location_auto_connect_host_service_t;
using zlink::framework::runtime::location_runtime_t;
using zlink::framework::runtime::store_location_resolvers_t;
using zlink::framework::runtime::store_location_runtime_query_t;

class counting_location_store_t final : public zlink::framework::location_store_t
{
  public:
    explicit counting_location_store_t (zlink::framework::location_store_t &inner) : _inner (inner)
    {
    }

    zlink::framework::task_t<zlink::framework::store_read_result_t>
    read (zlink::framework::store_key_t key) override
    {
        {
            std::lock_guard lock (_mutex);
            ++_read_counts[key.value];
        }
        co_return co_await _inner.read (std::move (key));
    }

    zlink::framework::task_t<zlink::framework::store_write_result_t>
    write (zlink::framework::store_write_request_t request) override
    {
        co_return co_await _inner.write (std::move (request));
    }

    zlink::framework::task_t<zlink::framework::store_scan_result_t>
    scan (zlink::framework::store_scan_request_t request) override
    {
        co_return co_await _inner.scan (std::move (request));
    }

    void clear_read_counts ()
    {
        std::lock_guard lock (_mutex);
        _read_counts.clear ();
    }

    std::size_t read_count (std::string_view key_prefix) const
    {
        std::lock_guard lock (_mutex);
        std::size_t count = 0;
        for (const auto &[key, value] : _read_counts)
            if (key.starts_with (key_prefix))
                count += value;
        return count;
    }

    std::size_t exact_read_count (std::string_view key) const
    {
        std::lock_guard lock (_mutex);
        const auto found = _read_counts.find (std::string (key));
        return found == _read_counts.end () ? 0 : found->second;
    }

  private:
    zlink::framework::location_store_t &_inner;
    mutable std::mutex _mutex;
    std::map<std::string, std::size_t> _read_counts;
};

struct options_fixture_t
{
    zlink::framework::service_collection_t services;
    zlink::framework::handler_registry_t handlers;
    zlink::framework::serializer_registry_t serializers;
    zlink::framework::zlink_builder_t zlink;
    options_fixture_t ()
    {
        zlink::framework::detail::bind_zlink_monitoring (
          zlink, zlink::framework::test::runtime_failure_monitoring ());
    }
    zlink::framework::zlink_framework_options_t make_options ()
    {
        return zlink::framework::zlink_framework_options_t (services, handlers, serializers, zlink);
    }
};
} // namespace

namespace
{
TEST (ZLinkFrameworkStoreLocationResolvers, EncodesCanonicalAuthorityKeys)
{
    EXPECT_EQ ("zla1:a:9:tenant%3A42",
               zlink::framework::runtime::actor_authority_key ("tenant:42").value);
    EXPECT_EQ ("zla1:s:5:a%2Fb%20%25",
               zlink::framework::runtime::spot_authority_key ("a/b %").value);
    EXPECT_EQ ("zla1:s:4:~._-", zlink::framework::runtime::spot_authority_key ("~._-").value);
}

TEST (ZLinkFrameworkStoreLocationResolvers, ResolvesSpotAddressFromStore)
{
    test_location_repository_t store;
    (void) claim_test_owner (store, "owner-a");
    const auto owner = live_owner_token (store, "owner-a");
    store.set_authority (
      "zla1:s:6:spot-a",
      zlink::framework::authority_snapshot_t{
        .store_version = "1",
        .payload = user_spot_authority_payload ("spot-a", 1),
        .object_generation = 1,
        .authority_owner_generation = 1,
        .owner = owner,
        .allocation = {.state = zlink::framework::placement_allocation_state_t::active,
                       .object_kind = zlink::framework::placement_object_kind_t::user_spot,
                       .stable_type = "play",
                       .target = {.mesh_name = "mesh-a",
                                  .node_rid = zlink::framework::node_rid_t::from_string ("node-a"),
                                  .node_lifecycle_generation = 1,
                                  .owner = owner}}});
    store_location_resolvers_t resolvers (store);

    const auto address = resolvers.resolve_spot_address ("mesh-a", "spot-a").result ().value ();

    ASSERT_TRUE (address.has_value ());
    EXPECT_EQ ("mesh-a", address->mesh_name);
    EXPECT_EQ ("node-a", address->node_rid.to_string ());
    EXPECT_EQ ("spot-a", address->spot_id);
}

TEST (ZLinkFrameworkStoreLocationResolvers, CorruptActiveSpotAuthorityIsDataLost)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    for (const auto kind :
         {placement_object_kind_t::user_spot, placement_object_kind_t::instance_spot}) {
        SCOPED_TRACE (static_cast<int> (kind));
        test_location_repository_t store;
        const auto owner = claim_test_owner (store, "owner-spot");
        const auto node = node_rid_t::from_string ("node-spot");
        const auto generation = static_cast<std::uint64_t> (owner.lease_generation);
        auto payload = kind == placement_object_kind_t::user_spot
                         ? encode_user_spot_authority_payload ({user_spot_authority_state_t::ready,
                                                                "room", "spot-a", owner.owner_id,
                                                                generation, "mesh-a", node, 1})
                         : encode_instance_spot_authority_payload (
                             {instance_spot_authority_state_t::ready, "room", "spot-a",
                              owner.owner_id, generation, "mesh-a", node, 1});
        const auto key = spot_authority_key ("spot-a");
        authority_snapshot_t snapshot{.store_version = "1",
                                      .payload = std::move (payload),
                                      .object_generation = 1,
                                      .authority_owner_generation = 1,
                                      .owner = owner,
                                      .allocation = {.state = placement_allocation_state_t::active,
                                                     .object_kind = kind,
                                                     .stable_type = "room",
                                                     .target = {"mesh-a", node, 1, owner}}};
        store.set_authority (key.value, snapshot);
        store_location_resolvers_t resolver (store);
        ASSERT_TRUE (resolver.resolve_spot_address ({}, "spot-a").result ().value ());
        snapshot.payload.back () ^= std::byte{1};
        store.set_authority (key.value, snapshot);
        resolver.invalidate_spot_address ("spot-a");
        const auto projected = resolver.resolve_spot_address ({}, "spot-a").result ();
        EXPECT_FALSE (projected) << "corrupt payload resolved to an ordinary successful result";
        if (!projected)
            EXPECT_EQ (framework_error_kind_t::data_lost, projected.error_kind ());
        const auto observed = store.read_authority (key).result ().value ();
        const auto &unchanged = std::get<authority_snapshot_t> (observed);
        EXPECT_EQ (snapshot.payload, unchanged.payload);
        EXPECT_EQ (snapshot.store_version, unchanged.store_version);
    }
}

TEST (ZLinkFrameworkStoreLocationResolvers,
      DirectSendAndRequestResolveCanonicalInstanceSpotAuthority)
{
    test_location_repository_t store;
    (void) claim_test_owner (store, "owner-instance");
    const auto owner = live_owner_token (store, "owner-instance");
    store.set_authority (
      "zla1:s:13:instance-spot",
      zlink::framework::authority_snapshot_t{
        .store_version = "1",
        .payload = zlink::framework::runtime::encode_instance_spot_authority_payload (
          {.state = zlink::framework::runtime::instance_spot_authority_state_t::ready,
           .stable_type = "cart",
           .spot_id = "instance-spot",
           .owner_id = owner.owner_id,
           .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
           .mesh_name = "mesh-instance",
           .node_rid = zlink::framework::node_rid_t::from_string ("node-instance"),
           .node_generation = 7}),
        .object_generation = 11,
        .authority_owner_generation = 1,
        .owner = owner,
        .allocation = {
          .state = zlink::framework::placement_allocation_state_t::active,
          .object_kind = zlink::framework::placement_object_kind_t::instance_spot,
          .stable_type = "cart",
          .target = {.mesh_name = "mesh-instance",
                     .node_rid = zlink::framework::node_rid_t::from_string ("node-instance"),
                     .node_lifecycle_generation = 7,
                     .owner = owner}}});

    const auto resolvers_owner = std::make_shared<store_location_resolvers_t> (store);
    auto &resolvers = *resolvers_owner;
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_spot_address_resolver (resolvers_owner);

    std::atomic_int sends{0};
    std::atomic_int requests{0};
    zlink::framework::runtime::messaging::envelope_codec_t envelope_codec;
    zlink::framework::serializer_registry_t serializers;
    runtime.bind_spot_mesh_transport (
      "mesh-instance",
      [&] (const zlink::routing_id_t &node_rid, const std::string &spot_id, auto version,
           zlink::framework::runtime::messaging::message_parts_t)
        -> zlink::framework::task_t<zlink::framework::result_t<void>> {
          if (node_rid.to_string () == "node-instance" && spot_id == "instance-spot"
              && version.object_generation == 11)
              ++sends;
          co_return zlink::framework::result_t<void>::success ();
      },
      [&] (const zlink::routing_id_t &node_rid, const std::string &spot_id, auto version,
           zlink::framework::runtime::messaging::message_parts_t parts, std::chrono::milliseconds)
        -> zlink::framework::request_task_t<
          zlink::framework::result_t<zlink::framework::runtime::messaging::message_parts_t>> {
          if (node_rid.to_string () == "node-instance" && spot_id == "instance-spot"
              && version.object_generation == 11)
              ++requests;
          auto header = envelope_codec.decode_header (parts).value ();
          header.kind = zlink::framework::runtime::messaging::message_kind_t::response;
          lease_target_reply_t reply{"node-instance"};
          co_await zlink::framework::detail::request_admitted_t{};
          co_return zlink::framework::
            result_t<zlink::framework::runtime::messaging::message_parts_t>::success (
              envelope_codec.encode_parts (header, reply, serializers));
      });

    auto client = builder.route_client (serializers);
    const auto sent =
      client.send_to_spot ("instance-spot", user_spot_delivery_probe_t{41}).async ().result ();
    const auto reply = client.request_to_spot ("instance-spot", lease_target_request_t{42})
                         .timeout (std::chrono::milliseconds (100))
                         .async<lease_target_reply_t> ()
                         .result ();

    EXPECT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "no error detail");
    EXPECT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "no error detail");
    if (reply)
        EXPECT_EQ ("node-instance", reply.value ().node_rid);
    EXPECT_EQ (1, sends.load ());
    EXPECT_EQ (1, requests.load ());
    std::vector<std::pair<std::size_t, std::size_t>> lookup_counts;
    for (bool instance_intent : {false, true}) {
        location_options_t options;
        options.route_cache_max_age = std::chrono::seconds (1);
        store_location_resolvers_t measured (store, options);
        store.authority_read_count = 0;
        store.owner_read_count = 0;
        const auto ready =
          measured.resolve_spot_address ({}, "instance-spot", instance_intent).result ().value ();
        ASSERT_TRUE (ready);
        EXPECT_EQ (1u, ready->authority_owner_generation);
        lookup_counts.emplace_back (store.authority_read_count.load (),
                                    store.owner_read_count.load ());
        ASSERT_TRUE (
          measured.resolve_spot_address ({}, "instance-spot", instance_intent).result ().value ());
        EXPECT_EQ (lookup_counts.back ().first, store.authority_read_count);
        EXPECT_EQ (lookup_counts.back ().second, store.owner_read_count);
    }
    EXPECT_EQ (1u, lookup_counts.front ().first);
    EXPECT_EQ (lookup_counts.front (), lookup_counts.back ());
}

TEST (ZLinkFrameworkStoreLocationResolvers,
      InstanceIntentResolvesReservedCreationWithoutDecodingPayload)
{
    namespace fw = zlink::framework;
    namespace runtime = fw::runtime;
    test_location_repository_t store;
    (void) claim_test_owner (store, "owner-creating-instance");
    const auto owner = live_owner_token (store, "owner-creating-instance");
    const std::string marker = "zlink:instance-spot:creating:v1";
    std::vector<std::byte> payload;
    for (const auto ch : marker)
        payload.push_back (static_cast<std::byte> (ch));
    store.set_authority (
      "zla1:s:17:instance-creating",
      fw::authority_snapshot_t{
        .store_version = "creating-1",
        .payload = std::move (payload),
        .object_generation = 9,
        .authority_owner_generation = 3,
        .owner = owner,
        .allocation = {.state = fw::placement_allocation_state_t::reserved,
                       .object_kind = fw::placement_object_kind_t::instance_spot,
                       .stable_type = "cart",
                       .target = {.mesh_name = "mesh-instance",
                                  .node_rid = fw::node_rid_t::from_string ("node-instance"),
                                  .node_lifecycle_generation = 7,
                                  .owner = owner}},
        .pending_creation = fw::pending_object_creation_t{.reservation_id = "reservation-1"}});

    location_options_t options;
    // A lease inside the Ready route fencing margin still protects its reservation.
    options.owner_lease_fencing_margin = std::chrono::seconds (30);
    store_location_resolvers_t resolvers (store, options);
    const auto resolve = [&] {
        return resolvers.resolve_spot_address ({}, "instance-creating", true).result ().value ();
    };
    EXPECT_FALSE (resolve ());
    fw::mesh_node_descriptor_t descriptor{.mesh_name = "mesh-instance",
                                          .rid = zlink::routing_id_t::from ("node-instance"),
                                          .lifecycle_generation = 8,
                                          .descriptor_revision = 1,
                                          .endpoint = "tcp://127.0.0.1:7101",
                                          .application_version = 1,
                                          .object_role = fw::object_role_t::server,
                                          .state = fw::framework_runtime_state_t::serving,
                                          .security_identity = "node-instance",
                                          .owner_id = owner.owner_id,
                                          .lease_generation = owner.lease_generation};
    const auto publish = [&] {
        return store.update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
          .result ()
          .value ()
          .status;
    };
    ASSERT_EQ (fw::location_write_status_t::stored, publish ());
    EXPECT_FALSE (resolve ());
    ASSERT_EQ (
      fw::location_write_status_t::stored,
      store.remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, owner).result ().value ());
    descriptor.lifecycle_generation = 7;
    ASSERT_EQ (fw::location_write_status_t::stored, publish ());
    const auto address = resolve ();

    ASSERT_TRUE (address);
    EXPECT_EQ (runtime::user_spot_authority_state_t::creating, address->authority_state);
    EXPECT_EQ ("mesh-instance", address->mesh_name);
    EXPECT_EQ ("node-instance", address->node_rid.to_string ());
    EXPECT_EQ ("cart", address->stable_type);
    EXPECT_EQ ("creating-1", address->store_version);

    // Location runtime §5.1: admission closes after the authority read, at the lease read that
    // follows it. The route lookup must not finish from the descriptors it reads next.
    bool admission_open = true;
    auto access = std::make_shared<fw::location_repository_t::access_t> ();
    access->admit = [&admission_open] { return admission_open; };
    store.configure_access (std::move (access));
    store.before_owner_read = [&admission_open] { admission_open = false; };
    const auto closed = resolvers.resolve_spot_address ({}, "instance-creating", true).result ();
    store.configure_access ({});
    EXPECT_FALSE (admission_open);
    ASSERT_FALSE (closed);
    EXPECT_EQ (fw::framework_error_kind_t::shutting_down, closed.error_kind ());

    ASSERT_TRUE (std::holds_alternative<fw::owner_lease_released_t> (
      store.release_owner_lease (owner).result ().value ()));
    const auto next_owner = claim_test_owner (store, owner.owner_id);
    ASSERT_NE (owner.lease_generation, next_owner.lease_generation);
    EXPECT_FALSE (resolve ());
}

TEST (ZLinkFrameworkStoreLocationResolvers, ReadyCacheMissReadsOwnerLeaseOnce)
{
    test_location_repository_t store;
    (void) claim_test_owner (store, "owner-a");
    const auto owner = live_owner_token (store, "owner-a");
    store.set_authority (
      "zla1:s:9:spot-once",
      zlink::framework::authority_snapshot_t{
        .store_version = "1",
        .payload = user_spot_authority_payload ("spot-once", 1),
        .object_generation = 1,
        .authority_owner_generation = 1,
        .owner = owner,
        .allocation = {.state = zlink::framework::placement_allocation_state_t::active,
                       .object_kind = zlink::framework::placement_object_kind_t::user_spot,
                       .stable_type = "play",
                       .target = {.mesh_name = "mesh-a",
                                  .node_rid = zlink::framework::node_rid_t::from_string ("node-a"),
                                  .node_lifecycle_generation = 1,
                                  .owner = owner}}});
    store.set_authority (
      "zla1:a:10:actor-once",
      zlink::framework::authority_snapshot_t{
        .store_version = "1",
        .payload = zlink::framework::runtime::encode_actor_authority_payload (
          zlink::framework::detail::actor_ref_access_t::make (
            zlink::framework::node_rid_t::from_string ("node-a"), "player", "actor-once", 1, {}),
          "spot-once", 1),
        .object_generation = 1,
        .authority_owner_generation = 1,
        .owner = owner,
        .allocation = {.state = zlink::framework::placement_allocation_state_t::active,
                       .object_kind = zlink::framework::placement_object_kind_t::actor,
                       .stable_type = "player",
                       .target = {.mesh_name = "mesh-a",
                                  .node_rid = zlink::framework::node_rid_t::from_string ("node-a"),
                                  .node_lifecycle_generation = 1,
                                  .owner = owner}}});

    location_options_t options;
    options.route_cache_max_age = std::chrono::seconds (1);
    store_location_resolvers_t resolvers (
      store, options, std::make_shared<zlink::framework::runtime::actor_location_observer_t> ());

    store.owner_read_count = 0;
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-once").result ().value ());
    const auto cached_by = std::chrono::steady_clock::now ();
    EXPECT_EQ (1u, store.owner_read_count.load ());
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-once").result ().value ());
    EXPECT_EQ (1u, store.owner_read_count.load ());
    EXPECT_LE (zlink::framework::runtime::auto_connect_cache_test_access_t::expire_spot_route (
                 resolvers, "spot-once"),
               cached_by + options.route_cache_max_age);
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-once").result ().value ());
    EXPECT_EQ (2u, store.owner_read_count.load ());

    auto no_cache_options = options;
    no_cache_options.route_cache_max_age = std::chrono::milliseconds::zero ();
    store_location_resolvers_t uncached (
      store, no_cache_options,
      std::make_shared<zlink::framework::runtime::actor_location_observer_t> ());
    store.owner_read_count = 0;
    ASSERT_TRUE (uncached.resolve_spot_address ({}, "spot-once").result ().value ());
    ASSERT_TRUE (uncached.resolve_spot_address ({}, "spot-once").result ().value ());
    EXPECT_EQ (2u, store.owner_read_count.load ());

    store.owner_read_count = 0;
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-once").result ().value ());
    EXPECT_EQ (1u, store.owner_read_count.load ());
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-once").result ().value ());
    EXPECT_EQ (1u, store.owner_read_count.load ());
}

TEST (ZLinkFrameworkStoreLocationResolvers, ReadyRouteCacheDoesNotOutliveOwnerAdmission)
{
    location_options_t options;
    options.route_cache_max_age = std::chrono::seconds (5);
    test_location_repository_t store;
    namespace rt = zlink::framework::runtime;
    using access = rt::auto_connect_cache_test_access_t;
    const auto expires_at = std::chrono::system_clock::time_point{std::chrono::seconds (100)};
    auto confirmed = expires_at - std::chrono::milliseconds (1);
    rt::live_location_reader_t reader (store, options);
    reader.configure_confirmed_store_time ([&] { return std::optional{confirmed}; });
    store_location_resolvers_t resolvers (reader, options);

    zlink::framework::runtime::spot_address_t address{
      "mesh-a", zlink::routing_id_t::from ("node-a"), "spot-deadline", 1};
    address.store_version = "1";
    address.object_generation = 1;
    address.authority_owner_generation = 1;
    address.owner = {"owner-a", 1};
    ASSERT_TRUE (access::cache_spot (resolvers, "spot-deadline", std::move (address), expires_at));
    ASSERT_TRUE (access::has_live_spot (resolvers, "spot-deadline"));
    confirmed = expires_at;
    EXPECT_FALSE (access::has_live_spot (resolvers, "spot-deadline"));
    EXPECT_EQ (std::get<0> (access::recovery_snapshot (resolvers)), 0U);
}

TEST (ZLinkFrameworkStoreLocationResolvers, ReadySpotMissCountsRawProviderReadsByKey)
{
    using namespace std::chrono_literals;
    namespace fw = zlink::framework;
    fw::runtime::in_memory_location_store_t provider;
    counting_location_store_t counted_provider (provider);
    fw::runtime::provider_location_repository_t repository (counted_provider);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto claim = repository.claim_owner_lease ("owner-raw", 30s).result ().value ();
    const auto *claimed = std::get_if<fw::owner_lease_claimed_t> (&claim);
    ASSERT_NE (claimed, nullptr);

    fw::mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "mesh-raw";
    descriptor.rid = zlink::routing_id_t::from (std::string{"node-raw"});
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = claimed->token.owner_id;
    descriptor.lease_generation = claimed->token.lease_generation;
    descriptor.object_role = fw::object_role_t::server;
    descriptor.state = fw::framework_runtime_state_t::serving;
    descriptor.object_capabilities.push_back ({fw::placement_object_kind_t::user_spot, "room",
                                               fw::maintenance_policy_kind_t::snapshot, true, 10});
    descriptor.object_capabilities.push_back ({fw::placement_object_kind_t::actor, "player",
                                               fw::maintenance_policy_kind_t::snapshot, true, 10});
    descriptor.capacity.actors.limit = 10;
    descriptor.capacity.spots.limit = 10;
    descriptor.capacity.spot_types.push_back (
      {fw::placement_object_kind_t::user_spot, "room", {0, 0, 10}});
    ASSERT_EQ (repository.update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               fw::location_write_status_t::stored);

    fw::object_reserve_request_t request;
    request.key = {fw::placement_object_kind_t::user_spot, "spot-raw"};
    request.intent.stable_type = "room";
    request.target = {"mesh-raw", fw::node_rid_t::from_string ("node-raw"), 1, claimed->token};
    request.creating_payload = zlink::framework::test::spot_authority_fixture (request, true);
    request.capacity_bundle.spot_slots = 1;
    request.capacity_bundle.spot_type =
      fw::spot_type_capacity_delta_t{fw::placement_object_kind_t::user_spot, "room", 1};
    const auto reserved = repository.reserve (request).result ().value ();
    const auto *reservation = std::get_if<fw::object_reserved_t> (&reserved);
    ASSERT_NE (reservation, nullptr);
    ASSERT_TRUE (std::holds_alternative<fw::object_committed_t> (
      repository
        .commit ({request.key, reservation->fence,
                  zlink::framework::test::spot_authority_fixture (request, false)})
        .result ()
        .value ()));

    location_options_t options;
    options.route_cache_max_age = 1s;
    store_location_resolvers_t resolvers (repository, options);
    counted_provider.clear_read_counts ();
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-raw").result ().value ());

    const std::string authority_key{"authority\0spot\0spot-raw", 23};
    const std::string owner_key{"owner-lease\0owner-raw", 21};
    EXPECT_EQ (1u, counted_provider.exact_read_count (authority_key));
    EXPECT_EQ (1u, counted_provider.exact_read_count (owner_key));
    EXPECT_EQ (0u, counted_provider.read_count ("zlink:v11:aggregate:"));

    auto unrelated_descriptor = descriptor;
    unrelated_descriptor.mesh_name = "noise-mesh";
    unrelated_descriptor.rid = zlink::routing_id_t::from (std::string{"noise-node"});
    ASSERT_EQ (
      repository.update_mesh_node (unrelated_descriptor, fw::location_write_intent_t::new_claim)
        .result ()
        .value ()
        .status,
      fw::location_write_status_t::stored);
    auto unrelated_request = request;
    unrelated_request.key.global_id = "spot-noise";
    unrelated_request.creating_payload =
      zlink::framework::test::spot_authority_fixture (unrelated_request, true);
    const auto unrelated_reserved = repository.reserve (unrelated_request).result ().value ();
    const auto *unrelated_reservation = std::get_if<fw::object_reserved_t> (&unrelated_reserved);
    ASSERT_NE (unrelated_reservation, nullptr);
    ASSERT_TRUE (std::holds_alternative<fw::object_committed_t> (
      repository
        .commit ({unrelated_request.key, unrelated_reservation->fence,
                  zlink::framework::test::spot_authority_fixture (unrelated_request, false)})
        .result ()
        .value ()));

    fw::object_reserve_request_t actor_request;
    actor_request.key = {fw::placement_object_kind_t::actor, "actor-raw"};
    actor_request.intent.stable_type = "player";
    actor_request.target = request.target;
    actor_request.creating_payload = {std::byte{0}};
    actor_request.capacity_bundle.actor_slots = 1;
    const auto actor_reserved = repository.reserve (actor_request).result ().value ();
    const auto *actor_reservation = std::get_if<fw::object_reserved_t> (&actor_reserved);
    ASSERT_NE (actor_reservation, nullptr);
    const auto actor_ref = fw::detail::actor_ref_access_t::make (
      fw::node_rid_t::from_string ("node-raw"), "player", "actor-raw",
      actor_reservation->fence.object_generation, {});
    ASSERT_TRUE (std::holds_alternative<fw::object_committed_t> (
      repository
        .commit ({actor_request.key, actor_reservation->fence,
                  fw::runtime::encode_actor_authority_payload (
                    actor_ref, "spot-raw", reservation->fence.object_generation)})
        .result ()
        .value ()));

    counted_provider.clear_read_counts ();
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-noise").result ().value ());
    const std::string unrelated_authority_key{"authority\0spot\0spot-noise", 25};
    EXPECT_EQ (1u, counted_provider.exact_read_count (unrelated_authority_key));
    EXPECT_EQ (1u, counted_provider.exact_read_count (owner_key));
    EXPECT_EQ (0u, counted_provider.read_count ("zlink:v11:aggregate:"));

    counted_provider.clear_read_counts ();
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-raw").result ().value ());
    const std::string actor_authority_key{"authority\0actor\0actor-raw", 25};
    EXPECT_EQ (1u, counted_provider.exact_read_count (actor_authority_key));
    EXPECT_EQ (1u, counted_provider.exact_read_count (owner_key));
    EXPECT_EQ (0u, counted_provider.read_count ("zlink:v11:aggregate:"));
}

TEST (ZLinkFrameworkStoreLocationResolvers, DirectReadyRouteUsesPositiveCacheOnly)
{
    test_location_repository_t store;
    (void) claim_test_owner (store, "owner-cache");
    const auto owner = live_owner_token (store, "owner-cache");
    auto authority = zlink::framework::authority_snapshot_t{
      .store_version = "10",
      .payload = user_spot_authority_payload ("spot-cache", 1),
      .object_generation = 1,
      .authority_owner_generation = 1,
      .owner = owner,
      .allocation = zlink::framework::placement_allocation_t{
        .state = zlink::framework::placement_allocation_state_t::active,
        .object_kind = zlink::framework::placement_object_kind_t::user_spot,
        .stable_type = "play",
        .target = zlink::framework::object_creation_target_t{
          .mesh_name = "mesh-cache",
          .node_rid = zlink::framework::node_rid_t::from_string ("node-cache"),
          .node_lifecycle_generation = 1,
          .owner = owner}}};
    store.set_authority ("zla1:s:10:spot-cache", authority);
    location_options_t options;
    options.route_cache_max_age = std::chrono::seconds (1);
    store_location_resolvers_t resolvers (store, options);

    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-cache").result ().value ());
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-cache").result ().value ());
    EXPECT_EQ (0u, store.resolve_spot_count.load ());

    authority.store_version = "11";
    authority.authority_owner_generation = 2;
    store.set_authority ("zla1:s:10:spot-cache", authority);
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-cache").result ().value ());
    EXPECT_EQ (0u, store.resolve_spot_count.load ());

    resolvers.invalidate_all_routes_after_store_recovery ();
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-cache").result ().value ());
    EXPECT_EQ (0u, store.resolve_spot_count.load ());

    EXPECT_FALSE (resolvers.resolve_spot_address ({}, "missing").result ().value ());
    EXPECT_FALSE (resolvers.resolve_spot_address ({}, "missing").result ().value ());
    EXPECT_EQ (0u, store.resolve_spot_count.load ());
}

TEST (ZLinkFrameworkStoreLocationResolvers, InvalidatedInFlightReadyReadCannotRepopulateCache)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    for (const auto kind :
         {placement_object_kind_t::user_spot, placement_object_kind_t::instance_spot,
          placement_object_kind_t::actor}) {
        SCOPED_TRACE (static_cast<int> (kind));
        struct scenario_t
        {
            bool recovery;
            int cache_seconds;
            int unrelated_invalidations;
        };
        for (const auto [recovery, cache_seconds, unrelated_invalidations] :
             {scenario_t{false, 1, 0}, scenario_t{true, 1, 0}, scenario_t{true, 0, 0},
              scenario_t{false, 1, 16383}, scenario_t{false, 1, 16384}}) {
            SCOPED_TRACE (recovery);
            SCOPED_TRACE (cache_seconds);
            SCOPED_TRACE (unrelated_invalidations);
            test_location_repository_t store;
            const auto owner = claim_test_owner (store, "owner-cache");
            const auto node = node_rid_t::from_string ("node-cache");
            const bool actor = kind == placement_object_kind_t::actor;
            const std::string id = actor ? "actor-cache" : "spot-cache";
            const auto key = actor ? actor_authority_key (id) : spot_authority_key (id);
            authority_snapshot_t authority{
              .store_version = "10",
              .object_generation = 1,
              .authority_owner_generation = 1,
              .owner = owner,
              .allocation = {.state = placement_allocation_state_t::active,
                             .object_kind = kind,
                             .stable_type = actor ? "player" : "play",
                             .target = {"mesh-cache", node, 1, owner}}};
            if (actor)
                authority.payload = encode_actor_authority_payload (
                  zlink::framework::detail::actor_ref_access_t::make (node, "player", id, 1, {}),
                  "spot-cache", 1);
            else if (kind == placement_object_kind_t::instance_spot)
                authority.payload = encode_instance_spot_authority_payload (
                  {instance_spot_authority_state_t::ready, "play", id, owner.owner_id,
                   static_cast<std::uint64_t> (owner.lease_generation), "mesh-cache", node, 1});
            else
                authority.payload = user_spot_authority_payload (id, 1);
            store.set_authority (key.value, authority);
            location_options_t options;
            options.route_cache_max_age = std::chrono::seconds (cache_seconds);
            store_location_resolvers_t resolvers (store, options,
                                                  std::make_shared<actor_location_observer_t> ());
            auto resolve = [&] {
                return actor ? resolvers.resolve_actor_address (id).result ()
                             : resolvers.resolve_spot_address ({}, id).result ();
            };
            store.before_owner_read = [&] {
                store.set_authority (key.value, std::nullopt);
                if (recovery)
                    resolvers.invalidate_all_routes_after_store_recovery ();
                else if (actor)
                    resolvers.invalidate_actor_address (id);
                else
                    resolvers.invalidate_spot_address (id);
                for (int i = 0; i < unrelated_invalidations; ++i) {
                    const auto other = "empty-" + std::to_string (i);
                    if (actor)
                        resolvers.invalidate_actor_address (other);
                    else
                        resolvers.invalidate_spot_address (other);
                }
            };
            const auto first = resolve ();
            if (recovery) {
                ASSERT_FALSE (first.has_value ());
                EXPECT_EQ (framework_error_kind_t::unavailable, first.error_kind ());
            } else {
                ASSERT_TRUE (first.value ());
            }
            const auto reads = store.authority_read_count.load ();
            EXPECT_FALSE (resolve ().value ());
            EXPECT_GT (store.authority_read_count.load (), reads);
        }
    }
}

TEST (ZLinkFrameworkStoreLocationResolvers, ClosingRoutePreservesOwnerFencesWithoutPositiveCache)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    for (const auto kind :
         {placement_object_kind_t::user_spot, placement_object_kind_t::instance_spot}) {
        test_location_repository_t store;
        const auto owner = claim_test_owner (store, "closing-owner");
        const std::string spot_id = "closing-route";
        const auto key = spot_authority_key (spot_id);
        authority_snapshot_t authority{
          .store_version = "closing-version",
          .object_generation = 7,
          .authority_owner_generation = 11,
          .owner = owner,
          .allocation = {.state = placement_allocation_state_t::active,
                         .object_kind = kind,
                         .stable_type = "play",
                         .target = {.mesh_name = "closing-mesh",
                                    .node_rid = node_rid_t::from_string ("closing-node"),
                                    .node_lifecycle_generation = 13,
                                    .owner = owner}}};
        if (kind == placement_object_kind_t::user_spot)
            authority.payload = encode_user_spot_authority_payload (
              {.state = user_spot_authority_state_t::closing,
               .stable_type = authority.allocation.stable_type,
               .spot_id = spot_id,
               .owner_id = owner.owner_id,
               .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
               .mesh_name = authority.allocation.target.mesh_name,
               .node_rid = authority.allocation.target.node_rid,
               .node_generation = authority.allocation.target.node_lifecycle_generation});
        else
            authority.payload = encode_instance_spot_authority_payload (
              {.state = instance_spot_authority_state_t::closing,
               .stable_type = authority.allocation.stable_type,
               .spot_id = spot_id,
               .owner_id = owner.owner_id,
               .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
               .mesh_name = authority.allocation.target.mesh_name,
               .node_rid = authority.allocation.target.node_rid,
               .node_generation = authority.allocation.target.node_lifecycle_generation});
        store.set_authority (key.value, authority);
        location_options_t options;
        options.route_cache_max_age = std::chrono::seconds (1);
        store_location_resolvers_t resolvers (store, options);
        const auto address = resolvers.resolve_spot_address ({}, spot_id).result ().value ();
        ASSERT_TRUE (address);
        EXPECT_EQ (spot_id, address->spot_id);
        EXPECT_EQ (authority.allocation.target.mesh_name, address->mesh_name);
        EXPECT_EQ (authority.allocation.target.node_rid.value (), address->node_rid.to_string ());
        EXPECT_EQ (authority.allocation.target.node_lifecycle_generation, address->node_generation);
        EXPECT_EQ (authority.store_version, address->store_version);
        EXPECT_EQ (authority.object_generation, address->spot_generation);
        EXPECT_EQ (authority.object_generation, address->object_generation);
        EXPECT_EQ (authority.authority_owner_generation, address->authority_owner_generation);
        EXPECT_EQ (owner.owner_id, address->owner.owner_id);
        EXPECT_EQ (owner.lease_generation, address->owner.lease_generation);

        authority.store_version = "closing-version-next";
        store.set_authority (key.value, authority);
        const auto refreshed = resolvers.resolve_spot_address ({}, spot_id).result ().value ();
        ASSERT_TRUE (refreshed);
        EXPECT_EQ (authority.store_version, refreshed->store_version);
        store.set_authority (key.value, std::nullopt);
        EXPECT_FALSE (resolvers.resolve_spot_address ({}, spot_id).result ().value ());
    }
}

TEST (ZLinkFrameworkStoreLocationResolvers, AddLocationStoreRegistersOpaqueProvider)
{
    options_fixture_t fixture;
    auto options = fixture.make_options ();
    auto store = std::make_shared<in_memory_location_store_t> ();

    options.add_location_store (store);
    options.apply ();

    auto provider = fixture.services.build_provider ();
    EXPECT_EQ (store.get (), &provider.get_required<zlink::framework::location_store_t> ());
}

TEST (ZLinkFrameworkStoreLocationResolvers, AppFrameworkUsesConfiguredLocationStore)
{
    auto app = zlink::framework::app_t::create ();
    auto store = std::make_shared<in_memory_location_store_t> ();

    app.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (25);
    });

    auto provider = app.advanced ().services ().build_provider ();
    EXPECT_EQ (store.get (), &provider.get_required<zlink::framework::location_store_t> ());
    EXPECT_EQ (std::chrono::milliseconds (25),
               provider.get_required<zlink::framework::runtime::location_runtime_t> ()
                 .options ()
                 .owner_lease_renew_interval);
}

TEST (ZLinkFrameworkStoreLocationResolvers, DuplicateLocationStoreRegistrationIsRejected)
{
    options_fixture_t fixture;
    auto options = fixture.make_options ();
    auto first = std::make_shared<in_memory_location_store_t> ();
    auto second = std::make_shared<in_memory_location_store_t> ();

    options.add_location_store (first);

    EXPECT_THROW (options.add_location_store (second), zlink::framework::framework_exception_t);
}

TEST (ZLinkFrameworkStoreLocationResolvers, RejectsInvalidRoutingAndRelocationLimitsBeforeApply)
{
    {
        options_fixture_t fixture;
        auto options = fixture.make_options ();
        EXPECT_EQ (std::chrono::milliseconds (3000),
                   options.configure_locations ().session_relocation_seal_timeout);
        options.configure_locations ().session_relocation_seal_timeout =
          std::chrono::milliseconds::zero ();
        EXPECT_THROW (options.apply (), zlink::framework::framework_exception_t);
    }
    {
        options_fixture_t fixture;
        auto options = fixture.make_options ();
        EXPECT_EQ (std::chrono::milliseconds (30000),
                   options.session_replacement_callback_timeout ());
        options.set_session_replacement_callback_timeout (std::chrono::milliseconds (17));
        EXPECT_EQ (std::chrono::milliseconds (17), options.session_replacement_callback_timeout ());
        EXPECT_THROW (
          options.set_session_replacement_callback_timeout (std::chrono::milliseconds::zero ()),
          zlink::framework::framework_exception_t);
    }
    {
        options_fixture_t fixture;
        auto options = fixture.make_options ();
        options.configure_locations ().route_cache_max_age = std::chrono::seconds (26);
        options.configure_locations ().message_follow_duration = std::chrono::seconds (30);
        EXPECT_THROW (options.apply (), zlink::framework::framework_exception_t);
    }
    {
        options_fixture_t fixture;
        auto options = fixture.make_options ();
        options.configure_locations ().max_active_outbound_relocations = 0;
        EXPECT_THROW (options.apply (), zlink::framework::framework_exception_t);
    }
    {
        options_fixture_t fixture;
        auto options = fixture.make_options ();
        options.configure_locations ().owner_lease_ttl = std::chrono::seconds (15);
        options.configure_locations ().owner_lease_renew_interval = std::chrono::seconds (7);
        EXPECT_THROW (options.apply (), zlink::framework::framework_exception_t);
    }
}

TEST (ZLinkFrameworkStoreLocationResolvers,
      FanoutAutomaticAndManualSubscriberSourcesFailConfiguration)
{
    options_fixture_t fixture;
    auto options = fixture.make_options ();

    options.add_fanout_channel ("events").enable_subscriber ().connect ("tcp://127.0.0.1:7001");

    try {
        options.apply ();
        FAIL () << "mixed fanout subscriber sources must fail configuration";
    }
    catch (const zlink::framework::framework_exception_t &error) {
        EXPECT_EQ (zlink::framework::framework_error_kind_t::protocol_error, error.kind ());
        EXPECT_NE (std::string::npos,
                   std::string (error.what ())
                     .find ("cannot combine automatic discovery with manual subscriber endpoints"));
    }
}

class gated_location_repository_t final : public test_location_repository_t
{
  public:
    std::function<zlink::framework::task_t<zlink::framework::authority_read_result_t> (
      zlink::framework::authority_key_t,
      zlink::framework::location_store_cancellation_t,
      std::function<zlink::framework::task_t<zlink::framework::authority_read_result_t> ()>)>
      on_read_authority;

    std::function<zlink::framework::task_t<zlink::framework::owner_lease_read_result_t> (
      std::string,
      zlink::framework::location_store_cancellation_t,
      std::function<zlink::framework::task_t<zlink::framework::owner_lease_read_result_t> ()>)>
      on_read_owner_lease;

    zlink::framework::task_t<zlink::framework::authority_read_result_t>
    read_authority_core (zlink::framework::authority_key_t key,
                         zlink::framework::location_store_cancellation_t cancellation = {}) override
    {
        if (on_read_authority) {
            auto handler = on_read_authority;
            auto base_call = [this, key, cancellation] () {
                return test_location_repository_t::read_authority_core (key, cancellation);
            };
            return handler (std::move (key), std::move (cancellation), std::move (base_call));
        }
        return test_location_repository_t::read_authority_core (std::move (key),
                                                                std::move (cancellation));
    }

    zlink::framework::task_t<zlink::framework::owner_lease_read_result_t>
    read_owner_lease (std::string owner_id,
                      zlink::framework::location_store_cancellation_t cancellation = {}) override
    {
        if (on_read_owner_lease) {
            auto handler = on_read_owner_lease;
            auto base_call = [this, owner_id, cancellation] () {
                return test_location_repository_t::read_owner_lease (owner_id, cancellation);
            };
            return handler (std::move (owner_id), std::move (cancellation), std::move (base_call));
        }
        return test_location_repository_t::read_owner_lease (std::move (owner_id),
                                                             std::move (cancellation));
    }
};

zlink::framework::task_t<zlink::framework::authority_read_result_t> gated_authority_read_coro (
  std::shared_ptr<zlink::framework::task_completion_source_t<void>> entered,
  std::shared_ptr<zlink::framework::task_completion_source_t<void>> release,
  std::function<zlink::framework::task_t<zlink::framework::authority_read_result_t> ()> base_call)
{
    entered->complete (zlink::framework::result_t<void>::success ());
    co_await release->task ();
    co_return co_await base_call ();
}

zlink::framework::task_t<zlink::framework::authority_read_result_t>
gated_missing_authority_read_coro (
  std::shared_ptr<zlink::framework::task_completion_source_t<void>> entered,
  std::shared_ptr<zlink::framework::task_completion_source_t<void>> release,
  std::atomic<std::size_t> *read_counter)
{
    entered->complete (zlink::framework::result_t<void>::success ());
    co_await release->task ();
    read_counter->fetch_add (1, std::memory_order_relaxed);
    co_return zlink::framework::authority_missing_t{};
}

zlink::framework::task_t<zlink::framework::authority_read_result_t> pending_authority_read_coro (
  std::shared_ptr<zlink::framework::task_completion_source_t<void>> entered,
  std::shared_ptr<
    zlink::framework::task_completion_source_t<zlink::framework::authority_read_result_t>>
    pending_read)
{
    entered->complete (zlink::framework::result_t<void>::success ());
    co_return co_await pending_read->task ();
}

zlink::framework::task_t<zlink::framework::owner_lease_read_result_t> gated_owner_lease_read_coro (
  std::shared_ptr<zlink::framework::task_completion_source_t<void>> entered,
  std::shared_ptr<zlink::framework::task_completion_source_t<void>> release,
  std::function<zlink::framework::task_t<zlink::framework::owner_lease_read_result_t> ()> base_call)
{
    entered->complete (zlink::framework::result_t<void>::success ());
    co_await release->task ();
    co_return co_await base_call ();
}

zlink::framework::authority_snapshot_t
make_ready_spot_authority (const std::string &spot_id,
                           const std::string &version,
                           const location_owner_token_t &owner,
                           std::uint64_t authority_owner_generation = 1)
{
    return zlink::framework::authority_snapshot_t{
      .store_version = version,
      .payload = user_spot_authority_payload (spot_id, 1, owner.owner_id,
                                              static_cast<std::uint64_t> (owner.lease_generation)),
      .object_generation = 1,
      .authority_owner_generation = authority_owner_generation,
      .owner = owner,
      .allocation = zlink::framework::placement_allocation_t{
        .state = zlink::framework::placement_allocation_state_t::active,
        .object_kind = zlink::framework::placement_object_kind_t::user_spot,
        .stable_type = "play",
        .target = zlink::framework::object_creation_target_t{
          .mesh_name = "mesh-sf",
          .node_rid = zlink::framework::node_rid_t::from_string ("node-sf"),
          .node_lifecycle_generation = 1,
          .owner = owner}}};
}

zlink::framework::authority_snapshot_t
make_ready_actor_authority (const std::string &actor_id,
                            const std::string &spot_id,
                            const std::string &version,
                            const location_owner_token_t &owner)
{
    const auto node = zlink::framework::node_rid_t::from_string ("node-sf");
    return zlink::framework::authority_snapshot_t{
      .store_version = version,
      .payload = zlink::framework::runtime::encode_actor_authority_payload (
        zlink::framework::detail::actor_ref_access_t::make (node, "player", actor_id, 1, {}),
        spot_id, 1),
      .object_generation = 1,
      .authority_owner_generation = 1,
      .owner = owner,
      .allocation = zlink::framework::placement_allocation_t{
        .state = zlink::framework::placement_allocation_state_t::active,
        .object_kind = zlink::framework::placement_object_kind_t::actor,
        .stable_type = "player",
        .target = zlink::framework::object_creation_target_t{.mesh_name = "mesh-sf",
                                                             .node_rid = node,
                                                             .node_lifecycle_generation = 1,
                                                             .owner = owner}}};
}

TEST (ZLinkFrameworkStoreLocationResolvers, RouteCacheAgeCountsFromReadStartNotFinish)
{
    using namespace std::chrono_literals;
    gated_location_repository_t store;
    const auto owner = claim_test_owner (store, "owner-age");
    store.set_authority ("zla1:s:8:spot-age", make_ready_spot_authority ("spot-age", "10", owner));
    store.set_authority ("zla1:a:9:actor-age",
                         make_ready_actor_authority ("actor-age", "spot-age", "10", owner));

    auto now = std::chrono::steady_clock::now ();
    store.on_read_authority = [&now] (zlink::framework::authority_key_t,
                                      zlink::framework::location_store_cancellation_t,
                                      auto base_call) {
        now += 120ms;
        return base_call ();
    };

    location_options_t options;
    options.route_cache_max_age = 160ms;
    store_location_resolvers_t resolvers (store, options);
    zlink::framework::runtime::auto_connect_cache_test_access_t::use_route_clock (resolvers, now);

    // Both reads finish 120ms after starting. At 190ms only a start-based entry has expired.
    store.authority_read_count = 0;
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-age").result ().value ());
    EXPECT_EQ (1u, store.authority_read_count.load ());
    now += 70ms;
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-age").result ().value ());
    EXPECT_EQ (2u, store.authority_read_count.load ());

    // Actor: same read-start-time age contract.
    store.authority_read_count = 0;
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-age").result ().value ());
    EXPECT_EQ (1u, store.authority_read_count.load ());
    now += 70ms;
    ASSERT_TRUE (resolvers.resolve_actor_address ("actor-age").result ().value ());
    EXPECT_EQ (2u, store.authority_read_count.load ());
}

TEST (ZLinkFrameworkStoreLocationResolvers, SpotSingleFlightCoalescesConcurrentReads)
{
    using namespace std::chrono_literals;
    gated_location_repository_t store;
    const auto owner = claim_test_owner (store, "owner-sf");
    store.set_authority ("zla1:s:7:spot-sf", make_ready_spot_authority ("spot-sf", "10", owner));

    auto first_entered = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto release_first = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    store.on_read_authority = [first_entered, release_first] (
                                zlink::framework::authority_key_t,
                                zlink::framework::location_store_cancellation_t, auto base_call) {
        return gated_authority_read_coro (first_entered, release_first, std::move (base_call));
    };

    location_options_t options;
    options.route_cache_max_age = 5s;
    store_location_resolvers_t resolvers (store, options);

    std::vector<zlink::framework::task_t<std::optional<zlink::framework::runtime::spot_address_t>>>
      tasks;
    tasks.reserve (16);
    tasks.push_back (resolvers.resolve_spot_address ({}, "spot-sf"));
    ASSERT_TRUE (first_entered->task ().result_for (3s));
    for (int i = 1; i < 16; ++i)
        tasks.push_back (resolvers.resolve_spot_address ({}, "spot-sf"));

    release_first->complete (zlink::framework::result_t<void>::success ());
    for (auto &t : tasks) {
        const auto res = t.result_for (3s);
        ASSERT_TRUE (res.has_value ());
        ASSERT_TRUE (res->has_value ());
        ASSERT_TRUE (res->value ().has_value ());
        EXPECT_EQ (res->value ()->store_version, "10");
    }
    EXPECT_EQ (1u, store.authority_read_count.load ());
    EXPECT_EQ (1u, store.owner_read_count.load ());
}

TEST (ZLinkFrameworkStoreLocationResolvers,
      SpotSingleFlightSameVersionObservationDoesNotDetachJoinable)
{
    using namespace std::chrono_literals;
    gated_location_repository_t store;
    const auto owner = claim_test_owner (store, "owner-r1");
    store.set_authority ("zla1:s:7:spot-r1", make_ready_spot_authority ("spot-r1", "10", owner));

    auto entered = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto release = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    store.on_read_authority = [entered, release] (zlink::framework::authority_key_t,
                                                  zlink::framework::location_store_cancellation_t,
                                                  auto base_call) {
        return gated_authority_read_coro (entered, release, std::move (base_call));
    };

    location_options_t options;
    options.route_cache_max_age = 5s;
    store_location_resolvers_t resolvers (store, options);

    auto leader = resolvers.resolve_spot_address ({}, "spot-r1");
    ASSERT_TRUE (entered->task ().result_for (3s));

    // Repeated same-version external observations must not detach the joinable read.
    for (int i = 0; i < 5; ++i) {
        resolvers.observe_authority_version (
          zlink::framework::runtime::spot_authority_key ("spot-r1"), std::string ("10"));
    }

    auto joiner = resolvers.resolve_spot_address ({}, "spot-r1");
    release->complete (zlink::framework::result_t<void>::success ());

    const auto r1 = leader.result_for (3s);
    const auto r2 = joiner.result_for (3s);
    ASSERT_TRUE (r1 && r1->has_value () && r1->value ().has_value ());
    ASSERT_TRUE (r2 && r2->has_value () && r2->value ().has_value ());
    EXPECT_EQ (1u, store.authority_read_count.load ());
}

TEST (ZLinkFrameworkStoreLocationResolvers, SpotSingleFlightNewerVersionBlocksLateOldReadCacheWrite)
{
    using namespace std::chrono_literals;
    gated_location_repository_t store;
    const auto owner = claim_test_owner (store, "owner-r2");
    store.set_authority ("zla1:s:7:spot-r2", make_ready_spot_authority ("spot-r2", "v1", owner, 1));

    auto owner_entered = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto owner_release = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    std::atomic<int> owner_calls{0};
    store.on_read_owner_lease = [owner_entered, owner_release, &owner_calls] (
                                  std::string, zlink::framework::location_store_cancellation_t,
                                  auto base_call) {
        if (owner_calls.fetch_add (1) == 0) {
            return gated_owner_lease_read_coro (owner_entered, owner_release,
                                                std::move (base_call));
        }
        return base_call ();
    };

    location_options_t options;
    options.route_cache_max_age = 5s;
    store_location_resolvers_t resolvers (store, options);

    auto old_read = resolvers.resolve_spot_address ({}, "spot-r2");
    ASSERT_TRUE (owner_entered->task ().result_for (3s));

    // Store advances to v2, external observation detaches v1, and a newer read caches v2.
    store.set_authority ("zla1:s:7:spot-r2", make_ready_spot_authority ("spot-r2", "v2", owner, 2));
    resolvers.observe_authority_version (zlink::framework::runtime::spot_authority_key ("spot-r2"),
                                         std::string ("v2"));
    const auto new_res = resolvers.resolve_spot_address ({}, "spot-r2").result_for (3s);
    ASSERT_TRUE (new_res && new_res->has_value () && new_res->value ().has_value ());
    EXPECT_EQ (new_res->value ()->store_version, "v2");

    // Now let the late v1 read finish; cache must still serve v2 without another Store read.
    owner_release->complete (zlink::framework::result_t<void>::success ());
    ASSERT_TRUE (old_read.result_for (3s).has_value ());

    const auto reads_before = store.authority_read_count.load ();
    const auto cached = resolvers.resolve_spot_address ({}, "spot-r2").result_for (3s);
    ASSERT_TRUE (cached && cached->has_value () && cached->value ().has_value ());
    EXPECT_EQ (cached->value ()->store_version, "v2");
    EXPECT_EQ (cached->value ()->authority_owner_generation, 2u);
    EXPECT_EQ (reads_before, store.authority_read_count.load ());
}

TEST (ZLinkFrameworkStoreLocationResolvers, SpotSingleFlightNonReadyResultNotSharedWithJoiners)
{
    using namespace std::chrono_literals;
    gated_location_repository_t store;
    const auto owner = claim_test_owner (store, "owner-r3");
    // Initially Missing!

    auto first_entered = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto first_release = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    std::atomic<int> call_index{0};
    store.on_read_authority = [first_entered, first_release, &call_index, &store] (
                                zlink::framework::authority_key_t,
                                zlink::framework::location_store_cancellation_t, auto base_call) {
        if (call_index.fetch_add (1) == 0) {
            return gated_missing_authority_read_coro (first_entered, first_release,
                                                      &store.authority_read_count);
        }
        return base_call ();
    };

    location_options_t options;
    options.route_cache_max_age = 5s;
    store_location_resolvers_t resolvers (store, options);

    auto leader_a = resolvers.resolve_spot_address ({}, "spot-r3");
    ASSERT_TRUE (first_entered->task ().result_for (3s));

    // Spot is created AFTER read A started, BEFORE joiners B and C arrive.
    store.set_authority ("zla1:s:7:spot-r3", make_ready_spot_authority ("spot-r3", "v2", owner));
    auto joiner_b = resolvers.resolve_spot_address ({}, "spot-r3");
    auto joiner_c = resolvers.resolve_spot_address ({}, "spot-r3");

    first_release->complete (zlink::framework::result_t<void>::success ());

    const auto res_a = leader_a.result_for (3s);
    const auto res_b = joiner_b.result_for (3s);
    const auto res_c = joiner_c.result_for (3s);
    ASSERT_TRUE (res_a && res_a->has_value ());
    EXPECT_FALSE (res_a->value ().has_value ());
    ASSERT_TRUE (res_b && res_b->has_value () && res_b->value ().has_value ());
    EXPECT_EQ (res_b->value ()->store_version, "v2");
    ASSERT_TRUE (res_c && res_c->has_value () && res_c->value ().has_value ());
    EXPECT_EQ (res_c->value ()->store_version, "v2");
    // Read A (Missing) + 1 coalesced retry read for B & C = 2 total reads.
    EXPECT_EQ (2u, store.authority_read_count.load ());
}

TEST (ZLinkFrameworkStoreLocationResolvers, SpotSingleFlightDoesNotJoinExpiredInFlightRead)
{
    using namespace std::chrono_literals;
    gated_location_repository_t store;
    const auto owner = claim_test_owner (store, "owner-r4");
    store.set_authority ("zla1:s:7:spot-r4", make_ready_spot_authority ("spot-r4", "10", owner));

    auto first_entered = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto first_release = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    std::atomic<int> call_index{0};
    store.on_read_authority = [first_entered, first_release, &call_index] (
                                zlink::framework::authority_key_t,
                                zlink::framework::location_store_cancellation_t, auto base_call) {
        if (call_index.fetch_add (1) == 0) {
            return gated_authority_read_coro (first_entered, first_release, std::move (base_call));
        }
        return base_call ();
    };

    location_options_t options;
    options.route_cache_max_age = 60ms;
    auto now = std::chrono::steady_clock::now ();
    store_location_resolvers_t resolvers (store, options);
    zlink::framework::runtime::auto_connect_cache_test_access_t::use_route_clock (resolvers, now);

    auto leader_a = resolvers.resolve_spot_address ({}, "spot-r4");
    ASSERT_TRUE (first_entered->task ().result_for (3s));
    now += 80ms;

    // Leader A has exceeded route_cache_max_age, so caller B must not join A.
    const auto res_b = resolvers.resolve_spot_address ({}, "spot-r4").result_for (3s);
    ASSERT_TRUE (res_b && res_b->has_value () && res_b->value ().has_value ());
    EXPECT_EQ (2, call_index.load ());

    first_release->complete (zlink::framework::result_t<void>::success ());
    ASSERT_TRUE (leader_a.result_for (3s).has_value ());
}

TEST (ZLinkFrameworkStoreLocationResolvers,
      SpotSingleFlightReaderShutdownCompletesAllWaitingJoiners)
{
    using namespace std::chrono_literals;
    gated_location_repository_t store;
    const auto owner = claim_test_owner (store, "owner-stop");
    store.set_authority ("zla1:s:9:spot-stop",
                         make_ready_spot_authority ("spot-stop", "10", owner));

    auto entered = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto pending_read = std::make_shared<
      zlink::framework::task_completion_source_t<zlink::framework::authority_read_result_t>> ();
    std::atomic<int> read_calls{0};
    store.on_read_authority =
      [entered, pending_read, &read_calls] (zlink::framework::authority_key_t,
                                            zlink::framework::location_store_cancellation_t, auto) {
          read_calls.fetch_add (1, std::memory_order_relaxed);
          return pending_authority_read_coro (entered, pending_read);
      };

    location_options_t options;
    options.route_cache_max_age = 5s;
    store_location_resolvers_t resolvers (store, options);
    std::vector<zlink::framework::task_t<std::optional<zlink::framework::runtime::spot_address_t>>>
      tasks;
    tasks.push_back (resolvers.resolve_spot_address ({}, "spot-stop"));
    ASSERT_TRUE (entered->task ().result_for (3s));
    for (int i = 0; i < 4; ++i)
        tasks.push_back (resolvers.resolve_spot_address ({}, "spot-stop"));

    // Simulate host/store shutdown cancelling the in-flight leader read.
    pending_read->complete (
      zlink::framework::result_t<zlink::framework::authority_read_result_t>::failure (
        zlink::framework::framework_error_kind_t::shutting_down, "host shutting down"));

    // Leader and all 4 waiting joiners must complete promptly with shutting_down without hanging.
    for (auto &t : tasks) {
        const auto res = t.result_for (3s);
        ASSERT_TRUE (res.has_value ());
        EXPECT_FALSE (res->has_value ());
        EXPECT_EQ (res->error_kind (), zlink::framework::framework_error_kind_t::shutting_down);
    }
    EXPECT_EQ (1, read_calls.load (std::memory_order_relaxed));
}

static thread_local bool g_in_spot_sf_leader_completion = false;

zlink::framework::task_t<bool> spot_sf_joiner_context_coro (store_location_resolvers_t *resolvers,
                                                            std::atomic<bool> *joiner_ran_inline)
{
    auto resolved = co_await resolvers->resolve_spot_address ({}, "spot-ctx");
    if (g_in_spot_sf_leader_completion)
        joiner_ran_inline->store (true, std::memory_order_release);
    co_return resolved.has_value ();
}

TEST (ZLinkFrameworkStoreLocationResolvers, SpotSingleFlightJoinerResumesOffLeaderCompletionStack)
{
    using namespace std::chrono_literals;
    zlink::framework::completion_owner_t completion_owner;
    gated_location_repository_t store;
    const auto owner = claim_test_owner (store, "owner-ctx");
    store.set_authority ("zla1:s:8:spot-ctx", make_ready_spot_authority ("spot-ctx", "10", owner));

    auto entered = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto release = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    store.on_read_authority = [entered, release] (zlink::framework::authority_key_t,
                                                  zlink::framework::location_store_cancellation_t,
                                                  auto base_call) {
        return gated_authority_read_coro (entered, release, std::move (base_call));
    };

    location_options_t options;
    options.route_cache_max_age = 5s;
    store_location_resolvers_t resolvers (store, options);

    auto leader = resolvers.resolve_spot_address ({}, "spot-ctx");
    ASSERT_TRUE (entered->task ().result_for (3s));

    std::atomic<bool> joiner_ran_inline{false};
    auto joiner_coro = spot_sf_joiner_context_coro (&resolvers, &joiner_ran_inline);

    // Complete the leader Store read inside a completion worker turn where
    // can_reuse_completion_turn() would otherwise allow inline continuation delivery.
    auto completed_signal = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    zlink::framework::detail::dispatch_completion (
      [release, completed_signal] {
          g_in_spot_sf_leader_completion = true;
          release->complete (zlink::framework::result_t<void>::success ());
          g_in_spot_sf_leader_completion = false;
          completed_signal->complete (zlink::framework::result_t<void>::success ());
      },
      false, &completed_signal);

    ASSERT_TRUE (completed_signal->task ().result_for (3s));
    const auto leader_res = leader.result_for (3s);
    const auto joiner_res = joiner_coro.result_for (3s);
    ASSERT_TRUE (leader_res && leader_res->has_value () && leader_res->value ().has_value ());
    ASSERT_TRUE (joiner_res && joiner_res->has_value () && joiner_res->value ());
    EXPECT_FALSE (joiner_ran_inline.load (std::memory_order_acquire));
    EXPECT_EQ (1u, store.authority_read_count.load ());
}

static void check_spot_joiner_shutdown (bool use_runtime)
{
    using namespace std::chrono_literals;
    namespace fw = zlink::framework;
    if (!use_runtime)
        fw::test::close_test_completion_owner ();
    auto completion_owner = std::make_unique<fw::completion_owner_t> ();
    gated_location_repository_t store;
    auto pending = std::make_shared<fw::task_completion_source_t<fw::authority_read_result_t>> ();
    int reads = 0;
    store.on_read_authority = [pending, &reads] (fw::authority_key_t,
                                                 fw::location_store_cancellation_t, auto) {
        ++reads;
        return pending->task ();
    };
    location_options_t options;
    options.route_cache_max_age = 1h;
    store_location_resolvers_t resolvers (store, options);
    auto leader = resolvers.resolve_spot_address ({}, "spot-ctx");
    ASSERT_EQ (1, reads);
    // A stopped executor may consume the callback before rejecting submission.
    fw::runtime::auto_connect_cache_test_access_t::set_joiner_capture (
      resolvers, use_runtime ? +[] (fw::detail::completion_dispatcher_borrow_t *dispatcher)
                                  -> fw::detail::task_scheduler_t {
          *dispatcher = fw::detail::borrow_completion_dispatcher ();
          return [] (std::function<void ()>) {
              throw fw::framework_exception_t (fw::framework_error_kind_t::shutting_down,
                                               "executor stopped before delivery");
          };
      } : +[] (fw::detail::completion_dispatcher_borrow_t *dispatcher)
             -> fw::detail::task_scheduler_t {
          *dispatcher = fw::detail::borrow_completion_dispatcher ();
          return {};
      });
    auto joiner = resolvers.resolve_spot_address ({}, "spot-ctx");
    ASSERT_EQ (1, reads);
    if (!use_runtime) {
        completion_owner.reset ();
        ASSERT_TRUE (fw::detail::observe_completion_dispatcher ().expired ());
    }
    pending->complete (fw::result_t<fw::authority_read_result_t>::failure (
      fw::framework_error_kind_t::shutting_down, "store stopped"));
    for (auto *caller : {&leader, &joiner}) {
        const auto result = caller->result_for (3s);
        ASSERT_TRUE (result);
        ASSERT_FALSE (result->has_value ());
        EXPECT_EQ (fw::framework_error_kind_t::shutting_down, result->error_kind ());
    }
}

TEST (ZLinkFrameworkStoreLocationResolvers, SpotJoinerSurvivesDispatcherShutdown)
{
    // The harness owns a dispatcher for the entire suite. Close it only in a child.
    ASSERT_EXIT (
      {
          check_spot_joiner_shutdown (false);
          if (::testing::Test::HasFailure ())
              std::cerr << ::testing::UnitTest::GetInstance ()
                             ->current_test_info ()
                             ->result ()
                             ->GetTestPartResult (0)
                             .summary ();
          std::_Exit (::testing::Test::HasFailure () ? 1 : 0);
      },
      ::testing::ExitedWithCode (0), "");
}

TEST (ZLinkFrameworkStoreLocationResolvers, SpotJoinerSurvivesRuntimeShutdown)
{
    check_spot_joiner_shutdown (true);
}

TEST (ZLinkFrameworkStoreLocationResolvers, SpotSingleFlightExpiryRevalidationBurstCoalesced)
{
    using namespace std::chrono_literals;
    gated_location_repository_t store;
    const auto owner = claim_test_owner (store, "owner-50ms");
    store.set_authority ("zla1:s:9:spot-50ms",
                         make_ready_spot_authority ("spot-50ms", "10", owner));

    location_options_t options;
    options.route_cache_max_age = 50ms;
    auto now = std::chrono::steady_clock::now ();
    store_location_resolvers_t resolvers (store, options);
    zlink::framework::runtime::auto_connect_cache_test_access_t::use_route_clock (resolvers, now);

    // Warm the cache.
    ASSERT_TRUE (resolvers.resolve_spot_address ({}, "spot-50ms").result ().value ());
    EXPECT_EQ (1u, store.authority_read_count.load ());

    // Advance past the 50ms route cache TTL, then send 16 concurrent reads.
    now += 60ms;
    auto entered = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto release = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    store.on_read_authority = [entered, release] (zlink::framework::authority_key_t,
                                                  zlink::framework::location_store_cancellation_t,
                                                  auto base_call) {
        return gated_authority_read_coro (entered, release, std::move (base_call));
    };

    std::vector<zlink::framework::task_t<std::optional<zlink::framework::runtime::spot_address_t>>>
      tasks;
    tasks.reserve (16);
    tasks.push_back (resolvers.resolve_spot_address ({}, "spot-50ms"));
    ASSERT_TRUE (entered->task ().result_for (3s));
    for (int i = 1; i < 16; ++i)
        tasks.push_back (resolvers.resolve_spot_address ({}, "spot-50ms"));

    release->complete (zlink::framework::result_t<void>::success ());
    for (auto &t : tasks) {
        const auto res = t.result_for (3s);
        ASSERT_TRUE (res && res->has_value () && res->value ().has_value ());
    }
    // 1 initial warm read + 1 coalesced revalidation read for all 16 concurrent callers = 2 total
    // (previously 1 + 16 = 17).
    EXPECT_EQ (2u, store.authority_read_count.load ());
    EXPECT_EQ (2u, store.owner_read_count.load ());
}
} // namespace

/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/runtime_failure_fixture.hpp"
#include "../support/location_reclaim_clock.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/telemetry_observation.hpp"
#include "metric_test_reader.hpp"
#include <zlink/framework.hpp>
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/provider_relocation_repository.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/failure_origin_wire.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <gtest/gtest.h>
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime_context_hooks_environment.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <future>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <thread>
#include <type_traits>
#include <typeinfo>
#include <vector>
#include "../support/instance_spot_activation_messages.hpp"

using namespace framework_instance_spot_activation_fixture;

namespace zlink::framework::runtime::host
{
struct public_host_runtime_test_access_t
{
    static task_t<void> activate (public_host_runtime_t &host,
                                  protocol::instance_activation_recovery_t command,
                                  std::function<void (instance_spot_activation_result_t)> done)
    {
        return host.dispatch_instance_spot_activation (std::move (command), {}, std::move (done));
    }
};
} // namespace zlink::framework::runtime::host

namespace zlink::framework::runtime
{
struct in_memory_location_repository_test_access_t
{
    static void seed (in_memory_location_repository_t &store,
                      const authority_key_t &key,
                      const authority_snapshot_t &record)
    {
        store._lane.run_sync ([&] { store._authorities.insert_or_assign (key.value, record); });
    }
};
} // namespace zlink::framework::runtime

namespace
{
struct cold_route_deadline_harness_t
{
    zlink::routing_id_t rid;
    std::shared_ptr<zlink::framework::runtime::in_memory_location_repository_t> store;
    zlink::framework::location_owner_token_t owner;
    std::shared_ptr<zlink::framework::runtime::host::public_host_runtime_t> target;
    std::atomic_int prepares{0};
    std::atomic_int dispatches{0};
    std::atomic_int relocation_puts{0};

    explicit cold_route_deadline_harness_t (std::string_view rid_name, bool seed_ready) :
        rid (zlink::routing_id_t::from (reinterpret_cast<const std::uint8_t *> (rid_name.data ()),
                                        rid_name.size ()))
    {
        using namespace std::chrono_literals;
        namespace fw = zlink::framework;
        namespace rt = fw::runtime;
        namespace host = rt::host;

        store = std::make_shared<rt::in_memory_location_repository_t> ();
        owner =
          std::get<fw::owner_lease_claimed_t> (
            store->claim_owner_lease (std::string (rid_name) + "-owner", 60s).result ().value ())
            .token;

        class counting_relocation_store_t final : public rt::stateful::relocation_store_port_t
        {
          public:
            explicit counting_relocation_store_t (std::atomic_int &puts) : _puts (puts) {}

            rt::stateful::relocation_stored_t put (const std::vector<std::uint8_t> &,
                                                   std::chrono::hours,
                                                   std::chrono::steady_clock::time_point) override
            {
                ++_puts;
                return {};
            }

            std::optional<std::vector<std::uint8_t>> get (const std::string &) override
            {
                return std::nullopt;
            }

            void remove (const std::string &) override {}

          private:
            std::atomic_int &_puts;
        };

        auto relocations = std::make_shared<counting_relocation_store_t> (relocation_puts);
        target = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
          .mesh = {.descriptor = {.mesh_name = "deadline-mesh",
                                  .node_routing_id = rid.to_bytes (),
                                  .lifecycle_generation = 1,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
        target->configure_instance_spot_operations (
          store, relocations, [this] { return owner; },
          {.prepare = [this] (const auto &, const auto &, auto &) -> fw::task_t<bool> {
               ++prepares;
               co_return true;
           },
           .dispatch = [this] (auto, auto,
                               auto accept) -> fw::task_t<host::instance_spot_activation_result_t> {
               ++dispatches;
               if (accept)
                   accept ();
               co_return host::instance_spot_activation_result_t{};
           },
           .matches_local = [] (const auto &, const auto &) { return true; }});
        target->start ();

        if (seed_ready) {
            const auto payload = rt::encode_instance_spot_authority_payload (
              {rt::instance_spot_authority_state_t::ready, "room-type", "room", owner.owner_id,
               static_cast<std::uint64_t> (owner.lease_generation), "deadline-mesh",
               fw::node_rid_t::from_string (rid.to_string ()), 1});
            const fw::authority_snapshot_t stored{
              .store_version = "ready-v1",
              .payload = payload,
              .object_generation = 1,
              .authority_owner_generation = 1,
              .owner = owner,
              .allocation = {.state = fw::placement_allocation_state_t::active,
                             .object_kind = fw::placement_object_kind_t::instance_spot,
                             .stable_type = "room-type",
                             .target = {"deadline-mesh",
                                        fw::node_rid_t::from_string (rid.to_string ()), 1, owner}}};
            rt::in_memory_location_repository_test_access_t::seed (
              *store, rt::spot_authority_key ("room"), stored);
        }
    }

    ~cold_route_deadline_harness_t ()
    {
        if (target)
            target->close ();
    }

    zlink::framework::runtime::protocol::instance_activation_recovery_t
    make_cold_command (bool request) const
    {
        const auto expired_unix_ms = static_cast<std::uint64_t> (
          std::chrono::duration_cast<std::chrono::milliseconds> (
            (std::chrono::system_clock::now () - std::chrono::seconds (5)).time_since_epoch ())
            .count ());
        zlink::framework::runtime::protocol::instance_spot_activation_header_t header{
          .target = {.target_node_routing_id = rid.to_bytes (),
                     .target_node_generation = 1,
                     .spot_id = "room",
                     .mesh_name = "deadline-mesh",
                     .stable_type = "room-type",
                     .deadline_unix_ms = expired_unix_ms,
                     .object_generation = 0,
                     .authority_owner_generation = 0,
                     .instance_intent = true},
          .source_node_generation = 1,
          .source_node_routing_id = rid.to_bytes (),
          .request = request};
        return {header, {}, {"probe", "application/json", {1}}};
    }
};

TEST (ZLinkFrameworkInstanceSpotActivation, MissingRequestUsesDefaultTimeoutForColdActivation)
{
    zlink::framework::serializer_registry_t serializers;

    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    const auto resolver_owner = std::make_shared<resolver_t> ();
    auto &resolver = *resolver_owner;
    runtime.bind_spot_address_resolver (resolver_owner);

    std::chrono::milliseconds observed_timeout{0};
    runtime.bind_instance_spot_activator (
      [] (const auto &, const auto &, const auto &, const auto &, auto, auto, const auto &,
          std::chrono::system_clock::time_point)
        -> zlink::framework::task_t<zlink::framework::result_t<void>> {
          co_return zlink::framework::result_t<void>::failure (
            zlink::framework::framework_error_kind_t::internal_failure,
            "unused one-way activation");
      },
      [&observed_timeout] (const auto &, const auto &, const auto &, auto, auto,
                           const auto &request, auto) {
          const auto timeout = request.remaining ();
          observed_timeout = timeout;
          return zlink::framework::request_task_t<zlink::message_t> (
            zlink::framework::result_t<zlink::message_t>::failure (
              zlink::framework::framework_error_kind_t::internal_failure,
              "activation probe completed"));
      });

    const auto result = builder.route_client (serializers)
                          .request_to_spot ("cold-cart", request_t{7})
                          .instance_spot ("shopping-cart")
                          .in_mesh ("commerce")
                          .async<reply_t> ()
                          .result ();

    EXPECT_FALSE (result);
    // Spot address messaging §9 preserves the original deadline across resolution.
    EXPECT_GT (observed_timeout, std::chrono::milliseconds::zero ());
    EXPECT_LE (observed_timeout, std::chrono::seconds (30));
}

TEST (ZLinkFrameworkInstanceSpotActivation, ExpiredOneWaySendOnColdRouteReachesReadyOwner)
{
    namespace host = zlink::framework::runtime::host;
    namespace pb = zlink::framework::runtime::protocol::pb;

    cold_route_deadline_harness_t harness ("expired-send-ready", true);
    std::optional<host::instance_spot_activation_result_t> terminal;
    ASSERT_TRUE (host::public_host_runtime_test_access_t::activate (
                   *harness.target, harness.make_cold_command (false),
                   [&] (auto result) { terminal = std::move (result); })
                   .result ());
    ASSERT_TRUE (terminal);
    EXPECT_EQ (static_cast<std::uint32_t> (pb::REQUEST_TERMINAL_RESULT_OK),
               terminal->terminal_result);
    EXPECT_EQ (1, harness.prepares.load ());
    EXPECT_EQ (1, harness.dispatches.load ());
    EXPECT_EQ (0, harness.relocation_puts.load ());
}

TEST (ZLinkFrameworkInstanceSpotActivation,
      ExpiredOneWaySendOnColdRouteFailsBeforeReservationWhenMissing)
{
    namespace fw = zlink::framework;
    namespace rt = fw::runtime;
    namespace host = rt::host;

    cold_route_deadline_harness_t harness ("expired-send-cold", false);
    std::optional<host::instance_spot_activation_result_t> terminal;
    ASSERT_TRUE (host::public_host_runtime_test_access_t::activate (
                   *harness.target, harness.make_cold_command (false),
                   [&] (auto result) { terminal = std::move (result); })
                   .result ());
    ASSERT_TRUE (terminal);
    const auto error = rt::messaging::request_failure_mapper_t{}.reply_header_exception (
      terminal->terminal_result, terminal->failure_code, "Instance Spot activation");
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, error.kind ());
    EXPECT_EQ (0, harness.relocation_puts.load ());
    EXPECT_EQ (0, harness.prepares.load ());
    EXPECT_EQ (0, harness.dispatches.load ());
    const auto after = harness.store->read_authority (rt::spot_authority_key ("room")).result ();
    ASSERT_TRUE (after);
    EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (after.value ()));
}

TEST (ZLinkFrameworkInstanceSpotActivation, ExpiredRequestOnColdRouteFailsEvenWhenOwnerIsReady)
{
    namespace fw = zlink::framework;
    namespace rt = fw::runtime;
    namespace host = rt::host;

    cold_route_deadline_harness_t harness ("expired-request-ready", true);
    std::optional<host::instance_spot_activation_result_t> terminal;
    ASSERT_TRUE (host::public_host_runtime_test_access_t::activate (
                   *harness.target, harness.make_cold_command (true),
                   [&] (auto result) { terminal = std::move (result); })
                   .result ());
    ASSERT_TRUE (terminal);
    const auto error = rt::messaging::request_failure_mapper_t{}.reply_header_exception (
      terminal->terminal_result, terminal->failure_code, "Instance Spot activation");
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, error.kind ());
    EXPECT_EQ (0, harness.prepares.load ());
    EXPECT_EQ (0, harness.dispatches.load ());
    EXPECT_EQ (0, harness.relocation_puts.load ());
}
} // namespace

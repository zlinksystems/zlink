/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/location_reclaim_clock.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/reply_failure_fixture.hpp"
#include "../support/spot_authority_fixture.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/telemetry_observation.hpp"
#include "metric_test_reader.hpp"
#include <zlink/framework.hpp>
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/failure_origin_wire.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/host/app_test_access.hpp"
#include <gtest/gtest.h>
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime_context_hooks_environment.hpp"
#include "runtime/spots/instance_spot_application.hpp"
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
#include "../support/cpp_source_root.hpp"

namespace wire_pb = ::zlink::framework::service::v1;

using namespace framework_instance_spot_activation_fixture;

namespace
{
struct creation_gate_t
{
    void enter ()
    {
        std::unique_lock lock (mutex);
        entered = true;
        changed.notify_all ();
        changed.wait (lock, [&] { return released; });
    }

    bool wait_until_entered (std::chrono::steady_clock::time_point deadline)
    {
        std::unique_lock lock (mutex);
        return changed.wait_until (lock, deadline, [&] { return entered; });
    }

    void release ()
    {
        {
            std::lock_guard lock (mutex);
            released = true;
        }
        changed.notify_all ();
    }

    std::mutex mutex;
    std::condition_variable changed;
    bool entered = false;
    bool released = false;
};

class gated_instance_spot_t final : public zlink::framework::instance_spot_t
{
  public:
    gated_instance_spot_t (zlink::framework::instance_spot_context_t context,
                           std::shared_ptr<creation_gate_t> gate,
                           std::atomic_int &initializations,
                           std::atomic_int &received_events,
                           std::atomic_int &failed_requests) :
        _context (std::move (context)),
        _received_events (received_events),
        _failed_requests (failed_requests)
    {
        ++initializations;
        gate->enter ();
    }

    zlink::framework::instance_spot_context_t &context () noexcept override { return _context; }
    const zlink::framework::instance_spot_context_t &context () const noexcept override
    {
        return _context;
    }
    void configure () override
    {
        _context.handlers ().add_handler<&gated_instance_spot_t::on_event> ();
        _context.handlers ().add_handler<&gated_instance_spot_t::on_request> ();
    }
    void on_event (const traced_event_t &event) { _received_events.fetch_add (event.value); }

    framework_instance_spot_activation_fixture::traced_reply_t
    on_request (const framework_instance_spot_activation_fixture::traced_request_t &request)
    {
        if (request.value == 42) {
            ++_failed_requests;
            throw zlink::framework::detail::with_failure_code (
              zlink::framework::framework_exception_t (
                zlink::framework::framework_error_kind_t::unavailable, "nested request failed"),
              static_cast<std::uint32_t> (wire_pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
        }
        return {request.value + 1};
    }

  private:
    zlink::framework::instance_spot_context_t _context;
    std::atomic_int &_received_events;
    std::atomic_int &_failed_requests;
};

class counted_instance_spot_t final : public zlink::framework::instance_spot_t
{
  public:
    counted_instance_spot_t (zlink::framework::instance_spot_context_t context,
                             std::function<void ()> entered) :
        _context (std::move (context)), _entered (std::move (entered))
    {
    }

    zlink::framework::instance_spot_context_t &context () noexcept override { return _context; }
    const zlink::framework::instance_spot_context_t &context () const noexcept override
    {
        return _context;
    }
    void configure () override
    {
        _context.handlers ().add_handler<&counted_instance_spot_t::on_request> ();
    }

    framework_instance_spot_activation_fixture::traced_reply_t
    on_request (const framework_instance_spot_activation_fixture::traced_request_t &request)
    {
        _entered ();
        return {request.value + 1};
    }

  private:
    zlink::framework::instance_spot_context_t _context;
    std::function<void ()> _entered;
};

class creating_repository_t final
    : public zlink::framework::runtime::in_memory_location_repository_t
{
  public:
    creating_repository_t (std::string version,
                           std::uint64_t generation,
                           std::string rid,
                           std::uint64_t lifecycle)
    {
        using namespace std::chrono_literals;
        namespace fw = zlink::framework;
        const auto owner = std::get<fw::owner_lease_claimed_t> (
                             claim_owner_lease ("creation-owner", 30s).result ().value ())
                             .token;
        const fw::mesh_node_descriptor_t target{.mesh_name = "gamequest",
                                                .rid = zlink::routing_id_t::from (rid),
                                                .lifecycle_generation = lifecycle,
                                                .descriptor_revision = 1,
                                                .endpoint = "tcp://127.0.0.1:7101",
                                                .application_version = 1,
                                                .object_role = fw::object_role_t::server,
                                                .state = fw::framework_runtime_state_t::serving,
                                                .security_identity = rid,
                                                .owner_id = owner.owner_id,
                                                .lease_generation = owner.lease_generation};
        EXPECT_EQ (fw::location_write_status_t::stored,
                   update_mesh_node (target, fw::location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status);
        _snapshot.store_version = std::move (version);
        _snapshot.object_generation = generation;
        _snapshot.authority_owner_generation = 4;
        _snapshot.owner = owner;
        _snapshot.allocation.state = fw::placement_allocation_state_t::reserved;
        _snapshot.allocation.object_kind = fw::placement_object_kind_t::instance_spot;
        _snapshot.allocation.stable_type = "player-quest";
        _snapshot.allocation.target = {target.mesh_name, fw::node_rid_t::from_string (rid),
                                       lifecycle, owner};
        _snapshot.payload = fw::runtime::encode_instance_spot_authority_payload (
          {.state = fw::runtime::instance_spot_authority_state_t::cold_activating,
           .stable_type = _snapshot.allocation.stable_type,
           .spot_id = "player-alice",
           .owner_id = owner.owner_id,
           .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
           .mesh_name = target.mesh_name,
           .node_rid = _snapshot.allocation.target.node_rid,
           .node_generation = lifecycle});
        _snapshot.pending_creation.emplace ().reservation_id = "creation-attempt";
    }

    zlink::framework::task_t<zlink::framework::authority_read_result_t>
    read_authority_core (zlink::framework::authority_key_t,
                         zlink::framework::location_store_cancellation_t = {}) override
    {
        co_return _snapshot;
    }

  private:
    zlink::framework::authority_snapshot_t _snapshot;
};

// Spot address messaging §9: authority following stays within one logical request.
TEST (ZLinkFrameworkInstanceSpotActivation, AuthorityFollowConformance)
{
    namespace fw = zlink::framework;
    namespace messaging = fw::runtime::messaging;
    using fw::runtime::spot_address_t;
    std::ifstream input (
      zlink::framework::test::runtime_fixture ("conformance/spot-close-v1.json"));
    const auto fixture = nlohmann::json::parse (input);
    class authority_resolver_t final : public fw::runtime::spot_address_resolver_t
    {
      public:
        fw::task_t<std::optional<spot_address_t>> resolve_spot_address (std::string,
                                                                        std::string) override
        {
            ++reads;
            if (reads > 1 && creating) {
                creating_repository_t repository ("same-attempt", 3, "new-owner", 3);
                fw::runtime::store_location_resolvers_t resolver (repository);
                co_return co_await resolver.resolve_spot_address ({}, "player-alice", true);
            }
            co_return reads == 1 ? cached : authority;
        }
        void invalidate_spot_address (std::string_view) override { ++invalidations; }
        void invalidate_all_routes_after_store_recovery () override {}
        std::optional<spot_address_t> cached;
        std::optional<spot_address_t> authority;
        bool creating = false;
        int reads = 0;
        int invalidations = 0;
    };
    const messaging::request_failure_mapper_t mapper;
    for (const auto &scenario : fixture.at ("authorityFollowCases")) {
        const auto failure_code =
          zlink::framework::test::conformance_failure_code (scenario.value ("failureCode", 34u));
        const auto refusal = *mapper.target_failure_reply (
          failure_code == wire_pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE
            ? fw::framework_error_kind_t::invalid_operation
            : fw::framework_error_kind_t::unavailable,
          failure_code);
        SCOPED_TRACE (scenario.at ("name").get<std::string> ());
        fw::serializer_registry_t serializers;
        auto builder = fw::test::runtime_failure_builder ();
        auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
        runtime.bind_serializers (serializers);
        auto resolver = std::make_shared<authority_resolver_t> ();
        resolver->cached =
          spot_address_t{"gamequest", zlink::routing_id_t::from ("old-owner"), "player-alice", 7};
        if (scenario.at ("authority") == "Ready") {
            resolver->authority = *resolver->cached;
            resolver->authority->node_rid = zlink::routing_id_t::from ("new-owner");
        }
        resolver->creating = scenario.at ("authority") == "Creating";
        runtime.bind_spot_address_resolver (resolver);
        int attempts = 0;
        const int refusals = scenario.at ("refusals");
        std::optional<std::chrono::milliseconds> previous_remaining;
        runtime.bind_instance_spot_activator (
          [] (const auto &, const auto &, const auto &, const auto &, auto, auto, const auto &,
              std::chrono::system_clock::time_point) -> fw::task_t<fw::result_t<void>> {
              co_return fw::result_t<void>::failure (fw::framework_error_kind_t::internal_failure,
                                                     "unused send");
          },
          [&] (const auto &, const auto &, const std::optional<spot_address_t> &route, std::string,
               auto, const auto &request, auto) -> fw::request_task_t<zlink::message_t> {
              const auto remaining = request.remaining ();
              co_await fw::detail::request_admitted_t{};
              ++attempts;
              EXPECT_EQ (attempts, resolver->reads);
              if (previous_remaining)
                  EXPECT_LE (remaining, *previous_remaining);
              previous_remaining = remaining;
              if (attempts > 1 && route)
                  EXPECT_EQ (zlink::routing_id_t::from ("new-owner"), route->node_rid);
              if (refusals < 0 || attempts <= refusals)
                  co_return fw::detail::result_access_t::failure<zlink::message_t> (
                    mapper.reply_header_exception (refusal.terminal_result, refusal.failure_code,
                                                   "owner fence"));
              co_return fw::result_t<zlink::message_t>::success (
                fw::detail::encoded_payload_to_raw (
                  serializers.get<reply_t> ().serialize (reply_t{9})));
          });
        // The no-intent branch uses the ordinary direct request transport.
        runtime.bind_spot_mesh_transport (
          "gamequest",
          [] (const auto &, const auto &, auto, auto) -> fw::task_t<fw::result_t<void>> {
              co_return fw::result_t<void>::failure (fw::framework_error_kind_t::internal_failure,
                                                     "unused send");
          },
          [&] (const auto &, const auto &, auto, messaging::message_parts_t,
               std::chrono::milliseconds)
            -> fw::request_task_t<fw::result_t<messaging::message_parts_t>> {
              ++attempts;
              throw mapper.reply_header_exception (refusal.terminal_result, refusal.failure_code,
                                                   "owner fence");
              co_return fw::result_t<messaging::message_parts_t>::success ({});
          });
        auto call =
          builder.route_client (serializers).request_to_spot ("player-alice", request_t{1});
        if (scenario.at ("intent").get<bool> ())
            call.instance_spot ("player-quest");
        call.timeout (refusals < 0 ? std::chrono::milliseconds (20)
                                   : std::chrono::milliseconds (1000));
        const auto reply = call.async<reply_t> ().result ();
        if (scenario.at ("terminal") == "reply") {
            ASSERT_TRUE (reply);
            EXPECT_EQ (9, reply.value ().value);
            EXPECT_EQ (refusals + 1, attempts);
            EXPECT_EQ (refusals + 1, resolver->reads);
        } else {
            ASSERT_FALSE (reply);
            EXPECT_EQ (scenario.at ("terminal") == "DeadlineExceeded"
                         ? fw::framework_error_kind_t::deadline_exceeded
                         : fw::framework_error_kind_t::unavailable,
                       reply.error_kind ());
            if (refusals >= 0)
                EXPECT_EQ (1, attempts);
        }
    }
}

TEST (ZLinkFrameworkInstanceSpotActivation, ResolverPreservesPendingCreationAuthority)
{
    namespace fw = zlink::framework;
    creating_repository_t repository ("creating-version", 17, "creation-owner", 29);

    fw::runtime::store_location_resolvers_t resolver (repository);
    const auto address = resolver.resolve_spot_address ({}, "player-alice", true).result ();
    ASSERT_TRUE (address);
    ASSERT_TRUE (address.value ());
    EXPECT_EQ ("creating-version", address.value ()->store_version);
    EXPECT_EQ ("player-quest", address.value ()->stable_type);
    EXPECT_EQ (fw::runtime::user_spot_authority_state_t::creating,
               address.value ()->authority_state);
    EXPECT_EQ (zlink::routing_id_t::from ("creation-owner"), address.value ()->node_rid);
    EXPECT_EQ (29u, address.value ()->node_generation);
}

// Application Job Queue: the message that creates an Instance Spot never waits
// for a permit, but its job and memory count until its handler starts.
TEST (ZLinkFrameworkInstanceSpotActivation, FirstRequestCountsWithoutWaitingForPermit)
{
    using namespace std::chrono_literals;
    namespace fw = zlink::framework;
    using queue_t = fw::runtime::application_job_queue_t;
    struct count_t
    {
        std::uint32_t jobs = 0;
        std::uint64_t memory = 0;
        bool operator== (const count_t &) const = default;
    };
    struct observed_t
    {
        std::mutex mutex;
        std::vector<count_t> paused;
        std::vector<count_t> entered;
    };
    auto observed = std::make_shared<observed_t> ();
    auto jobs = std::make_shared<std::shared_ptr<queue_t>> ();
    const auto count = [jobs] {
        return count_t{(*jobs)->snapshot ().queued_application_jobs,
                       (*jobs)->memory_bytes_in_use ()};
    };

    auto app = fw::app_t::create ();
    auto &options = app.add_zlink_framework ();
    options.configure_locations ().owner_lease_renew_interval = 10ms;
    options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    options.configure_locations ().polling_interval = 5ms;
    // One waiting job already pauses the peers, and this limit gives 5% to jobs.
    options.configure_inbound_dispatch ()
      .set_max_queued_application_jobs (1)
      .set_core_hwm_memory_limit_bytes (std::uint64_t{1} << 30);
    options.add_location_store (std::make_shared<fw::runtime::in_memory_location_store_t> ());
    options.add_route_mesh ("counted-first")
      .set_object_role (fw::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from ("counted-first-node"))
      .listen ("tcp://127.0.0.1:0")
      .add_instance_spot_factory<counted_instance_spot_t> (
        "counted-player",
        [observed, count] (fw::instance_spot_context_t context) {
            return std::make_shared<counted_instance_spot_t> (
              std::move (context), [observed, count] {
                  std::lock_guard lock (observed->mutex);
                  observed->entered.push_back (count ());
              });
        },
        [] (auto &factory) { factory.disable_relocation (); });
    {
        // Applying the configuration creates the repository whose clock the startup claim reads.
        app.add_zlink_framework ([] (auto &) {});
        auto services = app.advanced ().services ().build_provider ();
        fw::location_reclaim_test_access_t clock;
        clock.bind (services.get_required<fw::location_repository_t> (),
                    [clock] { clock.advance (fw::location_reclaim_test_access_t::default_wait); });
    }
    char command[] = "counted-first";
    char *argv[] = {command};
    std::atomic_int exit_code{-1};
    std::thread host ([&] { exit_code = app.run (1, argv); });
    auto cleanup = std::unique_ptr<void, std::function<void (void *)>> (
      reinterpret_cast<void *> (1), [&] (void *) {
          app.stop ();
          host.join ();
      });
    const auto ready_deadline = std::chrono::steady_clock::now () + 5s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < ready_deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (app.is_ready ()) << "state=" << static_cast<int> (app.runtime_state ())
                                  << " exit=" << exit_code;
    *jobs = fw::detail::app_test_access_t::application_jobs (app);
    ASSERT_TRUE (*jobs);
    // The queue tells its receive sockets on the thread that counted the job.
    auto flow = (*jobs)->register_receive_flow_socket (
      [observed, count] (fw::application_job_queue_pressure_state_t state) {
          if (state == fw::application_job_queue_pressure_state_t::paused) {
              std::lock_guard lock (observed->mutex);
              observed->paused.push_back (count ());
          }
          return fw::runtime::receive_flow_state_apply_result_t::applied;
      });

    auto provider = app.advanced ().services ().build_provider ();
    fw::location_reclaim_test_access_t::restore_steady_clock (
      provider.get_required<fw::location_repository_t> ());
    auto &client = provider.get_required<fw::route_client_t> ();
    const auto request = [&] (const char *id) {
        return client.request_to_spot (id, traced_request_t{8})
          .instance_spot ("counted-player")
          .in_mesh ("counted-first")
          .timeout (5s)
          .async<traced_reply_t> ()
          .result_for (6s);
    };
    {
        const auto reply = request ("counted-1");
        ASSERT_TRUE (reply && *reply) << (reply && reply->error () ? reply->error ()->what () : "");
        EXPECT_EQ (9, reply->value ().value);
        std::lock_guard lock (observed->mutex);
        ASSERT_EQ (1u, observed->paused.size ());
        EXPECT_EQ (1u, observed->paused.front ().jobs);
        EXPECT_GT (observed->paused.front ().memory,
                   fw::runtime::application_job_memory_base_bytes);
        EXPECT_EQ (std::vector<count_t>{count_t{}}, observed->entered);
    }
    {
        // Both limits are reached, so every job that waits for a permit waits now.
        auto held = (*jobs)->acquire_without_waiting (queue_t::source_kind_t::pausable,
                                                      std::uint64_t{1} << 30);
        (*jobs)->publish_pressure ();
        const auto full = count ();
        const auto reply = request ("counted-2");
        ASSERT_TRUE (reply && *reply) << (reply && reply->error () ? reply->error ()->what () : "");
        std::lock_guard lock (observed->mutex);
        ASSERT_EQ (2u, observed->entered.size ());
        EXPECT_EQ (full, observed->entered.back ());
        held.release_without_handler ();
        (*jobs)->publish_pressure ();
    }
    {
        // The same message form can reach a Spot that another caller created meanwhile.
        namespace rt = fw::runtime;
        const auto native =
          fw::detail::spot_node_runtime_t (
            fw::detail::mesh_node_runtime_t::registrations (app.advanced ().zlink ())
              .front ()
              ->spot_state)
            .native_node ();
        const auto authority = provider.get_required<fw::location_repository_t> ()
                                 .read_authority (rt::spot_authority_key ("counted-1"))
                                 .result ()
                                 .value ();
        const auto &snapshot = std::get<fw::authority_snapshot_t> (authority);
        const auto local = native->status ();
        const auto expires = std::chrono::system_clock::now () + 5s;
        const rt::protocol::instance_spot_activation_header_t activation{
          .target = {.target_node_routing_id = local.routing_id ().to_bytes (),
                     .target_node_generation = local.lifecycle_generation (),
                     .spot_id = "counted-1",
                     .mesh_name = "counted-first",
                     .stable_type = "counted-player",
                     .descriptor_version = "1",
                     .deadline_unix_ms = static_cast<std::uint64_t> (
                       std::chrono::duration_cast<std::chrono::milliseconds> (
                         expires.time_since_epoch ())
                         .count ()),
                     .object_generation = snapshot.object_generation,
                     .authority_owner_generation = snapshot.authority_owner_generation,
                     .owner_id = snapshot.owner.owner_id,
                     .owner_lease_generation =
                       static_cast<std::uint64_t> (snapshot.owner.lease_generation),
                     .store_version = snapshot.store_version,
                     .instance_intent = true},
          .source_node_generation = local.lifecycle_generation (),
          .source_node_routing_id = local.routing_id ().to_bytes (),
          .request = true,
          .operation = {1571, 1},
          .reply_route_id = 1};
        const auto payload = rt::messaging::encode_instance_spot_application (
          {.kind = rt::messaging::message_kind_t::request,
           .message_name = traced_request_t::packet_name,
           .content_type = "application/json"},
          zlink::message_t::from (std::string ("{\"value\":8}")));
        std::size_t paused = 0;
        {
            std::lock_guard lock (observed->mutex);
            paused = observed->paused.size ();
        }
        std::promise<std::uint32_t> replied;
        auto terminal = replied.get_future ();
        ASSERT_TRUE (
          native
            ->activate_instance_spot_remote (
              local.routing_id (), activation, std::nullopt, payload, 5s,
              [&] (auto, auto header, auto) { replied.set_value (header.terminal_result); })
            .result ());
        ASSERT_EQ (std::future_status::ready, terminal.wait_for (6s));
        EXPECT_EQ (static_cast<std::uint32_t> (wire_pb::REQUEST_TERMINAL_RESULT_OK),
                   terminal.get ());
        std::lock_guard lock (observed->mutex);
        std::string seen;
        for (const auto &at : observed->paused)
            seen += " " + std::to_string (at.jobs) + "/" + std::to_string (at.memory);
        ASSERT_EQ (paused + 1, observed->paused.size ()) << "jobs/memory at each pause:" << seen;
        EXPECT_EQ (1u, observed->paused.back ().jobs);
        EXPECT_GT (observed->paused.back ().memory, rt::application_job_memory_base_bytes);
        ASSERT_EQ (3u, observed->entered.size ());
        EXPECT_EQ (count_t{}, observed->entered.back ());
    }
    EXPECT_EQ (count_t{}, count ());
}

TEST (ZLinkFrameworkInstanceSpotActivation, CreatingAuthorityFollowsAttemptAcrossObjectServers)
{
    using namespace std::chrono_literals;
    namespace fw = zlink::framework;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto gate_a = std::make_shared<creation_gate_t> ();
    auto gate_b = std::make_shared<creation_gate_t> ();
    std::atomic_int initializations_a{0};
    std::atomic_int initializations_b{0};
    std::atomic_int received_events{0};
    std::atomic_int failed_requests{0};
    const auto make_app = [&] (std::string routing_id, const auto &gate, auto &initializations) {
        auto app = fw::app_t::create ();
        app.logging ().use_file (routing_id + ".flow").set_min_level (fw::log_level_t::debug);
        auto &options = app.add_zlink_framework ();
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.configure_locations ().polling_interval = 5ms;
        options.add_location_store (store);
        auto mesh = options.add_route_mesh ("creating-follow");
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (routing_id))
          .listen ("tcp://127.0.0.1:0")
          .set_default_request_timeout (500ms)
          .add_instance_spot_factory<gated_instance_spot_t> (
            "gated-player",
            [gate, &initializations, &received_events,
             &failed_requests] (fw::instance_spot_context_t context) {
                return std::make_shared<gated_instance_spot_t> (
                  std::move (context), gate, initializations, received_events, failed_requests);
            },
            [] (auto &factory) { factory.disable_relocation (); });
        return app;
    };
    auto app_a = make_app ("creating-follow-a", gate_a, initializations_a);
    auto app_b = make_app ("creating-follow-b", gate_b, initializations_b);
    char command[] = "creating-follow";
    char *argv[] = {command};
    int exit_a = -1;
    int exit_b = -1;
    std::thread host_a ([&] { exit_a = app_a.run (1, argv); });
    std::thread host_b ([&] { exit_b = app_b.run (1, argv); });
    auto cleanup = std::unique_ptr<void, std::function<void (void *)>> (
      reinterpret_cast<void *> (1), [&] (void *) {
          gate_a->release ();
          gate_b->release ();
          app_a.stop ();
          app_b.stop ();
          host_a.join ();
          host_b.join ();
      });
    const auto ready_deadline = std::chrono::steady_clock::now () + 5s;
    while ((!app_a.is_ready () || !app_b.is_ready ())
           && std::chrono::steady_clock::now () < ready_deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (app_a.is_ready ());
    ASSERT_TRUE (app_b.is_ready ());
    auto provider_a = app_a.advanced ().services ().build_provider ();
    auto provider_b = app_b.advanced ().services ().build_provider ();
    auto &client_a = provider_a.get_required<fw::route_client_t> ();
    auto &client_b = provider_b.get_required<fw::route_client_t> ();
    auto first = std::async (std::launch::async, [&] {
        return client_a.request_to_spot ("same-attempt", traced_request_t{8})
          .instance_spot ("gated-player")
          .in_mesh ("creating-follow")
          .timeout (5s)
          .async<traced_reply_t> ()
          .result_for (6s);
    });
    const auto gate_deadline = std::chrono::steady_clock::now () + 5s;
    bool entered_a = false;
    bool entered_b = false;
    while (std::chrono::steady_clock::now () < gate_deadline) {
        entered_a = gate_a->wait_until_entered (std::chrono::steady_clock::now ());
        entered_b = gate_b->wait_until_entered (std::chrono::steady_clock::now ());
        if (entered_a || entered_b)
            break;
        std::this_thread::yield ();
    }
    ASSERT_NE (entered_a, entered_b);
    auto second = std::async (std::launch::async, [&] {
        auto &client = entered_a ? client_b : client_a;
        return client.request_to_spot ("same-attempt", traced_request_t{8})
          .instance_spot ("gated-player")
          .in_mesh ("creating-follow")
          .timeout (5s)
          .async<traced_reply_t> ()
          .result_for (6s);
    });
    const auto second_read_deadline = std::chrono::steady_clock::now () + 1s;
    while (second.wait_for (0ms) == std::future_status::timeout
           && std::chrono::steady_clock::now () < second_read_deadline)
        std::this_thread::yield ();
    auto request_deadline = std::async (std::launch::async, [&] {
        auto &client = entered_a ? client_b : client_a;
        return client.request_to_spot ("same-attempt", traced_request_t{8})
          .instance_spot ("gated-player")
          .in_mesh ("creating-follow")
          .timeout (150ms)
          .async<traced_reply_t> ()
          .result_for (2s);
    });
    const auto request_result = request_deadline.get ();
    ASSERT_TRUE (request_result.has_value ());
    ASSERT_FALSE (*request_result);
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, request_result->error_kind ());
    auto send_deadline = std::async (std::launch::async, [&] {
        auto &client = entered_a ? client_b : client_a;
        return client.send_to_spot ("same-attempt", traced_event_t{1})
          .instance_spot ("gated-player")
          .in_mesh ("creating-follow")
          .async ()
          .result_for (2s);
    });
    EXPECT_EQ (std::future_status::timeout, send_deadline.wait_for (650ms));
    gate_a->release ();
    gate_b->release ();
    const auto send_result = send_deadline.get ();
    ASSERT_TRUE (send_result.has_value ());
    ASSERT_TRUE (*send_result) << (send_result->error () ? send_result->error ()->what () : "");
    const auto first_result = first.get ();
    const auto second_result = second.get ();
    ASSERT_TRUE (first_result.has_value ());
    ASSERT_TRUE (*first_result) << (first_result->error () ? first_result->error ()->what () : "");
    ASSERT_TRUE (second_result.has_value ());
    ASSERT_TRUE (*second_result) << (second_result->error () ? second_result->error ()->what ()
                                                             : "");
    EXPECT_EQ (9, first_result->value ().value);
    EXPECT_EQ (9, second_result->value ().value);
    EXPECT_EQ (1, initializations_a + initializations_b);

    // Publish the old reservations after startup so the source sees them before
    // a startup scan can reclaim them.
    fw::runtime::provider_location_repository_t repository (*store);
    const auto owner =
      std::get<fw::owner_lease_claimed_t> (
        repository.claim_owner_lease ("ended-creation-owner", 60s).result ().value ())
        .token;
    fw::mesh_node_descriptor_t old;
    old.mesh_name = "creating-follow";
    old.rid = zlink::routing_id_t::from ("ended-creation-target");
    old.lifecycle_generation = 1;
    old.descriptor_revision = 1;
    old.endpoint = "tcp://127.0.0.1:7101";
    old.security_identity = "ended-creation-target";
    old.owner_id = owner.owner_id;
    old.lease_generation = owner.lease_generation;
    old.object_role = fw::object_role_t::server;
    old.state = fw::framework_runtime_state_t::serving;
    old.object_capabilities.push_back ({fw::placement_object_kind_t::instance_spot, "gated-player",
                                        fw::maintenance_policy_kind_t::disabled, false, 2});
    old.capacity.spot_types.push_back (
      {fw::placement_object_kind_t::instance_spot, "gated-player", {0, 0, 2}});
    ASSERT_EQ (fw::location_write_status_t::stored,
               repository.update_mesh_node (old, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    for (const auto *id : {"ended-request", "ended-send"}) {
        fw::object_reserve_request_t reserve;
        reserve.key = {fw::placement_object_kind_t::instance_spot, id};
        reserve.intent.stable_type = "gated-player";
        reserve.target = {old.mesh_name, fw::node_rid_t::from_string (old.rid.to_string ()),
                          old.lifecycle_generation, owner};
        reserve.creating_payload = zlink::framework::test::spot_authority_fixture (reserve, true);
        reserve.capacity_bundle = {
          0, 1,
          fw::spot_type_capacity_delta_t{fw::placement_object_kind_t::instance_spot, "gated-player",
                                         1}};
        ASSERT_TRUE (std::holds_alternative<fw::object_reserved_t> (
          repository.reserve (reserve).result ().value ()));
    }
    ASSERT_TRUE (std::holds_alternative<fw::owner_lease_released_t> (
      repository.release_owner_lease (owner).result ().value ()));

    auto ended_request = client_a.request_to_spot ("ended-request", traced_request_t{10})
                           .instance_spot ("gated-player")
                           .in_mesh ("creating-follow")
                           .timeout (5s)
                           .async<traced_reply_t> ();
    auto ended_send = client_a.send_to_spot ("ended-send", traced_event_t{2})
                        .instance_spot ("gated-player")
                        .in_mesh ("creating-follow")
                        .async ();
    const auto ended_reply = ended_request.result_for (6s);
    const auto ended_submission = ended_send.result_for (1s);
    EXPECT_TRUE (ended_reply && *ended_reply)
      << (ended_reply && ended_reply->error () ? ended_reply->error ()->what () : "");
    if (ended_reply && *ended_reply)
        EXPECT_EQ (11, ended_reply->value ().value);
    EXPECT_TRUE (ended_submission && *ended_submission)
      << (ended_submission && ended_submission->error () ? ended_submission->error ()->what ()
                                                         : "send did not complete");

    for (const auto *id : {"ended-request", "ended-send"}) {
        SCOPED_TRACE (id);
        const auto deadline = std::chrono::steady_clock::now () + 2s;
        const auto key = fw::runtime::spot_authority_key (id);
        for (;;) {
            const auto read = repository.read_authority (key).result ().value ();
            const auto *snapshot = std::get_if<fw::authority_snapshot_t> (&read);
            if (snapshot && snapshot->allocation.state == fw::placement_allocation_state_t::active
                && (std::string_view (id) != "ended-send" || received_events >= 3)) {
                EXPECT_NE (owner.owner_id, snapshot->owner.owner_id);
                EXPECT_GT (snapshot->object_generation, 1u);
                break;
            }
            if (std::chrono::steady_clock::now () >= deadline) {
                ADD_FAILURE () << "target activation did not finish";
                break;
            }
            std::this_thread::sleep_for (5ms);
        }
    }
    EXPECT_EQ (3, initializations_a + initializations_b);
    EXPECT_EQ (3, received_events.load ());

    const auto before = initializations_a + initializations_b;
    for (int n = 1; n <= 2; ++n) {
        const auto failed = client_a.request_to_spot ("terminal-request", traced_request_t{42})
                              .instance_spot ("gated-player")
                              .in_mesh ("creating-follow")
                              .timeout (5s)
                              .async<traced_reply_t> ()
                              .result_for (6s);
        ASSERT_TRUE (failed);
        ASSERT_FALSE (*failed);
        ASSERT_TRUE (failed->error ());
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, failed->error ()->kind ());
        EXPECT_STREQ ("nested request failed", failed->error ()->what ());
        EXPECT_EQ (n, failed_requests.load ());
        EXPECT_EQ (before + 1, initializations_a + initializations_b);
    }
}

class missing_after_invalidate_resolver_t final
    : public zlink::framework::runtime::spot_address_resolver_t
{
  public:
    zlink::framework::task_t<std::optional<zlink::framework::runtime::spot_address_t>>
    resolve_spot_address (std::string, std::string) override
    {
        if (fail_read)
            throw zlink::framework::framework_exception_t (
              zlink::framework::framework_error_kind_t::unavailable, "authority refresh failed");
        if (!cached)
            ++authority_reads;
        return zlink::framework::task_t<std::optional<zlink::framework::runtime::spot_address_t>> (
          zlink::framework::result_t<
            std::optional<zlink::framework::runtime::spot_address_t>>::success (cached));
    }

    void invalidate_spot_address (std::string_view) override { cached.reset (); }

    void invalidate_all_routes_after_store_recovery () override { cached.reset (); }

    std::optional<zlink::framework::runtime::spot_address_t> cached;
    std::atomic<int> authority_reads{0};
    bool fail_read = false;
};

void request_after_refusal (bool fail_read)
{
    namespace fw = zlink::framework;
    namespace rt = zlink::framework::runtime;
    const rt::messaging::request_failure_mapper_t mapper;
    const auto refusal = *mapper.target_failure_reply (
      fw::framework_error_kind_t::unavailable,
      static_cast<std::uint32_t> (rt::protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED));
    const auto refused = std::make_exception_ptr (mapper.reply_header_exception (
      refusal.terminal_result, refusal.failure_code, "Instance Spot request"));
    fw::serializer_registry_t serializers;
    auto builder = fw::test::runtime_failure_builder ();
    auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    auto resolver = std::make_shared<missing_after_invalidate_resolver_t> ();
    runtime.bind_spot_address_resolver (resolver);
    const auto rid = zlink::routing_id_t::from ("target");
    int attempts = 0;
    runtime.bind_instance_spot_activator (
      [] (const auto &, const auto &, const auto &, const auto &, auto, auto, const auto &,
          std::chrono::system_clock::time_point) -> fw::task_t<fw::result_t<void>> {
          ADD_FAILURE () << "a request cannot become a send";
          co_return fw::result_t<void>::failure (fw::framework_error_kind_t::internal_failure,
                                                 "send");
      },
      [&] (const auto &, const auto &, const auto &, std::string, auto, auto &request,
           auto) -> fw::request_task_t<zlink::message_t> {
          if (attempts++ == 0) {
              resolver->fail_read = fail_read;
              request.selected_run.emplace (rid, 1);
              auto admitted = std::make_shared<fw::task_completion_source_t<void>> ();
              admitted->complete (fw::result_t<void>::success ());
              return fw::request_task_t<zlink::message_t> (
                fw::task_t<zlink::message_t> (
                  fw::detail::result_access_t::failure<zlink::message_t> (refused)),
                admitted);
          }
          EXPECT_TRUE (request.excluded_runs.contains ({rid.to_hex (), 1}));
          EXPECT_FALSE (request.excluded_runs.contains ({rid.to_hex (), 2}));
          return fw::request_task_t<zlink::message_t> (
            fw::result_t<zlink::message_t>::success (fw::detail::encoded_payload_to_raw (
              serializers.get<reply_t> ().serialize (reply_t{9}))));
      });
    const auto reply = builder.route_client (serializers)
                         .request_to_spot ("player-alice", request_t{1})
                         .instance_spot ("player-quest")
                         .async<reply_t> ()
                         .result ();
    if (fail_read) {
        ASSERT_FALSE (reply);
        ASSERT_TRUE (reply.error ());
        EXPECT_STREQ ("authority refresh failed", reply.error ()->what ());
        EXPECT_EQ (1, attempts);
    } else {
        EXPECT_TRUE (reply);
        EXPECT_EQ (2, attempts);
    }
}

TEST (ZLinkFrameworkInstanceSpotActivation, FirstRequestExcludesOnlyTheRefusingRun)
{
    request_after_refusal (false);
}

TEST (ZLinkFrameworkInstanceSpotActivation, AuthorityReadFailureAfterRefusalEndsTheRequest)
{
    request_after_refusal (true);
}

// Spot address messaging §5: a request completes terminal-once. A fence refusal
// that failed admission is already the caller's terminal, so the operation's later
// physical terminal ends the operation instead of continuing as cold activation.
TEST (ZLinkFrameworkInstanceSpotActivation, FenceRefusalAfterPublicTerminalDoesNotColdActivate)
{
    namespace messaging = zlink::framework::runtime::messaging;
    using zlink::framework::framework_error_kind_t;
    using zlink::framework::runtime::spot_address_t;

    const messaging::request_failure_mapper_t mapper;
    const auto refusal = *mapper.target_failure_reply (
      framework_error_kind_t::unavailable,
      static_cast<std::uint32_t> (
        zlink::framework::runtime::protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
    const auto refused = std::make_exception_ptr (mapper.reply_header_exception (
      refusal.terminal_result, refusal.failure_code, "Instance Spot request"));

    zlink::framework::serializer_registry_t serializers;
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    const auto resolver = std::make_shared<missing_after_invalidate_resolver_t> ();
    resolver->cached =
      spot_address_t{"gamequest", zlink::routing_id_t::from ("quest-mission"), "player-alice", 7};
    runtime.bind_spot_address_resolver (resolver);
    zlink::framework::task_completion_source_t<zlink::message_t> physical_reply;
    std::atomic<int> activations{0};
    runtime.bind_instance_spot_activator (
      [] (const auto &, const auto &, const auto &, const auto &, auto, auto, const auto &,
          std::chrono::system_clock::time_point)
        -> zlink::framework::task_t<zlink::framework::result_t<void>> {
          co_return zlink::framework::result_t<void>::failure (
            framework_error_kind_t::internal_failure, "unused one-way activation");
      },
      [&] (const auto &, const auto &, const auto &, std::string, auto, const auto &,
           auto) -> zlink::framework::request_task_t<zlink::message_t> {
          if (activations++ != 0)
              return zlink::framework::request_task_t<zlink::message_t> (
                zlink::framework::result_t<zlink::message_t>::success (
                  zlink::framework::detail::encoded_payload_to_raw (
                    serializers.get<reply_t> ().serialize (reply_t{9}))));
          // The owner refused the fence before admission; the physical reply stays open.
          auto admitted = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
          admitted->complete (zlink::framework::detail::result_access_t::failure<void> (refused));
          return zlink::framework::request_task_t<zlink::message_t> (physical_reply.task (),
                                                                     admitted);
      });

    auto pending = builder.route_client (serializers)
                     .request_to_spot ("player-alice", request_t{1})
                     .instance_spot ("player-quest")
                     .async<reply_t> ();
    const auto reply = pending.result ();
    ASSERT_FALSE (reply);
    EXPECT_EQ (framework_error_kind_t::unavailable, reply.error_kind ());
    physical_reply.complete (
      zlink::framework::detail::result_access_t::failure<zlink::message_t> (refused));
    // Waits for the operation's own terminal (no sleep).
    (void) zlink::framework::detail::request_task_access_t::physical_reply (pending).result ();
    EXPECT_EQ (1, activations.load ()) << "cold activation ran after the public terminal";
    EXPECT_EQ (0, resolver->authority_reads.load ());
    EXPECT_FALSE (resolver->cached) << "the refused route is invalidated for the next call";
}

TEST (ZLinkFrameworkInstanceSpotActivation, RetiredOwnerRequestCompletesWithUnavailableTerminal)
{
    namespace host = zlink::framework::runtime::host;
    namespace messaging = zlink::framework::runtime::messaging;

    zlink::framework::serializer_registry_t serializers;
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    auto mesh = builder.add_route_mesh ("retired-owner");
    auto runtime = zlink::framework::detail::spot_node_runtime_t::from (builder, "retired-owner");
    ASSERT_TRUE (runtime);
    zlink::framework::detail::channel_runtime_t::from (builder.message_bus ())
      .bind_serializers (serializers);
    runtime->set_route_client (builder.route_client (serializers));

    zlink::framework::service_collection_t services;
    services.add_singleton<zlink::framework::detail::actor_gateway_runtime_t> ();
    auto provider = services.build_provider ();

    const auto reply_host = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "retired-owner",
                              .node_routing_id =
                                zlink::routing_id_t::from ("retired-owner-reply").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures =
                 std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    std::vector<zlink::message_t> reply_parts;
    host::receive_record_t record{
      .kind = host::record_kind_t::spot_request,
      .domain = host::ready_domain_t::application,
      .spot_route =
        zlink::framework::runtime::protocol::spot_route_fence_t{"retired-spot", 1, {}, 1, 1, 1}};
    record.reply_token.host = reply_host;
    record.reply_token.local_reply = [&reply_parts] (const std::vector<zlink::message_t> &parts) {
        reply_parts = parts;
        return true;
    };
    const host::ready_record_t owner{.owner_kind = host::owner_kind_t::spot,
                                     .domain = host::ready_domain_t::application,
                                     .spot_id = "retired-spot"};
    messaging::envelope_codec_t codec;
    auto encoded = codec.encode_parts (
      messaging::envelope_header_t{.kind = messaging::message_kind_t::request,
                                   .channel_name = "retired-owner",
                                   .message_name = traced_request_t::packet_name,
                                   .correlation_id = "retired-request"},
      traced_request_t{7}, serializers);
    auto request_parts = std::move (encoded).take_items ();

    EXPECT_TRUE (runtime->dispatch_mesh_record (
      owner, record, request_parts,
      zlink::framework::runtime::decode_mesh_record_header (record, request_parts, false).value (),
      provider, serializers));
    ASSERT_EQ (2u, reply_parts.size ());
    const auto reply_header = codec.decode_header (messaging::message_parts_t (reply_parts));
    ASSERT_TRUE (reply_header);
    EXPECT_EQ (messaging::message_kind_t::error, reply_header.value ().kind);
    EXPECT_EQ ("unavailable", reply_header.value ().error_code.value_or (""));
    EXPECT_EQ ("Spot route owner is no longer registered",
               reply_header.value ().error_message.value_or (""));
    /* Framework-generated route errors carry the zlink.origin=framework
     * marker so callers can tell them apart from application errors. */
    const auto &reply_metadata = reply_header.value ().metadata;
    const auto origin = reply_metadata.find ("zlink.origin");
    ASSERT_NE (origin, reply_metadata.end ());
    EXPECT_EQ ("framework", origin->second);
    EXPECT_TRUE (messaging::has_framework_origin (reply_metadata));
}
} // namespace

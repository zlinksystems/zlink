/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/locations/in_memory_store_providers.hpp"
#include "allocation_counter.hpp"
#include "creation_counter.hpp"
#include <zlink/framework.hpp>
#include "runtime/client_server/client_server_location_runtime.hpp"
#include "runtime/client_server/raw_client_server_owner.hpp"
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/stateful_object_sync.hpp"
#include <gtest/gtest.h>

#include <array>
#include <future>
#include <thread>
#include <cstdio>
#include <limits>
#include <memory>
#include <optional>

namespace zlink::framework::runtime::client_server
{
struct client_server_location_runtime_test_access_t
{
    static auto drain (client_server_location_runtime_t &runtime,
                       std::shared_ptr<raw_client_server_server_t> server)
    {
        return runtime.drain_server_owner (std::move (server), "receive");
    }
};
} // namespace zlink::framework::runtime::client_server

namespace
{
namespace fw = zlink::framework;
namespace host = fw::runtime::host;
namespace mesh = fw::runtime::mesh;
namespace wire = fw::runtime::protocol;
namespace stateful = fw::runtime::stateful;

std::shared_ptr<host::public_host_runtime_t> make_host ()
{
    auto runtime = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "receive-allocation",
                              .node_routing_id = {'n'},
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ()}});
    return runtime;
}

mesh::service_mailbox_record_t infrastructure_record (std::vector<std::uint8_t> bytes)
{
    std::vector<zlink::message_t> parts;
    parts.push_back (zlink::message_t::from (bytes));
    return mesh::service_mailbox_record_t::from_parts (
      "control", mesh::service_mailbox_domain_t::infrastructure, std::move (parts), {'s'}, {}, 1);
}

wire::message_follow_notice_t notice ()
{
    wire::actor_route_fence_t source{.actor_id = "actor",
                                     .object_generation = 1,
                                     .target_node_routing_id = {'s'},
                                     .target_node_generation = 1,
                                     .authority_owner_generation = 1,
                                     .owner_lease_generation = 1};
    auto target = source;
    target.target_node_routing_id = {'n'};
    target.authority_owner_generation = 2;
    return {.source = source, .target = target, .hop_count = 1, .original_operation = {1, 1}};
}

TEST (ReceiveAllocations, EmptyTurnDoesNotBuildInfrastructureDispatchStorage)
{
    auto runtime = make_host ();
    unsigned callbacks = 0;
    const auto expected = notice ();
    runtime->configure_message_follow_handler ([&] (const auto &received) {
        EXPECT_EQ (received, expected);
        ++callbacks;
    });
    runtime->start ();
    const auto enqueue = [&] {
        ASSERT_TRUE (runtime->transport ().mailbox ().try_enqueue (
          infrastructure_record (wire::encode_message_follow (expected))));
    };
    const auto dispatch = [&] {
        return runtime->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false)
          .result ();
    };
    enqueue ();
    ASSERT_EQ (dispatch ().value (), 1u);
    ASSERT_EQ (dispatch ().value (), 0u);
    enqueue ();
    std::optional<fw::result_t<std::size_t>> result;
    const auto infrastructure =
      fw::tests::measure_allocations ([&] { result.emplace (dispatch ()); });
    ASSERT_TRUE (*result);
    EXPECT_EQ (result->value (), 1u);
    const auto empty = fw::tests::measure_allocations ([&] { result.emplace (dispatch ()); });
    ASSERT_TRUE (*result);
    EXPECT_EQ (result->value (), 0u);
    EXPECT_EQ (callbacks, 2u);
    EXPECT_EQ (runtime->transport ().mailbox ().pending_messages (
                 mesh::service_mailbox_domain_t::infrastructure),
               0u);
    // The real control-record path supplies the platform's storage baseline.
    // An empty receive turn has no infrastructure operation to retain.
    EXPECT_LT (empty.largest, infrastructure.largest);
    std::printf ("receive allocation bytes: infrastructure=%zu/%zu/%zu "
                 "empty=%zu/%zu/%zu\n",
                 infrastructure.count, infrastructure.bytes, infrastructure.largest, empty.count,
                 empty.bytes, empty.largest);
    runtime->close ();
}

void verify_infrastructure_claim_across_suspension (std::size_t bind_count)
{
    auto runtime = make_host ();
    const auto rid = zlink::routing_id_t::from (std::vector<std::uint8_t>{'n'});
    const stateful::object_ref_t actor{stateful::object_kind_t::actor, "actor",         1, 1,
                                       "receive-allocation",           rid.to_string ()};
    const auto created = fw::test::begin_reserved_object (runtime->objects (), actor, "actor", {});
    ASSERT_EQ (created.error, stateful::stateful_error_t::none);
    ASSERT_EQ (runtime->objects ().commit_create (created.attempt),
               stateful::stateful_error_t::none);
    fw::task_completion_source_t<std::optional<fw::location_owner_token_t>> owner;
    unsigned owner_calls = 0;
    unsigned bind_calls = 0;
    unsigned follow_calls = 0;
    runtime->configure_message_follow_handler ([&] (const auto &) {
        EXPECT_EQ (bind_calls, bind_count);
        ++follow_calls;
    });
    runtime->configure_bound_session_operations (
      {.session_owner =
         [&] (const auto &, auto) {
             ++owner_calls;
             return owner.task ();
         },
       .bind =
         [&] (const auto &, const auto &, auto, const auto &, auto) {
             ++bind_calls;
             using bind_result_t = host::bound_session_bind_operation_result_t;
             return fw::task_t<bind_result_t> (fw::result_t<bind_result_t>::success (
               bind_result_t{stateful::stateful_error_t::none, std::nullopt}));
         },
       .send =
         [] (const auto &, const auto &, auto, auto *) {
             ADD_FAILURE () << "unexpected bound Session send";
             return fw::task_t<void> (fw::result_t<void>::failure (
               fw::framework_error_kind_t::unavailable, "unexpected bound Session send"));
         },
       .replaced = [] (const auto &) { ADD_FAILURE () << "unexpected Session replacement"; },
       .commit_relocation_route =
         [] (const auto &, const auto &, const auto &) {
             ADD_FAILURE () << "unexpected relocation commit";
             return false;
         },
       .prepare_relocation_target_route =
         [] (const auto &, auto) {
             ADD_FAILURE () << "unexpected relocation preparation";
             return false;
         }});
    runtime->start ();
    const wire::bound_session_bind_t bind{.correlation = 1,
                                          .actor = {.actor_id = "actor",
                                                    .object_generation = 1,
                                                    .target_node_routing_id = {'n'},
                                                    .target_node_generation = 1,
                                                    .authority_owner_generation = 1,
                                                    .owner_lease_generation = 1},
                                          .session_routing_id = {'s'},
                                          .binding = {.generation = 1}};
    for (std::size_t index = 0; index < bind_count; ++index) {
        ASSERT_TRUE (runtime->transport ().mailbox ().try_enqueue (
          infrastructure_record (wire::encode_bound_session_bind (bind))));
    }
    auto running = runtime->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false);
    EXPECT_FALSE (running.await_ready ());
    EXPECT_EQ (owner_calls, 1u);
    EXPECT_EQ (bind_calls, 0u);
    auto &mailbox = runtime->transport ().mailbox ();
    ASSERT_TRUE (
      mailbox.try_enqueue (infrastructure_record (wire::encode_message_follow (notice ()))));
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::infrastructure), 1u);
    EXPECT_FALSE (mailbox.try_claim_owner (mesh::service_mailbox_domain_t::infrastructure,
                                           "control", 1, std::numeric_limits<std::size_t>::max ()));
    ASSERT_TRUE (owner.complete (fw::result_t<std::optional<fw::location_owner_token_t>>::success (
      fw::location_owner_token_t{"session-owner", 1})));
    const auto settled = running.result ();
    ASSERT_TRUE (settled);
    // Suspension may exhaust this turn's budget. Drive the next bounded turn
    // and wait for its completion before checking the entire queued sequence.
    const auto remaining =
      runtime->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false).result ();
    ASSERT_TRUE (remaining);
    EXPECT_EQ (settled.value () + remaining.value (), bind_count + 1);
    EXPECT_EQ (owner_calls, bind_count);
    EXPECT_EQ (bind_calls, bind_count);
    EXPECT_EQ (follow_calls, 1u);
    EXPECT_EQ (runtime->transport ().mailbox ().pending_messages (
                 mesh::service_mailbox_domain_t::infrastructure),
               0u);
    runtime->close ();
}

TEST (ReceiveAllocations, InfrastructureDispatchRetainsItsClaimAcrossSuspension)
{
    verify_infrastructure_claim_across_suspension (1);
}

TEST (ReceiveAllocations, InfrastructureDispatchContinuesAfterAnExhaustedClaim)
{
    verify_infrastructure_claim_across_suspension (
      fw::runtime::dispatch_limits::receive_batch_messages);
}

TEST (ReceiveAllocations, InfrastructureFrameFailureReleasesTheClaim)
{
    for (const std::size_t offset : {0u, 1u}) {
        auto runtime = make_host ();
        runtime->start ();
        const auto enqueue = [&] {
            ASSERT_TRUE (runtime->transport ().mailbox ().try_enqueue (
              infrastructure_record (wire::encode_message_follow (notice ()))));
        };
        const auto dispatch = [&] {
            return runtime->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false)
              .result ();
        };
        enqueue ();
        ASSERT_EQ (dispatch ().value (), 1u);
        enqueue ();
        std::array<fw::tests::allocation_event_t, 128> events{};
        fw::tests::allocation_event_log_t log{events.data (), events.size ()};
        fw::tests::allocation_event_log = &log;
        std::optional<fw::result_t<std::size_t>> calibrated;
        const auto measurement =
          fw::tests::measure_allocations ([&] { calibrated.emplace (dispatch ()); });
        fw::tests::allocation_event_log = nullptr;
        ASSERT_TRUE (*calibrated);
        ASSERT_EQ (calibrated->value (), 1u);
        ASSERT_FALSE (log.overflow);
        std::size_t frame = 0;
        while (frame < log.count && events[frame].size != measurement.largest)
            ++frame;
        ASSERT_LT (frame + offset, log.count);
        // Calibrate the actual active infrastructure workspace, then fail its
        // frame allocation and the following promise-state allocation separately.
        enqueue ();
        fw::tests::allocations_before_failure = frame + offset;
        const auto failed = dispatch ();
        const bool injected = !fw::tests::allocations_before_failure.has_value ();
        fw::tests::allocations_before_failure.reset ();
        ASSERT_TRUE (injected);
        EXPECT_FALSE (failed);
        enqueue ();
        auto &mailbox = runtime->transport ().mailbox ();
        auto next =
          mailbox.try_claim_owner (mesh::service_mailbox_domain_t::infrastructure, "control", 1,
                                   std::numeric_limits<std::size_t>::max ());
        ASSERT_TRUE (next != nullptr) << "allocation failure retained the previous claim";
        EXPECT_TRUE (mailbox.release (*next));
        runtime->close ();
    }
}
TEST (ReceiveAllocations, IdleSpotManagementOwnsOnlyItsReadyResult)
{
    using next_t = std::optional<std::chrono::steady_clock::time_point>;
    auto state = fw::test::runtime_failure_fixture<fw::detail::spot_node_builder_state_t> (
      "receive-management");
    fw::detail::spot_node_runtime_t runtime (state);
    ASSERT_FALSE (runtime.advance_management_async (false).result ().value ());
    for (const bool include_next : {false, true}) {
        std::optional<fw::result_t<next_t>> expected;
        const auto baseline = fw::tests::measure_allocations ([&] {
            fw::task_t<next_t> ready (fw::result_t<next_t>::success (std::nullopt));
            expected.emplace (ready.result ());
        });
        std::optional<fw::result_t<next_t>> result;
        const auto actual = fw::tests::measure_allocations ([&] {
            auto pending = runtime.advance_management_async (include_next);
            EXPECT_TRUE (pending.await_ready ());
            result.emplace (pending.result ());
        });
        ASSERT_TRUE (*result);
        EXPECT_EQ (result->value (), expected->value ());
        EXPECT_EQ (actual.count, baseline.count);
        EXPECT_EQ (actual.bytes, baseline.bytes);
        std::printf ("idle management next=%d actual=%zu/%zu ready=%zu/%zu\n", include_next,
                     actual.count, actual.bytes, baseline.count, baseline.bytes);
    }
}

TEST (ReceiveAllocations, PendingManagementKeepsTemporaryOwnerState)
{
    auto state = fw::test::runtime_failure_fixture<fw::detail::spot_node_builder_state_t> (
      "pending-management");
    std::promise<void> entered, release;
    auto released = release.get_future ();
    std::thread blocker ([&] {
        state->lane
          .run ([&] {
              entered.set_value ();
              released.wait ();
          })
          .get ();
    });
    entered.get_future ().get ();
    // The temporary facade disappears while the state-lane snapshot is pending.
    auto pending = fw::detail::spot_node_runtime_t (state).next_management_activity_async ();
    const bool suspended = !pending.await_ready ();
    release.set_value ();
    blocker.join ();
    const auto result = pending.result ();
    EXPECT_TRUE (suspended);
    ASSERT_TRUE (result);
    EXPECT_FALSE (result.value ());
}
} // namespace

namespace
{
struct receive_send_t
{
    static constexpr const char *packet_name = "receive.send";
};
} // namespace

template <> struct zlink::json::dto_traits<receive_send_t>
{
    static constexpr auto fields = std::tuple{};
};

namespace
{
struct receive_handler_t
{
    using message_type = receive_send_t;
    void handle (const receive_send_t &) { ++calls; }
    inline static unsigned calls = 0;
};

TEST (ReceiveAllocations, AutomaticClientServerSendRecordHasFixedAllocationCount)
{
    fw::tests::verify_creation_counter_controls ();
    namespace cs = fw::runtime::client_server;
    auto app = fw::app_t::create ();
    app.add_zlink_framework ([] (fw::zlink_framework_options_t &options) {
        options.add_location_store (std::make_shared<fw::runtime::in_memory_location_store_t> ());
        options.handlers ().group ("receive").add_send<receive_handler_t> ();
        options.add_client_server_channel ("receive").server ().listen ().add_handler_group (
          "receive");
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = dynamic_cast<cs::client_server_location_runtime_t &> (
      provider.get_required<fw::client_server_runtime_t> ());
    auto context = std::make_shared<zlink::context_t> ();
    cs::raw_client_server_server_options_t options{{.channel_name = "receive",
                                                    .server_routing_id = {'r'},
                                                    .advertised_endpoint = "tcp://127.0.0.1:*"}};
    options.runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ();
    auto server = std::make_shared<cs::raw_client_server_server_t> (options, context);
    server->mailbox ().bind_application_dispatch ({}, [] (const std::string &) {});
    boost::asio::io_context executor;
    receive_handler_t::calls = 0;
    const auto dispatch = [&] {
        executor.restart ();
        bool completed = false;
        bool succeeded = false;
        auto work = [&] () -> boost::asio::awaitable<void> {
            const auto result =
              co_await cs::client_server_location_runtime_test_access_t::drain (runtime, server);
            completed = true;
            succeeded = static_cast<bool> (result);
        };
        boost::asio::co_spawn (executor, work (), [&] (std::exception_ptr error) {
            if (error)
                succeeded = false;
        });
        executor.run ();
        return completed && succeeded;
    };
    const auto enqueue = [&] {
        std::vector<zlink::message_t> parts;
        parts.push_back (zlink::message_t::from ("header"));
        parts.push_back (zlink::message_t::from ("{}"));
        auto record = mesh::service_mailbox_record_t::from_parts (
          "receive", mesh::service_mailbox_domain_t::application, std::move (parts));
        record.envelope_header.kind = fw::runtime::messaging::message_kind_t::command;
        record.envelope_header.message_name = "receive.send";
        record.envelope_header.content_type = "application/json";
        return server->mailbox ().try_enqueue (std::move (record));
    };
    // Measures one received record through FIFO claim, handler, terminal and release.
    // Enqueue, socket ingress and provider setup are excluded; the drain runs on this thread.
    ASSERT_TRUE (enqueue ());
    ASSERT_TRUE (dispatch ());
    fw::tests::creation_counts_t single{};
    unsigned expected_calls = 1;
    for (const unsigned records : {1u, 4u, 7u}) {
        fw::tests::creation_counts_t created{};
        for (unsigned record = 0; record != records; ++record) {
            ASSERT_TRUE (enqueue ());
            bool succeeded = false;
#if defined(ZLINK_TEST_COUNT_NATIVE_COPIES)
            fw::tests::native_call_scope_t native;
#endif
            const auto before = fw::tests::creation_counts ();
            const auto actual = fw::tests::measure_allocations ([&] { succeeded = dispatch (); });
            const auto delta = fw::tests::creation_counts () - before;
            created.shared_states += delta.shared_states;
            created.coroutine_states += delta.coroutine_states;
            created.payload_copies += delta.payload_copies;
            ASSERT_TRUE (succeeded);
#if defined(ZLINK_TEST_COUNT_NATIVE_COPIES)
            EXPECT_EQ (native[6], 0u);
#endif
#if defined(__GLIBCXX__)
            // Spec-independent regression budget measured with libstdc++, not a spec property.
            // dto_traits removed one ready state from the former budget of 24 (#2751).
            // The per-dispatch handler is one make_shared instead of a transient
            // unique_ptr plus its shared_ptr control block (#4145).
            // Structural tokens no longer grow the nlohmann lexer token buffer (#4354).
            // Claim slot metadata lives in one slot array instead of three parallel arrays.
            // A handler that completes inline needs no coroutine frame, shared result state or
            // type-erased terminal in invoke_on_handler_executor (#56).
            EXPECT_EQ (actual.count, 15u);
#endif
            EXPECT_EQ (receive_handler_t::calls, ++expected_calls);
            EXPECT_EQ (
              server->mailbox ().pending_messages (mesh::service_mailbox_domain_t::application),
              0u);
        }
        if (records == 1) {
            single = created;
            // dispatch_server_record -> dispatch_send_on_handler_executor: two coroutine
            // states, no other task state. invoke_on_handler_executor returns inline.
            EXPECT_EQ (single.shared_states, 2u);
            EXPECT_EQ (single.coroutine_states, 2u);
        }
        EXPECT_EQ (created.payload_copies, 0u);
        std::printf ("receive creations: records=%u shared=%zu coroutine=%zu copies=%zu\n", records,
                     created.shared_states, created.coroutine_states, created.payload_copies);
        // A repeated record follows the same claim/handler/terminal/release path.
        EXPECT_EQ (created.shared_states, single.shared_states + 2u * (records - 1));
        EXPECT_EQ (created.coroutine_states, single.coroutine_states + 2u * (records - 1));
    }
    server->close ();
}
} // namespace

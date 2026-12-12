/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/json.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <channel-header-v1.pb.h>
#include "runtime/mesh/mesh_node_host_service.hpp"
#include <zlink/framework.hpp>
#include "runtime/channels/route_handler_invoker.hpp"
#include "runtime/channels/route_packet_dispatcher.hpp"
#include "runtime/mesh/mesh_record_dispatcher.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/codecs/serializer_test_access.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "../support/allocation_counter.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "../support/loopback_tcp_endpoint.hpp"
#include "../support/cpp_source_root.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <new>
#include <optional>
#include <sstream>
#include <thread>
#include <tuple>
#include <utility>

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
namespace zlink::framework::detail
{
extern thread_local runtime::offload_executor_t *blocking_call_executor_for_tests;
}
#endif

namespace
{
using namespace zlink::framework;
using channel_header_proto_t = zlink::framework::channel::v1::ChannelHeader;

std::string encode_channel_header_proto (const channel_header_proto_t &header)
{
    std::string bytes;
    if (!header.SerializeToString (&bytes))
        throw std::runtime_error ("test ChannelHeader protobuf cannot be encoded");
    return bytes;
}

struct task_registration_probe_t
{
    struct promise_type
    {
        explicit promise_type (std::atomic_bool &resumed) : resumed (resumed) {}

        task_registration_probe_t get_return_object ()
        {
            return task_registration_probe_t{
              std::coroutine_handle<promise_type>::from_promise (*this)};
        }
        std::suspend_always initial_suspend () noexcept { return {}; }
        std::suspend_always final_suspend () noexcept { return {}; }
        void return_void () noexcept { resumed.store (true, std::memory_order_release); }
        void unhandled_exception () noexcept { std::terminate (); }

        std::atomic_bool &resumed;
    };

    using handle_t = std::coroutine_handle<promise_type>;

    explicit task_registration_probe_t (handle_t value) : handle (value) {}
    task_registration_probe_t (task_registration_probe_t &&other) noexcept : handle (other.handle)
    {
        other.handle = {};
    }
    task_registration_probe_t (const task_registration_probe_t &) = delete;
    task_registration_probe_t &operator= (const task_registration_probe_t &) = delete;
    task_registration_probe_t &operator= (task_registration_probe_t &&) = delete;
    ~task_registration_probe_t ()
    {
        if (handle)
            handle.destroy ();
    }

    handle_t handle;
};

task_registration_probe_t task_registration_probe (std::atomic_bool &resumed)
{
    co_return;
}

task_t<void> eager_registration_child (bool &child_started)
{
    child_started = true;
    co_return;
}

task_t<void> eager_registration_parent (bool &parent_started, bool &child_started)
{
    parent_started = true;
    co_await eager_registration_child (child_started);
}

template <typename TState>
std::shared_ptr<detail::task_wait_registration_t>
make_continuation_registration (TState &state, std::coroutine_handle<> continuation)
{
    detail::task_scheduler_t scheduler = [] (std::function<void ()> &&work) { work (); };
    if constexpr (requires (TState &candidate, std::coroutine_handle<> handle,
                            detail::task_scheduler_t resume) {
                      candidate.set_continuation (handle, std::move (resume));
                  }) {
        return std::make_shared<detail::task_wait_registration_t> (continuation,
                                                                   std::move (scheduler));
    } else {
        return std::make_shared<detail::task_wait_registration_t> ();
    }
}

template <typename TTask>
inline constexpr bool has_task_promise_registration_v =
  requires (typename TTask::promise_type &promise) { promise.continuation_registration (); };

template <typename TState, typename TRegistration>
std::size_t
measure_continuation_link_allocations (TState &state,
                                       const std::shared_ptr<TRegistration> &registration,
                                       std::coroutine_handle<> continuation)
{
    detail::task_scheduler_t scheduler = [] (std::function<void ()> &&work) { work (); };
    if constexpr (requires (TState &candidate, const std::shared_ptr<TRegistration> &prepared,
                            std::coroutine_handle<> handle, detail::task_scheduler_t resume) {
                      prepared->prepare (handle, resume);
                      candidate.set_continuation (prepared);
                  }) {
        registration->prepare (continuation, std::move (scheduler));
        return zlink::framework::tests::count_allocations (
          [&] { state.set_continuation (registration); });
    } else {
        return zlink::framework::tests::count_allocations (
          [&] { state.set_continuation (continuation, std::move (scheduler)); });
    }
}

TEST (TaskContinuationRegistration, ReservesBeforeEagerStartAndLinksWithoutAllocation)
{
    bool parent_started = false;
    bool child_started = false;

    auto &allocations_before_failure = zlink::framework::tests::allocations_before_failure;
    constexpr bool has_promise_registration = has_task_promise_registration_v<task_t<void>>;
    allocations_before_failure = has_promise_registration ? 1 : 2;
    bool allocation_failed = false;
    try {
        auto task = eager_registration_parent (parent_started, child_started);
        (void) task;
    }
    catch (const std::bad_alloc &) {
        allocation_failed = true;
    }
    const bool injected = !allocations_before_failure.has_value ();
    allocations_before_failure.reset ();

    EXPECT_TRUE (allocation_failed);
    EXPECT_TRUE (injected);
    EXPECT_FALSE (parent_started);
    EXPECT_FALSE (child_started);

    auto state = std::make_shared<detail::task_shared_state_t<void>> ();
    std::atomic_bool resumed{false};
    auto continuation = task_registration_probe (resumed);
    auto registration = make_continuation_registration (*state, continuation.handle);
    EXPECT_EQ (0u,
               measure_continuation_link_allocations (*state, registration, continuation.handle));
    EXPECT_TRUE (state->complete (result_t<void>::success ()));
    EXPECT_TRUE (resumed.load (std::memory_order_acquire));
}

struct suspended_route_state_t
{
    task_completion_source_t<void> handler_release;
    task_completion_source_t<void> filter_release;
    std::promise<void> first_pipeline;
    std::atomic_int instructions{0};
    std::atomic_int terminals{0};
    std::atomic_int created{0};
    std::atomic_int destroyed{0};
    bool fail_handler = false;
};

struct suspended_route_handler_t
{
    explicit suspended_route_handler_t (suspended_route_state_t &state) : state (state)
    {
        ++state.created;
    }
    ~suspended_route_handler_t () { ++state.destroyed; }

    suspended_route_state_t &state;

    task_t<void> send (const int &value, const route_message_context_t &context)
    {
        ++state.instructions;
        if (value == 1)
            co_await state.handler_release.task ();
        EXPECT_EQ (value, context.metadata.find ("value").has_value ()
                            ? std::stoi (std::string (*context.metadata.find ("value")))
                            : 0);
        ++state.terminals;
        if (state.fail_handler)
            throw std::runtime_error ("route handler failed");
    }

    task_t<int> request (const int &value, const route_message_context_t &context)
    {
        co_await send (value, context);
        co_return value;
    }
};

// The same fixture accepts the old synchronous private result and its asynchronous
// replacement, so OLD must fail on behavior rather than on a signature mismatch.
template <typename TOperation, typename TComplete>
void observe_route_operation (TOperation &operation, TComplete complete)
{
    if constexpr (requires { operation.await_ready (); })
        detail::observe_task_terminal (operation, std::move (complete));
    else
        complete (operation);
}

TEST (RouteHandlerBoundary, SuspendedRegisteredInvocationReturnsTheSingleWorker)
{
    using namespace std::chrono_literals;
    for (bool request : {false, true}) {
        for (bool suspend_filter : {false, true}) {
            SCOPED_TRACE (std::string (request ? "request" : "send")
                          + (suspend_filter ? "/filter" : "/handler"));
            auto shared_state = std::make_shared<suspended_route_state_t> ();
            auto &state = *shared_state;
            service_collection_t services;
            services.add_factory<suspended_route_state_t> (
              [shared_state] (service_provider_t &) { return shared_state; },
              service_lifetime_t::singleton);
            auto provider = services.build_provider ();
            serializer_registry_t serializers;
            handler_registry_t filters;
            filters.add_filter ([&] (service_provider_t &, serializer_registry_t &,
                                     const handler_filter_context_t &context,
                                     handler_next_t next) -> task_t<void> {
                if (context.metadata.find ("value") == std::optional<std::string_view> ("1")) {
                    state.first_pipeline.set_value ();
                    if (suspend_filter)
                        co_await state.filter_release.task ();
                }
                co_await next ();
            });
            detail::route_handler_registry_t handlers;
            handlers.on_send<suspended_route_handler_t, int> ("mesh", "packet",
                                                              &suspended_route_handler_t::send);
            handlers.on_request<suspended_route_handler_t, int, int> (
              "mesh", "packet", &suspended_route_handler_t::request);
            std::atomic_int permits{0};
            std::atomic_int completions{0};
            std::promise<void> all_completed;
            auto completed = all_completed.get_future ();
            std::promise<void> worker_marker;
            auto entered = state.first_pipeline.get_future ();
            auto marker = worker_marker.get_future ();
            runtime::offload_executor_t worker (1, "route-async-proof");
            test::scope_exit_t cleanup ([&] {
                state.filter_release.complete (result_t<void>::success ());
                state.handler_release.complete (result_t<void>::success ());
                worker.drain ();
                EXPECT_EQ (std::future_status::ready, completed.wait_for (1s));
            });
            const auto dispatch = [&] (int value) {
                detail::no_route_internal_packet_dispatcher_t internal;
                detail::route_packet_dispatcher_t dispatcher (
                  "mesh", provider, serializers, handlers, internal, {}, &filters,
                  handler_dispatch_kind_t::node_direct_send,
                  handler_dispatch_kind_t::node_direct_request, [&] { ++permits; });
                runtime::messaging::envelope_header_t header;
                header.kind = request ? runtime::messaging::message_kind_t::request
                                      : runtime::messaging::message_kind_t::command;
                header.message_name = "packet";
                header.content_type = "application/json";
                header.metadata["value"] = std::to_string (value);
                auto parts = runtime::messaging::envelope_codec_t{}.encode_raw_body_parts (
                  header, zlink::message_t::from (std::to_string (value)));
                auto operation = dispatcher.dispatch ({zlink::routing_id_t::from ("source"),
                                                       std::uint64_t (value),
                                                       std::move (parts),
                                                       {}},
                                                      std::move (header));
                observe_route_operation (operation, [&, value] (const auto &result) {
                    EXPECT_TRUE (result);
                    if (result && request) {
                        EXPECT_TRUE (result.value ().has_value ());
                        if (result.value ()) {
                            EXPECT_EQ (std::optional<std::uint64_t> (value),
                                       result.value ()->request_seq);
                            EXPECT_EQ ("source", result.value ()->target_node_rid.to_string ());
                            const auto reply_body =
                              runtime::messaging::envelope_codec_t{}.decode_body (
                                result.value ()->parts);
                            EXPECT_TRUE (reply_body);
                            if (reply_body)
                                EXPECT_EQ (std::to_string (value),
                                           reply_body.value ().to_string ());
                        }
                    }
                    if (++completions == 2)
                        all_completed.set_value ();
                });
            };
            ASSERT_TRUE (worker.try_submit_internal ([&] { dispatch (1); }));
            ASSERT_EQ (std::future_status::ready, entered.wait_for (1s));
            ASSERT_TRUE (worker.try_submit_internal ([&] {
                dispatch (2);
                worker_marker.set_value ();
            }));
            EXPECT_EQ (std::future_status::ready, marker.wait_for (1s))
              << "the only application worker waited for the first invocation terminal";
            if (marker.wait_for (0s) == std::future_status::ready) {
                EXPECT_EQ (suspend_filter ? 1 : 2, permits.load ());
                EXPECT_EQ (1, state.terminals.load ());
                EXPECT_EQ (1, completions.load ());
                EXPECT_EQ (suspend_filter ? 1 : 2, state.created.load ());
                EXPECT_EQ (1, state.destroyed.load ());
            }
            cleanup.run ();
            EXPECT_EQ (2, permits.load ());
            EXPECT_EQ (2, state.instructions.load ());
            EXPECT_EQ (2, state.terminals.load ());
            EXPECT_EQ (2, completions.load ());
            EXPECT_EQ (2, state.created.load ());
            EXPECT_EQ (2, state.destroyed.load ());
        }
    }
}

TEST (RouteHandlerBoundary, PendingMeshReplyOwnsNativeStorageAndScopeUntilTerminal)
{
    namespace host = runtime::host;
    namespace msg = runtime::messaging;
    for (const bool request : {false, true}) {
        for (const bool fail_handler : {false, true}) {
            for (const bool fail_reply : {false, true}) {
                if (!request && fail_reply)
                    continue;
                SCOPED_TRACE (std::to_string (request) + ":" + std::to_string (fail_handler) + ":"
                              + std::to_string (fail_reply));
                auto shared_state = std::make_shared<suspended_route_state_t> ();
                auto &state = *shared_state;
                state.fail_handler = fail_handler;
                service_collection_t services;
                services.add_factory<suspended_route_state_t> (
                  [shared_state] (service_provider_t &) { return shared_state; },
                  service_lifetime_t::singleton);
                auto provider = services.build_provider ();
                serializer_registry_t serializers;
                detail::route_handler_registry_t handlers;
                handlers.on_send<suspended_route_handler_t, int> ("mesh", "packet",
                                                                  &suspended_route_handler_t::send);
                handlers.on_request<suspended_route_handler_t, int, int> (
                  "mesh", "packet", &suspended_route_handler_t::request);
                handler_registry_t filters;
                auto reply_host =
                  std::make_shared<host::public_host_runtime_t> (host::host_options_t{
                    .mesh = {.descriptor = {.mesh_name = "mesh",
                                            .node_routing_id =
                                              zlink::routing_id_t::from ("reply").to_bytes (),
                                            .lifecycle_generation = 1,
                                            .descriptor_revision = 1,
                                            .advertised_endpoint = "tcp://127.0.0.1:0"},
                             .runtime_failures =
                               std::make_shared<runtime::runtime_failure_collector_t> ()}});
                std::weak_ptr<runtime::mesh::service_mailbox_record_t> request_storage;
                std::weak_ptr<int> registration_storage;
                int replies = 0;
                int permits = 0;
                std::vector<zlink::message_t> reply_parts;
                std::optional<task_t<std::optional<detail::route_dispatch_reply_t>>> pending;
                test::scope_exit_t cleanup ([&] {
                    state.handler_release.complete (result_t<void>::success ());
                    if (pending)
                        (void) pending->result ();
                });
                {
                    auto registration = std::make_shared<int> (7);
                    registration_storage = registration;
                    detail::mesh_record_dispatcher_t dispatcher (
                      provider, serializers, handlers, filters, {}, [&] { ++permits; },
                      registration);
                    host::receive_record_t record;
                    record.kind =
                      request ? host::record_kind_t::node_request : host::record_kind_t::node_send;
                    record.channel_name = "mesh";
                    record.source_node_rid = zlink::routing_id_t::from ("source");
                    if (request) {
                        record.reply_token.host = reply_host;
                        record.reply_token.request =
                          std::make_shared<runtime::mesh::service_mailbox_record_t> ();
                        request_storage = record.reply_token.request;
                        record.reply_token.local_reply = [&] (const auto &parts) {
                            EXPECT_FALSE (request_storage.expired ());
                            EXPECT_FALSE (registration_storage.expired ());
                            EXPECT_EQ (0, state.destroyed);
                            ++replies;
                            reply_parts = parts;
                            return !fail_reply;
                        };
                    }
                    msg::envelope_header_t header;
                    header.kind =
                      request ? msg::message_kind_t::request : msg::message_kind_t::command;
                    header.channel_name = "mesh";
                    header.message_name = "packet";
                    header.content_type = "application/json";
                    header.correlation_id = "pending-route-storage";
                    header.metadata["value"] = "1";
                    auto parts = msg::envelope_codec_t{}
                                   .encode_raw_body_parts (header, zlink::message_t::from ("1"))
                                   .take_items ();
                    pending.emplace (dispatcher.dispatch (record, std::move (parts), header));
                    ASSERT_FALSE (pending->await_ready ());
                    EXPECT_EQ (1, permits);
                    EXPECT_EQ (1, state.created);
                    EXPECT_EQ (0, state.destroyed);
                }
                EXPECT_FALSE (registration_storage.expired ());
                if (request)
                    EXPECT_FALSE (request_storage.expired ());
                EXPECT_EQ (0, replies);
                state.handler_release.complete (result_t<void>::success ());
                const auto result = pending->result ();
                EXPECT_EQ (request ? !fail_reply : !fail_handler, static_cast<bool> (result));
                EXPECT_EQ (1, state.terminals);
                EXPECT_EQ (1, state.destroyed);
                EXPECT_EQ (request ? 1 : 0, replies);
                EXPECT_TRUE (request_storage.expired ());
                EXPECT_TRUE (registration_storage.expired ());
                if (request) {
                    auto header =
                      msg::envelope_codec_t{}.decode_header (msg::message_parts_t (reply_parts));
                    ASSERT_TRUE (header);
                    EXPECT_EQ ("pending-route-storage", header.value ().correlation_id);
                    EXPECT_EQ (fail_handler ? msg::message_kind_t::error
                                            : msg::message_kind_t::response,
                               header.value ().kind);
                    if (fail_handler)
                        EXPECT_EQ ("internal_failure", header.value ().error_code);
                    else {
                        auto body =
                          msg::envelope_codec_t{}.decode_body (msg::message_parts_t (reply_parts));
                        ASSERT_TRUE (body);
                        EXPECT_EQ ("1", body.value ().to_string ());
                    }
                }
            }
        }
    }
}

// App owns the catalogs and this hosted adapter owns the real MeshNode host.
// Initialization follows App readiness so the existing Location owner is usable.
class route_host_fixture_service_t final : public hosted_service_t,
                                           public runtime::hosted_service_lifecycle_t
{
  public:
    route_host_fixture_service_t (app_t &app,
                                  std::shared_ptr<detail::mesh_node_builder_state_t> registration) :
        app (app), registration (std::move (registration))
    {
    }

    task_t<void> start (service_provider_t &value) override
    {
        services = &value;
        co_return;
    }

    void initialize ()
    {
        registration->core_context =
          detail::zlink_builder_access_t::shared_core_context (app.advanced ().zlink ());
        host = std::make_unique<runtime::mesh_node_host_service_t> (
          failures, std::vector{registration}, services->get_required<serializer_registry_t> (),
          app.advanced ().handlers ());
        host->start (*services).result ().value ();
    }

    void stop () noexcept override
    {
        if (host)
            host->stop ();
    }
    void request_stop () noexcept override
    {
        if (host)
            host->request_stop ();
    }
    void seal_application_dispatch () noexcept override
    {
        if (host)
            host->seal_application_dispatch ();
    }
    bool wait_for_accepted_callbacks_until (
      std::chrono::steady_clock::time_point deadline) noexcept override
    {
        return !host || host->wait_for_accepted_callbacks_until (deadline);
    }
    bool publish_descriptor_state (framework_runtime_state_t state) noexcept override
    {
        return !host || host->publish_descriptor_state (state);
    }

    app_t &app;
    std::shared_ptr<detail::mesh_node_builder_state_t> registration;
    service_provider_t *services = nullptr;
    std::shared_ptr<runtime::runtime_failure_collector_t> failures =
      std::make_shared<runtime::runtime_failure_collector_t> ();
    std::unique_ptr<runtime::mesh_node_host_service_t> host;
};

TEST (RouteHandlerBoundary, HostedOrdinaryHandoffAllowsSameAndSubsequentClaims)
{
    using namespace std::chrono_literals;
    namespace host = runtime::host;
    namespace mesh = runtime::mesh;
    auto shared_state = std::make_shared<suspended_route_state_t> ();
    auto &state = *shared_state;
    auto app = app_t::create ();
    app.advanced ().services ().add_factory<suspended_route_state_t> (
      [shared_state] (service_provider_t &) { return shared_state; },
      service_lifetime_t::singleton);
    auto &options = app.add_zlink_framework ();
    options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
    options.configure_locations ().owner_lease_fencing_margin = std::chrono::milliseconds (1);
    options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
    options.add_route_mesh ("route-proof-infrastructure")
      .listen ("tcp://127.0.0.1:0")
      .set_routing_id (zlink::routing_id_t::from ("proof-infrastructure"));
    auto registration =
      test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("route-proof");
    registration->routing_id = zlink::routing_id_t::from ("proof-owner");
    registration->has_node_direct_handler = true;
    registration->handlers.on_send<suspended_route_handler_t, int> (
      "route-proof", "packet", &suspended_route_handler_t::send);
    auto service = std::make_unique<route_host_fixture_service_t> (app, registration);
    auto *view = service.get ();
    app.add_hosted_service (std::move (service));
    char program[] = "route-owner-proof";
    char *arguments[] = {program, nullptr};
    int run_exit = -1;
    std::atomic_int permits{0};
    std::thread run ([&] { run_exit = app.run (1, arguments); });
    test::scope_exit_t cleanup ([&] {
        state.handler_release.complete (result_t<void>::success ());
        app.request_stop ();
        run.join ();
    });
    const auto wait = [] (const auto &predicate, auto budget) {
        const auto deadline = std::chrono::steady_clock::now () + budget;
        while (!predicate () && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();
        return predicate ();
    };
    ASSERT_TRUE (wait ([&] { return app.is_ready (); }, 2s));
    ASSERT_NO_THROW (view->initialize ());
    auto node = view->host->nodes ().front ();
    auto &mailbox = node->native_node ().transport ().mailbox ();
    const auto enqueue = [&] (int value) {
        runtime::messaging::envelope_header_t header;
        header.kind = runtime::messaging::message_kind_t::command;
        header.channel_name = "route-proof";
        header.message_name = "packet";
        header.content_type = "application/json";
        header.metadata["value"] = std::to_string (value);
        host::ready_record_t owner;
        owner.owner_kind = host::owner_kind_t::node;
        owner.domain = host::ready_domain_t::application;
        host::receive_record_t record;
        record.kind = host::record_kind_t::node_send;
        record.domain = host::ready_domain_t::application;
        record.source_node_rid = zlink::routing_id_t::from ("source");
        auto parts =
          runtime::messaging::envelope_codec_t{}
            .encode_raw_body_parts (header, zlink::message_t::from (std::to_string (value)))
            .take_items ();
        mesh::service_mailbox_record_t queued;
        queued.owner = mesh::service_mailbox_t::application_owner (owner);
        queued.domain = mesh::service_mailbox_domain_t::application;
        queued.before_application_handler = [&] { ++permits; };
        queued.application.emplace (
          host::local_application_dispatch_t{owner, record, std::move (parts)});
        return mailbox.try_enqueue (std::move (queued));
    };
    mailbox.begin_application_receive_turn ();
    const bool first = enqueue (1);
    const bool second = enqueue (2);
    mailbox.end_application_receive_turn ();
    ASSERT_TRUE (first && second);
    ASSERT_TRUE (wait (
      [&] { return state.instructions == 2 && state.terminals == 1 && state.destroyed == 1; }, 1s))
      << "the bounded claim did not enter r2 while r1 was pending";
    EXPECT_EQ (2, permits);
    EXPECT_EQ (1, state.destroyed);
    ASSERT_TRUE (wait (
      [&] { return mailbox.pending_messages (mesh::service_mailbox_domain_t::application) == 0; },
      1s))
      << "ordinary prefix credit remained coupled to r1 physical completion";
    ASSERT_TRUE (enqueue (3));
    ASSERT_TRUE (wait ([&] { return state.instructions == 3 && state.terminals == 2; }, 1s))
      << "a new claim could not enter after the first claim handed off r1";
    EXPECT_EQ (3, permits);
    EXPECT_FALSE (
      view->host->wait_for_accepted_callbacks_until (std::chrono::steady_clock::now ()));
    state.handler_release.complete (result_t<void>::success ());
    ASSERT_TRUE (wait ([&] { return state.terminals == 3 && state.destroyed == 3; }, 1s));
    EXPECT_TRUE (
      view->host->wait_for_accepted_callbacks_until (std::chrono::steady_clock::now () + 1s));
    node.reset ();
    cleanup.run ();
    EXPECT_EQ (0, run_exit);
    EXPECT_NO_THROW (view->failures->rethrow_if_failed ());
}

// A native provider may finish after Framework wait cancellation. This gate
// deliberately has no task wait registration; the fixture always releases it.
struct physical_route_gate_t
{
    std::coroutine_handle<> continuation;
    bool await_ready () const noexcept { return false; }
    void await_suspend (std::coroutine_handle<> value) noexcept { continuation = value; }
    void await_resume () const noexcept {}
    void release ()
    {
        if (auto value = std::exchange (continuation, {}))
            value.resume ();
    }
};

struct physical_route_state_t
{
    physical_route_gate_t gate;
    int destroyed = 0;
    int physical_cleanup = 0;
};

struct physical_route_handler_t
{
    explicit physical_route_handler_t (physical_route_state_t &state) : state (state) {}

    physical_route_state_t &state;
    ~physical_route_handler_t () { ++state.destroyed; }
    task_t<void> handle (const int &, const route_message_context_t &)
    {
        // Keep this proof safe even in BAD: after suspension only the fixture
        // state is accessed, so early scope disposal is reported without UAF.
        auto *physical = &state;
        co_await physical->gate;
        ++physical->physical_cleanup;
    }
};

TEST (RouteHandlerBoundary, CancellationCannotReplacePhysicalHandlerTerminal)
{
    auto shared_state = std::make_shared<physical_route_state_t> ();
    auto &state = *shared_state;
    service_collection_t services;
    services.add_factory<physical_route_state_t> (
      [shared_state] (service_provider_t &) { return shared_state; },
      service_lifetime_t::singleton);
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    handler_registry_t filters;
    detail::route_handler_registry_t handlers;
    handlers.on_send<physical_route_handler_t, int> ("mesh", "physical",
                                                     &physical_route_handler_t::handle);
    route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
    context.content_type = "application/json";
    detail::ambient_context_scope_t infrastructure (nullptr, nullptr, {}, false, true);
    auto pending = detail::route_handler_invoker_t{}.invoke (
      *handlers.resolve ("mesh", runtime::messaging::message_kind_t::command, "physical"), filters,
      handler_dispatch_kind_t::node_direct_send, provider, serializers,
      zlink::message_t::from ("1"), std::move (context));
    test::scope_exit_t cleanup ([&] {
        state.gate.release ();
        (void) pending.result ();
    });
    ASSERT_FALSE (pending.await_ready ());
    detail::cancel_handler_waits (filters);
    EXPECT_FALSE (pending.await_ready ())
      << "logical cancellation ended the invocation before the native handler cleanup";
    EXPECT_EQ (0, state.destroyed);
    EXPECT_EQ (0, state.physical_cleanup);
    cleanup.run ();
    EXPECT_EQ (1, state.destroyed);
    EXPECT_EQ (1, state.physical_cleanup);
}

struct host_stop_route_state_t
{
    struct gate_t
    {
        std::mutex mutex;
        bool released = false;
        std::coroutine_handle<> continuation;
        std::promise<void> entered;

        bool await_ready () const noexcept { return false; }
        bool await_suspend (std::coroutine_handle<> value)
        {
            std::lock_guard lock (mutex);
            entered.set_value ();
            if (released)
                return false;
            continuation = value;
            return true;
        }
        void await_resume () const noexcept {}
        void release ()
        {
            std::coroutine_handle<> value;
            {
                std::lock_guard lock (mutex);
                released = true;
                value = std::exchange (continuation, {});
            }
            if (value)
                value.resume ();
        }
    } gate;
    std::atomic_int physical_terminal{0};
    std::atomic_int destroyed{0};
};

struct host_stop_route_handler_t
{
    explicit host_stop_route_handler_t (host_stop_route_state_t &state) : state (state) {}

    host_stop_route_state_t &state;
    ~host_stop_route_handler_t () { ++state.destroyed; }
    task_t<void> handle (const int &, const route_message_context_t &)
    {
        auto *physical = &state;
        co_await physical->gate;
        ++physical->physical_terminal;
    }
};

TEST (RouteHandlerBoundary, HostStopWaitsForPhysicalOrdinaryHandlerTerminal)
{
    using namespace std::chrono_literals;
    namespace host = runtime::host;
    namespace mesh = runtime::mesh;
    auto shared_state = std::make_shared<host_stop_route_state_t> ();
    auto &state = *shared_state;
    auto entered = state.gate.entered.get_future ();
    auto app = app_t::create ();
    app.advanced ().services ().add_factory<host_stop_route_state_t> (
      [shared_state] (service_provider_t &) { return shared_state; },
      service_lifetime_t::singleton);
    auto &options = app.add_zlink_framework ();
    options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
    options.configure_locations ().owner_lease_fencing_margin = std::chrono::milliseconds (1);
    options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
    options.add_route_mesh ("route-stop-infrastructure")
      .listen ("tcp://127.0.0.1:0")
      .set_routing_id (zlink::routing_id_t::from ("stop-infrastructure"));
    auto registration =
      test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("route-stop-proof");
    registration->routing_id = zlink::routing_id_t::from ("stop-owner");
    registration->has_node_direct_handler = true;
    registration->handlers.on_send<host_stop_route_handler_t, int> (
      "route-stop-proof", "packet", &host_stop_route_handler_t::handle);
    auto service = std::make_unique<route_host_fixture_service_t> (app, registration);
    auto *view = service.get ();
    app.add_hosted_service (std::move (service));
    char program[] = "route-stop-proof";
    char *arguments[] = {program, nullptr};
    int run_exit = -1;
    std::shared_ptr<detail::mesh_node_runtime_t> node;
    std::promise<void> stop_started;
    std::promise<void> stop_completed;
    auto started = stop_started.get_future ();
    auto completed = stop_completed.get_future ();
    std::thread stop_thread;
    std::thread run ([&] { run_exit = app.run (1, arguments); });
    test::scope_exit_t cleanup ([&] {
        // Release also covers an entry that arrives after an assertion fails.
        state.gate.release ();
        if (stop_thread.joinable ())
            stop_thread.join ();
        app.request_stop ();
        run.join ();
    });
    const auto ready_deadline = std::chrono::steady_clock::now () + 2s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < ready_deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (app.is_ready ());
    ASSERT_NO_THROW (view->initialize ());
    node = view->host->nodes ().front ();
    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::command;
    header.channel_name = "route-stop-proof";
    header.message_name = "packet";
    header.content_type = "application/json";
    host::ready_record_t owner;
    owner.owner_kind = host::owner_kind_t::node;
    owner.domain = host::ready_domain_t::application;
    host::receive_record_t record;
    record.kind = host::record_kind_t::node_send;
    record.domain = host::ready_domain_t::application;
    record.source_node_rid = zlink::routing_id_t::from ("source");
    auto parts = runtime::messaging::envelope_codec_t{}
                   .encode_raw_body_parts (header, zlink::message_t::from ("1"))
                   .take_items ();
    mesh::service_mailbox_record_t queued;
    queued.owner = mesh::service_mailbox_t::application_owner (owner);
    queued.domain = mesh::service_mailbox_domain_t::application;
    queued.before_application_handler = [] {};
    queued.application.emplace (
      host::local_application_dispatch_t{owner, record, std::move (parts)});
    ASSERT_TRUE (node->native_node ().transport ().mailbox ().try_enqueue (std::move (queued)));
    ASSERT_EQ (std::future_status::ready, entered.wait_for (1s));
    stop_thread = std::thread ([&] {
        stop_started.set_value ();
        view->host->stop ();
        stop_completed.set_value ();
    });
    ASSERT_EQ (std::future_status::ready, started.wait_for (1s));
    EXPECT_EQ (std::future_status::timeout, completed.wait_for (1s))
      << "host.stop returned before the ordinary handler physically completed";
    EXPECT_EQ (0, state.physical_terminal);
    EXPECT_EQ (0, state.destroyed);
    cleanup.run ();
    EXPECT_EQ (std::future_status::ready, completed.wait_for (0s));
    EXPECT_EQ (1, state.physical_terminal);
    EXPECT_EQ (1, state.destroyed);
    EXPECT_EQ (0, run_exit);
    EXPECT_NO_THROW (view->failures->rethrow_if_failed ());
}

struct payload_handler_state_t
{
    const zlink::message_t *payload = nullptr;
    int references = 0;
};

struct payload_handler_t
{
    explicit payload_handler_t (payload_handler_state_t &state) : state (state) {}

    payload_handler_state_t &state;

    void send (const int &, const route_message_context_t &)
    {
        state.references = state.payload->ref_count ();
    }

    task_t<int> request (const int &value, const route_message_context_t &)
    {
        state.references = state.payload->ref_count ();
        co_return value;
    }
};

struct send_payload_t
{
    static constexpr const char *packet_name = "p";
    int value = 7;
    std::shared_ptr<int> lifetime;
};
}

template <> struct zlink::json::dto_traits<send_payload_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &send_payload_t::value)};
};

namespace
{


TEST (RoutePayloadOwnership, TypedSendRetainsPayloadWhenSerializerDestroysTheCall)
{
    std::optional<route_send_call_t> call;
    std::weak_ptr<int> lifetime;
    bool alive_during_serializer = false;
    serializer_registry_t serializers;
    serializers.add<send_payload_t> (
      [&] (const send_payload_t &payload) -> encoded_payload_t {
          EXPECT_EQ (7, payload.value);
          call.reset ();
          // The payload reference is no longer read after the call is destroyed.
          alive_during_serializer = !lifetime.expired ();
          throw framework_exception_t (framework_error_kind_t::protocol_error,
                                       "serializer rejected the payload");
      },
      [] (const encoded_payload_t &) { return send_payload_t{}; }, "x/y");
    auto builder = test::runtime_failure_builder ();
    auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    bool delivered = false;
    runtime.bind_mesh_node_transport (
      "m",
      [&] (const zlink::routing_id_t &,
           runtime::messaging::message_parts_t) -> task_t<result_t<void>> {
          delivered = true;
          co_return result_t<void>::success ();
      },
      {});
    auto client = builder.route_client (serializers);
    auto token = std::make_shared<int> (7);
    lifetime = token;
    call.emplace (client.send_to_node ("m", zlink::routing_id_t::from ("n"),
                                       send_payload_t{7, std::move (token)}));
    const auto submitted = call->async ();
    const auto &result = submitted.result ();
    EXPECT_FALSE (result);
    ASSERT_NE (nullptr, result.error ());
    EXPECT_EQ (framework_error_kind_t::protocol_error, result.error_kind ());
    EXPECT_STREQ ("serializer rejected the payload", result.error ()->what ());
    EXPECT_TRUE (alive_during_serializer);
    EXPECT_TRUE (lifetime.expired ());
    EXPECT_FALSE (delivered);
}

struct route_send_fixture_t
{
    serializer_registry_t serializers;
    zlink_builder_t builder = test::runtime_failure_builder ();
    std::optional<route_client_t> client;

    template <typename TSend> explicit route_send_fixture_t (TSend send)
    {
        serializers.add<send_payload_t> (
          [] (const send_payload_t &) { return encoded_payload_t::from_string ("7"); },
          [] (const encoded_payload_t &) { return send_payload_t{}; }, "x/y");
        auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
        runtime.bind_serializers (serializers);
        runtime.bind_mesh_node_transport ("m", std::move (send), {});
        client.emplace (builder.route_client (serializers));
    }

    route_send_call_t send () { return client->send_to_node ("m", rid, send_payload_t{}); }

    zlink::routing_id_t rid = zlink::routing_id_t::from ("n");
};

// Hot path E4 and Submit/completion §11: ready send results remain inline.
// Encoding owns the required storage above this ready transport.
TEST (RoutePayloadOwnership, NodeSendKeepsReadyResultsInline)
{
    int delivered = 0;
    std::size_t before_transport = 0;
    std::size_t codec_buffers = 0;
    std::size_t transport_states = 0;
    route_send_fixture_t fixture (
      [&] (const zlink::routing_id_t &, runtime::messaging::message_parts_t parts) {
          ++delivered;
          const auto before = tests::tracked_allocation_count;
          if (tests::tracking_allocations) {
              before_transport = before;
              const auto &log = *tests::allocation_event_log;
              for (std::size_t index = 0; index < log.count; ++index)
                  codec_buffers += log.events[index].memory == parts.items ().data () ? 1 : 0;
          }
          auto ready =
            task_t<result_t<void>> (result_t<result_t<void>>::success (result_t<void>::success ()));
          if (tests::tracking_allocations)
              transport_states = tests::tracked_allocation_count - before;
          return ready;
      });
    for (int warmup = 0; warmup < 4; ++warmup) {
        auto call = fixture.send ();
        call.async ().result ().value ();
    }
    // Calibrate the codec's required storage, including this STL's empty
    // metadata map. A ready public send must add no result state to it.
    runtime::messaging::client_call_codec_t codec;
    const route_send_call_t::metadata_map_t metadata;
    const dispatch_options_t dispatch;
    const auto reference = tests::count_allocations ([&] {
        (void) codec.encode_node_send_parts (
          "m", "p", fixture.rid, metadata, dispatch, fixture.serializers,
          [] (serializer_registry_t &registry) {
              return registry.get<send_payload_t> ().serialize_with_content_type (send_payload_t{});
          });
    });
    auto call = fixture.send ();
    std::array<tests::allocation_event_t, 256> events{};
    tests::allocation_event_log_t log{events.data (), events.size ()};
    tests::allocation_event_log = &log;
    const auto total = tests::count_allocations ([&] { call.async ().result ().value (); });
    tests::allocation_event_log = nullptr;
    ASSERT_FALSE (log.overflow);
    // Identify the codec vector by its address and calibrate other required codec storage.
    ASSERT_EQ (1u, codec_buffers);
    ASSERT_EQ (before_transport, reference);
    const auto public_states = before_transport - reference;
    std::ostringstream sizes;
    for (std::size_t index = 0; index < log.count; ++index)
        sizes << events[index].size << ' ';
    std::cout << "route-send allocations=" << total << " public-task-states=" << public_states
              << " result-task-states=" << transport_states << " sizes=" << sizes.str () << '\n';
    EXPECT_EQ (5, delivered);
    EXPECT_EQ (0u, public_states);
    EXPECT_EQ (0u, transport_states);
    EXPECT_EQ (reference, total);
}

// Hot path E4: a deferred transport exception becomes internal_failure at the transport
// boundary, and a transport failure result keeps its Framework error.
TEST (RoutePayloadOwnership, NodeSendProjectsDeferredTransportFailures)
{
    task_completion_source_t<void> release;
    auto released = release.task ();
    route_send_fixture_t thrown (
      [&] (const zlink::routing_id_t &,
           runtime::messaging::message_parts_t) -> task_t<result_t<void>> {
          co_await std::move (released);
          throw std::runtime_error ("deferred route failure");
      });
    auto pending = thrown.send ().async ();
    release.complete (result_t<void>::success ());
    const auto &deferred = pending.result ();
    ASSERT_FALSE (deferred);
    ASSERT_NE (nullptr, deferred.error ());
    EXPECT_EQ (framework_error_kind_t::internal_failure, deferred.error_kind ());
    EXPECT_STREQ ("deferred route failure", deferred.error ()->what ());

    route_send_fixture_t rejected (
      [] (const zlink::routing_id_t &, runtime::messaging::message_parts_t) {
          return task_t<result_t<void>> (result_t<result_t<void>>::success (
            result_t<void>::failure (framework_error_kind_t::unavailable, "route lost")));
      });
    const auto failed = rejected.send ().async ();
    ASSERT_FALSE (failed.result ());
    EXPECT_EQ (framework_error_kind_t::unavailable, failed.result ().error_kind ());
    EXPECT_STREQ ("route lost", failed.result ().error ()->what ());

    auto once = rejected.send ();
    auto copy = once;
    (void) once.async ().result ();
    const auto duplicate = copy.async ();
    ASSERT_FALSE (duplicate.result ());
    EXPECT_EQ (framework_error_kind_t::protocol_error, duplicate.result ().error_kind ());
}

struct route_boundary_handler_state_t
{
    int calls = 0;
};

struct route_boundary_handler_t
{
    explicit route_boundary_handler_t (route_boundary_handler_state_t &state) : state (state) {}

    route_boundary_handler_state_t &state;
    void send (const int &, const route_message_context_t &) { ++state.calls; }
    int request (const int &value, const route_message_context_t &)
    {
        ++state.calls;
        return value;
    }
};

TEST (RouteHandlerBoundary, ResolverDoesNotAllocateKeys)
{
    detail::route_handler_registry_t handlers;
    const std::string mesh (2048, 'm');
    const std::string packet (4096, 'p');
    const std::string other_mesh (2048, 'x');
    const std::string other_packet (4096, 'x');
    handlers.on_send<route_boundary_handler_t, int> (mesh, packet, &route_boundary_handler_t::send);
    const detail::route_handler_registry_t::entry_t *hit = nullptr;
    const detail::route_handler_registry_t::entry_t *wrong_mesh = nullptr;
    const detail::route_handler_registry_t::entry_t *wrong_packet = nullptr;
    const detail::route_handler_registry_t::entry_t *wrong_kind = nullptr;
    const auto allocations = tests::count_allocations ([&] {
        hit = handlers.resolve (mesh, runtime::messaging::message_kind_t::command, packet);
        wrong_mesh =
          handlers.resolve (other_mesh, runtime::messaging::message_kind_t::command, packet);
        wrong_packet =
          handlers.resolve (mesh, runtime::messaging::message_kind_t::command, other_packet);
        wrong_kind = handlers.resolve (mesh, runtime::messaging::message_kind_t::request, packet);
    });
    EXPECT_EQ (0u, allocations);
    ASSERT_NE (nullptr, hit);
    EXPECT_EQ (mesh, hit->descriptor.router_channel_id);
    EXPECT_EQ (packet, hit->descriptor.packet_name);
    EXPECT_EQ (nullptr, wrong_mesh);
    EXPECT_EQ (nullptr, wrong_packet);
    EXPECT_EQ (nullptr, wrong_kind);
}

struct copy_counting_permit_t
{
    int *copies;
    int *calls;
    const route_boundary_handler_state_t *handler;
    std::array<std::byte, 1024> storage{};

    copy_counting_permit_t (int &copy_count,
                            int &call_count,
                            const route_boundary_handler_state_t &owner) :
        copies (&copy_count), calls (&call_count), handler (&owner)
    {
    }
    copy_counting_permit_t (const copy_counting_permit_t &other) :
        copies (other.copies), calls (other.calls), handler (other.handler)
    {
        ++*copies;
    }
    void operator() () const
    {
        ++*calls;
        EXPECT_EQ (1, *calls);
        EXPECT_EQ (0, handler->calls);
    }
};

TEST (RouteHandlerBoundary, DispatcherOwnsPermitCallbackForSuspension)
{
    for (const auto mode : {message_flow_log_mode_t::off, message_flow_log_mode_t::normal}) {
        for (const auto kind : {runtime::messaging::message_kind_t::command,
                                runtime::messaging::message_kind_t::request}) {
            SCOPED_TRACE (std::to_string (static_cast<int> (mode)) + ":"
                          + std::to_string (static_cast<int> (kind)));
            service_collection_t services;
            services.add_singleton<route_boundary_handler_state_t> ();
            auto provider = services.build_provider ();
            auto &owner = provider.get_required<route_boundary_handler_state_t> ();
            serializer_registry_t serializers;
            detail::route_handler_registry_t handlers;
            handlers.on_send<route_boundary_handler_t, int> ("mesh", "packet",
                                                             &route_boundary_handler_t::send);
            handlers.on_request<route_boundary_handler_t, int, int> (
              "mesh", "packet", &route_boundary_handler_t::request);
            detail::no_route_internal_packet_dispatcher_t internal;
            int copies = 0;
            int calls = 0;
            auto observations =
              std::make_shared<test::telemetry_observations_t<message_flow_event_t>> ();
            std::function<void ()> permit = copy_counting_permit_t (copies, calls, owner);
            dispatch_options_t options;
            options.message_flow (mode);
            detail::dispatch_options_access_t::set_observer_for_tests (
              options, [observations] (const message_flow_event_t &event) {
                  if (event.outcome == message_flow_outcome_t::dispatched)
                      observations->record (event);
              });
            detail::route_packet_dispatcher_t dispatcher (
              "mesh", provider, serializers, handlers, internal, options, nullptr,
              handler_dispatch_kind_t::node_direct_send,
              handler_dispatch_kind_t::node_direct_request, permit);
            runtime::messaging::envelope_header_t header;
            header.kind = kind;
            header.channel_name = "mesh";
            header.message_name = "packet";
            header.content_type = "application/json";
            header.correlation_id = "01890a5d-ac96-774b-bcce-b302099a8057";
            auto encoded = runtime::messaging::envelope_codec_t{}.encode_raw_body_parts (
              header, zlink::message_t::from (std::string ("42")));
            detail::route_received_packet_t received{zlink::routing_id_t::from ("source"), 1,
                                                     std::move (encoded)};
            copies = 0;
            ASSERT_TRUE (dispatcher.dispatch (received, header).result ());
            EXPECT_EQ (1, copies);
            EXPECT_EQ (1, calls);
            EXPECT_EQ (1, owner.calls);
            test::acknowledge_delivery ();
            EXPECT_EQ (mode == message_flow_log_mode_t::off ? 0u : 1u,
                       observations->snapshot ().size ());
        }
    }
}

TEST (RouteHandlerBoundary, DispatcherResolvesHandlerOnce)
{
    const auto measure_dispatch = [] (std::size_t packet_length) {
        service_collection_t services;
        services.add_singleton<route_boundary_handler_state_t> ();
        auto provider = services.build_provider ();
        serializer_registry_t serializers;
        detail::route_handler_registry_t handlers;
        const std::string packet (packet_length, 'p');
        handlers.on_send<route_boundary_handler_t, int> ("mesh", packet,
                                                         &route_boundary_handler_t::send);
        detail::no_route_internal_packet_dispatcher_t internal;
        detail::route_packet_dispatcher_t dispatcher ("mesh", provider, serializers, handlers,
                                                      internal);
        runtime::messaging::envelope_header_t header;
        header.kind = runtime::messaging::message_kind_t::command;
        header.channel_name = "mesh";
        header.message_name = packet;
        header.content_type = "application/json";
        auto encoded = runtime::messaging::envelope_codec_t{}.encode_raw_body_parts (
          header, zlink::message_t::from (std::string ("42")));
        detail::route_received_packet_t received{zlink::routing_id_t::from ("source"), std::nullopt,
                                                 std::move (encoded)};
        EXPECT_TRUE (dispatcher.dispatch (received, header).result ());
        const auto measured = tests::measure_allocations (
          [&] { EXPECT_TRUE (dispatcher.dispatch (received, header).result ()); });
        EXPECT_EQ (2, provider.get_required<route_boundary_handler_state_t> ().calls);
        return measured;
    };
    constexpr std::size_t packet_length = 4096;
    constexpr std::size_t longer_packet_length = 8192;
    const auto original = measure_dispatch (packet_length);
    const auto longer = measure_dispatch (longer_packet_length);
    // Only the header and context copy the packet name; lookup borrows both key
    // strings. Their byte growth distinguishes copies from fixed-size allocations.
    EXPECT_EQ (original.count, longer.count);
    ASSERT_GE (longer.bytes, original.bytes);
    const auto extra_bytes = longer.bytes - original.bytes;
    const auto length_growth = longer_packet_length - packet_length;
    EXPECT_EQ (0u, extra_bytes % length_growth);
    EXPECT_EQ (2u, extra_bytes / length_growth);
}

TEST (RouteHandlerBoundary, DecodeFailureDoesNotReleasePermitForHandlerStart)
{
    service_collection_t services;
    services.add_singleton<route_boundary_handler_state_t> ();
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    bool released = false;
    bool decoded = false;
    serializers.add<int> ([] (const int &) { return encoded_payload_t{}; },
                          [&] (const encoded_payload_t &) -> int {
                              EXPECT_FALSE (released);
                              decoded = true;
                              throw framework_exception_t (framework_error_kind_t::protocol_error,
                                                           "decode failed");
                          },
                          "application/json");
    detail::route_handler_registry_t handlers;
    handlers.on_send<route_boundary_handler_t, int> ("mesh", "packet",
                                                     &route_boundary_handler_t::send);
    handler_registry_t filters;
    auto payload = zlink::message_t::from (std::string ("42"));
    route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
    context.content_type = "application/json";
    auto result =
      detail::route_handler_invoker_t{}
        .invoke (*handlers.resolve ("mesh", runtime::messaging::message_kind_t::command, "packet"),
                 filters, handler_dispatch_kind_t::node_direct_send, provider, serializers, payload,
                 context, [&] { released = true; })
        .result ();
    EXPECT_FALSE (result);
    EXPECT_TRUE (decoded);
    EXPECT_FALSE (released);
    EXPECT_EQ (0, provider.get_required<route_boundary_handler_state_t> ().calls);
}

TEST (RouteHandlerBoundary, UnknownWireContentTypeIsProtocolError)
{
    service_collection_t services;
    services.add_singleton<route_boundary_handler_state_t> ();
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    detail::route_handler_registry_t handlers;
    handlers.on_send<route_boundary_handler_t, int> ("mesh", "packet",
                                                     &route_boundary_handler_t::send);
    handler_registry_t filters;
    auto payload = zlink::message_t::from (std::string ("42"));
    route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
    context.content_type = "application/unregistered";
    bool released = false;
    auto result =
      detail::route_handler_invoker_t{}
        .invoke (*handlers.resolve ("mesh", runtime::messaging::message_kind_t::command, "packet"),
                 filters, handler_dispatch_kind_t::node_direct_send, provider, serializers, payload,
                 context, [&] { released = true; })
        .result ();
    ASSERT_FALSE (result);
    EXPECT_EQ (framework_error_kind_t::protocol_error, result.error_kind ());
    EXPECT_FALSE (released);
    EXPECT_EQ (0, provider.get_required<route_boundary_handler_state_t> ().calls);
}

struct ordered_route_state_t
{
    std::vector<int> order;
};

struct ordered_route_handler_t
{
    explicit ordered_route_handler_t (ordered_route_state_t &state) : order (state.order)
    {
        order.push_back (1);
    }

    std::vector<int> &order;
    void send (const int &value, const route_message_context_t &)
    {
        EXPECT_EQ (42, value);
        order.push_back (4);
    }
    task_t<void> send_async (const int &value, const route_message_context_t &context)
    {
        send (value, context);
        co_return;
    }
    int request (const int &value, const route_message_context_t &context)
    {
        send (value, context);
        return value;
    }
    task_t<int> request_async (const int &value, const route_message_context_t &context)
    {
        co_return request (value, context);
    }
};

TEST (RouteHandlerBoundary, TypedInvokersReleaseAfterResolveAndDecode)
{
    for (int form = 0; form != 4; ++form) {
        for (int failure = 0; failure != 3; ++failure) {
            SCOPED_TRACE (std::to_string (form) + ":" + std::to_string (failure));
            auto owned_state = std::make_unique<ordered_route_state_t> ();
            auto &order = owned_state->order;
            service_collection_t services;
            services.add_singleton<ordered_route_state_t> (std::move (owned_state));
            auto provider = services.build_provider ();
            serializer_registry_t serializers;
            serializers.add<int> (
              [] (const int &value) {
                  return encoded_payload_t::from_string (std::to_string (value));
              },
              [&] (const encoded_payload_t &) {
                  order.push_back (2);
                  if (failure == 1)
                      throw framework_exception_t (framework_error_kind_t::protocol_error,
                                                   "decode failed");
                  return 42;
              },
              "application/x-route-test");
            detail::route_handler_registry_t handlers;
            handlers.on_send<ordered_route_handler_t, int> ("mesh", "sync-send",
                                                            &ordered_route_handler_t::send);
            handlers.on_send<ordered_route_handler_t, int> ("mesh", "async-send",
                                                            &ordered_route_handler_t::send_async);
            handlers.on_request<ordered_route_handler_t, int, int> (
              "mesh", "sync-request", &ordered_route_handler_t::request);
            handlers.on_request<ordered_route_handler_t, int, int> (
              "mesh", "async-request", &ordered_route_handler_t::request_async);
            const auto kind = form < 2 ? runtime::messaging::message_kind_t::command
                                       : runtime::messaging::message_kind_t::request;
            const std::array names{"sync-send", "async-send", "sync-request", "async-request"};
            const auto *entry = handlers.resolve ("mesh", kind, names[form]);
            ASSERT_NE (nullptr, entry);
            auto message = zlink::message_t::from (std::string ("wire payload"));
            route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
            context.content_type =
              failure == 2 ? "application/unregistered" : "application/x-route-test";
            handler_registry_t filters;
            detail::route_handler_invoker_t invoker;
            auto before = [&] { order.push_back (3); };
            if (form < 2) {
                const auto result =
                  invoker
                    .invoke (*entry, filters, handler_dispatch_kind_t::node_direct_send, provider,
                             serializers, message, context, before)
                    .result ();
                EXPECT_EQ (failure == 0, static_cast<bool> (result));
                if (failure != 0)
                    EXPECT_EQ (framework_error_kind_t::protocol_error, result.error_kind ());
            } else {
                const auto result =
                  invoker
                    .invoke (*entry, filters, handler_dispatch_kind_t::node_direct_request,
                             provider, serializers, message, context, before)
                    .result ();
                EXPECT_EQ (failure == 0, static_cast<bool> (result));
                if (failure != 0)
                    EXPECT_EQ (framework_error_kind_t::protocol_error, result.error_kind ());
            }
            const auto expected = failure == 0   ? std::vector<int>{1, 2, 3, 4}
                                  : failure == 1 ? std::vector<int>{1, 2}
                                                 : std::vector<int>{1};
            EXPECT_EQ (expected, order);
        }
    }
}

TEST (RoutePayloadOwnership, SendOwnsPayloadForTheAwaitedHandler)
{
    service_collection_t services;
    services.add_singleton<payload_handler_state_t> ();
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    detail::route_handler_registry_t handlers;
    handlers.on_send<payload_handler_t, int> ("mesh", "payload", &payload_handler_t::send);
    handler_registry_t filters;
    auto payload = zlink::message_t::from (std::string (128, ' ') + "42");
    auto &handler = provider.get_required<payload_handler_state_t> ();
    handler.payload = &payload;
    const auto references = payload.ref_count ();
    detail::route_handler_invoker_t invoker;
    route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
    auto invoked =
      invoker
        .invoke (*handlers.resolve ("mesh", runtime::messaging::message_kind_t::command, "payload"),
                 filters, handler_dispatch_kind_t::node_direct_send, provider, serializers, payload,
                 context)
        .result ();
    ASSERT_TRUE (invoked);
    EXPECT_EQ (handler.references, references + 1);
    EXPECT_EQ (payload.ref_count (), references);
}

TEST (RoutePayloadOwnership, RequestOwnsPayloadForTheAwaitedHandler)
{
    service_collection_t services;
    services.add_singleton<payload_handler_state_t> ();
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    detail::route_handler_registry_t handlers;
    handlers.on_request<payload_handler_t, int, int> ("mesh", "payload",
                                                      &payload_handler_t::request);
    handler_registry_t filters;
    auto payload = zlink::message_t::from (std::string (128, ' ') + "42");
    auto &handler = provider.get_required<payload_handler_state_t> ();
    handler.payload = &payload;
    const auto references = payload.ref_count ();
    detail::route_handler_invoker_t invoker;
    route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
    auto invoked =
      invoker
        .invoke (*handlers.resolve ("mesh", runtime::messaging::message_kind_t::request, "payload"),
                 filters, handler_dispatch_kind_t::node_direct_request, provider, serializers,
                 payload, context)
        .result ();
    ASSERT_TRUE (invoked);
    EXPECT_EQ (handler.references, references + 1);
    EXPECT_EQ (payload.ref_count (), references);
}

TEST (RoutePayloadOwnership, ApplicationDispatcherConsumesTheDecodedHeader)
{
    service_collection_t services;
    services.add_singleton<detail::actor_gateway_runtime_t> ();
    services.add_singleton<payload_handler_state_t> ();
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    detail::route_handler_registry_t handlers;
    handlers.on_send<payload_handler_t, int> ("mesh", "payload", &payload_handler_t::send);
    handler_registry_t filters;
    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::command;
    header.channel_name = "mesh";
    header.message_name = "payload";
    auto encoded = runtime::messaging::envelope_codec_t{}.encode_raw_body_parts (
      header, zlink::message_t::from (std::string (128, ' ') + "42"));
    auto parts = std::move (encoded).take_items ();
    auto &handler = provider.get_required<payload_handler_state_t> ();
    handler.payload = &parts[1];
    auto state = std::make_shared<detail::spot_node_builder_state_t> ("node");
    detail::spot_node_runtime_t spots (state);
    spots.set_route_client (route_client_t{});
    runtime::host::ready_record_t owner;
    owner.owner_kind = runtime::host::owner_kind_t::node;
    runtime::host::receive_record_t record;
    record.kind = runtime::host::record_kind_t::node_send;
    record.channel_name = "mesh";
    auto decoded = runtime::decode_mesh_record_header (record, parts, false);
    EXPECT_FALSE (
      spots.dispatch_mesh_record (owner, record, parts, decoded.value (), provider, serializers));
    ASSERT_TRUE (decoded);
    ASSERT_TRUE (decoded.value ());
    auto owned_header = *decoded.value ();
    // A consumer of the parsed header must never consult its wire frame again.
    parts[0] = zlink::message_t::from (std::string ("invalid header"));
    detail::mesh_record_dispatcher_t dispatcher (provider, serializers, handlers, filters);
    ASSERT_TRUE (
      dispatcher.dispatch (record, std::move (parts), std::move (owned_header)).result ());
    EXPECT_GT (handler.references, 0);
}

TEST (RoutePayloadOwnership, MeshIngressProvidesHeaderWithoutARouteClient)
{
    service_collection_t services;
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::spot_node_builder_state_t> ("node");
    detail::spot_node_runtime_t spots (state);
    runtime::host::ready_record_t owner;
    owner.owner_kind = runtime::host::owner_kind_t::node;
    runtime::host::receive_record_t record;
    record.kind = runtime::host::record_kind_t::node_send;
    runtime::messaging::envelope_header_t header;
    header.channel_name = "mesh";
    header.message_name = "payload";
    auto parts = runtime::messaging::envelope_codec_t{}
                   .encode_raw_body_parts (header, zlink::message_t::from ("42"))
                   .take_items ();
    auto decoded = runtime::decode_mesh_record_header (record, parts, false);
    EXPECT_FALSE (
      spots.dispatch_mesh_record (owner, record, parts, decoded.value (), provider, serializers));
    ASSERT_TRUE (decoded);
    ASSERT_TRUE (decoded.value ());
    EXPECT_EQ (decoded.value ()->message_name, "payload");
}

TEST (RoutePayloadOwnership, ActorSendFallbackProvidesHeader)
{
    service_collection_t services;
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::spot_node_builder_state_t> ("node");
    detail::spot_node_runtime_t spots (state);
    runtime::host::ready_record_t owner;
    owner.owner_kind = runtime::host::owner_kind_t::node;
    runtime::host::receive_record_t record;
    record.kind = runtime::host::record_kind_t::actor_send;
    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::command;
    header.channel_name = "actor";
    header.message_name = "payload";
    auto parts = detail::encode_actor_packet (header, zlink::message_t::from ("42")).take_items ();
    auto decoded = runtime::decode_mesh_record_header (record, parts, false);
    EXPECT_FALSE (
      spots.dispatch_mesh_record (owner, record, parts, decoded.value (), provider, serializers));
    EXPECT_NO_THROW ((void) decoded.value ());
    ASSERT_TRUE (decoded);
    ASSERT_TRUE (decoded.value ());
    EXPECT_EQ (decoded.value ()->message_name, "payload");
}

TEST (RoutePayloadOwnership, ActorSendWithoutTerminalPreservesIngressHeaderAndFrames)
{
    service_collection_t services;
    services.add_singleton<detail::actor_gateway_runtime_t> ();
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::spot_node_builder_state_t> ("node");
    state->actor_types_by_id["actor"] = "player";
    detail::spot_node_runtime_t spots (state);
    runtime::host::ready_record_t owner;
    owner.owner_kind = runtime::host::owner_kind_t::actor;
    owner.actor =
      detail::actor_ref_access_t::make (node_rid_t::from_string ("node"), "player", "actor", 1);
    runtime::host::receive_record_t record;
    record.kind = runtime::host::record_kind_t::actor_send;
    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::command;
    header.channel_name = "actor";
    header.message_name = "payload";
    auto parts = detail::encode_actor_packet (header, zlink::message_t::from ("42")).take_items ();
    auto decoded = runtime::decode_mesh_record_header (record, parts, false);
    parts[0] = zlink::message_t::from (std::string ("invalid header"));
    EXPECT_FALSE (
      spots.dispatch_mesh_record (owner, record, parts, decoded.value (), provider, serializers));
    ASSERT_TRUE (decoded);
    ASSERT_TRUE (decoded.value ());
    EXPECT_EQ (decoded.value ()->message_name, "payload");
    ASSERT_EQ (parts.size (), 2u);
    EXPECT_EQ (parts[0].to_string (), "invalid header");
    EXPECT_EQ (parts[1].to_string (), "42");
}

TEST (RoutePayloadOwnership, MeshIngressSkipsRecordsWithoutEnvelopeHeaders)
{
    runtime::host::receive_record_t record;
    auto parts =
      std::vector<zlink::message_t>{zlink::message_t::from (std::string ("invalid header"))};
    for (auto kind : {runtime::host::record_kind_t::spot_multicast,
                      runtime::host::record_kind_t::spot_control}) {
        record.kind = kind;
        auto decoded = runtime::decode_mesh_record_header (record, parts, true);
        ASSERT_TRUE (decoded);
        EXPECT_FALSE (decoded.value ());
        ASSERT_EQ (parts.size (), 1u);
        EXPECT_EQ (parts[0].to_string (), "invalid header");
    }
}

TEST (RoutePayloadOwnership, MeshIngressRejectsMalformedRouteAndActorHeaders)
{
    runtime::host::receive_record_t record;
    for (auto kind :
         {runtime::host::record_kind_t::node_send, runtime::host::record_kind_t::actor_send,
          runtime::host::record_kind_t::actor_request}) {
        record.kind = kind;
        auto parts =
          std::vector<zlink::message_t>{zlink::message_t::from (std::string ("invalid header"))};
        auto decoded = runtime::decode_mesh_record_header (record, parts, true);
        EXPECT_FALSE (decoded);
        EXPECT_EQ (decoded.error_kind (), framework_error_kind_t::protocol_error);
        ASSERT_EQ (parts.size (), 1u);
        EXPECT_EQ (parts[0].to_string (), "invalid header");
    }
}

TEST (RoutePayloadOwnership, MeshIngressRepliesToInvalidRequestHeadersForEveryOwner)
{
    namespace host = runtime::host;
    namespace msg = runtime::messaging;
    auto reply_host = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "header-rejection",
                              .node_routing_id = zlink::routing_id_t::from ("reply").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    msg::envelope_codec_t codec;
    dispatch_options_t options;
    options.message_flow (message_flow_log_mode_t::normal);
    auto observations =
      std::make_shared<test::telemetry_observations_t<message_dispatch_error_event_t>> ();
    std::vector<message_dispatch_error_event_t> errors;
    detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      options, [observations] (const message_dispatch_error_event_t &event) {
          observations->record (event);
      });
    for (auto kind : {host::record_kind_t::spot_request, host::record_kind_t::node_request,
                      host::record_kind_t::channel_request}) {
        SCOPED_TRACE (static_cast<int> (kind));
        host::receive_record_t record;
        record.kind = kind;
        record.channel_name = "mesh";
        int replies = 0;
        std::vector<zlink::message_t> reply_parts;
        record.reply_token.host = reply_host;
        record.reply_token.local_reply = [&] (const std::vector<zlink::message_t> &parts) {
            ++replies;
            reply_parts = parts;
            return true;
        };
        channel_header_proto_t header;
        header.set_kind (zlink::framework::channel::v1::REQUEST);
        header.set_channel_name ("mesh");
        header.set_message_name ("request");
        header.set_content_type ("application/json");
        header.set_correlation_id ("request-correlation");
        header.set_flow_id ("01890a5d-ac96-774b-bcce-b302099a8057");
        header.set_flow_origin (zlink::framework::channel::v1::APPLICATION);
        auto invalid_flow = header;
        invalid_flow.set_flow_id ("ZZZZ0a5d-ac96-774b-bcce-b302099a8057");
        auto invalid_flow_type = header;
        invalid_flow_type.set_flow_origin (
          static_cast<zlink::framework::channel::v1::FlowOrigin> (7));
        auto invalid_metadata = header;
        invalid_metadata.add_metadata ()->set_value ("invalid");
        auto invalid_content_type = header;
        invalid_content_type.set_content_type (std::string ("application/json\0", 17));
        auto invalid_deadline = header;
        invalid_deadline.set_deadline (std::string ("2026-11-17\0", 11));
        const std::vector<std::pair<std::string, channel_header_proto_t>> invalid_headers{
          {"flow", std::move (invalid_flow)},
          {"flow-origin", std::move (invalid_flow_type)},
          {"metadata", std::move (invalid_metadata)},
          {"content-type", std::move (invalid_content_type)},
          {"deadline", std::move (invalid_deadline)}};
        for (const auto &[name, invalid] : invalid_headers) {
            SCOPED_TRACE (name);
            const auto previous_errors = errors.size ();
            const auto previous_replies = replies;
            reply_parts.clear ();
            auto parts = std::vector<zlink::message_t>{
              zlink::message_t::from (encode_channel_header_proto (invalid)),
              zlink::message_t::from ("42")};
            auto rejected = runtime::decode_mesh_record_header (record, parts, true, options);
            EXPECT_FALSE (rejected);
            EXPECT_EQ (rejected.error_kind (), framework_error_kind_t::protocol_error);
            EXPECT_EQ (replies, previous_replies + 1);
            test::acknowledge_delivery ();
            errors = observations->snapshot ();
            ASSERT_EQ (errors.size (), previous_errors + 1);
            EXPECT_EQ (errors.back ().action, dispatch_error_action_t::reply_error);
            EXPECT_EQ (errors.back ().reason, dispatch_error_reason_t::invalid_frame);
            EXPECT_EQ (errors.back ().correlation_id, header.correlation_id ());
            EXPECT_EQ (errors.back ().flow_id, name == "metadata"
                                                 ? std::optional<std::string> (header.flow_id ())
                                                 : std::nullopt);
            ASSERT_EQ (reply_parts.size (), 2u);
            auto reply = codec.decode_header (msg::message_parts_t (reply_parts));
            ASSERT_TRUE (reply);
            EXPECT_EQ (reply.value ().kind, msg::message_kind_t::error);
            EXPECT_EQ (reply.value ().error_code, "protocol_error");
            EXPECT_EQ (reply.value ().correlation_id, header.correlation_id ());
            EXPECT_EQ (reply.value ().channel_name, header.channel_name ());
            EXPECT_EQ (reply.value ().message_name, header.message_name ());
        }
        // Without readable correlation there is no request to attach a reply to.
        const auto previous_replies = replies;
        const auto previous_errors = errors.size ();
        auto unreadable = std::vector<zlink::message_t>{zlink::message_t::from ("invalid header")};
        EXPECT_FALSE (runtime::decode_mesh_record_header (record, unreadable, true, options));
        EXPECT_EQ (replies, previous_replies);
        test::acknowledge_delivery ();
        errors = observations->snapshot ();
        ASSERT_EQ (errors.size (), previous_errors + 1);
        EXPECT_EQ (errors.back ().action, dispatch_error_action_t::drop);
        EXPECT_FALSE (errors.back ().correlation_id);
    }
}

TEST (RoutePayloadOwnership, MeshIngressDropsInvalidSendsAndReportsOnceForEveryOwner)
{
    namespace host = runtime::host;
    namespace msg = runtime::messaging;
    dispatch_options_t options;
    options.message_flow (message_flow_log_mode_t::normal);
    auto observations =
      std::make_shared<test::telemetry_observations_t<message_dispatch_error_event_t>> ();
    std::vector<message_dispatch_error_event_t> errors;
    detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      options, [observations] (const message_dispatch_error_event_t &event) {
          observations->record (event);
      });
    for (auto kind : {host::record_kind_t::actor_send, host::record_kind_t::spot_send,
                      host::record_kind_t::node_send, host::record_kind_t::channel_send}) {
        SCOPED_TRACE (static_cast<int> (kind));
        host::receive_record_t record;
        record.kind = kind;
        record.channel_name = "mesh";
        int replies = 0;
        record.reply_token.local_reply = [&] (const std::vector<zlink::message_t> &) {
            ++replies;
            return true;
        };
        auto parts = std::vector<zlink::message_t>{zlink::message_t::from ("invalid header")};
        const auto previous_errors = errors.size ();
        auto decoded = runtime::decode_mesh_record_header (record, parts, true, options);
        EXPECT_FALSE (decoded);
        EXPECT_EQ (decoded.error_kind (), framework_error_kind_t::protocol_error);
        EXPECT_EQ (replies, 0);
        test::acknowledge_delivery ();
        errors = observations->snapshot ();
        ASSERT_EQ (errors.size (), previous_errors + 1);
        EXPECT_EQ (errors.back ().reason, dispatch_error_reason_t::invalid_frame);
        EXPECT_EQ (errors.back ().action, dispatch_error_action_t::drop);
        EXPECT_EQ (errors.back ().message_kind, dispatch_message_kind_t::send);
        EXPECT_EQ (errors.back ().surface,
                   kind == host::record_kind_t::actor_send  ? dispatch_error_surface_t::spot_actor
                   : kind == host::record_kind_t::spot_send ? dispatch_error_surface_t::spot_route
                   : kind == host::record_kind_t::node_send
                     ? dispatch_error_surface_t::node
                     : dispatch_error_surface_t::route_mesh_channel);
        EXPECT_FALSE (errors.back ().flow_id);
        EXPECT_FALSE (errors.back ().correlation_id);
        ASSERT_EQ (parts.size (), 1u);
        EXPECT_EQ (parts[0].to_string (), "invalid header");
    }
}

class client_node_store_t : public runtime::in_memory_location_repository_t
{
  public:
    int lists = 0;
    task_t<location_page_t<mesh_node_descriptor_t>>
    list_mesh_nodes_core (std::string mesh_name, location_page_request_t = {}) override
    {
        ++lists;
        mesh_node_descriptor_t target;
        target.mesh_name = std::move (mesh_name);
        target.rid = zlink::routing_id_t::from ("session-node");
        target.object_role = object_role_t::client;
        location_page_t<mesh_node_descriptor_t> page;
        page.items.push_back (std::move (target));
        co_return page;
    }
};

TEST (RoutePayloadOwnership, MalformedReplyRouteMatchesSharedFourLanguageContract)
{
    namespace host = runtime::host;
    namespace msg = runtime::messaging;
    const auto root = zlink::framework::test::repository_root ();
    std::ifstream fixture (root / "framework/test/fixtures/malformed-envelope-reply-route.tsv");
    ASSERT_TRUE (fixture.is_open ());
    auto reply_host = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "header-rejection",
                              .node_routing_id = zlink::routing_id_t::from ("reply").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    std::string row;
    int count = 0;
    while (std::getline (fixture, row)) {
        if (!row.empty () && row.back () == '\r')
            row.pop_back ();
        if (row.empty () || row.front () == '#')
            continue;
        std::istringstream input (row);
        std::string id, request, json, action;
        std::getline (input, id, '\t');
        std::getline (input, request, '\t');
        std::getline (input, json, '\t');
        std::getline (input, action, '\t');
        (void) json; // The shared table's payload column describes the legacy JSON wire format.
        channel_header_proto_t header;
        header.set_kind (zlink::framework::channel::v1::REQUEST);
        header.set_channel_name ("play");
        header.set_message_name ("String");
        header.set_content_type ("application/json");
        header.set_correlation_id ("reply-correlation");
        bool malformed_wire = false;
        if (id == "syntax" || id == "trailing-json") {
            malformed_wire = true;
        } else if (id == "correlation-65") {
            header.set_correlation_id (std::string (65, 'a'));
        } else if (id == "correlation-nonascii") {
            header.set_correlation_id ("\xc3\xa9");
        } else if (id == "correlation-64") {
            header.set_correlation_id (std::string (64, 'a'));
        } else if (id == "correlation-space") {
            header.set_correlation_id (" ");
        } else if (id == "correlation-control") {
            header.set_correlation_id (std::string ("\0\x7f", 2));
        } else if (id == "correlation-empty") {
            header.set_correlation_id ("");
        } else if (id == "correlation-null" || id == "correlation-number") {
            header.clear_correlation_id ();
        } else if (id == "content-type") {
            header.set_content_type (std::string ("application/json\0", 17));
        } else if (id == "send-marker") {
            header.set_kind (static_cast<zlink::framework::channel::v1::ChannelKind> (99));
        }
        const bool invalid_metadata =
          id == "metadata" || id == "correlation-64" || id == "correlation-space"
          || id == "correlation-control" || id == "correlation-empty" || id == "correlation-null"
          || id == "correlation-number" || id == "send-metadata" || id == "send-header-request"
          || id == "kind-type" || id == "kind-value" || id == "kind-boolean"
          || id == "kind-fraction" || id == "kind-overflow" || id == "marker"
          || id == "marker-fraction";
        if (invalid_metadata)
            header.add_metadata ()->set_value ("invalid");
        const auto wire =
          malformed_wire ? std::string ("\xff", 1) : encode_channel_header_proto (header);
        const auto expected_correlation = header.correlation_id ();
        SCOPED_TRACE (id);
        for (auto kind : request == "true" ? std::vector{host::record_kind_t::node_request,
                                                         host::record_kind_t::channel_request,
                                                         host::record_kind_t::spot_request}
                                           : std::vector{host::record_kind_t::node_send,
                                                         host::record_kind_t::channel_send,
                                                         host::record_kind_t::spot_send}) {
            SCOPED_TRACE (static_cast<int> (kind));
            host::receive_record_t record;
            record.kind = kind;
            record.channel_name = "play";
            int replies = 0;
            std::vector<zlink::message_t> reply_parts;
            if (request == "true") {
                record.reply_token.host = reply_host;
                record.reply_token.local_reply = [&] (const std::vector<zlink::message_t> &parts) {
                    ++replies;
                    reply_parts = parts;
                    return true;
                };
            }
            dispatch_options_t options;
            options.message_flow (message_flow_log_mode_t::normal);
            auto observations =
              std::make_shared<test::telemetry_observations_t<message_dispatch_error_event_t>> ();
            std::vector<message_dispatch_error_event_t> errors;
            detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
              options, [observations] (const message_dispatch_error_event_t &event) {
                  observations->record (event);
              });
            auto parts = std::vector<zlink::message_t>{zlink::message_t::from (wire),
                                                       zlink::message_t::from ("request")};
            auto result = runtime::decode_mesh_record_header (record, parts, false, options);
            EXPECT_FALSE (result);
            EXPECT_EQ (replies, action == "reply_error" ? 1 : 0);
            test::acknowledge_delivery ();
            errors = observations->snapshot ();
            ASSERT_EQ (errors.size (), 1u);
            EXPECT_EQ (errors[0].reason, dispatch_error_reason_t::invalid_frame);
            EXPECT_EQ (errors[0].action, action == "reply_error"
                                           ? dispatch_error_action_t::reply_error
                                           : dispatch_error_action_t::drop);
            if (!reply_parts.empty ()) {
                auto reply =
                  msg::envelope_codec_t{}.decode_header (msg::message_parts_t (reply_parts), false);
                ASSERT_TRUE (reply);
                EXPECT_EQ (reply.value ().kind, msg::message_kind_t::error);
                EXPECT_EQ (reply.value ().error_code, "protocol_error");
                EXPECT_EQ (reply.value ().correlation_id, expected_correlation);
            }
        }
        ++count;
    }
    EXPECT_EQ (count, 22);
}

namespace
{
std::shared_ptr<detail::mesh_node_builder_state_t> make_wire_test_node (const char *rid,
                                                                        object_role_t role)
{
    auto state = test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("mesh");
    state->core_context = std::make_shared<zlink::context_t> ();
    state->routing_id = zlink::routing_id_t::from (rid);
    state->listen_endpoint = "tcp://127.0.0.1:0";
    state->listen_port.reset ();
    state->object_role = role;
    state->channels.emplace ("work", detail::mesh_channel_registration_t{100, {}, true, true});
    return state;
}
}

namespace
{
auto observe_bound_session_push (detail::actor_gateway_runtime_t &gateway)
{
    auto observations = std::make_shared<test::telemetry_observations_t<message_flow_event_t>> ();
    dispatch_options_t dispatch;
    dispatch.message_flow (message_flow_log_mode_t::detailed);
    detail::dispatch_options_access_t::set_observer_for_tests (
      dispatch, [observations] (const auto &event) { observations->record (event); });
    gateway.set_dispatch (std::move (dispatch));
    return observations;
}

std::size_t count_dropped_pushes (const std::vector<message_flow_event_t> &events)
{
    return std::count_if (events.begin (), events.end (), [] (const auto &event) {
        return event.outcome == message_flow_outcome_t::dropped;
    });
}

void verify_spot_bound_session_send (bool reject_unreliable)
{
    namespace msg = runtime::messaging;
    auto source_state = make_wire_test_node ("actor-node", object_role_t::server);
    auto target_state = make_wire_test_node ("session-node", object_role_t::client);
    detail::mesh_node_runtime_t source (source_state), target (target_state);
    auto store = std::make_shared<client_node_store_t> ();
    source.configure_user_spot_operations (store, {});
    source.start ().result ().value ();
    target.start ().result ().value ();
    source.connect_peer (*target_state->routing_id, target.status ().local_endpoint ());
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    auto pump = [] (detail::mesh_node_runtime_t &node) {
        node.dispatch_ready ([] (const auto &, const auto &, auto, auto) {}).result ().value ();
    };
    while ((source.admitted_peer_count () == 0 || target.admitted_peer_count () == 0)
           && std::chrono::steady_clock::now () < deadline) {
        pump (source);
        pump (target);
        std::this_thread::yield ();
    }
    ASSERT_EQ (source.admitted_peer_count (), 1u);
    ASSERT_EQ (target.admitted_peer_count (), 1u);
    serializer_registry_t serializers;
    auto builder = test::runtime_failure_builder ();
    auto client = builder.route_client (serializers);
    detail::channel_runtime_t::from (builder.message_bus ())
      .bind_mesh_node_transport (
        "mesh",
        [&source] (const auto &rid,
                   runtime::messaging::message_parts_t parts) -> task_t<result_t<void>> {
            const auto sent = co_await source.send_to_node (rid, std::move (parts).take_items ());
            if (sent == zlink::submit_result_t::ok)
                co_return result_t<void>::success ();
            co_return result_t<void>::failure (
              runtime::messaging::map_submit_result_error_kind (sent), "node send failed");
        },
        {});
    detail::actor_gateway_runtime_t gateway;
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "actor", 1);
    const auto user_send =
      client.send_to_node ("mesh", *target_state->routing_id, 42).async ().result ();
    ASSERT_FALSE (user_send);
    EXPECT_EQ (user_send.error_kind (), framework_error_kind_t::not_found);
    ASSERT_TRUE (gateway.bind_session_route (
      actor, detail::spot_node_runtime_t (source_state->spot_state).native_node (), serializers,
      "mesh", *target_state->routing_id));
    const auto observations = observe_bound_session_push (gateway);
    gateway.bind_serializers (serializers);
    auto session = gateway.actor_context (actor).bound_session ();
    if (reject_unreliable) {
        auto submission = session.send (std::string ("unreliable")).unreliable (3).async ();
        EXPECT_TRUE (submission.await_ready ());
        const auto result = submission.result ();
        EXPECT_FALSE (result);
        EXPECT_TRUE (result.error ()
                     && result.error_kind () == framework_error_kind_t::invalid_operation);
    }

    // The reliable control push uses the same FIFO and peer connection.
    // Its arrival bounds any preceding push that could have been sent on that route.
    store->lists = 0;
    if (reject_unreliable) {
        ASSERT_TRUE (session.send (42).async ().result ());
    } else {
        ASSERT_TRUE (gateway.dispatch_bound_session_send (actor, "reply", stream_codec_t::json,
                                                          zlink::message_t::from ("42")));
    }
    const auto control_packet = reject_unreliable ? detail::message_name<int> () : "reply";
    bool delivered = false;
    std::size_t unexpected_frames = 0;
    const auto receive_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (!delivered && std::chrono::steady_clock::now () < receive_deadline) {
        target
          .dispatch_ready ([&] (const auto &, const auto &, auto parts, auto) {
              const msg::message_parts_t message_parts (std::move (parts));
              const msg::envelope_codec_t codec;
              const auto decoded = codec.decode_header (message_parts, false);
              if (!decoded
                  || decoded.value ().message_name
                       != detail::actor_bound_session_route_request_t::packet_name)
                  return;
              const auto body = codec.decode_body (message_parts);
              ASSERT_TRUE (body);
              const auto request =
                serializers.get<detail::actor_bound_session_route_request_t> ().deserialize (
                  detail::encoded_payload_from_raw (body.value ()));
              if (request.packet_name_value == control_packet)
                  delivered = true;
              else
                  ++unexpected_frames;
          })
          .result ()
          .value ();
        std::this_thread::yield ();
    }
    EXPECT_TRUE (delivered);
    EXPECT_EQ (unexpected_frames, 0u);
    EXPECT_EQ (store->lists, 0);
    test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (2));
    EXPECT_EQ (count_dropped_pushes (observations->snapshot ()), 0u);
    source.stop ();
    target.stop ();
}
} // namespace

TEST (RoutePayloadOwnership, BoundSessionInternalSendSkipsUserTargetClassification)
{
    verify_spot_bound_session_send (false);
}

TEST (RoutePayloadOwnership, SpotBoundSessionRejectsUnreliablePushAtSubmission)
{
    verify_spot_bound_session_send (true);
}

TEST (RoutePayloadOwnership, ReliableBoundSessionSinkRejectsUnreliablePushAtSubmission)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto observations = observe_bound_session_push (gateway);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "reliable-sink-actor", 1);
    auto frames = std::make_shared<std::atomic_size_t> (0);
    ASSERT_TRUE (gateway.bind_session_sink (
      actor, [frames] (std::string, stream_codec_t, const zlink::message_t &) {
          ++*frames;
          return task_t<void> (result_t<void>::success ());
      }));

    auto session = gateway.actor_context (actor).bound_session ();
    auto submission = session.send (std::string ("unreliable")).unreliable (3).async ();
    EXPECT_TRUE (submission.await_ready ());
    const auto result = submission.result ();
    EXPECT_FALSE (result);
    EXPECT_TRUE (result.error ()
                 && result.error_kind () == framework_error_kind_t::invalid_operation);
    EXPECT_EQ (frames->load (), 0u);
    test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (2));
    EXPECT_EQ (count_dropped_pushes (observations->snapshot ()), 0u);

    ASSERT_TRUE (session.send (std::string ("reliable")).async ().result ());
    EXPECT_EQ (frames->load (), 1u);
}

TEST (RoutePayloadOwnership, NativeBoundSessionWithoutRouteIsUnavailableAtSubmission)
{
    auto app = app_t::create ();
    const auto node = zlink::routing_id_t::from ("native-route-node");
    app.add_zlink_framework ([&] (zlink_framework_options_t &options) {
        options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
        options.add_route_mesh ("native-route-mesh")
          .set_object_role (object_role_t::none)
          .set_routing_id (node)
          .listen (0);
    });
    auto provider = app.advanced ().services ().build_provider ();
    test::scope_exit_t close_provider ([&] { provider.close (); });
    auto &gateway = provider.get_required<detail::actor_gateway_runtime_t> ();
    const auto state = gateway.weak_state ().lock ();
    ASSERT_TRUE (state && state->bound_session_sender);
    const auto observations = observe_bound_session_push (gateway);
    const auto actor = detail::actor_ref_access_t::make (
      node_rid_t::from_string ("native-route-node"), "player", "native-route-actor", 7);
    ASSERT_TRUE (gateway.record_bound_session_route (actor, node, std::nullopt, 11, 13, 17, 19));

    auto reliable = gateway.actor_context (actor).bound_session ().send (42).async ();
    ASSERT_TRUE (reliable.await_ready ());
    const auto reliable_result = reliable.result ();
    EXPECT_FALSE (reliable_result);
    EXPECT_TRUE (reliable_result.error ()
                 && reliable_result.error_kind () == framework_error_kind_t::unavailable);

    auto submission = gateway.actor_context (actor)
                        .bound_session ()
                        .send (std::string ("unreliable"))
                        .unreliable (3)
                        .async ();
    EXPECT_TRUE (submission.await_ready ());
    const auto result = submission.result ();
    EXPECT_FALSE (result);
    EXPECT_TRUE (result.error () && result.error_kind () == framework_error_kind_t::unavailable);
    test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (2));
    const auto events = observations->snapshot ();
    EXPECT_EQ (count_dropped_pushes (events), 0u);
    EXPECT_TRUE (std::none_of (events.begin (), events.end (), [] (const auto &event) {
        return event.detail_stage == "fifo_accepted";
    }));
}

TEST (RoutePayloadOwnership, BoundSessionReliableSinkReturnsInvalidOperationForChannel)
{
    detail::bound_session_sink_t sink (detail::bound_session_reliable_sink_t (
      [] (std::string, stream_codec_t, const zlink::message_t &) {
          ADD_FAILURE () << "unreliable push invoked a reliable sink";
          return task_t<void> (result_t<void>::success ());
      }));

    const auto result =
      sink ("push", stream_codec_t::json, zlink::message_t::from ("42"), 3, nullptr).result ();
    EXPECT_EQ (result.error_kind (), framework_error_kind_t::invalid_operation);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliableTerminalFailureDoesNotTraceADrop)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto observations = observe_bound_session_push (gateway);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "failing-route-actor", 1);
    gateway.on_bound_session_send ([] (const actor_ref_t &, const detail::actor_bound_session_route_t &,
                                       const detail::stream_header_t &, const zlink::message_t &,
                                       std::optional<std::uint8_t>) -> task_t<result_t<void>> {
        co_return result_t<void>::failure (framework_error_kind_t::shutting_down,
                                           "source transport is stopping");
    });
    ASSERT_TRUE (
      gateway.record_bound_session_route (actor, zlink::routing_id_t::from ("owner-node"),
                                          zlink::routing_id_t::from ("session"), 1, 1, 1, 1));

    const auto result =
      gateway.actor_context (actor).bound_session ().send (42).unreliable (3).async ().result ();
    EXPECT_EQ (result.error_kind (), framework_error_kind_t::shutting_down);
    test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (2));
    EXPECT_EQ (count_dropped_pushes (observations->snapshot ()), 0u);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtShutdownCompletes)
{
    auto app = app_t::create ();
    app.add_zlink_framework ([] (zlink_framework_options_t &options) {
        options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
        options.add_route_mesh ("shutdown-mesh").set_object_role (object_role_t::none).listen (0);
    });
    auto service = std::make_unique<route_host_fixture_service_t> (app, nullptr);
    auto *view = service.get ();
    app.add_hosted_service (std::move (service));
    char program[] = "bound-push-shutdown";
    char *arguments[] = {program, nullptr};
    std::thread run ([&] { app.run (1, arguments); });
    test::scope_exit_t stop_app ([&] {
        app.request_stop ();
        if (run.joinable ())
            run.join ();
    });
    const auto startup_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (!app.is_ready () && std::chrono::steady_clock::now () < startup_deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (app.is_ready ());
    auto &gateway = view->services->get_required<detail::actor_gateway_runtime_t> ();
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "shutdown-route-actor", 1);
    auto entered = std::make_shared<std::promise<void>> ();
    auto entered_future = entered->get_future ();
    auto gate = std::make_shared<task_completion_source_t<result_t<void>>> ();
    test::scope_exit_t release_gate (
      [&] { gate->complete (result_t<result_t<void>>::success (result_t<void>::success ())); });
    auto sender_calls = std::make_shared<std::atomic_size_t> (0);
    gateway.on_bound_session_send (
      [entered, gate, sender_calls] (const actor_ref_t &, const detail::actor_bound_session_route_t &,
                                     const detail::stream_header_t &, const zlink::message_t &,
                                     std::optional<std::uint8_t>) -> task_t<result_t<void>> {
          if (sender_calls->fetch_add (1) == 0) {
              entered->set_value ();
              co_return co_await gate->task ();
          }
          co_return result_t<void>::success ();
      });
    ASSERT_TRUE (
      gateway.record_bound_session_route (actor, zlink::routing_id_t::from ("owner-node"),
                                          zlink::routing_id_t::from ("session"), 1, 1, 1, 1));
    auto session = gateway.actor_context (actor).bound_session ();
    ASSERT_TRUE (session.send (std::string ("held")).async ().result ());
    ASSERT_EQ (entered_future.wait_for (std::chrono::seconds (5)), std::future_status::ready);
    auto queued = session.send (42).unreliable (3).async ();
    ASSERT_FALSE (queued.await_ready ());

    app.request_stop ();
    run.join ();
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::milliseconds (250);
    while (!queued.await_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (queued.await_ready ()) << "queued push remains pending after runtime shutdown";
    EXPECT_EQ (queued.result ().error_kind (), framework_error_kind_t::shutting_down);
    EXPECT_EQ (sender_calls->load (), 1u);
}

namespace
{
enum class binding_loss_t
{
    unbind,
    replace,
    retire
};

void expect_queued_push_unavailable (binding_loss_t loss)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto observations = observe_bound_session_push (gateway);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "lost-route-actor", 1);
    const auto owner = zlink::routing_id_t::from ("owner-node");
    const auto session_rid = zlink::routing_id_t::from ("lost-route-session");
    auto gate = std::make_shared<task_completion_source_t<result_t<void>>> ();
    auto sender_calls = std::make_shared<std::atomic_size_t> (0);
    auto unreliable_frames = std::make_shared<std::atomic_size_t> (0);
    auto held_entered = std::make_shared<std::atomic_bool> (false);
    // The sender is installed before the route so the route records the owner sink whose fence
    // is re-read at dispatch (make_session_owner_sink).
    gateway.on_bound_session_send (
      [gate, sender_calls, unreliable_frames, held_entered] (
        const actor_ref_t &, const detail::actor_bound_session_route_t &, const detail::stream_header_t &,
        const zlink::message_t &, std::optional<std::uint8_t> channel) -> task_t<result_t<void>> {
          const auto index = sender_calls->fetch_add (1);
          if (channel)
              ++*unreliable_frames;
          if (index == 0) {
              held_entered->store (true);
              auto terminal = co_await gate->task ();
              co_return terminal;
          }
          co_return result_t<void>::success ();
      });
    ASSERT_TRUE (gateway.record_bound_session_route (actor, owner, session_rid, 1, 1, 1, 1));

    auto session = gateway.actor_context (actor).bound_session ();
    test::scope_exit_t release_gate (
      [&] { gate->complete (result_t<result_t<void>>::success (result_t<void>::success ())); });
    auto held = session.send (std::string ("held")).async ();
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (!held_entered->load () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (held_entered->load ());

    auto submission = session.send (std::string ("unreliable")).unreliable (3).async ();
    EXPECT_FALSE (submission.await_ready ());
    EXPECT_EQ (sender_calls->load (), 1u);

    switch (loss) {
    case binding_loss_t::unbind:
        gateway.unbind_session_stream (std::string (actor.actor_id ().value ()));
        break;
    case binding_loss_t::replace:
        ASSERT_TRUE (gateway.record_bound_session_route (
          actor, owner, zlink::routing_id_t::from ("replacement-session"), 1, 1, 1, 2));
        break;
    case binding_loss_t::retire:
        ASSERT_TRUE (gateway.retire_bound_session_route (actor, owner, session_rid, 1));
        break;
    }
    if (loss != binding_loss_t::replace) {
        SCOPED_TRACE (loss == binding_loss_t::unbind ? "fresh push after unbind"
                                                     : "fresh push after peer retire");
        EXPECT_EQ (session.send (42).async ().result ().error_kind (),
                   framework_error_kind_t::invalid_operation);
        EXPECT_EQ (session.send (42).unreliable (3).async ().result ().error_kind (),
                   framework_error_kind_t::invalid_operation);
    }
    EXPECT_TRUE (submission.await_ready ()) << "queued push remains pending after binding loss";
    EXPECT_TRUE (gate->complete (result_t<result_t<void>>::success (result_t<void>::success ())));

    EXPECT_TRUE (held.result ());
    const auto result = submission.result ();
    EXPECT_FALSE (result);
    EXPECT_TRUE (result.error () && result.error_kind () == framework_error_kind_t::unavailable);
    EXPECT_EQ (sender_calls->load (), 1u);
    EXPECT_EQ (unreliable_frames->load (), 0u);
    test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (2));
    EXPECT_EQ (count_dropped_pushes (observations->snapshot ()), 0u);
}

} // namespace

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtUnbindIsUnavailable)
{
    expect_queued_push_unavailable (binding_loss_t::unbind);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtReplacementIsUnavailable)
{
    expect_queued_push_unavailable (binding_loss_t::replace);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushLosingRouteAfterAdmissionIsUnavailable)
{
    expect_queued_push_unavailable (binding_loss_t::retire);
}

namespace
{
enum class held_stream_action_t
{
    peer_close,
    local_close,
    replace,
    reject_replacement,
    reject_overlapping_replacements,
    reject_overlapping_route_publication,
    reject_first_accept_second,
    reject_first_reject_second,
    accept_first_reject_second,
    cancel_before_publication
};

void expect_held_stream_push (held_stream_action_t action)
{
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::actor_gateway_state_t> ();
    detail::actor_gateway_runtime_t gateway (state);
    gateway.bind_serializers (serializers);
    auto manager = gateway.manager ();
    auto builder = test::runtime_failure_builder ();
    builder.stream ("fifo-close").bind ("tcp://127.0.0.1:0");
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("fifo-close");
    detail::session_actor_manager_access_t::attach (manager, stream);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "fifo-close-actor", 1);
    std::promise<void> entered;
    std::promise<void> release;
    auto release_writer = release.get_future ();
    std::atomic_size_t writer_calls{0};
    streams.attach_transport_writer (
      stream, [&] (const detail::stream_header_t &header, const zlink::message_t &) {
          if ((header.kind () == detail::stream_message_kind_t::send || header.unreliable)
              && writer_calls++ == 0) {
              entered.set_value ();
              release_writer.wait ();
          }
          return task_t<void> (result_t<void>::success ());
      });
    ASSERT_TRUE (manager.bind (actor).async ().result ());
    const auto owner = zlink::routing_id_t::from ("actor-node");
    const bool publish_route = action == held_stream_action_t::reject_overlapping_route_publication;
    if (publish_route) {
        ASSERT_TRUE (gateway.record_bound_session_route (
          actor, owner, zlink::routing_id_t::from ("old-route"), 1, 1, 1, 11));
    }
    auto held = std::async (std::launch::async, [&] {
        return gateway.actor_context (actor).bound_session ().send (42).async ().result ();
    });
    bool writer_released = false;
    test::scope_exit_t unblock_writer ([&] {
        if (!writer_released)
            release.set_value ();
    });
    ASSERT_EQ (entered.get_future ().wait_for (std::chrono::seconds (5)), std::future_status::ready);
    auto queued = gateway.actor_context (actor).bound_session ().send (43).unreliable (3).async ();
    ASSERT_FALSE (queued.await_ready ());

    auto completions = std::make_shared<std::atomic_size_t> (0);
    state->sync ([&] {
        auto &entry = state->pending_bound_session_sends.begin ()->second.entries.back ();
        auto complete = std::move (entry->completion);
        entry->completion = [completions, complete = std::move (complete)] (result_t<void> result) {
            ++*completions;
            complete (std::move (result));
        };
    });

    if (action == held_stream_action_t::replace
        || action == held_stream_action_t::reject_replacement
        || action == held_stream_action_t::reject_overlapping_replacements || publish_route
        || action == held_stream_action_t::reject_first_accept_second
        || action == held_stream_action_t::reject_first_reject_second
        || action == held_stream_action_t::accept_first_reject_second
        || action == held_stream_action_t::cancel_before_publication) {
        auto replacement = gateway.manager ();
        auto next = streams.open_session ("fifo-close");
        detail::session_actor_manager_access_t::attach (replacement, next);
        streams.attach_transport_writer (
          next, [] (const detail::stream_header_t &, const zlink::message_t &) {
              return task_t<void> (result_t<void>::success ());
          });
        if (action == held_stream_action_t::reject_replacement) {
            detail::session_actor_manager_access_t::bind_native (
              replacement, [state] (actor_ref_t, std::uint64_t, std::uint16_t,
                                    std::function<void ()> publish) -> request_task_t<void> {
                  state->sync (publish);
                  throw framework_exception_t (framework_error_kind_t::rejected,
                                               "test rejected the provisional bind");
                  co_return;
              });
        }
        if (action == held_stream_action_t::cancel_before_publication) {
            task_completion_source_t<void> allow_publish;
            std::optional<task_t<void>> child_reply;
            const auto run_child = [] (std::shared_ptr<detail::actor_gateway_state_t> state,
                                       actor_ref_t actor, task_t<void> gate,
                                       std::function<void ()> publish) -> request_task_t<void> {
                co_await gate;
                detail::actor_gateway_runtime_t (state)
                  .record_bound_session_route_transition (
                    actor,
                    {zlink::routing_id_t::from ("actor-node"),
                     zlink::routing_id_t::from ("late-route"), 1, 1, 1, 1, 12},
                    std::move (publish))
                  .value ();
            };
            detail::session_actor_manager_access_t::bind_native (
              replacement, [&](actor_ref_t actor, std::uint64_t, std::uint16_t,
                               std::function<void ()> publish) {
                  // The producer can outlive a waiter on its application-owned reply.
                  const auto previous = detail::exchange_wait_owner ({});
                  auto producer =
                    run_child (state, std::move (actor), allow_publish.task (), std::move (publish));
                  auto child = detail::project_request_reply<void> (
                    producer, [] (const result_t<void> &terminal) { return terminal; });
                  detail::exchange_wait_owner (previous);
                  child_reply.emplace (detail::request_task_access_t::physical_reply (child));
                  return child;
              });
            test::scope_exit_t settle_child ([&] {
                allow_publish.complete (result_t<void>::failure (
                  framework_error_kind_t::rejected, "test discarded pending publication"));
            });
            std::stop_source wait_owner;
            const auto previous = detail::exchange_wait_owner (wait_owner.get_token ());
            const auto incoming = replacement.bind (actor).async ();
            detail::exchange_wait_owner (previous);
            ASSERT_TRUE (child_reply);
            ASSERT_FALSE (child_reply->await_ready ());
            ASSERT_TRUE (wait_owner.request_stop ());
            const auto rolled_back =
              detail::request_task_access_t::physical_reply (incoming).result_for (
                std::chrono::seconds (5));
            ASSERT_TRUE (rolled_back);
            EXPECT_EQ (rolled_back->error_kind (), framework_error_kind_t::shutting_down);
            EXPECT_FALSE (child_reply->await_ready ());
            ASSERT_TRUE (manager.find ("fifo-close-actor"));
            ASSERT_TRUE (allow_publish.complete (result_t<void>::success ()));
            const auto late = child_reply->result_for (std::chrono::seconds (5));
            ASSERT_TRUE (late);
            EXPECT_FALSE (*late);
            if (late->error ())
                EXPECT_EQ (late->error_kind (), framework_error_kind_t::unavailable);
            EXPECT_TRUE (manager.find ("fifo-close-actor"));
            EXPECT_FALSE (queued.await_ready ());
            writer_released = true;
            release.set_value ();
            ASSERT_TRUE (held.get ());
            const auto resumed = queued.result_for (std::chrono::seconds (5));
            ASSERT_TRUE (resumed);
            EXPECT_TRUE (*resumed);
            EXPECT_EQ (writer_calls.load (), 2u);
            EXPECT_EQ (completions->load (), 1u);
            return;
        }
        if (action != held_stream_action_t::replace
            && action != held_stream_action_t::reject_replacement) {
            task_completion_source_t<void> first_terminal;
            task_completion_source_t<void> second_terminal;
            detail::session_actor_manager_access_t::bind_native (
              replacement, [state, &first_terminal] (
                             actor_ref_t, std::uint64_t, std::uint16_t,
                             std::function<void ()> publish) -> request_task_t<void> {
                  state->sync (publish);
                  co_await first_terminal.task ();
              });
            auto first = replacement.bind (actor).async ();
            test::scope_exit_t settle_first ([&] {
                first_terminal.complete (result_t<void>::failure (
                  framework_error_kind_t::rejected, "first replacement rejected"));
            });
            ASSERT_FALSE (first.await_ready ());

            auto other = gateway.manager ();
            auto last = streams.open_session ("fifo-close");
            detail::session_actor_manager_access_t::attach (other, last);
            streams.attach_transport_writer (
              last, [] (const detail::stream_header_t &, const zlink::message_t &) {
                  return task_t<void> (result_t<void>::success ());
              });
            detail::session_actor_manager_access_t::bind_native (
              other, [&] (
                       actor_ref_t actor, std::uint64_t token, std::uint16_t,
                       std::function<void ()> publish) -> request_task_t<void> {
                  if (publish_route) {
                      const auto published = gateway.record_bound_session_route_transition (
                        actor,
                        {owner, zlink::routing_id_t::from ("provisional-route"), 1, 1, 1, 1, 12},
                        std::move (publish));
                      EXPECT_TRUE (published);
                      if (published && published.value ().current)
                          EXPECT_EQ (published.value ().current->binding_token, token);
                      EXPECT_FALSE (queued.await_ready ())
                        << "route publication settled another bind's FIFO";
                  } else {
                      state->sync (publish);
                  }
                  co_await second_terminal.task ();
              });
            const auto second = other.bind (actor).async ();
            test::scope_exit_t settle_second ([&] {
                second_terminal.complete (result_t<void>::failure (
                  framework_error_kind_t::rejected, "second replacement rejected"));
            });
            ASSERT_FALSE (second.await_ready ());
            const bool first_wins = action == held_stream_action_t::accept_first_reject_second;
            const bool second_wins = action == held_stream_action_t::reject_first_accept_second;
            const auto finish = [] (auto &source, const auto &request, bool succeeds) {
                ASSERT_TRUE (source.complete (
                  succeeds ? result_t<void>::success ()
                           : result_t<void>::failure (framework_error_kind_t::rejected,
                                                      "provisional binding rejected")));
                const auto terminal = detail::request_task_access_t::physical_reply (request)
                                        .result_for (std::chrono::seconds (5));
                ASSERT_TRUE (terminal);
                if (succeeds)
                    EXPECT_TRUE (*terminal);
                else
                    EXPECT_EQ (terminal->error_kind (), framework_error_kind_t::rejected);
            };
            if (action == held_stream_action_t::reject_overlapping_replacements || publish_route) {
                finish (second_terminal, second, false);
                EXPECT_FALSE (queued.await_ready ()) << "B rollback settled O before A finished";
                finish (first_terminal, first, false);
            } else {
                finish (first_terminal, first, first_wins);
                EXPECT_EQ (queued.await_ready (), first_wins)
                  << "O FIFO must remain suspended while B can still roll back to O";
                finish (second_terminal, second, second_wins);
            }

            const auto expected_session =
              first_wins ? next.session_id () : second_wins ? last.session_id () : stream.session_id ();
            EXPECT_EQ (state->sync ([&] {
                const auto &record = state->actors_by_id.at ("fifo-close-actor");
                EXPECT_TRUE (record.bound);
                return record.binding_session_id;
            }), expected_session);
            if (!first_wins && !second_wins)
                EXPECT_TRUE (manager.find ("fifo-close-actor"));
            else if (first_wins)
                EXPECT_TRUE (replacement.find ("fifo-close-actor"));
            else
                EXPECT_TRUE (other.find ("fifo-close-actor"));

            writer_released = true;
            release.set_value ();
            ASSERT_TRUE (held.get ());
            const auto terminal = queued.result_for (std::chrono::seconds (5));
            ASSERT_TRUE (terminal);
            if (first_wins || second_wins)
                EXPECT_EQ (terminal->error_kind (), framework_error_kind_t::unavailable);
            else
                EXPECT_TRUE (*terminal);
            EXPECT_EQ (writer_calls.load (), first_wins || second_wins ? 1u : 2u);
            EXPECT_EQ (completions->load (), 1u);
            return;
        }
        const auto binding = replacement.bind (actor).async ().result ();
        if (action == held_stream_action_t::replace) {
            ASSERT_TRUE (binding);
            ASSERT_TRUE (queued.await_ready ());
            EXPECT_EQ (queued.result ().error_kind (), framework_error_kind_t::unavailable);
            EXPECT_EQ (writer_calls.load (), 1u);
        } else {
            ASSERT_EQ (binding.error_kind (), framework_error_kind_t::rejected);
            EXPECT_TRUE (manager.find ("fifo-close-actor"));
            EXPECT_FALSE (queued.await_ready ());
            writer_released = true;
            release.set_value ();
            ASSERT_TRUE (held.get ());
            EXPECT_TRUE (queued.result ());
            EXPECT_EQ (writer_calls.load (), 2u);
        }
        return;
    }

    auto disconnect_terminal = std::make_shared<task_completion_source_t<void>> ();
    state->disconnect_dispatcher =
      [disconnect_terminal] (const actor_ref_t &,
                             const std::optional<runtime::stateful::stream_binding_t> &) {
          return disconnect_terminal->task ();
      };
    const bool peer_close = action == held_stream_action_t::peer_close;
    if (peer_close)
        streams.mark_disconnected (stream);
    else
        streams.mark_connection_closed (stream);
    auto disconnected = detail::session_actor_manager_access_t::disconnect_async (
      manager, peer_close ? detail::bound_session_stop_reason_t::binding_lost
                          : detail::bound_session_stop_reason_t::shutdown);
    EXPECT_TRUE (queued.await_ready ()) << "queued push remains pending during STREAM close";
    if (peer_close) {
        SCOPED_TRACE ("fresh push while the disconnect callback is pending");
        auto session = gateway.actor_context (actor).bound_session ();
        EXPECT_EQ (session.send (42).async ().result ().error_kind (),
                   framework_error_kind_t::invalid_operation);
        EXPECT_EQ (session.send (42).unreliable (3).async ().result ().error_kind (),
                   framework_error_kind_t::invalid_operation);
    }
    disconnect_terminal->complete (result_t<void>::success ());
    ASSERT_TRUE (disconnected.result ());
    ASSERT_TRUE (queued.await_ready ());
    EXPECT_EQ (queued.result ().error_kind (),
               action == held_stream_action_t::peer_close ? framework_error_kind_t::unavailable
                                                          : framework_error_kind_t::shutting_down);
    EXPECT_EQ (writer_calls.load (), 1u);
}
} // namespace

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtPeerStreamCloseIsUnavailable)
{
    expect_held_stream_push (held_stream_action_t::peer_close);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtLocalStreamCloseIsShuttingDown)
{
    expect_held_stream_push (held_stream_action_t::local_close);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtDirectStreamReplacementIsUnavailable)
{
    expect_held_stream_push (held_stream_action_t::replace);
}

TEST (RoutePayloadOwnership, BoundSessionQueuedPushSurvivesRejectedDirectStreamReplacement)
{
    expect_held_stream_push (held_stream_action_t::reject_replacement);
}

TEST (RoutePayloadOwnership, StreamlessSessionBindLeavesNoProvisionalBinding)
{
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::actor_gateway_state_t> ();
    detail::actor_gateway_runtime_t gateway (state);
    gateway.bind_serializers (serializers);
    auto original = gateway.manager ();
    const auto actor = detail::actor_ref_access_t::make (
      node_rid_t::from_string ("actor-node"), "player", "streamless-bind-actor", 1);

    // Exercise the no-record and existing-record branches before attaching a STREAM.
    ASSERT_TRUE (original.bind (actor).async ().result ());
    EXPECT_TRUE (state->sync ([&] { return state->provisional_session_bindings.empty (); }));
    ASSERT_TRUE (original.bind (actor).async ().result ());
    EXPECT_TRUE (state->sync ([&] { return state->provisional_session_bindings.empty (); }));

    auto builder = test::runtime_failure_builder ();
    builder.stream ("streamless-bind").bind ("tcp://127.0.0.1:0");
    auto streams = detail::stream_runtime_t::from (builder);
    auto original_stream = streams.open_session ("streamless-bind");
    auto replacement_stream = streams.open_session ("streamless-bind");
    const auto write = [] (const detail::stream_header_t &, const zlink::message_t &) {
        return task_t<void> (result_t<void>::success ());
    };
    streams.attach_transport_writer (original_stream, write);
    streams.attach_transport_writer (replacement_stream, write);
    detail::session_actor_manager_access_t::attach (original, original_stream);
    ASSERT_TRUE (original.bind (actor).async ().result ());

    auto replacement = gateway.manager ();
    detail::session_actor_manager_access_t::attach (replacement, replacement_stream);
    detail::session_actor_manager_access_t::bind_native (
      replacement, [state] (actor_ref_t, std::uint64_t, std::uint16_t,
                            std::function<void ()> publish) -> request_task_t<void> {
          state->sync (publish);
          throw framework_exception_t (framework_error_kind_t::rejected,
                                       "test rejected the provisional bind");
          co_return;
      });
    EXPECT_EQ (replacement.bind (actor).async ().result ().error_kind (),
               framework_error_kind_t::rejected);
    EXPECT_TRUE (original.find ("streamless-bind-actor"));
    EXPECT_FALSE (replacement.find ("streamless-bind-actor"));
    EXPECT_TRUE (state->sync ([&] { return state->provisional_session_bindings.empty (); }));
}

TEST (RoutePayloadOwnership, SessionBindRollbackRestoresMissingContextStream)
{
    detail::actor_gateway_state_t state;
    detail::session_actor_binding_context_t context;
    const std::string actor_id = "rollback-actor";
    auto stream_state = std::make_shared<detail::stream_state_t> ();
    state.sync ([&] {
        context.actor_tokens.emplace (actor_id, 2);
        auto &binding = state.provisional_session_bindings.try_emplace (2).first->second;
        binding.previous_context_token = 1;
        binding.previous_context_ready = true;
        binding.previous_context_stream = stream_state;

        EXPECT_TRUE (context.settle_binding_on_lane (state, actor_id, 2, binding, false));
        EXPECT_EQ (context.actor_tokens.at (actor_id), 1u);
        EXPECT_TRUE (context.ready_actors.contains (actor_id));
        EXPECT_EQ (context.actor_streams.at (actor_id).lock (), stream_state);
    });
}

TEST (RoutePayloadOwnership, BoundSessionQueuedPushSurvivesOverlappingBindRollbacks)
{
    expect_held_stream_push (held_stream_action_t::reject_overlapping_replacements);
}

TEST (RoutePayloadOwnership, BoundSessionQueuedPushSurvivesOverlappingRoutePublication)
{
    expect_held_stream_push (held_stream_action_t::reject_overlapping_route_publication);
}

TEST (RoutePayloadOwnership, BoundSessionOverlappingBindRejectsFirstAndAcceptsSecond)
{
    expect_held_stream_push (held_stream_action_t::reject_first_accept_second);
}

TEST (RoutePayloadOwnership, BoundSessionOverlappingBindRejectsFirstThenSecond)
{
    expect_held_stream_push (held_stream_action_t::reject_first_reject_second);
}

TEST (RoutePayloadOwnership, BoundSessionOverlappingBindAcceptsFirstAndRejectsSecond)
{
    expect_held_stream_push (held_stream_action_t::accept_first_reject_second);
}

TEST (RoutePayloadOwnership, BoundSessionCancelledBindDiscardsLateNativePublication)
{
    expect_held_stream_push (held_stream_action_t::cancel_before_publication);
}

TEST (RoutePayloadOwnership, BoundSessionPushWithoutBindingIsInvalidOperation)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "unbound-actor", 1);
    auto session = gateway.actor_context (actor).bound_session ();
    EXPECT_EQ (session.send (42).async ().result ().error_kind (),
               framework_error_kind_t::invalid_operation);
    EXPECT_EQ (session.send (42).unreliable (3).async ().result ().error_kind (),
               framework_error_kind_t::invalid_operation);
}

TEST (RoutePayloadOwnership, NativeBoundSessionSnapshotCannotEnqueueAfterUnbind)
{
    using namespace runtime::stateful;
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    auto manager = gateway.manager ();
    auto builder = test::runtime_failure_builder ();
    builder.stream ("native-fifo").bind ("tcp://127.0.0.1:0");
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("native-fifo");
    detail::session_actor_manager_access_t::attach (manager, stream);
    const auto actor = detail::actor_ref_access_t::make (
      node_rid_t::from_string ("actor-node"), "player", "native-fifo-actor", 1);
    const object_ref_t ref{object_kind_t::actor, "native-fifo-actor", 1, 1, "mesh", "actor-node"};
    auto registry = std::make_shared<stream_session_registry_t> (
      [ref] (const std::string &) { return std::make_optional (ref); });
    detail::session_actor_manager_access_t::bind_disconnect (manager, {}, {}, registry);
    ASSERT_TRUE (manager.bind (actor).async ().result ());
    const auto connection = registry->open ("native-fifo");
    const auto [error, binding] = registry->bind_remote (connection, ref, 1, 1);
    ASSERT_EQ (error, stateful_error_t::none);
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, zlink::routing_id_t::from ("actor-node"), zlink::routing_id_t::from ("native-fifo"),
      1, 1, 1, binding.binding_generation));
    auto session = gateway.actor_context (actor).bound_session ();
    auto reliable = session.send (42);
    auto unreliable = session.send (43);
    gateway.unbind_session_stream ("native-fifo-actor");
    ASSERT_TRUE (registry->is_current (binding));

    const auto stale_reliable = reliable.async ().result ();
    EXPECT_FALSE (stale_reliable) << "retired native binding entered the FIFO";
    if (!stale_reliable)
        EXPECT_EQ (stale_reliable.error_kind (), framework_error_kind_t::unavailable);
    const auto stale_unreliable = unreliable.unreliable (3).async ().result ();
    ASSERT_FALSE (stale_unreliable);
    EXPECT_EQ (stale_unreliable.error_kind (), framework_error_kind_t::unavailable);
    bool approved = false;
    const auto physical = registry->submit_outbound (
      ref.key, ref.object_generation, binding.binding_generation, {},
      [&] (const stream_binding_t &current, auto *reason) {
          approved = true;
          return gateway.submit_session_owner_push (
            current, "push", stream_codec_t::raw, zlink::message_t::from ("payload"), 3, reason);
      }, false).result ();
    ASSERT_TRUE (physical);
    EXPECT_TRUE (approved);
    ASSERT_FALSE (physical.value ());
    EXPECT_EQ (physical.value ().error_kind (), framework_error_kind_t::unavailable);
}

TEST (RoutePayloadOwnership, RemoteBoundSessionSnapshotCannotEnqueueAfterReplacement)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = detail::actor_ref_access_t::make (
      node_rid_t::from_string ("actor-node"), "player", "remote-fifo-actor", 1);
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, zlink::routing_id_t::from ("old-owner"), zlink::routing_id_t::from ("old-session"),
      1, 1, 1, 1));
    unsigned sends = 0;
    gateway.on_bound_session_send (
      [&] (const auto &, const auto &, const auto &, const auto &, auto) {
          ++sends;
          return task_t<result_t<void>> (
            result_t<result_t<void>>::success (result_t<void>::success ()));
      });
    auto stale = gateway.actor_context (actor).bound_session ().send (42);
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, zlink::routing_id_t::from ("new-owner"), zlink::routing_id_t::from ("new-session"),
      1, 1, 1, 1));
    const auto result = stale.unreliable (3).async ().result ();
    EXPECT_FALSE (result) << "retired remote binding entered the FIFO";
    if (!result)
        EXPECT_EQ (result.error_kind (), framework_error_kind_t::unavailable);
    EXPECT_EQ (sends, 0u);
}

TEST (RoutePayloadOwnership, InlineBoundSessionCompletionDoesNotReenterFifo)
{
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::actor_gateway_state_t> ();
    detail::actor_gateway_runtime_t gateway (state);
    gateway.bind_serializers (serializers);
    auto builder = test::runtime_failure_builder ();
    builder.stream ("inline-fifo").bind ("tcp://127.0.0.1:0");
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("inline-fifo");
    const auto actor = detail::actor_ref_access_t::make (
      node_rid_t::from_string ("actor-node"), "player", "inline-fifo-actor", 1);
    std::promise<void> entered;
    std::promise<void> release;
    auto release_writer = release.get_future ();
    unsigned writes = 0;
    streams.attach_transport_writer (
      stream, [&] (const detail::stream_header_t &, const zlink::message_t &) {
          if (++writes == 1) {
              entered.set_value ();
              release_writer.wait ();
          }
          return task_t<void> (result_t<void>::success ());
      });
    gateway.bind_session_stream ("inline-fifo-actor", stream, stream_codec_t::raw,
                                 stream.session_id (), 1, actor, 1);
    auto session = gateway.actor_context (actor).bound_session ();
    auto held = std::async (std::launch::async, [&] { return session.send (1).async ().result (); });
    bool released = false;
    test::scope_exit_t unblock ([&] {
        if (!released)
            release.set_value ();
    });
    ASSERT_EQ (entered.get_future ().wait_for (std::chrono::seconds (5)), std::future_status::ready);
    auto queued = session.send (2).unreliable (3).async ();
    ASSERT_FALSE (queued.await_ready ());
    std::optional<task_t<void>> reentrant;
    state->sync ([&] {
        auto &entry = state->pending_bound_session_sends.begin ()->second.entries.back ();
        auto complete = std::move (entry->completion);
        entry->completion = [&, complete = std::move (complete)] (result_t<void> terminal) {
            reentrant.emplace (session.send (3).unreliable (3).async ());
            EXPECT_EQ (writes, 2u) << "writer reentered from the inline FIFO terminal";
            complete (std::move (terminal));
        };
    });
    released = true;
    release.set_value ();
    ASSERT_TRUE (held.get ());
    ASSERT_TRUE (queued.result ());
    ASSERT_TRUE (reentrant);
    EXPECT_TRUE (reentrant->result ());
    EXPECT_EQ (writes, 3u);
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
TEST (RoutePayloadOwnership, ReliableBoundSessionPushRejectsStoppedExecutorAsShuttingDown)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = detail::actor_ref_access_t::make (
      node_rid_t::from_string ("actor-node"), "player", "stopped-executor", 1);
    gateway.on_bound_session_send (
      [] (const actor_ref_t &, const detail::actor_bound_session_route_t &, const detail::stream_header_t &,
          const zlink::message_t &, std::optional<std::uint8_t>) -> task_t<result_t<void>> {
          ADD_FAILURE () << "stopped executor invoked the sender";
          co_return result_t<void>::success ();
      });
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, zlink::routing_id_t::from ("owner-node"), zlink::routing_id_t::from ("session"),
      1, 1, 1, 1));
    runtime::offload_executor_t executor;
    executor.drain ();
    auto *previous = std::exchange (detail::blocking_call_executor_for_tests, &executor);
    test::scope_exit_t reset ([&] { detail::blocking_call_executor_for_tests = previous; });
    const auto submitted = gateway.actor_context (actor).bound_session ().send (42).async ().result ();
    ASSERT_FALSE (submitted);
    EXPECT_EQ (submitted.error_kind (), framework_error_kind_t::shutting_down);
}
#endif

namespace
{
class core_close_session_t final : public packet_stream_session_t
{
  public:
    core_close_session_t (session_actor_manager_t manager,
                          std::promise<std::pair<stream_t, session_actor_manager_t>> &connected) :
        _manager (std::move (manager)), _connected (connected)
    {
    }

    task_t<void> on_connected (stream_t &stream) override
    {
        _connected.set_value ({stream, _manager});
        co_return;
    }

    task_t<void> on_disconnected (stream_t &) override { co_return; }
    task_t<void> on_error (stream_t &, const stream_error_t &) override { co_return; }

  private:
    session_actor_manager_t _manager;
    std::promise<std::pair<stream_t, session_actor_manager_t>> &_connected;
};

void expect_core_close_push (bool expired, framework_error_kind_t kind)
{
    detail::configure_stream_dispatch_executor ();
    test::scope_exit_t stop_dispatch ([] { detail::shutdown_stream_dispatch_executor (); });
    serializer_registry_t serializers;
    handler_registry_t handlers;
    service_collection_t services;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    std::promise<std::pair<stream_t, session_actor_manager_t>> connected;
    services.add_factory<session_actor_manager_t> (
      [&] (service_provider_t &) {
          return std::make_unique<session_actor_manager_t> (gateway.manager ());
      },
      service_lifetime_t::scoped);
    services.add_factory<core_close_session_t> (
      [&] (service_provider_t &scope) {
          return std::make_unique<core_close_session_t> (
            scope.get_required<session_actor_manager_t> (), connected);
      },
      service_lifetime_t::scoped);
    auto builder = test::runtime_failure_builder ();
    zlink_framework_options_t options (services, handlers, serializers, builder);
    options.add_stream_node ("core-close")
      .bind (zlink::framework::tests::loopback_tcp_any_port)
      .register_session ("core-close-session");
    options.apply ();
    auto provider = services.build_provider ();
    auto streams = detail::stream_runtime_t::from (builder);
    runtime::stream_host_service_t host (
      std::make_shared<runtime::runtime_failure_collector_t> (), streams, streams.snapshots (),
      {{"core-close-session",
        [] (service_provider_t &scope) -> packet_stream_session_t & {
            return scope.get_required<core_close_session_t> ();
        }}},
      std::chrono::seconds (30));
    ASSERT_TRUE (host.start (provider).result ());
    const auto rid = zlink::routing_id_t::from (std::uint32_t{1});
    runtime::stream_host_service_test_access_t::create_core_sessions (host, {rid});
    auto connection = connected.get_future ();
    ASSERT_EQ (connection.wait_for (std::chrono::seconds (5)), std::future_status::ready);
    auto [stream, manager] = connection.get();

    std::promise<void> entered;
    std::promise<void> release;
    auto release_writer = release.get_future ();
    streams.attach_transport_writer (
      stream, [&] (const detail::stream_header_t &header, const zlink::message_t &) {
          if (header.kind () == detail::stream_message_kind_t::send && !header.unreliable) {
              entered.set_value ();
              release_writer.wait ();
          }
          return task_t<void> (result_t<void>::success ());
      });
    const auto actor = detail::actor_ref_access_t::make (
      node_rid_t::from_string ("actor-node"), "player", "core-close-actor", 1);
    ASSERT_TRUE (manager.bind (actor).async ().result ());
    auto session = gateway.actor_context (actor).bound_session ();
    auto held = std::async (std::launch::async, [&] { return session.send (42).async ().result (); });
    test::scope_exit_t unblock_writer ([&] { release.set_value (); });
    ASSERT_EQ (entered.get_future ().wait_for (std::chrono::seconds (5)), std::future_status::ready);
    auto queued = session.send (43).unreliable (3).async ();
    ASSERT_FALSE (queued.await_ready ());
    if (expired) {
        runtime::stream_host_service_test_access_t::expire_core_sessions (host, {rid});
    } else {
        zlink::monitor_event_t disconnected{};
        disconnected.event = zlink::monitor_event::disconnected;
        disconnected.routing_id = rid;
        runtime::stream_host_service_test_access_t::deliver_core_monitor_event (host, disconnected);
    }
    const auto result = queued.result_for (std::chrono::seconds (5));
    ASSERT_TRUE (result);
    ASSERT_FALSE (*result);
    EXPECT_EQ (result->error_kind (), kind);
}
} // namespace

TEST (RoutePayloadOwnership, CoreStreamExpirationStopsQueuedPushAsShuttingDown)
{
    expect_core_close_push (true, framework_error_kind_t::shutting_down);
}

TEST (RoutePayloadOwnership, CoreStreamMonitorDisconnectStopsQueuedPushAsUnavailable)
{
    expect_core_close_push (false, framework_error_kind_t::unavailable);
}

TEST (RoutePayloadOwnership, BoundSessionStateDestructionCompletesUnclaimedPushExactlyOnce)
{
    using state_t = detail::actor_gateway_state_t;
    auto state = std::make_shared<state_t> ();
    unsigned completions = 0;
    auto &queue = state->pending_bound_session_sends[{"actor", {}, {}}].entries;
    auto claimed = std::make_shared<state_t::pending_bound_session_send_t> ();
    claimed->completion = [] (result_t<void>) {
        ADD_FAILURE () << "the dispatch observer owns the claimed terminal";
    };
    queue.push_back (claimed);
    auto queued = std::make_shared<state_t::pending_bound_session_send_t> ();
    queued->dispatch = [] (auto) -> task_t<result_t<void>> {
        ADD_FAILURE () << "destruction must not dispatch queued work";
        co_return result_t<void>::success ();
    };
    queued->completion = [&] (result_t<void> result) {
        EXPECT_EQ (result.error_kind (), framework_error_kind_t::shutting_down);
        ++completions;
    };
    queue.push_back (queued);
    state.reset ();
    EXPECT_EQ (completions, 1u);
}

TEST (RoutePayloadOwnership, UnconnectedObjectClientNodeDirectTargetIsNotFound)
{
    // 02-channel-messaging section 8: an Object Client RID is not a Node
    // direct target. A target the topology does not know is classified from
    // the Location Store, so the result does not depend on a connection.
    auto state = test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("mesh");
    state->core_context = std::make_shared<zlink::context_t> ();
    state->routing_id = zlink::routing_id_t::from ("actor-node");
    state->listen_endpoint = "tcp://127.0.0.1:0";
    state->listen_port.reset ();
    state->object_role = object_role_t::server;
    detail::mesh_node_runtime_t source (state);
    auto store = std::make_shared<client_node_store_t> ();
    source.configure_user_spot_operations (store, {});
    source.start ().result ().value ();
    const auto client_rid = zlink::routing_id_t::from ("session-node");
    const std::vector<zlink::message_t> parts{zlink::message_t::from (std::string ("payload"))};
    EXPECT_EQ (std::move (source.send_to_node (client_rid, parts)).result ().value (),
               zlink::submit_result_t::not_found);
    runtime::host::pending_operation_t operation;
    EXPECT_EQ (std::move (source.request_to_node (client_rid, parts, operation,
                                                  std::chrono::milliseconds (500)))
                 .result ()
                 .value (),
               zlink::submit_result_t::not_found);
    EXPECT_EQ (store->lists, 2);
    source.stop ();
}

TEST (RoutePayloadOwnership, ServiceWirePartsRetainTheTransferredFrame)
{
    namespace protocol = runtime::protocol;
    std::vector<zlink::message_t> source;
    source.push_back (zlink::message_t::from (std::string ("header")));
    source.push_back (zlink::message_t::from (std::string (1024, 'x')));
    auto frame = protocol::encode_application_payload (
      protocol::application_payload_t::from_parts (std::move (source)));
    const auto start = reinterpret_cast<std::uintptr_t> (frame.data ());
    const auto end = start + frame.size ();
    detail::backend::raw_message_t input;
    input.push_back (std::move (frame));
    auto native = detail::backend::materialize_binding_parts (std::move (input));
    auto parts = protocol::decode_application_parts (std::move (native[0]), false);
    ASSERT_EQ (parts.size (), 2u);
    EXPECT_EQ (parts[0].to_string (), "header");
    EXPECT_EQ (parts[1].to_string (), std::string (1024, 'x'));
    for (const auto &part : parts) {
        const auto address = reinterpret_cast<std::uintptr_t> (part.data ());
        EXPECT_GE (address, start);
        EXPECT_LE (address + part.size (), end);
    }
}

TEST (RoutePayloadOwnership, ServiceWireRejectsTruncatedTransferredFrame)
{
    namespace protocol = runtime::protocol;
    auto frame = protocol::encode_application_payload (protocol::application_payload_t::from_parts (
      std::vector<zlink::message_t>{zlink::message_t::from (std::string ("payload"))}));
    frame.pop_back ();
    detail::backend::raw_message_t input;
    input.push_back (std::move (frame));
    auto native = detail::backend::materialize_binding_parts (std::move (input));
    EXPECT_THROW (protocol::decode_application_parts (std::move (native[0]), false),
                  protocol::service_wire_error_t);
}
}

TEST (RoutePayloadOwnership, ActorInvalidHeaderRepliesWithStreamErrorUsingOuterCorrelation)
{
    namespace host = runtime::host;
    auto reply_host = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "actor-header-rejection",
                              .node_routing_id = zlink::routing_id_t::from ("reply").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    host::receive_record_t record{.kind = host::record_kind_t::actor_request};
    record.reply_token.host = reply_host;
    std::vector<zlink::message_t> reply_parts;
    record.reply_token.local_reply = [&] (const std::vector<zlink::message_t> &parts) {
        reply_parts = parts;
        return true;
    };
    for (const auto &bad : {std::string ("BeginUserSpotJoinReq"), std::string ("{}")}) {
        auto parts = std::vector<zlink::message_t>{zlink::message_t::from (bad),
                                                   zlink::message_t::from ("{}")};
        auto decoded = runtime::decode_mesh_record_header (record, parts, false);
        ASSERT_FALSE (decoded);
        EXPECT_EQ (framework_error_kind_t::protocol_error, decoded.error_kind ());
        ASSERT_EQ (1u, reply_parts.size ());
        auto error = detail::decode_actor_reply (runtime::messaging::message_parts_t (reply_parts));
        ASSERT_FALSE (error);
        EXPECT_EQ (framework_error_kind_t::protocol_error, error.error_kind ());
    }
}

TEST (RoutePayloadOwnership, MissingActorHandlerRepliesWithStreamError)
{
    namespace host = runtime::host;
    auto state = test::runtime_failure_fixture<detail::spot_node_builder_state_t> ("node");
    state->actor_types_by_id["actor"] = "player";
    state->actor_instances["player:actor"] = std::make_shared<int> (7);
    state->actor_generations["player:actor"] = 1;
    state->actor_spot_ids["player:actor"] = spot_id_t ("spot");
    detail::spot_node_builder_state_t::actor_factory_registration_t factory;
    factory.actor_type = std::type_index (typeid (int));
    factory.create_instance = [] (std::string) { return std::make_shared<int> (7); };
    factory.configure_instance = [] (void *, const actor_ref_t &, void *) {};
    state->actor_factories.emplace ("player", std::move (factory));
    auto context = std::make_shared<detail::spot_context_state_t> ();
    context->node = state;
    context->spot_id = spot_id_t ("spot");
    context->spot_name = "spot";
    context->spot_instance = std::make_shared<int> (1);
    context->serial_executor = state->worker_executor;
    context->channel_runtime = test::runtime_failure_fixture<detail::channel_runtime_state_t> ();
    state->spot_contexts_by_id.emplace (context->spot_id,
                                        detail::spot_context_access_t::create (context));
    serializer_registry_t serializers;
    context->channel_runtime->serializers = &serializers;
    service_collection_t services;
    services.add_singleton<detail::actor_gateway_runtime_t> ();
    auto provider = services.build_provider ();
    auto reply_host = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "actor-handler-rejection",
                              .node_routing_id = zlink::routing_id_t::from ("reply").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    std::promise<std::vector<zlink::message_t>> reply;
    auto received = reply.get_future ();
    host::receive_record_t record{.kind = host::record_kind_t::actor_request};
    record.reply_token.host = reply_host;
    record.reply_token.local_reply = [&] (const std::vector<zlink::message_t> &parts) {
        reply.set_value (parts);
        return true;
    };
    host::ready_record_t owner{.owner_kind = host::owner_kind_t::actor};
    owner.actor =
      detail::actor_ref_access_t::make (node_rid_t::from_string ("node"), "player", "actor", 1);
    runtime::messaging::envelope_header_t request;
    request.message_name = "MissingHandler";
    auto parts = detail::encode_actor_packet (request, zlink::message_t::from ("{}")).take_items ();
    auto decoded = runtime::decode_mesh_record_header (record, parts, false);
    ASSERT_TRUE (decoded);
    EXPECT_TRUE (detail::spot_node_runtime_t (state).dispatch_mesh_record (
      owner, record, parts, decoded.value (), provider, serializers));
    ASSERT_EQ (std::future_status::ready, received.wait_for (std::chrono::seconds (2)));
    auto frames = received.get ();
    ASSERT_EQ (1u, frames.size ());
    auto error =
      detail::decode_actor_reply (runtime::messaging::message_parts_t (std::move (frames)));
    ASSERT_FALSE (error);
    EXPECT_EQ (framework_error_kind_t::not_found, error.error_kind ());
    EXPECT_NE (std::string::npos,
               std::string (error.error ()->what ()).find ("spot handler is not registered"));
    detail::spot_node_runtime_t (state).release_native_handles ();
}

class ActorSendRelayAdmission : public ::testing::TestWithParam<std::tuple<bool, bool>>
{
};

TEST_P (ActorSendRelayAdmission, CompletesWithoutRemoteReply)
{
    const auto [await_remote_admission, ordered_relay] = GetParam ();
    auto source_state = make_wire_test_node ("wire-source", object_role_t::server);
    auto target_state = make_wire_test_node ("wire-target", object_role_t::server);
    detail::mesh_node_runtime_t source (source_state), target (target_state);
    source.start ().result ().value ();
    target.start ().result ().value ();
    source.connect_peer (*target_state->routing_id, target.status ().local_endpoint ());
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while ((source.admitted_peer_count () == 0 || target.admitted_peer_count () == 0)
           && std::chrono::steady_clock::now () < deadline) {
        source.dispatch_ready ([] (const auto &, const auto &, auto, auto) {}).result ().value ();
        target.dispatch_ready ([] (const auto &, const auto &, auto, auto) {}).result ().value ();
        std::this_thread::yield ();
    }
    ASSERT_EQ (1u, source.admitted_peer_count ());
    ASSERT_EQ (1u, target.admitted_peer_count ());
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("wire-target"),
                                                         "player", "actor", 1);
    runtime::protocol::actor_route_fence_t fence{
      "actor", 1, target_state->routing_id->to_bytes (), target.status ().lifecycle_generation (),
      1,       1};
    auto metadata = detail::stream_metadata_t{}.values ();
    if (ordered_relay)
        metadata.emplace (std::string (detail::bound_session_relay_sequence_key), "1");
    detail::stream_header_t header (detail::stream_message_kind_t::send, stream_codec_t::json,
                                    detail::stream_header_flags_t::none, std::nullopt, "WireSend",
                                    detail::stream_metadata_t (std::move (metadata)));
    auto pending = source.relay_application_actor (actor, header, zlink::message_t::from ("{}"),
                                                   std::chrono::milliseconds (100),
                                                   await_remote_admission, std::nullopt, fence);
    // The remote application queue is deliberately not drained and emits no reply.
    const auto sent = detail::request_task_access_t::physical_reply (pending).result ();
    EXPECT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    source.stop ();
    target.stop ();
}

INSTANTIATE_TEST_SUITE_P (All,
                          ActorSendRelayAdmission,
                          ::testing::Combine (::testing::Bool (), ::testing::Bool ()));

TEST (RoutePayloadOwnership, CsitesAcceptedBodyRetainsNativeStorageAfterRecordRelease)
{
    using namespace zlink::framework;
    namespace protocol = zlink::framework::runtime::protocol;
    auto marker = std::make_shared<std::array<std::uint8_t, 1024>> ();
    marker->fill ('b');
    std::weak_ptr<std::array<std::uint8_t, 1024>> lifetime = marker;
    auto native = zlink::advanced::external_message_t::from (
      std::span<std::uint8_t> (*marker),
      [] (void *, void *hint) {
          delete static_cast<std::shared_ptr<std::array<std::uint8_t, 1024>> *> (hint);
      },
      new std::shared_ptr (marker));
    const auto *address = native.data ();
    zlink::message_t retained;
    {
        std::vector<zlink::message_t> parts;
        parts.push_back (zlink::message_t::from ("header"));
        parts.push_back (std::move (native));
        auto accepted = protocol::application_payload_t::from_parts (std::move (parts));
        const auto allocations = tests::count_allocations ([&] {
            auto body = runtime::messaging::envelope_codec_t{}.decode_body (
              runtime::messaging::message_parts_t::borrow (*accepted.parts ()));
            ASSERT_TRUE (body);
            retained = std::move (body.value ());
        });
        EXPECT_EQ (allocations, 0u);
        EXPECT_EQ (retained.data (), address);
        EXPECT_EQ (accepted.parts ()->at (1).data (), address);
        marker.reset ();
        EXPECT_FALSE (lifetime.expired ());
    }
    EXPECT_FALSE (lifetime.expired ());
    EXPECT_EQ (retained.size (), 1024u);
    retained = {};
    EXPECT_TRUE (lifetime.expired ());
}

TEST (RouteHandlerBoundary, CsitesLocalTerminalAndInvocationSurviveAllRequestOutcomes)
{
    using namespace zlink::framework;
    namespace msg = runtime::messaging;
    namespace host = runtime::host;
    for (int mode = 0; mode != 5; ++mode) {
        SCOPED_TRACE (mode);
        completion_owner_t completion;
        auto shared_state = std::make_shared<suspended_route_state_t> ();
        auto &state = *shared_state;
        state.fail_handler = mode == 4;
        service_collection_t services;
        services.add_factory<suspended_route_state_t> (
          [shared_state] (service_provider_t &) { return shared_state; },
          service_lifetime_t::singleton);
        auto provider = services.build_provider ();
        serializer_registry_t serializers;
        handler_registry_t filters;
        detail::route_handler_registry_t handlers;
        const std::string packet (80, 'p');
        handlers.on_request<suspended_route_handler_t, int, int> (
          "mesh", packet, &suspended_route_handler_t::request);
        auto node = std::make_shared<detail::spot_node_builder_state_t> ("mesh");
        detail::spot_node_runtime_t spots (node);
        host::host_options_t options;
        options.mesh = test::runtime_failure_options (options.mesh);
        options.mesh.descriptor = {"mesh", zlink::routing_id_t::from ("reply").to_bytes (), 1, 1,
                                   "tcp://127.0.0.1:0"};
        auto reply_host = std::make_shared<host::public_host_runtime_t> (std::move (options));
        int replies = 0;
        std::atomic_int settlements{0};
        std::weak_ptr<int> lifetime;
        std::weak_ptr<std::array<std::uint8_t, 1024>> body_lifetime;
        std::promise<void> released;
        auto release = released.get_future ();
        std::optional<task_t<std::optional<detail::route_dispatch_reply_t>>> pending;
        {
            auto retained = std::shared_ptr<int> (new int (42), [&] (int *value) {
                delete value;
                released.set_value ();
            });
            lifetime = retained;
            runtime::application_dispatch_terminal_owner_t terminal ({}, [&, retained] {
                EXPECT_EQ (*retained, 42);
                ++settlements;
            });
            retained.reset ();
            host::receive_record_t record;
            record.kind = host::record_kind_t::channel_request;
            record.channel_name = "mesh";
            record.source_node_rid = zlink::routing_id_t::from ("source");
            record.reply_token.host = reply_host;
            record.reply_token.request =
              std::make_shared<runtime::mesh::service_mailbox_record_t> ();
            record.reply_token.local_reply = [&] (const auto &) {
                ++replies;
                return true;
            };
            msg::envelope_header_t header{.kind = msg::message_kind_t::request,
                                          .channel_name = "mesh",
                                          .message_name = packet,
                                          .correlation_id = std::string (48, 'c')};
            header.metadata["value"] = "1";
            auto body_owner = std::make_shared<std::array<std::uint8_t, 1024>> ();
            body_owner->fill (' ');
            body_owner->back () = '1';
            body_lifetime = body_owner;
            auto native_body = zlink::advanced::external_message_t::from (
              std::span<std::uint8_t> (*body_owner),
              [] (void *, void *hint) {
                  delete static_cast<std::shared_ptr<std::array<std::uint8_t, 1024>> *> (hint);
              },
              new std::shared_ptr (body_owner));
            body_owner.reset ();
            auto accepted = runtime::protocol::application_payload_t::from_parts (
              msg::envelope_codec_t{}
                .encode_raw_body_parts (header, std::move (native_body))
                .take_items ());
            auto parts =
              msg::envelope_codec_t{}
                .encode_raw_body_parts (
                  header, msg::envelope_codec_t{}
                            .decode_body (msg::message_parts_t::borrow (*accepted.parts ()))
                            .value ())
                .take_items ();

            auto decoded = runtime::decode_mesh_record_header (record, parts, false);
            ASSERT_TRUE (decoded);
            ASSERT_TRUE (decoded.value ());
            host::ready_record_t ready;
            ready.owner_kind = host::owner_kind_t::channel;
            bool deferred = false;
            EXPECT_FALSE (spots.dispatch_mesh_record (ready, record, parts, decoded.value (),
                                                      provider, serializers, {}, &deferred, {}, {},
                                                      &terminal));
            EXPECT_FALSE (deferred);
            EXPECT_EQ (settlements.load (), 0);
            detail::mesh_record_dispatcher_t dispatcher (provider, serializers, handlers, filters);
            pending.emplace (dispatcher.dispatch (
              record, std::move (parts), std::move (*decoded.value ()), std::move (terminal)));
            ASSERT_FALSE (pending->await_ready ());
        }
        EXPECT_FALSE (lifetime.expired ());
        EXPECT_FALSE (body_lifetime.expired ());
        EXPECT_EQ (settlements.load (), 0);
        if (mode == 1)
            state.handler_release.complete (
              result_t<void>::failure (framework_error_kind_t::deadline_exceeded, "timeout"));
        else if (mode == 2)
            state.handler_release.complete (detail::result_access_t::failure<void> (
              detail::make_cancellation_exception ("cancelled")));
        else if (mode == 3)
            state.handler_release.complete (
              result_t<void>::failure (framework_error_kind_t::shutting_down, "shutdown"));
        else
            state.handler_release.complete (result_t<void>::success ());
        ASSERT_TRUE (pending->result ());
        ASSERT_EQ (release.wait_for (std::chrono::seconds (1)), std::future_status::ready);
        EXPECT_EQ (replies, 1);
        EXPECT_EQ (settlements.load (), 1);
        EXPECT_TRUE (lifetime.expired ());
        EXPECT_EQ (state.created.load (), state.destroyed.load ());
        pending.reset ();
        EXPECT_TRUE (body_lifetime.expired ());
    }
}

TEST (RouteHandlerBoundary, CsitesCodecPlansRetainTheirFrozenRegistryAndCheckWireType)
{
    using namespace zlink::framework;
    for (int offset : {10, 20}) {
        service_collection_t services;
        services.add_singleton<route_boundary_handler_state_t> ();
        auto provider = services.build_provider ();
        serializer_registry_t serializers;
        serializers.add<int> (
          [] (const int &value) { return encoded_payload_t::from_string (std::to_string (value)); },
          [offset] (const encoded_payload_t &value) {
              return std::stoi (value.to_string ()) + offset;
          },
          "application/x-csites");
        detail::route_handler_registry_t handlers;
        handlers.on_request<route_boundary_handler_t, int, int> (
          "mesh", "packet", &route_boundary_handler_t::request);
        detail::serializer_registry_access_t::freeze (serializers);
        handlers.bind_codecs (serializers);
        route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
        context.content_type = "application/x-csites";
        auto *entry =
          handlers.resolve ("mesh", runtime::messaging::message_kind_t::request, "packet");
        ASSERT_NE (entry, nullptr);
        auto result =
          entry->invoker (provider, serializers, zlink::message_t::from ("1"), context, {})
            .result ();
        ASSERT_TRUE (result);
        EXPECT_EQ (result.value ().to_string (), std::to_string (offset + 1));
        context.content_type = "application/unknown";
        auto rejected =
          entry->invoker (provider, serializers, zlink::message_t::from ("1"), context, {})
            .result ();
        ASSERT_FALSE (rejected);
        EXPECT_EQ (rejected.error_kind (), framework_error_kind_t::protocol_error);
    }
}

TEST (RouteHandlerBoundary, CsitesInternalRequestKeepsTerminalThroughSynchronousRejection)
{
    using namespace zlink::framework;
    namespace msg = runtime::messaging;
    namespace host = runtime::host;
    service_collection_t services;
    services.add_singleton<detail::actor_gateway_runtime_t> ();
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::spot_node_builder_state_t> ("mesh");
    detail::spot_node_runtime_t spots (state);
    spots.set_route_client (route_client_t{});
    host::host_options_t options;
    options.mesh = test::runtime_failure_options (options.mesh);
    options.mesh.descriptor = {"mesh", zlink::routing_id_t::from ("reply").to_bytes (), 1, 1,
                               "tcp://127.0.0.1:0"};
    auto reply_host = std::make_shared<host::public_host_runtime_t> (std::move (options));
    int settlements = 0;
    int replies = 0;
    runtime::application_dispatch_terminal_owner_t terminal ({}, [&] { ++settlements; });
    host::receive_record_t record;
    record.kind = host::record_kind_t::node_request;
    record.channel_name = "mesh";
    record.source_node_rid = zlink::routing_id_t::from ("source");
    record.reply_token.host = reply_host;
    record.reply_token.request = std::make_shared<runtime::mesh::service_mailbox_record_t> ();
    record.reply_token.local_reply = [&] (const auto &parts) {
        EXPECT_EQ (settlements, 0);
        ++replies;
        auto reply = msg::envelope_codec_t{}.decode_header (msg::message_parts_t::borrow (parts));
        EXPECT_TRUE (reply);
        if (reply)
            EXPECT_EQ (reply.value ().kind, msg::message_kind_t::error);
        return true;
    };
    msg::envelope_header_t header{.kind = msg::message_kind_t::request,
                                  .channel_name = "mesh",
                                  .message_name =
                                    detail::spot_actor_packet_route_request_t::packet_name,
                                  .correlation_id = "internal-rejection"};
    std::vector<zlink::message_t> parts;
    parts.push_back (msg::envelope_codec_t{}.encode_header (header));
    auto decoded = runtime::decode_mesh_record_header (record, parts, false);
    ASSERT_TRUE (decoded);
    ASSERT_TRUE (decoded.value ());
    host::ready_record_t ready;
    ready.owner_kind = host::owner_kind_t::node;
    bool deferred = false;
    EXPECT_TRUE (spots.dispatch_mesh_record (ready, record, parts, decoded.value (), provider,
                                             serializers, {}, &deferred, {}, {}, &terminal));
    EXPECT_FALSE (deferred);
    EXPECT_EQ (replies, 1);
    terminal.settle ();
    EXPECT_EQ (settlements, 1);
}

namespace
{
struct csites_public_send_codec_handler_t
{
    void handle (const int &) {}
};
struct csites_public_codec_handler_t
{
    int handle (const int &value) { return value + 1; }
};
}
TEST (RouteHandlerBoundary, CsitesPublicMeshRegistrationBindsWithoutLazyCache)
{
    using namespace zlink::framework;
    auto builder = test::runtime_failure_builder ();
    builder.add_route_mesh ("mesh")
      .add_route_request_handler<csites_public_codec_handler_t, int, int> ("packet")
      .add_route_send_handler<csites_public_send_codec_handler_t, int> ("packet");
    auto registrations = detail::mesh_node_runtime_t::registrations (builder);
    ASSERT_EQ (registrations.size (), 1u);
    auto &handlers = registrations.front ()->handlers;
    auto *entry = handlers.resolve ("mesh", runtime::messaging::message_kind_t::request, "packet");
    ASSERT_NE (entry, nullptr);
    ASSERT_TRUE (entry->bind_codecs);
    auto *send_entry =
      handlers.resolve ("mesh", runtime::messaging::message_kind_t::command, "packet");
    ASSERT_NE (send_entry, nullptr);
    ASSERT_TRUE (send_entry->bind_codecs);
    serializer_registry_t serializers;
    detail::serializer_registry_access_t::freeze (serializers);
    handlers.bind_codecs (serializers);
    EXPECT_FALSE (
      detail::serializer_registry_test_access_t::has_resolved_serializer<int> (serializers));
    service_collection_t services;
    auto provider = services.build_provider ();
    route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
    context.content_type = "application/json";
    auto result =
      entry->invoker (provider, serializers, zlink::message_t::from ("1"), context, {}).result ();
    ASSERT_TRUE (result);
    EXPECT_EQ (result.value ().to_string (), "2");
    EXPECT_FALSE (
      detail::serializer_registry_test_access_t::has_resolved_serializer<int> (serializers));
    auto sent =
      send_entry->invoker (provider, serializers, zlink::message_t::from ("1"), context, {})
        .result ();
    ASSERT_TRUE (sent);
    EXPECT_FALSE (
      detail::serializer_registry_test_access_t::has_resolved_serializer<int> (serializers));
    serializer_registry_t dynamic;
    (void) dynamic.get<int> ();
    EXPECT_TRUE (detail::serializer_registry_test_access_t::has_resolved_serializer<int> (dynamic));
}

namespace
{
struct mesh_request_handler_t
{
    int handle (const int &value, const route_message_context_t &)
    {
        if (value < 0)
            throw std::runtime_error ("mesh request handler failure");
        return value + 1;
    }
};

struct mesh_async_request_handler_t
{
    explicit mesh_async_request_handler_t (task_completion_source_t<void> &resume) : resume (resume)
    {
    }

    task_t<int> handle (const std::shared_ptr<int> &value)
    {
        co_await resume.task ();
        co_return *value + 1;
    }

    task_completion_source_t<void> &resume;
};

class MeshTypedRequest : public ::testing::Test
{
  protected:
    MeshTypedRequest ()
    {
        auto mesh = builder.add_route_mesh ("mesh");
        mesh.add_route_request_handler<mesh_request_handler_t, int, int> ("sync")
          .add_route_send_handler<csites_public_send_codec_handler_t, int> ("send");
        mesh.channel_name ("channel")
          .server ()
          .add_request_handler<mesh_async_request_handler_t, std::shared_ptr<int>, int> ("async");
        auto &handlers = detail::mesh_node_runtime_t::registrations (builder).front ()->handlers;
        services.add_singleton<task_completion_source_t<void>> ();
        serializers.add<int> (
          [] (int value) {
              if (value == 3)
                  throw std::runtime_error ("reply codec failure");
              return encoded_payload_t::from_string (std::to_string (value));
          },
          [] (const encoded_payload_t &payload) { return std::stoi (payload.to_string ()); });
        serializers.add<std::shared_ptr<int>> (
          [] (const auto &value) {
              return encoded_payload_t::from_string (std::to_string (*value));
          },
          [this] (const encoded_payload_t &payload) {
              auto value = std::make_shared<int> (std::stoi (payload.to_string ()));
              decoded_request = value;
              return value;
          },
          "application/x-mesh-async-test");
        detail::serializer_registry_access_t::freeze (serializers);
        handlers.bind_codecs (serializers);
        context.content_type = "application/octet-stream";
        sync = handlers.resolve ("mesh", runtime::messaging::message_kind_t::request, "sync");
        send = handlers.resolve ("mesh", runtime::messaging::message_kind_t::command, "send");
        async = handlers.resolve ("channel", runtime::messaging::message_kind_t::request, "async");
    }

    zlink_builder_t builder = test::runtime_failure_builder ();
    service_collection_t services;
    serializer_registry_t serializers;
    route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
    std::weak_ptr<int> decoded_request;
    const detail::route_handler_registry_t::entry_t *sync;
    const detail::route_handler_registry_t::entry_t *send;
    const detail::route_handler_registry_t::entry_t *async;
};

TEST_F (MeshTypedRequest, SyncRequestAllocatesNoCoroutineFrameOrCompletionState)
{
    ASSERT_NE (nullptr, sync);
    ASSERT_NE (nullptr, send);
    auto send_provider = services.build_provider ();
    auto request_provider = services.build_provider ();
    const auto message = zlink::message_t::from ("1");
    const auto codec = serializers.get<int> ();
    const auto reply_allocations = tests::count_allocations (
      [&] { (void) detail::encoded_payload_to_raw (codec.serialize (2)); });

    // The synchronous command has the same DI and decode work without a reply.
    bool sent = false;
    const auto send_allocations = tests::count_allocations ([&] {
        sent =
          send->invoker (send_provider, serializers, message, context, {}).result ().has_value ();
    });
    ASSERT_TRUE (sent);

    std::optional<result_t<zlink::message_t>> reply;
    const auto request_allocations = tests::count_allocations ([&] {
        reply.emplace (
          sync->invoker (request_provider, serializers, message, context, {}).result ());
    });
    ASSERT_TRUE (*reply);
    EXPECT_EQ ("2", reply->value ().to_string ());
    RecordProperty ("command_allocations", static_cast<int> (send_allocations));
    RecordProperty ("reply_encoding_allocations", static_cast<int> (reply_allocations));
    RecordProperty ("request_allocations", static_cast<int> (request_allocations));
    EXPECT_EQ (send_allocations + reply_allocations, request_allocations)
      << "Only handler construction, decode and reply encoding may allocate";
}

TEST_F (MeshTypedRequest, AsyncRequestRetainsDecodedValueAcrossSuspension)
{
    ASSERT_NE (nullptr, async);
    auto provider = services.build_provider ();
    auto &resume = provider.get_required<task_completion_source_t<void>> ();
    const auto message = zlink::message_t::from ("41");
    context.content_type = "application/x-mesh-async-test";
    auto reply = async->invoker (provider, serializers, message, context, {});
    ASSERT_FALSE (reply.await_ready ());
    ASSERT_FALSE (decoded_request.expired ());
    resume.complete (result_t<void>::success ());
    auto result = reply.result_for (std::chrono::seconds (1));
    ASSERT_TRUE (result && *result);
    EXPECT_EQ ("42", result->value ().to_string ());
    EXPECT_TRUE (decoded_request.expired ());
}

TEST_F (MeshTypedRequest, SyncRequestPreservesHandlerAndCodecFailures)
{
    ASSERT_NE (nullptr, sync);
    auto provider = services.build_provider ();
    int handler_entries = 0;
    const auto before = [&] { ++handler_entries; };
    auto invoke = [&] (std::string_view wire) {
        return sync
          ->invoker (provider, serializers, zlink::message_t::from (std::string (wire)), context,
                     before)
          .result ();
    };

    const auto handler_error = invoke ("-1");
    ASSERT_FALSE (handler_error);
    ASSERT_TRUE (handler_error.exception ());
    try {
        std::rethrow_exception (handler_error.exception ());
    }
    catch (const std::runtime_error &error) {
        EXPECT_STREQ ("mesh request handler failure", error.what ());
    }
    EXPECT_EQ (1, handler_entries);

    const auto decode_error = invoke ("invalid");
    ASSERT_FALSE (decode_error);
    ASSERT_NE (nullptr, decode_error.error ());
    EXPECT_EQ (framework_error_kind_t::protocol_error, decode_error.error_kind ());
    EXPECT_EQ (detail::failure_origin_t::payload_decode,
               detail::failure_origin (*decode_error.error ()));
    EXPECT_EQ (1, handler_entries);

    const auto encode_error = invoke ("2");
    ASSERT_FALSE (encode_error);
    ASSERT_NE (nullptr, encode_error.error ());
    EXPECT_EQ (framework_error_kind_t::protocol_error, encode_error.error_kind ());
    EXPECT_EQ (detail::failure_origin_t::payload_encode,
               detail::failure_origin (*encode_error.error ()));
    EXPECT_EQ (2, handler_entries);
}
}

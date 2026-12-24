/* SPDX-License-Identifier: Elastic-2.0 */
//  Spec 33-core-hwm-application-job-flow §8 contract tests for the shared
//  Application Job Queue: limit-1 head-of-line, a permit outliving its parent
//  call, the 1:N materialization cap, and stop/exactly-once release. These are
//  the named, filterable counterparts of the queue checks in
//  test_cpp_framework_execution_dispatch_observation.cpp.

#include "../support/stateful_ingress_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/exception_payload.hpp"

#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "../support/scope_exit.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/serial_application_record.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <functional>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <latch>
#include <typeinfo>
#include <utility>
#include <vector>

namespace
{

using queue_t = zlink::framework::runtime::application_job_queue_t;
using kind_t = queue_t::source_kind_t;
constexpr std::uint64_t base_job_bytes =
  zlink::framework::runtime::application_job_memory_base_bytes;

using zlink::framework::test::scope_exit_t;


// wait_for_supply forwards to wait_for_supply_batch on the packed-ledger implementation.
// The same admission/return contract is exercised on the pre-batch owner.
TEST (ApplicationJobQueue, WaiterRegistrationRacesHandlerCreditReturn)
{
    constexpr std::size_t rounds = 1024;
    std::barrier start (3), finished (3);
    std::unique_ptr<queue_t> queue;
    std::vector<queue_t::permit_t> held;
    std::optional<queue_t::permit_t> granted;
    queue_t::waiter_t waiter;
    std::atomic_size_t delivered{0};
    std::thread registration ([&] {
        for (std::size_t round = 0; round < rounds; ++round) {
            start.arrive_and_wait ();
            waiter = queue->wait_for_supply (
              [&] (std::optional<queue_t::permit_t> permit) {
                  EXPECT_TRUE (permit);
                  granted = std::move (permit);
                  delivered.fetch_add (1);
              },
              queue_t::origin_t::remote, kind_t::pausable);
            finished.arrive_and_wait ();
        }
    });
    std::thread release ([&] {
        for (std::size_t round = 0; round < rounds; ++round) {
            start.arrive_and_wait ();
            held.front ().release_for_handler_entry ();
            finished.arrive_and_wait ();
        }
    });
    for (std::size_t round = 0; round < rounds; ++round) {
        zlink::framework::runtime::application_job_queue_configuration_t configuration;
        configuration.effective_max_queued_application_jobs = 4;
        configuration.pause_threshold_percent = 100;
        configuration.resume_threshold_percent = 0;
        configuration.memory_limit_bytes = 4 * base_job_bytes;
        queue = std::make_unique<queue_t> (configuration);
        for (int index = 0; index < 4; ++index) {
            auto permit = queue->try_reserve_supply (kind_t::pausable);
            permit->mark_queued (0);
            held.push_back (std::move (*permit));
        }
        delivered.store (0);
        start.arrive_and_wait ();
        finished.arrive_and_wait ();
        EXPECT_EQ (1u, delivered.load ());
        EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
        EXPECT_EQ (3u, queue->snapshot ().permits_in_use);
        held.clear ();
        granted.reset ();
        (void) waiter.cancel ();
    }
    registration.join ();
    release.join ();
}

TEST (ApplicationJobQueue, PausePublicationRacesHandlerCreditReturn)
{
    constexpr std::size_t rounds = 1024;
    std::barrier start (3), finished (3);
    std::unique_ptr<queue_t> queue;
    std::optional<queue_t::permit_t> held, reserved;
    std::thread reservation ([&] {
        for (std::size_t round = 0; round < rounds; ++round) {
            start.arrive_and_wait ();
            reserved = queue->try_reserve_supply (kind_t::pausable);
            finished.arrive_and_wait ();
        }
    });
    std::thread release ([&] {
        for (std::size_t round = 0; round < rounds; ++round) {
            start.arrive_and_wait ();
            held->release_for_handler_entry ();
            finished.arrive_and_wait ();
        }
    });
    for (std::size_t round = 0; round < rounds; ++round) {
        zlink::framework::runtime::application_job_queue_configuration_t configuration;
        configuration.effective_max_queued_application_jobs = 2;
        configuration.pause_threshold_percent = 100;
        configuration.resume_threshold_percent = 50;
        queue = std::make_unique<queue_t> (configuration);
        held = queue->try_reserve_supply (kind_t::pausable);
        held->mark_queued (0);
        start.arrive_and_wait ();
        finished.arrive_and_wait ();
        EXPECT_TRUE (reserved);
        const auto observed = queue->snapshot ();
        EXPECT_EQ (0u, observed.permits_in_use);
        EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
                   observed.pressure_state);
        held.reset ();
        reserved.reset ();
    }
    reservation.join ();
    release.join ();
}

TEST (ApplicationJobQueue, TurnBudgetPreservesCapacityUntilEachHandlerStarts)
{
    zlink::framework::runtime::application_job_queue_configuration_t configuration;
    configuration.effective_max_queued_application_jobs = 4;
    queue_t queue (configuration);
    auto budget = queue.try_reserve_supply_batch (64, kind_t::unpausable);
    ASSERT_EQ (4u, budget.size ());
    auto first = budget.take ();
    first.mark_queued (0);
    const auto occupied = queue.snapshot ();
    EXPECT_EQ (3u, occupied.reserved_supply_permits);
    EXPECT_EQ (1u, occupied.queued_application_jobs);
    EXPECT_EQ (4u, occupied.permits_in_use);
    EXPECT_FALSE (queue.try_reserve_supply_batch (1, kind_t::unpausable));
    budget.release_without_handler ();
    EXPECT_EQ (1u, queue.snapshot ().permits_in_use);
    first.release_for_handler_entry ();
    first.release_without_handler ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    auto replacement = queue.try_reserve_supply_batch (4, kind_t::unpausable);
    EXPECT_EQ (4u, replacement.size ());
}

TEST (ApplicationJobQueue, UnusedTurnBudgetHandsCreditsToLiveWaitersInFifoOrder)
{
    zlink::framework::runtime::application_job_queue_configuration_t configuration;
    configuration.effective_max_queued_application_jobs = 4;
    queue_t queue (configuration);
    auto budget = queue.try_reserve_supply_batch (4, kind_t::unpausable);
    auto retained = budget.take ();
    retained.mark_queued (0);
    std::vector<int> order;
    std::vector<queue_t::permit_t> granted;
    auto add = [&] (int identity) {
        return queue.wait_for_supply (
          [&, identity] (std::optional<queue_t::permit_t> permit) {
              ASSERT_TRUE (permit);
              order.push_back (identity);
              granted.push_back (std::move (*permit));
          },
          queue_t::origin_t::remote, kind_t::unpausable);
    };
    auto first = add (1);
    auto second = add (2);
    auto third = add (3);
    auto moved = std::move (budget);
    EXPECT_FALSE (budget);
    EXPECT_FALSE (queue.try_reserve_supply_batch (4, kind_t::unpausable));
    moved.release_without_handler ();
    EXPECT_EQ ((std::vector<int>{1, 2, 3}), order);
    EXPECT_EQ (4u, queue.snapshot ().permits_in_use);
    retained.release_for_handler_entry ();
    granted.clear ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
}

TEST (ApplicationJobQueue, ConcurrentHandlerStartsKeepOneHostCreditLedger)
{
    zlink::framework::runtime::application_job_queue_configuration_t configuration;
    configuration.effective_max_queued_application_jobs = 128;
    queue_t queue (configuration);
    auto budget = queue.try_reserve_supply_batch (128, kind_t::pausable);
    std::vector<queue_t::permit_t> permits;
    for (int i = 0; i < 128; ++i) {
        auto permit = budget.take ();
        permit.mark_queued (0);
        permits.push_back (std::move (permit));
    }
    std::vector<std::thread> workers;
    for (std::size_t worker = 0; worker < 4; ++worker) {
        workers.emplace_back ([&, worker] {
            for (std::size_t i = worker; i < permits.size (); i += 4)
                permits[i].release_for_handler_entry ();
        });
    }
    for (auto &worker : workers)
        worker.join ();
    const auto finished = queue.snapshot ();
    EXPECT_EQ (0u, finished.reserved_supply_permits);
    EXPECT_EQ (0u, finished.queued_application_jobs);
    EXPECT_EQ (0u, finished.permits_in_use);
    EXPECT_EQ (128u, finished.peak_permits_in_use);
}

TEST (ApplicationJobQueue, WaitingSourcesReceiveWholeTurnBudgetsInFifoOrder)
{
    zlink::framework::runtime::application_job_queue_configuration_t configuration;
    configuration.effective_max_queued_application_jobs = 4;
    queue_t queue (configuration);
    auto held = queue.try_reserve_supply_batch (4, kind_t::unpausable);
    std::vector<std::uint32_t> sizes;
    std::vector<queue_t::permit_batch_t> received;
    const auto callback = [&] (std::optional<queue_t::permit_batch_t> budget) {
        ASSERT_TRUE (budget);
        sizes.push_back (budget->size ());
        received.push_back (std::move (*budget));
    };
    auto first =
      queue.wait_for_supply_batch (callback, queue_t::origin_t::remote, 3, kind_t::unpausable);
    auto second =
      queue.wait_for_supply_batch (callback, queue_t::origin_t::remote, 4, kind_t::unpausable);
    EXPECT_FALSE (queue.try_reserve_supply_batch (1, kind_t::unpausable));
    held.release_without_handler ();
    EXPECT_EQ ((std::vector<std::uint32_t>{3, 1}), sizes);
    EXPECT_EQ (4u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
    received.clear ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
}

TEST (ApplicationJobQueue, SupplySlotTransfersOneReservedTurnBudget)
{
    zlink::framework::runtime::application_job_queue_configuration_t configuration;
    configuration.effective_max_queued_application_jobs = 5;
    auto queue = std::make_shared<queue_t> (configuration);
    int wakes = 0;
    zlink::framework::runtime::application_supply_slot_t supply (
      queue, [&] { ++wakes; }, kind_t::unpausable);
    supply.ensure_waiter (64);
    auto budget = supply.take_budget ();
    ASSERT_TRUE (budget);
    EXPECT_EQ (5u, budget->size ());
    EXPECT_EQ (0, wakes);
    EXPECT_EQ (5u, queue->snapshot ().reserved_supply_permits);
    budget.reset ();
    EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
}

TEST (ApplicationJobQueue, LocalBacklogWarnsOnceUntilAllLocalWaitersLeave)
{
    using namespace zlink::framework;
    std::vector<log_record_t> records;
    logging_builder_t logging;
    queue_t *observed_queue = nullptr;
    logging.use_callback_sink ([&] (const log_record_t &record) {
        EXPECT_EQ (8u, observed_queue->snapshot ().capacity_waiters);
        records.push_back (record);
    });
    auto monitoring = std::make_shared<detail::monitoring_runtime_state_t> ();
    monitoring->diagnostics_logger = logging.create_logger ("zlink.framework.runtime");
    queue_t queue (
      {application_job_queue_profile_t::balanced, std::uint32_t{3}, 1, 3,
       detail::application_job_queue_default_pause_threshold_percent,
       detail::application_job_queue_default_resume_threshold_percent, 3 * base_job_bytes},
      {}, [monitoring] (std::uint64_t local, std::uint32_t maximum) {
          detail::monitoring_runtime_t (monitoring).publish_local_job_backlog (local, maximum);
      });
    observed_queue = &queue;
    std::vector<queue_t::permit_t> held;
    for (int i = 0; i < 3; ++i) {
        auto permit = queue.try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (permit);
        permit->mark_queued (0);
        held.push_back (std::move (*permit));
    }
    auto add = [&] (queue_t::origin_t origin) {
        return queue.wait_for_supply ([] (std::optional<queue_t::permit_t>) {}, origin,
                                      kind_t::pausable);
    };
    std::vector<queue_t::waiter_t> remote;
    for (int i = 0; i < 4; ++i)
        remote.push_back (add (queue_t::origin_t::remote));
    EXPECT_TRUE (records.empty ());
    for (std::size_t episode = 1; episode <= 2; ++episode) {
        std::vector<queue_t::waiter_t> local;
        for (int i = 0; i < 3; ++i)
            local.push_back (add (queue_t::origin_t::local));
        EXPECT_EQ (episode - 1, records.size ());
        auto excess = add (queue_t::origin_t::local);
        ASSERT_EQ (episode, records.size ());
        EXPECT_EQ (log_level_t::warn, records.back ().level);
        EXPECT_EQ ("zlink.runtime.host.local_job_backlog_exceeded", records.back ().message);
        auto field = [&] (const char *key) {
            for (const auto &value : records.back ().fields)
                if (value.key == key)
                    return value.value;
            return std::string ();
        };
        EXPECT_EQ ("4", field ("local_waiters"));
        EXPECT_EQ ("3", field ("effective_maximum"));
        excess.cancel ();
        auto repeated = add (queue_t::origin_t::local);
        EXPECT_EQ (episode, records.size ());
        queue.reset_metrics ();
        repeated.cancel ();
        for (auto &waiter : local)
            waiter.cancel ();
    }
    queue.stop ();
}

TEST (ApplicationJobQueue, LocalBacklogLoggerFailureDoesNotChangeWaitingOrGrant)
{
    using namespace zlink::framework;
    std::size_t attempts = 0;
    logging_builder_t logging;
    logging.use_callback_sink ([&] (const log_record_t &) {
        ++attempts;
        throw std::runtime_error ("logger failure");
    });
    auto monitoring = std::make_shared<detail::monitoring_runtime_state_t> ();
    monitoring->diagnostics_logger = logging.create_logger ("zlink.framework.runtime");
    queue_t queue (
      {application_job_queue_profile_t::balanced, std::uint32_t{1}, 1, 1,
       detail::application_job_queue_default_pause_threshold_percent,
       detail::application_job_queue_default_resume_threshold_percent, base_job_bytes},
      {}, [monitoring] (std::uint64_t local, std::uint32_t maximum) {
          detail::monitoring_runtime_t (monitoring).publish_local_job_backlog (local, maximum);
      });
    auto held = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (held);
    held->mark_queued (0);
    std::vector<queue_t::waiter_t> waiters;
    std::size_t granted = 0;
    for (int i = 0; i < 3; ++i) {
        waiters.push_back (queue.wait_for_supply (
          [&] (std::optional<queue_t::permit_t> permit) {
              if (permit)
                  ++granted;
          },
          queue_t::origin_t::local, kind_t::pausable));
    }
    EXPECT_EQ (1u, attempts);
    EXPECT_EQ (3u, queue.snapshot ().capacity_waiters);
    held.reset ();
    EXPECT_EQ (3u, granted);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
    queue.stop ();
}

zlink::framework::runtime::application_job_queue_configuration_t limit_one_configuration ()
{
    return {zlink::framework::application_job_queue_profile_t::balanced, std::uint32_t{1}, 1, 1};
}

zlink::framework::runtime::application_job_queue_configuration_t memory_one_configuration ()
{
    auto configuration = limit_one_configuration ();
    configuration.memory_limit_bytes = base_job_bytes;
    return configuration;
}

zlink::framework::runtime::application_job_queue_configuration_t pressure_configuration (
  std::uint32_t maximum, std::uint32_t pause_percent = 80, std::uint32_t resume_percent = 60)
{
    return {zlink::framework::application_job_queue_profile_t::balanced,
            maximum,
            1,
            maximum,
            pause_percent,
            resume_percent};
}

std::shared_ptr<zlink::framework::runtime::host::public_host_runtime_t>
local_admission_host (const std::shared_ptr<queue_t> &queue)
{
    namespace host = zlink::framework::runtime::host;
    auto native = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "local-admission",
                              .node_routing_id =
                                zlink::routing_id_t::from ("local-node").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0",
                              .channels = {{"local", 0}}},
               .application_jobs = queue,
               .runtime_failures =
                 std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()},
      .object_stable_types = {"framework.spot", "player"}});
    native->configure_spot_route_fence_resolver (
      [] (auto, auto, auto) -> zlink::framework::task_t<std::optional<host::route_fence_t>> {
          co_return host::route_fence_t{1, 1, 1};
      });
    native->start ();
    return native;
}

std::size_t enter_every_handler (zlink::framework::runtime::host::public_host_runtime_t &native)
{
    std::size_t entered = 0;
    const auto dispatch = [&] (const auto &, const auto &record, auto, auto permit) {
        ++entered;
        zlink::framework::runtime::handler_entry_t (record.before_application_handler,
                                                    std::move (permit)) ();
    };
    while (native.dispatch_ready (dispatch).result ().value () != 0) {
    }
    return entered;
}

} // namespace

TEST (ZLinkFrameworkStatefulDispatch, RetainedIngressExceptionLeavesTerminalWithNativeOwner)
{
    namespace framework = zlink::framework;
    namespace host = framework::runtime::host;
    namespace stateful = framework::runtime::stateful;
    auto failures = std::make_shared<framework::runtime::runtime_failure_collector_t> ();
    const auto marker = std::make_shared<const int> (369302);
    using failure_t = framework::test::marked_exception_t<framework::framework_exception_t>;
    const auto injected =
      std::make_exception_ptr (failure_t (marker, framework::framework_error_kind_t::unavailable,
                                          "retained owner notification failed"));
    unsigned reported = 0;
    failures->bind_runtime_reporter ([&] (auto error) {
        EXPECT_TRUE (
          framework::test::exception_payload_matches<failure_t> (error, [&] (const auto &cause) {
              return cause.marker == marker
                     && cause.kind () == framework::framework_error_kind_t::unavailable
                     && std::string (cause.what ()) == "retained owner notification failed";
          }));
        ++reported;
    });
    auto native = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "retained-ingress",
                              .node_routing_id =
                                zlink::routing_id_t::from ("local-node").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = failures},
      .object_stable_types = {"player"}});
    native->configure_stateful_dispatch (
      [] (const stateful::accepted_record_authority_query_t &query)
        -> framework::task_t<std::optional<stateful::accepted_record_authority_t>> {
          using authority_t = stateful::accepted_record_authority_t;
          return framework::task_t<std::optional<authority_t>> (
            framework::result_t<std::optional<authority_t>>::success (authority_t{
              {"local-owner", 1, query.source_node_routing_id, query.source_node_generation}, 1}));
      });
    native->start ();
    const std::string actor_id = "retained-ingress";
    auto actor = native->create_actor ("player", actor_id);
    host::pending_operation_t operation;
    framework::runtime::messaging::envelope_header_t header;
    header.channel_name = "actor";
    header.message_name = "retained-ingress";
    auto request = framework::detail::encode_actor_packet (header, zlink::message_t::from ("{}"));
    ASSERT_EQ (zlink::submit_result_t::ok,
               actor
                 .request_to (actor.ref (), request.items (), operation, zlink::send_flags_t::none,
                              std::chrono::seconds (30))
                 .result ()
                 .value ());
    unsigned notifications = 0;
    native->transport ().mailbox ().bind_application_dispatch (
      {}, {}, [&] (const auto &, auto) -> framework::task_t<bool> {
          ++notifications;
          std::rethrow_exception (injected);
      });
    auto claim = native->transport ().mailbox ().try_claim_owner (
      framework::runtime::mesh::service_mailbox_domain_t::application,
      framework::runtime::mesh::service_mailbox_t::application_owner (host::owner_kind_t::actor,
                                                                      actor_id),
      1, framework::runtime::dispatch_limits::receive_batch_bytes);
    ASSERT_TRUE (claim);
    const auto owner = native->objects ().find (stateful::object_kind_t::actor, actor_id);
    ASSERT_TRUE (owner);
    namespace protocol = framework::runtime::protocol;
    auto &wire = (*claim->records.front ());
    ASSERT_TRUE (wire.correlation);
    wire.replace_parts (zlink::framework::test::stateful_route_frames (
      protocol::actor_message_header_t{
        {operation.id.high, operation.id.low},
        0,
        wire.correlation,
        {},
        {owner->key, owner->object_generation, native->status ().routing_id ().to_bytes (),
         native->status ().lifecycle_generation (), owner->authority_owner_generation, 1}},
      protocol::application_payload_t::from_parts (request.items ())));
    wire.source_node_generation = native->status ().lifecycle_generation ();
    wire.application.reset ();
    const auto dispatched =
      host::public_host_runtime_test_access_t::dispatch_claim (*native, std::move (claim))
        .result ();
    EXPECT_EQ (1u, notifications);
    ASSERT_TRUE (dispatched);
    EXPECT_EQ (0u, dispatched.value ());
    EXPECT_EQ (1u, reported);
    EXPECT_EQ (1u, native->pending_operation_count ());
    native->transport ().mailbox ().bind_application_dispatch ({}, {});
    unsigned terminals = 0;
    (void) native
      ->dispatch_ready ([&] (const auto &, const auto &record, auto, auto) {
          ++terminals;
          ASSERT_TRUE (record.application_record);
          ASSERT_TRUE (record.application_record->native_reply);
          EXPECT_TRUE (record.application_record->native_reply (std::nullopt));
          EXPECT_FALSE (record.application_record->native_reply (std::nullopt));
      })
      .result ()
      .value ();
    EXPECT_EQ (1u, terminals);
    EXPECT_EQ (0u, native->pending_operation_count ());
    if (native->pending_operation_count () == 0)
        EXPECT_FALSE (operation.completion->task ().result ());
    native->close ();
}

TEST (ZLinkFrameworkStatefulDispatch, DispatchFailureReportsCauseAndFailsOriginalRequest)
{
    namespace framework = zlink::framework;
    namespace host = framework::runtime::host;
    namespace stateful = framework::runtime::stateful;
    namespace detail = framework::detail;
    const std::string flow_id = "01930000-0000-7000-8000-000000001786";
    for (const unsigned failure_mode : {0u, 1u, 2u}) {
        const bool invalid_reply = failure_mode != 0;
        SCOPED_TRACE (failure_mode);
        auto observations = std::make_shared<
          framework::test::telemetry_observations_t<framework::message_dispatch_error_event_t>> ();
        host::host_options_t options{
          .mesh = {.descriptor = {.mesh_name = "stateful-dispatch-errors",
                                  .node_routing_id =
                                    zlink::routing_id_t::from ("local-node").to_bytes (),
                                  .lifecycle_generation = 1,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .runtime_failures =
                     std::make_shared<framework::runtime::runtime_failure_collector_t> ()},
          .object_stable_types = {"player"}};
        options.mesh.dispatch.message_flow (framework::message_flow_log_mode_t::normal);
        detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options.mesh.dispatch,
          [observations] (const auto &event) { observations->record (event); });
        auto native = std::make_shared<host::public_host_runtime_t> (std::move (options));
        native->configure_stateful_dispatch (
          [] (const stateful::accepted_record_authority_query_t &query)
            -> framework::task_t<std::optional<stateful::accepted_record_authority_t>> {
              co_return stateful::accepted_record_authority_t{
                {"local-owner", 1, query.source_node_routing_id, query.source_node_generation}, 1};
          });
        native->start ();
        auto actor = native->create_actor ("player", "local-actor");
        host::pending_operation_t operation;
        framework::runtime::messaging::envelope_header_t header;
        header.channel_name = "actor";
        header.message_name = "stateful-failure";
        header.correlation_id = flow_id;
        header.flow_id = flow_id;
        header.flow_origin = framework::flow_origin_t::application;
        auto request =
          framework::detail::encode_actor_packet (header, zlink::message_t::from ("{}"));
        ASSERT_EQ (zlink::submit_result_t::ok,
                   actor
                     .request_to (actor.ref (), request.items (), operation,
                                  zlink::send_flags_t::none, std::chrono::seconds (30))
                     .result ()
                     .value ());
        unsigned dispatched = 0;
        host::reply_token_t delayed_reply;
        (void) native
          ->dispatch_ready ([&] (const auto &, const auto &record, auto, auto) {
              ++dispatched;
              if (invalid_reply) {
                  ASSERT_TRUE (record.reply_token.local_reply);
                  if (failure_mode == 2) {
                      delayed_reply = record.reply_token;
                      return;
                  }
                  (void) record.reply_token.local_reply ({});
                  return;
              }
              throw std::runtime_error ("stateful dispatch failed before handler admission");
          })
          .result ()
          .value ();
        if (failure_mode == 2) {
            ASSERT_TRUE (delayed_reply.local_reply);
            EXPECT_FALSE (delayed_reply.local_reply ({}));
        }
        EXPECT_EQ (1u, dispatched);
        framework::test::acknowledge_delivery ();
        const auto errors = observations->snapshot ();
        EXPECT_EQ (1u, errors.size ());
        EXPECT_EQ (0u, native->pending_operation_count ());
        if (errors.empty ()) {
            native->close ();
            continue;
        }
        EXPECT_EQ (framework::dispatch_error_surface_t::spot_actor, errors.front ().surface);
        EXPECT_EQ (framework::dispatch_message_kind_t::actor_request, errors.front ().message_kind);
        EXPECT_EQ (framework::dispatch_error_action_t::reply_error, errors.front ().action);
        EXPECT_EQ (flow_id, errors.front ().flow_id);
        EXPECT_EQ ("local-actor", errors.front ().actor_id);
        EXPECT_EQ (invalid_reply ? typeid (std::invalid_argument).name ()
                                 : typeid (std::runtime_error).name (),
                   errors.front ().error_type);
        EXPECT_EQ (invalid_reply ? "framework multipart requires at least one part"
                                 : "stateful dispatch failed before handler admission",
                   errors.front ().error_message);
        if (native->pending_operation_count () == 0)
            EXPECT_FALSE (operation.completion->task ().result ());
        host::pending_operation_t following;
        ASSERT_EQ (zlink::submit_result_t::ok,
                   actor
                     .request_to (actor.ref (), request.items (), following,
                                  zlink::send_flags_t::none, std::chrono::seconds (30))
                     .result ()
                     .value ());
        unsigned following_dispatched = 0;
        (void) native
          ->dispatch_ready ([&] (const auto &, const auto &record, auto, auto) {
              ++following_dispatched;
              EXPECT_TRUE (record.reply_token.local_reply ({zlink::message_t::from ("reply")}));
          })
          .result ()
          .value ();
        EXPECT_EQ (1u, following_dispatched);
        EXPECT_EQ (0u, native->pending_operation_count ());
        if (native->pending_operation_count () == 0)
            EXPECT_TRUE (following.completion->task ().result ());
        native->close ();
    }
}

TEST (ZLinkFrameworkApplicationJobQueue, LocalRequestsDoNotPublishWithoutSharedPermit)
{
    namespace host = zlink::framework::runtime::host;
    auto queue = std::make_shared<queue_t> (memory_one_configuration ());
    auto native = local_admission_host (queue);
    auto spot = native->get_or_create_spot ("local-spot");
    auto actor = native->create_actor ("player", "local-actor");
    auto held = queue->try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (held);
    held->mark_queued (0);
    const auto status = native->status ();
    std::vector<zlink::message_t> parts;
    parts.push_back (zlink::message_t::from (std::string ("payload")));
    for (int index = 0; index < 4; ++index) {
        host::pending_operation_t operation;
        EXPECT_EQ (zlink::submit_result_t::ok,
                   spot
                     .request_to_spot (status.routing_id (), "local-spot", 1, parts, operation,
                                       zlink::send_flags_t::none, std::chrono::seconds (1))
                     .result ()
                     .value ());
        host::pending_operation_t actor_operation;
        EXPECT_EQ (zlink::submit_result_t::ok,
                   actor
                     .request_to (actor.ref (), parts, actor_operation, zlink::send_flags_t::none,
                                  std::chrono::seconds (1))
                     .result ()
                     .value ());
    }
    EXPECT_FALSE (native->next_dispatch_activity_async ().result ().value ().first);
    EXPECT_EQ (8u, queue->snapshot ().capacity_waiters);
    held.reset ();
    EXPECT_TRUE (native->next_dispatch_activity_async ().result ().value ().first);
    EXPECT_EQ (1u, queue->snapshot ().queued_application_jobs);
    std::size_t dispatched = 0;
    (void) native
      ->dispatch_ready (
        [&] (const auto &, const auto &record, auto, auto permit) {
            ++dispatched;
            zlink::framework::runtime::handler_entry_t before_application_handler (
              record.before_application_handler, std::move (permit));
            ASSERT_TRUE (before_application_handler);
            before_application_handler ();
        },
        false)
      .result ()
      .value ();
    EXPECT_EQ (1u, dispatched);
    queue->stop ();
    native->close ();
    EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
}

TEST (ZLinkFrameworkApplicationJobQueue, LocalJobCountsEveryPartBeforePeersPause)
{
    auto queue = std::make_shared<queue_t> (limit_one_configuration ());
    auto native = local_admission_host (queue);
    auto actor = native->create_actor ("player", "local-actor");
    std::vector<std::uint64_t> paused;
    auto flow = queue->register_receive_flow_socket ([&] (auto state) {
        if (state == zlink::framework::application_job_queue_pressure_state_t::paused)
            paused.push_back (queue->memory_bytes_in_use ());
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });
    std::vector<zlink::message_t> parts;
    parts.push_back (zlink::message_t::from (std::string ("header")));
    parts.push_back (zlink::message_t::from (std::string (1000, 'p')));
    ASSERT_EQ (zlink::submit_result_t::ok,
               native->send_to_actor (actor.ref (), parts).result ().value ());
    EXPECT_EQ (1u, queue->snapshot ().queued_application_jobs);
    EXPECT_EQ (std::vector<std::uint64_t>{base_job_bytes + 2 * 1006}, paused);
    EXPECT_EQ (1u, enter_every_handler (*native));
    EXPECT_EQ (0u, queue->memory_bytes_in_use ());
    flow.close ();
    native->close ();
}

TEST (ZLinkFrameworkApplicationJobQueue, SessionRelayCountsTowardStreamWithoutWaiting)
{
    namespace host = zlink::framework::runtime::host;
    namespace foundation = zlink::framework::runtime::foundation;
    const zlink::framework::runtime::protocol::actor_message_header_t::bound_session_source_t
      session{zlink::routing_id_t::from ("relay-session").to_bytes (), 1, 1};
    for (const bool request : {false, true}) {
        SCOPED_TRACE (request);
        auto configuration = limit_one_configuration ();
        configuration.memory_limit_bytes = std::uint64_t{1} << 20;
        auto queue = std::make_shared<queue_t> (configuration);
        auto native = local_admission_host (queue);
        auto actor = native->create_actor ("player", "local-actor");
        // This job reaches both limits, so a job that waits for a permit waits now.
        std::optional held{
          queue->acquire_without_waiting (kind_t::unpausable, configuration.memory_limit_bytes)};
        const auto full = queue->memory_bytes_in_use ();
        const std::vector<zlink::message_t> ordinary;
        ASSERT_EQ (zlink::submit_result_t::ok,
                   native->send_to_actor (actor.ref (), ordinary).result ().value ());
        EXPECT_EQ (1u, queue->snapshot ().capacity_waiters);
        std::vector<zlink::message_t> parts;
        parts.push_back (zlink::message_t::from (std::string (100, 's')));
        host::pending_operation_t operation;
        zlink::framework::task_completion_source_t<std::uint64_t> observed;
        operation.receiver = [queue, &observed] (const auto &) {
            observed.complete (
              zlink::framework::result_t<std::uint64_t>::success (queue->memory_bytes_in_use ()));
        };
        const auto submitted =
          request
            ? native
                ->request_to_actor (actor.ref (), parts, operation, std::chrono::seconds (1), {}, 0,
                                    0, session)
                .result ()
                .value ()
            : native->send_to_actor (actor.ref (), parts, {}, 0, 0, session).result ().value ();
        ASSERT_EQ (zlink::submit_result_t::ok, submitted);
        EXPECT_EQ (1u, queue->snapshot ().capacity_waiters);
        EXPECT_EQ (2u, queue->snapshot ().queued_application_jobs);
        EXPECT_EQ (full + base_job_bytes + 2 * 100, queue->memory_bytes_in_use ());
        if (request) {
            // The caller's end returns the permit before the caller sees its result.
            auto caller = operation.completion->task ();
            ASSERT_TRUE (native->transport ().fail_local_operation (
              operation.id, foundation::operation_terminal_t::cancelled));
            EXPECT_EQ (full, observed.task ().result ().value ());
            EXPECT_FALSE (caller.result ());
        }
        held.reset ();
        EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
        // Until its handler starts, a relayed job keeps STREAM from reading and nothing else.
        const auto stream = [&] { return bool (queue->try_reserve_supply (kind_t::unpausable)); };
        EXPECT_EQ (request, stream ());
        EXPECT_TRUE (queue->try_reserve_supply (kind_t::pausable));
        EXPECT_EQ (2u, enter_every_handler (*native));
        EXPECT_TRUE (stream ());
        EXPECT_EQ (0u, queue->memory_bytes_in_use ());
        native->close ();
    }
}

TEST (ZLinkFrameworkApplicationJobQueue, PublishWaitsOnceForItsFirstLocalTarget)
{
    auto queue = std::make_shared<queue_t> (memory_one_configuration ());
    auto native = local_admission_host (queue);
    auto publisher = native->entry_spot ();
    for (const auto *id : {"first", "second", "third"})
        native->get_or_create_spot (id).set_subscription ("local", "wake");
    auto held = queue->try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (held);
    held->mark_queued (0);
    auto published =
      publisher.publish ("local", "wake", {zlink::message_t::from (std::string (50, 'm'))});
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (queue->snapshot ().capacity_waiters == 0 && std::chrono::steady_clock::now () < deadline)
        (void) native->wait_for_dispatch_activity (std::chrono::seconds (5), true, deadline);
    EXPECT_EQ (1u, queue->snapshot ().capacity_waiters);
    EXPECT_EQ (1u, queue->snapshot ().queued_application_jobs);
    // The first job fills the memory limit again, and the other two count without waiting.
    held.reset ();
    EXPECT_TRUE (published.result ());
    EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
    EXPECT_EQ (1u, queue->snapshot ().capacity_wait_count);
    EXPECT_EQ (3u, queue->snapshot ().queued_application_jobs);
    EXPECT_EQ (3 * (base_job_bytes + 2 * 50), queue->memory_bytes_in_use ());
    EXPECT_EQ (3u, enter_every_handler (*native));
    EXPECT_EQ (0u, queue->memory_bytes_in_use ());
    queue->stop ();
    native->close ();
}

TEST (ZLinkFrameworkApplicationJobQueue, FailedLocalAdmissionIsReportedOnce)
{
    namespace framework = zlink::framework;
    namespace host = framework::runtime::host;
    namespace detail = framework::detail;
    for (const unsigned mode : {0u, 1u, 2u, 3u, 4u, 5u}) {
        SCOPED_TRACE (mode);
        auto observations = std::make_shared<
          framework::test::telemetry_observations_t<framework::message_dispatch_error_event_t>> ();
        auto queue = std::make_shared<queue_t> (memory_one_configuration ());
        host::host_options_t options{
          .mesh = {.descriptor = {.mesh_name = "local-admission-errors",
                                  .node_routing_id =
                                    zlink::routing_id_t::from ("local-node").to_bytes (),
                                  .lifecycle_generation = 1,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .application_jobs = queue,
                   .runtime_failures =
                     std::make_shared<framework::runtime::runtime_failure_collector_t> ()},
          .object_stable_types = {"player"}};
        options.mesh.dispatch.message_flow (framework::message_flow_log_mode_t::normal);
        detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options.mesh.dispatch,
          [observations] (const auto &event) { observations->record (event); });
        auto native = std::make_shared<host::public_host_runtime_t> (std::move (options));
        native->configure_spot_route_fence_resolver (
          [] (auto, auto, auto) -> framework::task_t<std::optional<host::route_fence_t>> {
              co_return host::route_fence_t{1, 1, 1};
          });
        native->start ();
        std::optional<queue_t::permit_t> held;
        if (mode != 3) {
            held = queue->try_reserve_supply (kind_t::pausable);
            ASSERT_TRUE (held);
            held->mark_queued (0);
        }
        framework::runtime::host::local_application_dispatch_t dispatch;
        dispatch.record.kind = mode == 4   ? framework::runtime::host::record_kind_t::spot_request
                               : mode == 5 ? framework::runtime::host::record_kind_t::actor_send
                                           : framework::runtime::host::record_kind_t::spot_send;
        auto admitted = mode == 5 ? std::make_shared<framework::task_completion_source_t<void>> ()
                                  : std::shared_ptr<framework::task_completion_source_t<void>>{};
        if (mode == 1) {
            host::public_host_runtime_test_access_t::admit_local (*native, std::move (dispatch),
                                                                  admitted);
            native.reset ();
            held.reset ();
        } else if (mode == 2) {
            native->close ();
            host::public_host_runtime_test_access_t::close_completion_lane (*native);
            host::public_host_runtime_test_access_t::admit_local (*native, std::move (dispatch),
                                                                  admitted);
            held.reset ();
        } else {
            host::public_host_runtime_test_access_t::admit_local (*native, std::move (dispatch),
                                                                  admitted);
            if (mode == 0 || mode == 4 || mode == 5)
                queue->stop ();
        }
        framework::test::acknowledge_delivery (std::chrono::steady_clock::now ()
                                               + std::chrono::seconds (2));
        const auto events = observations->snapshot ();
        EXPECT_EQ (mode <= 2 ? 1u : 0u, events.size ());
        if (admitted)
            EXPECT_FALSE (admitted->task ().result ());
        if (!events.empty ()) {
            EXPECT_EQ (framework::dispatch_error_reason_t::shutdown, events.front ().reason);
            EXPECT_EQ (framework::dispatch_error_action_t::drop, events.front ().action);
            EXPECT_EQ ("unavailable", events.front ().error_type);
        }
        if (native)
            native->close ();
    }
}

TEST (ZLinkFrameworkApplicationJobQueue, LocalRequestsPreserveSubmissionOrderAcrossPermitWait)
{
    namespace host = zlink::framework::runtime::host;
    for (const bool actor_request : {false, true}) {
        auto queue = std::make_shared<queue_t> (memory_one_configuration ());
        auto native = local_admission_host (queue);
        auto spot = native->get_or_create_spot ("local-spot");
        auto actor = native->create_actor ("player", "local-actor");
        auto held = queue->try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (held);
        held->mark_queued (0);
        std::vector<host::pending_operation_t> operations (64);
        const std::vector<zlink::message_t> parts;
        for (auto &operation : operations) {
            ASSERT_EQ (zlink::submit_result_t::ok,
                       actor_request
                         ? actor
                             .request_to (actor.ref (), parts, operation, zlink::send_flags_t::none,
                                          std::chrono::seconds (5))
                             .result ()
                             .value ()
                         : spot
                             .request_to_spot (native->status ().routing_id (), "local-spot", 1,
                                               parts, operation, zlink::send_flags_t::none,
                                               std::chrono::seconds (5))
                             .result ()
                             .value ());
        }
        ASSERT_EQ (operations.size (), queue->snapshot ().capacity_waiters);
        EXPECT_FALSE (native->next_dispatch_activity_async ().result ().value ().first);
        held.reset ();
        std::size_t received = 0;
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
        while (received < operations.size ()) {
            ASSERT_LT (std::chrono::steady_clock::now (), deadline);
            (void) native
              ->dispatch_ready (
                [&] (const auto &, const auto &record, auto, auto permit) {
                    ASSERT_LT (received, operations.size ());
                    EXPECT_EQ (operations[received++].id, record.operation_id);
                    zlink::framework::runtime::handler_entry_t before_application_handler (
                      record.before_application_handler, std::move (permit));
                    ASSERT_TRUE (before_application_handler);
                    before_application_handler ();
                },
                false)
              .result ()
              .value ();
        }
        EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
        native->close ();
    }
}


TEST (ZLinkFrameworkApplicationJobQueue, ImmediateLocalRequestPublishesOnItsOwningLane)
{
    namespace host = zlink::framework::runtime::host;
    for (const bool actor_request : {false, true}) {
        auto queue = std::make_shared<queue_t> (memory_one_configuration ());
        auto native = local_admission_host (queue);
        auto spot = native->get_or_create_spot ("local-spot");
        auto actor = native->create_actor ("player", "local-actor");
        host::pending_operation_t operation;
        const std::vector<zlink::message_t> parts;
        const auto submitted =
          actor_request
            ? actor
                .request_to (actor.ref (), parts, operation, zlink::send_flags_t::none,
                             std::chrono::seconds (1))
                .result ()
                .value ()
            : spot
                .request_to_spot (native->status ().routing_id (), "local-spot", 1, parts,
                                  operation, zlink::send_flags_t::none, std::chrono::seconds (1))
                .result ()
                .value ();
        ASSERT_EQ (zlink::submit_result_t::ok, submitted);
        EXPECT_TRUE (native->next_dispatch_activity_async ().result ().value ().first);
        EXPECT_EQ (1u, queue->snapshot ().queued_application_jobs);
        std::size_t dispatched = 0;
        (void) native
          ->dispatch_ready (
            [&] (const auto &, const auto &record, auto, auto permit) {
                ++dispatched;
                zlink::framework::runtime::handler_entry_t before_application_handler (
                  record.before_application_handler, std::move (permit));
                ASSERT_TRUE (before_application_handler);
                before_application_handler ();
            },
            false)
          .result ()
          .value ();
        EXPECT_EQ (1u, dispatched);
        EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
        native->close ();
    }
}

TEST (ZLinkFrameworkApplicationJobQueue, LocalTerminalCleansAdmissionBeforeContinuation)
{
    namespace host = zlink::framework::runtime::host;
    namespace foundation = zlink::framework::runtime::foundation;
    for (const bool actor_request : {false, true}) {
        for (const bool cancel : {false, true}) {
            auto queue = std::make_shared<queue_t> (memory_one_configuration ());
            auto native = local_admission_host (queue);
            auto spot = native->get_or_create_spot ("local-spot");
            auto actor = native->create_actor ("player", "local-actor");
            auto held = queue->try_reserve_supply (kind_t::pausable);
            ASSERT_TRUE (held);
            held->mark_queued (0);
            host::pending_operation_t operation;
            zlink::framework::task_completion_source_t<std::uint64_t> observed;
            operation.receiver = [queue, &observed] (const auto &) {
                observed.complete (zlink::framework::result_t<std::uint64_t>::success (
                  queue->snapshot ().capacity_waiters));
            };
            const std::vector<zlink::message_t> parts;
            const auto submitted =
              actor_request ? actor
                                .request_to (actor.ref (), parts, operation,
                                             zlink::send_flags_t::none, std::chrono::seconds (1))
                                .result ()
                                .value ()
                            : spot
                                .request_to_spot (native->status ().routing_id (), "local-spot", 1,
                                                  parts, operation, zlink::send_flags_t::none,
                                                  std::chrono::seconds (1))
                                .result ()
                                .value ();
            ASSERT_EQ (zlink::submit_result_t::ok, submitted);
            ASSERT_EQ (1u, queue->snapshot ().capacity_waiters);
            auto caller = operation.completion->task ();
            if (cancel)
                ASSERT_TRUE (native->transport ().fail_local_operation (
                  operation.id, foundation::operation_terminal_t::cancelled));
            else
                EXPECT_EQ (1u, native->transport ()
                                 .expire_requests (foundation::operation_registry_t::clock_t::now ()
                                                   + std::chrono::seconds (2))
                                 .result ()
                                 .value ());
            EXPECT_EQ (0u, observed.task ().result ().value ());
            EXPECT_FALSE (caller.result ());
            EXPECT_EQ (1u, queue->snapshot ().permits_in_use);
            held.reset ();
            native->close ();
        }
    }
}

TEST (ZLinkFrameworkApplicationJobQueue, TerminalReturnsGrantWhilePublicationIsPending)
{
    auto queue = std::make_shared<queue_t> (memory_one_configuration ());
    auto held = queue->try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (held);
    held->mark_queued (0);
    std::latch granted (1), publish (1);
    auto registration = queue->register_job (
      [&] (auto permit) {
          EXPECT_TRUE (permit);
          granted.count_down ();
          publish.wait ();
          if (permit)
              EXPECT_FALSE (static_cast<bool> (*permit));
      },
      0, true);
    auto lifetime = std::move (registration.waiter);
    std::thread grant ([&] { held.reset (); });
    granted.wait ();
    EXPECT_TRUE (lifetime.cancel ());
    EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
    EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
    auto occupied = queue->try_reserve_supply (kind_t::pausable);
    EXPECT_TRUE (occupied);
    publish.count_down ();
    grant.join ();
    EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
    occupied.reset ();
    EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
}

TEST (ZLinkFrameworkApplicationJobQueue, CallerReturnRacingHandlerEntryReturnsPermitOnce)
{
    auto queue = std::make_shared<queue_t> (limit_one_configuration ());
    for (unsigned i = 0; i != 128; ++i) {
        std::optional<queue_t::permit_t> accepted;
        auto registration =
          queue->register_job ([&] (auto permit) { accepted = std::move (permit); }, 0, true);
        auto lifetime = std::move (registration.waiter);
        queue->deliver_immediate (registration, lifetime);
        ASSERT_TRUE (accepted);
        std::latch start (1);
        std::thread handler ([&] {
            start.wait ();
            accepted->release_for_handler_entry ();
        });
        start.count_down ();
        (void) lifetime.cancel ();
        handler.join ();
        EXPECT_FALSE (static_cast<bool> (*accepted));
        EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
        EXPECT_EQ (0u, queue->memory_bytes_in_use ());
        EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
        accepted.reset ();
        EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
    }
}

TEST (ZLinkFrameworkApplicationJobQueue, QueuedLocalTerminalReturnsPermitBeforeContinuation)
{
    namespace rt = zlink::framework::runtime;
    namespace host = zlink::framework::runtime::host;
    namespace foundation = zlink::framework::runtime::foundation;
    for (const bool actor_request : {false, true}) {
        for (const bool cancel : {false, true}) {
            auto queue = std::make_shared<queue_t> (memory_one_configuration ());
            auto native = local_admission_host (queue);
            auto spot = native->get_or_create_spot ("local-spot");
            auto actor = native->create_actor ("player", "local-actor");
            zlink::framework::test::manual_internal_scheduler_t worker;
            auto target = std::make_shared<rt::serial_execution_queue_t> (worker);
            rt::serial_execution_queue_t::async_completion_t finish;
            ASSERT_TRUE (target->try_post_async (
              "running", [&] (auto complete) { finish = std::move (complete); }));
            worker.run_all ();
            ASSERT_TRUE (finish);
            std::vector<std::string> calls;
            host::pending_operation_t operation;
            zlink::framework::task_completion_source_t<std::uint64_t> observed;
            operation.receiver = [queue, &observed] (const auto &) {
                observed.complete (zlink::framework::result_t<std::uint64_t>::success (
                  queue->snapshot ().permits_in_use));
            };
            const std::vector<zlink::message_t> parts;
            const auto submitted =
              actor_request ? actor
                                .request_to (actor.ref (), parts, operation,
                                             zlink::send_flags_t::none, std::chrono::seconds (1))
                                .result ()
                                .value ()
                            : spot
                                .request_to_spot (native->status ().routing_id (), "local-spot", 1,
                                                  parts, operation, zlink::send_flags_t::none,
                                                  std::chrono::seconds (1))
                                .result ()
                                .value ();
            ASSERT_EQ (zlink::submit_result_t::ok, submitted);
            ASSERT_EQ (1u, queue->snapshot ().permits_in_use);
            auto caller = operation.completion->task ();
            if (cancel)
                ASSERT_TRUE (native->transport ().fail_local_operation (
                  operation.id, foundation::operation_terminal_t::cancelled));
            else
                EXPECT_EQ (1u, native->transport ()
                                 .expire_requests (foundation::operation_registry_t::clock_t::now ()
                                                   + std::chrono::seconds (2))
                                 .result ()
                                 .value ());
            EXPECT_EQ (0u, observed.task ().result ().value ());
            EXPECT_FALSE (caller.result ());
            EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
            std::size_t accepted = 0;
            (void) native
              ->dispatch_ready (
                [&] (const auto &, const auto &record, auto, auto permit) {
                    auto payload = std::make_shared<rt::serial_application_record_t> ();
                    payload->admission.jobs = queue;
                    payload->admission.retain_initial (
                      rt::handler_entry_t (record.before_application_handler, std::move (permit)));
                    rt::serial_work_options_t options;
                    options.application_record = payload;
                    EXPECT_TRUE (target->try_post (
                      "accepted",
                      [payload, &calls] {
                          payload->admission.enter_handler ();
                          calls.emplace_back ("accepted");
                      },
                      options));
                    ++accepted;
                },
                true)
              .result ()
              .value ();
            EXPECT_EQ (1u, accepted);
            auto occupied = queue->try_reserve_supply (kind_t::pausable);
            ASSERT_TRUE (occupied);
            occupied->mark_queued (0);
            EXPECT_TRUE (target->try_post ("following", [&] { calls.emplace_back ("following"); }));
            finish ([] {});
            worker.run_all ();
            // The accepted request takes its permit back without waiting for the occupied memory.
            EXPECT_EQ (calls, (std::vector<std::string>{"accepted", "following"}));
            EXPECT_EQ (1u, queue->snapshot ().permits_in_use);
            occupied.reset ();
            EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
            EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
            target->close ();
            worker.run_all ();
            target->drain ();
            worker.retire ();
            native->close ();
        }
    }
}

TEST (ZLinkFrameworkApplicationJobQueue, LocalRequestTerminalRemovesPermitWaiters)
{
    namespace host = zlink::framework::runtime::host;
    namespace foundation = zlink::framework::runtime::foundation;
    for (const bool cancel : {false, true}) {
        auto queue = std::make_shared<queue_t> (memory_one_configuration ());
        auto native = local_admission_host (queue);
        auto spot = native->get_or_create_spot ("local-spot");
        auto actor = native->create_actor ("player", "local-actor");
        auto held = queue->try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (held);
        held->mark_queued (0);
        std::vector<host::pending_operation_t> operations (8);
        const std::vector<zlink::message_t> parts;
        for (std::size_t index = 0; index < operations.size (); ++index) {
            const auto submitted =
              index % 2 == 0
                ? spot
                    .request_to_spot (native->status ().routing_id (), "local-spot", 1, parts,
                                      operations[index], zlink::send_flags_t::none,
                                      std::chrono::seconds (1))
                    .result ()
                    .value ()
                : actor
                    .request_to (actor.ref (), parts, operations[index], zlink::send_flags_t::none,
                                 std::chrono::seconds (1))
                    .result ()
                    .value ();
            ASSERT_EQ (zlink::submit_result_t::ok, submitted);
        }
        ASSERT_EQ (8u, queue->snapshot ().capacity_waiters);
        if (cancel) {
            for (const auto &operation : operations)
                ASSERT_TRUE (native->transport ().fail_local_operation (
                  operation.id, foundation::operation_terminal_t::cancelled));
        } else {
            EXPECT_EQ (8u, native->transport ()
                             .expire_requests (foundation::operation_registry_t::clock_t::now ()
                                               + std::chrono::seconds (2))
                             .result ()
                             .value ());
        }
        for (const auto &operation : operations)
            EXPECT_FALSE (operation.completion->task ().result ());
        EXPECT_FALSE (native->next_dispatch_activity_async ().result ().value ().first);
        EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
        held.reset ();
        auto reusable = queue->try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (reusable);
        EXPECT_FALSE (native->next_dispatch_activity_async ().result ().value ().first);
        native->close ();
    }
}

// Every owner asks a handler entry whether it still holds its callback, also after a move.
TEST (ZLinkFrameworkApplicationJobQueue, MovedHandlerEntryIsEmptyAndRunsItsCallbackOnce)
{
    int calls = 0;
    zlink::framework::runtime::handler_entry_t source ([&calls] { ++calls; });
    zlink::framework::runtime::handler_entry_t constructed (std::move (source));
    EXPECT_FALSE (source);
    zlink::framework::runtime::handler_entry_t assigned;
    assigned = std::move (constructed);
    EXPECT_FALSE (constructed);
    source ();
    constructed ();
    EXPECT_EQ (0, calls);
    assigned ();
    EXPECT_EQ (1, calls);
}

//  §8: with limit 1, while the first job waits before callback start, the
//  next ordinary record is not received first.
TEST (ZLinkFrameworkApplicationJobQueue, LimitOneHoldsNextOrdinaryRecordUntilHandlerEntry)
{
    queue_t queue (limit_one_configuration ());

    auto first = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (first);
    first->mark_queued (0);

    //  The next ordinary reservation must neither succeed immediately ...
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));

    //  ... nor complete through a waiter while the first job is still
    //  queued before its handler's first instruction.
    bool granted = false;
    std::optional<queue_t::permit_t> second;
    auto waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) {
          granted = true;
          if (permit)
              second.emplace (std::move (*permit));
      },
      zlink::framework::runtime::application_job_queue_t::origin_t::remote, kind_t::unpausable);
    EXPECT_FALSE (granted);
    const auto parked = queue.snapshot ();
    EXPECT_EQ (1u, parked.capacity_waiters);
    EXPECT_EQ (1u, parked.queued_application_jobs);
    EXPECT_EQ (1u, parked.permits_in_use);

    //  Releasing at the handler's first instruction admits the parked
    //  record in FIFO order.
    first->release_for_handler_entry ();
    EXPECT_TRUE (granted);
    ASSERT_TRUE (second);
    second->release_without_handler ();
    second.reset ();

    const auto drained = queue.snapshot ();
    EXPECT_EQ (0u, drained.permits_in_use);
    EXPECT_EQ (0u, drained.capacity_waiters);
}

//  §8: an asynchronous activation or materialization that outlives its
//  parent call retains the permit (the fanout/mesh shared_ptr capture
//  pattern), and the release stays exactly-once.
TEST (ZLinkFrameworkApplicationJobQueue, PermitMovedIntoDeferredContinuationOutlivesParentCall)
{
    queue_t queue (limit_one_configuration ());

    std::function<void ()> deferred;
    {
        //  Parent call: reserve, mark queued, and move the permit into a
        //  continuation that runs only after this scope has exited.
        auto permit = queue.try_reserve_supply (kind_t::unpausable);
        ASSERT_TRUE (permit);
        permit->mark_queued (0);
        auto shared = std::make_shared<queue_t::permit_t> (std::move (*permit));
        deferred = [shared] { shared->release_for_handler_entry (); };
    }

    //  The parent call has returned and the continuation has not run: the
    //  permit is retained, so no further ordinary record is admitted.
    const auto held = queue.snapshot ();
    EXPECT_EQ (1u, held.permits_in_use);
    EXPECT_EQ (1u, held.queued_application_jobs);
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));

    //  The deferred handler entry releases the permit ...
    deferred ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);

    //  ... exactly once: destroying the continuation (and with it the
    //  shared permit wrapper) must not return capacity a second time.
    deferred = {};
    const auto settled = queue.snapshot ();
    EXPECT_EQ (0u, settled.permits_in_use);
    EXPECT_EQ (0u, settled.reserved_supply_permits);
    EXPECT_EQ (0u, settled.queued_application_jobs);
    auto reacquired = queue.try_reserve_supply (kind_t::unpausable);
    EXPECT_TRUE (reacquired);
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));
}

//  §8: 1:N dispatch does not materialize more children than secured
//  permits — with limit 1 the children materialize strictly one at a time,
//  in FIFO order, and the concurrent peak never exceeds the limit.
TEST (ZLinkFrameworkApplicationJobQueue, OneToManyChildrenNeverExceedSecuredPermits)
{
    queue_t queue (limit_one_configuration ());
    queue.reset_metrics ();

    auto parent = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (parent);
    parent->mark_queued (0);

    std::vector<int> materialized;
    std::optional<queue_t::permit_t> child_two;
    std::optional<queue_t::permit_t> child_three;
    auto second_waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) {
          if (permit) {
              materialized.push_back (2);
              child_two.emplace (std::move (*permit));
          }
      },
      zlink::framework::runtime::application_job_queue_t::origin_t::remote, kind_t::unpausable);
    auto third_waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) {
          if (permit) {
              materialized.push_back (3);
              child_three.emplace (std::move (*permit));
          }
      },
      zlink::framework::runtime::application_job_queue_t::origin_t::remote, kind_t::unpausable);

    //  Both children stay unmaterialized while the parent holds the only
    //  permit.
    EXPECT_TRUE (materialized.empty ());
    EXPECT_EQ (2u, queue.snapshot ().capacity_waiters);

    parent->release_for_handler_entry ();
    EXPECT_EQ ((std::vector<int>{2}), materialized);
    ASSERT_TRUE (child_two);
    EXPECT_FALSE (child_three);
    child_two->mark_queued (0);
    EXPECT_EQ (1u, queue.snapshot ().permits_in_use);

    child_two->release_for_handler_entry ();
    EXPECT_EQ ((std::vector<int>{2, 3}), materialized);
    ASSERT_TRUE (child_three);
    child_three->release_without_handler ();
    child_three.reset ();

    const auto finished = queue.snapshot ();
    EXPECT_EQ (0u, finished.permits_in_use);
    EXPECT_EQ (1u, finished.peak_permits_in_use);
}

//  §8: shutdown releases waiters and permits exactly once, and a second
//  stop (or a cancel after stop) does not release anything twice.
TEST (ZLinkFrameworkApplicationJobQueue, StopReleasesParkedWaitersExactlyOnceAndStaysIdempotent)
{
    queue_t queue (limit_one_configuration ());

    auto held = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (held);
    held->mark_queued (0);

    int waiter_signals = 0;
    bool waiter_granted = false;
    auto waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) {
          ++waiter_signals;
          waiter_granted = static_cast<bool> (permit);
      },
      zlink::framework::runtime::application_job_queue_t::origin_t::remote, kind_t::unpausable);
    EXPECT_EQ (0, waiter_signals);
    EXPECT_EQ (1u, queue.snapshot ().capacity_waiters);

    queue.stop ();
    EXPECT_EQ (1, waiter_signals);
    EXPECT_FALSE (waiter_granted);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);

    //  Idempotent: a second stop and a late cancel signal nothing more.
    queue.stop ();
    EXPECT_EQ (1, waiter_signals);
    EXPECT_FALSE (waiter.cancel ());
    EXPECT_EQ (1, waiter_signals);

    //  Post-stop admission is refused, immediately and terminally.
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));
    int late_signals = 0;
    bool late_granted = false;
    auto late = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) {
          ++late_signals;
          late_granted = static_cast<bool> (permit);
      },
      zlink::framework::runtime::application_job_queue_t::origin_t::remote, kind_t::unpausable);
    EXPECT_EQ (1, late_signals);
    EXPECT_FALSE (late_granted);

    //  The still-held permit returns exactly once; the second release is
    //  a no-op and nothing is handed to the cancelled waiter.
    held->release_for_handler_entry ();
    held->release_without_handler ();
    const auto settled = queue.snapshot ();
    EXPECT_EQ (0u, settled.permits_in_use);
    EXPECT_EQ (0u, settled.reserved_supply_permits);
    EXPECT_EQ (0u, settled.queued_application_jobs);
    EXPECT_EQ (1, waiter_signals);
}

TEST (ZLinkFrameworkApplicationJobQueue, PressureThresholdsUseCeilingFloorDefaultsAndValidation)
{
    queue_t queue (pressure_configuration (7));
    const auto status = queue.snapshot ();
    EXPECT_EQ (80u, status.configured_pause_threshold_percent);
    EXPECT_EQ (60u, status.configured_resume_threshold_percent);
    EXPECT_EQ (6u, status.pause_permit_count);
    EXPECT_EQ (4u, status.resume_permit_count);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               status.pressure_state);

    constexpr auto maximum = static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ());
    queue_t large (pressure_configuration (maximum, 100, 99));
    const auto large_status = large.snapshot ();
    EXPECT_EQ (maximum, large_status.pause_permit_count);
    EXPECT_EQ (static_cast<std::uint32_t> ((static_cast<std::uint64_t> (maximum) * 99u) / 100u),
               large_status.resume_permit_count);

    EXPECT_THROW (queue_t (pressure_configuration (7, 0, 0)), std::invalid_argument);
    EXPECT_THROW (queue_t (pressure_configuration (7, 101, 60)), std::invalid_argument);
    EXPECT_THROW (queue_t (pressure_configuration (7, 80, 100)), std::invalid_argument);
    EXPECT_THROW (queue_t (pressure_configuration (7, 60, 60)), std::invalid_argument);
}

TEST (ZLinkFrameworkApplicationJobQueue, PressureHysteresisCountsReservedAndQueuedPermitOnce)
{
    queue_t queue (pressure_configuration (7));
    std::vector<zlink::framework::application_job_queue_pressure_state_t> applied;
    auto registration = queue.register_receive_flow_socket ([&] (auto state) {
        applied.push_back (state);
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });
    ASSERT_EQ (1u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running, applied.back ());

    std::vector<queue_t::permit_t> permits;
    for (int index = 0; index < 6; ++index) {
        auto permit = queue.try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (permit);
        permits.push_back (std::move (*permit));
    }
    // Reserved supply permits do not contribute to PAUSED (§1, §6).
    EXPECT_EQ (1u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);

    for (auto &permit : permits)
        permit.mark_queued (0);
    // mark_queued only updates counters and never calls sockets.
    EXPECT_EQ (1u, applied.size ());
    queue.publish_pressure ();
    ASSERT_EQ (2u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused, applied.back ());

    const auto queued = queue.snapshot ();
    EXPECT_EQ (0u, queued.reserved_supply_permits);
    EXPECT_EQ (6u, queued.queued_application_jobs);
    EXPECT_EQ (6u, queued.permits_in_use);
    EXPECT_EQ (2u, applied.size ());

    permits.back ().release_for_handler_entry ();
    permits.pop_back ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               queue.snapshot ().pressure_state);
    EXPECT_EQ (2u, applied.size ());

    permits.back ().release_for_handler_entry ();
    permits.pop_back ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
    ASSERT_EQ (3u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running, applied.back ());
}

// §6: host pressure is a single absolute receive-flow state.  A permit
// acquired through one socket must therefore pause and resume every supported
// socket in the host snapshot, not just the socket that acquired the permit.
TEST (ZLinkFrameworkApplicationJobQueue,
      PressureTransitionAppliesToEveryRegisteredReceiveFlowSocket)
{
    queue_t queue (pressure_configuration (2, 100, 50));
    std::vector<zlink::framework::application_job_queue_pressure_state_t> first_socket_states;
    std::vector<zlink::framework::application_job_queue_pressure_state_t> second_socket_states;
    auto first_socket = queue.register_receive_flow_socket ([&] (auto state) {
        first_socket_states.push_back (state);
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });
    auto second_socket = queue.register_receive_flow_socket ([&] (auto state) {
        second_socket_states.push_back (state);
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });

    ASSERT_EQ (1u, first_socket_states.size ());
    ASSERT_EQ (1u, second_socket_states.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               first_socket_states.back ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               second_socket_states.back ());

    auto first_permit = queue.try_reserve_supply (kind_t::pausable);
    auto second_permit = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (first_permit);
    ASSERT_TRUE (second_permit);
    first_permit->mark_queued (0);
    second_permit->mark_queued (0);
    queue.publish_pressure ();

    ASSERT_EQ (2u, first_socket_states.size ());
    ASSERT_EQ (2u, second_socket_states.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               first_socket_states.back ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               second_socket_states.back ());

    first_permit->release_without_handler ();

    ASSERT_EQ (3u, first_socket_states.size ());
    ASSERT_EQ (3u, second_socket_states.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               first_socket_states.back ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               second_socket_states.back ());
}

TEST (ZLinkFrameworkApplicationJobQueue, CapacityWaiterAndPermitHandoffDoNotIncreasePressureCount)
{
    queue_t queue (pressure_configuration (2, 100, 50));
    auto first = queue.try_reserve_supply (kind_t::unpausable);
    auto second = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (first);
    ASSERT_TRUE (second);
    first->mark_queued (0);
    second->mark_queued (0);
    queue.publish_pressure ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               queue.snapshot ().pressure_state);

    std::optional<queue_t::permit_t> handed_off;
    auto waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { handed_off = std::move (permit); },
      zlink::framework::runtime::application_job_queue_t::origin_t::remote, kind_t::unpausable);
    EXPECT_FALSE (handed_off);
    EXPECT_EQ (2u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (1u, queue.snapshot ().capacity_waiters);

    first->release_without_handler ();
    ASSERT_TRUE (handed_off);
    EXPECT_EQ (2u, queue.snapshot ().permits_in_use);
    // The handed-off supply permit is reserved (not queued), so pressure count
    // dropped to 1 (<= resume threshold 1) and pressure transitions to running.
    EXPECT_EQ (1u, queue.snapshot ().queued_application_jobs);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);

    handed_off->release_without_handler ();
    EXPECT_EQ (1u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
}

TEST (ZLinkFrameworkApplicationJobQueue,
      SocketRegisteredWhilePausedReceivesCurrentAbsoluteStateBeforeExposure)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    auto permit = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (permit);
    permit->mark_queued (0);
    queue.publish_pressure ();
    ASSERT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               queue.snapshot ().pressure_state);

    std::vector<zlink::framework::application_job_queue_pressure_state_t> applied;
    auto registration = queue.register_receive_flow_socket ([&] (auto state) {
        applied.push_back (state);
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });
    ASSERT_TRUE (registration);
    ASSERT_EQ (1u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused, applied.front ());
}

TEST (ZLinkFrameworkApplicationJobQueue, RegistrationRetrySkipsDuplicateSameStateNativeApply)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    std::mutex mutex;
    std::condition_variable changed;
    bool initial_running_entered = false;
    bool release_initial_running = false;
    std::size_t running_apply_count = 0;
    std::size_t paused_apply_count = 0;
    std::optional<queue_t::receive_flow_registration_t> registration;
    std::exception_ptr registration_error;

    std::thread register_thread ([&] {
        try {
            registration.emplace (queue.register_receive_flow_socket ([&] (auto state) {
                std::unique_lock lock (mutex);
                if (state == zlink::framework::application_job_queue_pressure_state_t::running) {
                    ++running_apply_count;
                    if (!initial_running_entered) {
                        initial_running_entered = true;
                        changed.notify_all ();
                        changed.wait (lock, [&] { return release_initial_running; });
                    }
                } else {
                    ++paused_apply_count;
                }
                return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
            }));
        }
        catch (...) {
            registration_error = std::current_exception ();
        }
    });
    scope_exit_t join_register ([&] {
        {
            std::lock_guard lock (mutex);
            release_initial_running = true;
        }
        changed.notify_all ();
        register_thread.join ();
    });

    {
        std::unique_lock lock (mutex);
        changed.wait (lock, [&] { return initial_running_entered; });
    }
    auto permit = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (permit);
    permit->mark_queued (0);
    permit->release_without_handler ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);

    join_register.run ();

    if (registration_error)
        std::rethrow_exception (registration_error);
    ASSERT_TRUE (registration);
    EXPECT_EQ (1u, running_apply_count);
    EXPECT_EQ (0u, paused_apply_count);
}

TEST (ZLinkFrameworkApplicationJobQueue, StopFencesRegistrationThatIsApplyingItsInitialState)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    std::mutex mutex;
    std::condition_variable changed;
    bool apply_entered = false;
    bool release_apply = false;
    std::optional<queue_t::receive_flow_registration_t> registration;
    std::exception_ptr registration_error;

    std::thread register_thread ([&] {
        try {
            registration.emplace (queue.register_receive_flow_socket ([&] (auto) {
                std::unique_lock lock (mutex);
                apply_entered = true;
                changed.notify_all ();
                changed.wait (lock, [&] { return release_apply; });
                return zlink::framework::runtime::receive_flow_state_apply_result_t::invalid_state;
            }));
        }
        catch (...) {
            registration_error = std::current_exception ();
        }
    });

    {
        std::unique_lock lock (mutex);
        changed.wait (lock, [&] { return apply_entered; });
    }
    queue.stop ();
    {
        std::lock_guard lock (mutex);
        release_apply = true;
    }
    changed.notify_all ();
    register_thread.join ();

    EXPECT_FALSE (registration);
    ASSERT_TRUE (registration_error);
    EXPECT_THROW (std::rethrow_exception (registration_error), std::logic_error);
    EXPECT_EQ (0u, queue.pressure_metrics_snapshot ().flow_state_config_failure_count);
}

TEST (ZLinkFrameworkApplicationJobQueue, StopDoesNotSuppressAConfigFailureDuringInitialStateApply)
{
    std::size_t diagnostic_count = 0;
    queue_t queue (pressure_configuration (1, 100, 0), [&] { ++diagnostic_count; });
    std::mutex mutex;
    std::condition_variable changed;
    bool apply_entered = false;
    bool release_apply = false;
    std::optional<queue_t::receive_flow_registration_t> registration;
    std::exception_ptr registration_error;

    std::thread register_thread ([&] {
        try {
            registration.emplace (queue.register_receive_flow_socket ([&] (auto) {
                std::unique_lock lock (mutex);
                apply_entered = true;
                changed.notify_all ();
                changed.wait (lock, [&] { return release_apply; });
                return zlink::framework::runtime::receive_flow_state_apply_result_t::failed;
            }));
        }
        catch (...) {
            registration_error = std::current_exception ();
        }
    });

    {
        std::unique_lock lock (mutex);
        changed.wait (lock, [&] { return apply_entered; });
    }
    queue.stop ();
    {
        std::lock_guard lock (mutex);
        release_apply = true;
    }
    changed.notify_all ();
    register_thread.join ();

    EXPECT_FALSE (registration);
    ASSERT_TRUE (registration_error);
    EXPECT_THROW (std::rethrow_exception (registration_error), std::logic_error);
    EXPECT_EQ (1u, diagnostic_count);
    EXPECT_EQ (1u, queue.pressure_metrics_snapshot ().flow_state_config_failure_count);
}

TEST (ZLinkFrameworkApplicationJobQueue, StopDetachesReceiveFlowBeforeAQueuedPermitReleases)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    std::vector<zlink::framework::application_job_queue_pressure_state_t> applied;
    auto registration = queue.register_receive_flow_socket ([&] (auto state) {
        applied.push_back (state);
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });
    auto permit = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (permit);
    permit->mark_queued (0);
    queue.publish_pressure ();
    ASSERT_EQ (2u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused, applied.back ());

    queue.stop ();
    permit->release_without_handler ();

    EXPECT_EQ (2u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
}

TEST (ZLinkFrameworkApplicationJobQueue, StopDoesNotWaitForAnInFlightReceiveFlowApply)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    std::mutex mutex;
    std::condition_variable changed;
    bool pause_entered = false;
    bool release_pause = false;
    auto registration = queue.register_receive_flow_socket ([&] (auto state) {
        if (state != zlink::framework::application_job_queue_pressure_state_t::paused)
            return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
        std::unique_lock lock (mutex);
        pause_entered = true;
        changed.notify_all ();
        changed.wait (lock, [&] { return release_pause; });
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });

    std::optional<queue_t::permit_t> permit;
    std::thread reserve_thread ([&] {
        permit = queue.try_reserve_supply (kind_t::pausable);
        if (permit) {
            permit->mark_queued (0);
            queue.publish_pressure ();
        }
    });
    {
        std::unique_lock lock (mutex);
        changed.wait (lock, [&] { return pause_entered; });
    }

    auto stopped = std::async (std::launch::async, [&] { queue.stop (); });
    const auto stop_status = stopped.wait_for (std::chrono::seconds (1));
    if (stop_status != std::future_status::ready) {
        {
            std::lock_guard lock (mutex);
            release_pause = true;
        }
        changed.notify_all ();
        reserve_thread.join ();
        stopped.wait ();
        FAIL () << "queue stop waited for an in-flight receive-flow apply";
        return;
    }
    stopped.get ();

    auto closed = std::async (std::launch::async, [&] { registration.close (); });
    EXPECT_EQ (std::future_status::timeout, closed.wait_for (std::chrono::milliseconds (100)));
    {
        std::lock_guard lock (mutex);
        release_pause = true;
    }
    changed.notify_all ();
    reserve_thread.join ();
    EXPECT_EQ (std::future_status::ready, closed.wait_for (std::chrono::seconds (1)));
    closed.get ();
}

TEST (ZLinkFrameworkApplicationJobQueue, StopBlocksAStaleTransitionBeforeItsNextSocketApply)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    std::mutex mutex;
    std::condition_variable changed;
    bool first_pause_entered = false;
    bool release_first_pause = false;
    auto first = queue.register_receive_flow_socket ([&] (auto state) {
        if (state != zlink::framework::application_job_queue_pressure_state_t::paused)
            return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
        std::unique_lock lock (mutex);
        first_pause_entered = true;
        changed.notify_all ();
        changed.wait (lock, [&] { return release_first_pause; });
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });
    std::size_t second_pause_apply_count = 0;
    auto second = queue.register_receive_flow_socket ([&] (auto state) {
        if (state == zlink::framework::application_job_queue_pressure_state_t::paused)
            ++second_pause_apply_count;
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });

    std::optional<queue_t::permit_t> permit;
    std::thread reserve_thread ([&] {
        permit = queue.try_reserve_supply (kind_t::pausable);
        if (permit) {
            permit->mark_queued (0);
            queue.publish_pressure ();
        }
    });
    {
        std::unique_lock lock (mutex);
        changed.wait (lock, [&] { return first_pause_entered; });
    }
    queue.stop ();
    {
        std::lock_guard lock (mutex);
        release_first_pause = true;
    }
    changed.notify_all ();
    reserve_thread.join ();

    EXPECT_EQ (0u, second_pause_apply_count);
}

TEST (ZLinkFrameworkApplicationJobQueue, NonClosingInvalidStateIsAConfigFailure)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    EXPECT_THROW (queue.register_receive_flow_socket ([] (auto) {
        return zlink::framework::runtime::receive_flow_state_apply_result_t::invalid_state;
    }),
                  std::runtime_error);
    EXPECT_EQ (1u, queue.pressure_metrics_snapshot ().flow_state_config_failure_count);
}

TEST (ZLinkFrameworkApplicationJobQueue, ConcurrentTransitionsRejectAStaleOutOfOrderFinalState)
{
    queue_t queue (pressure_configuration (2, 100, 50));
    std::mutex mutex;
    std::condition_variable changed;
    bool pause_entered = false;
    bool release_pause = false;
    std::vector<zlink::framework::application_job_queue_pressure_state_t> applied;
    auto registration = queue.register_receive_flow_socket ([&] (auto state) {
        std::unique_lock lock (mutex);
        applied.push_back (state);
        if (state == zlink::framework::application_job_queue_pressure_state_t::paused) {
            pause_entered = true;
            changed.notify_all ();
            changed.wait (lock, [&] { return release_pause; });
        }
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });

    auto first = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (first);
    first->mark_queued (0);
    queue.publish_pressure ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);

    std::optional<queue_t::permit_t> second;
    std::thread pause_thread ([&] {
        second = queue.try_reserve_supply (kind_t::pausable);
        if (second) {
            second->mark_queued (0);
            queue.publish_pressure ();
        }
    });
    {
        std::unique_lock lock (mutex);
        changed.wait (lock, [&] { return pause_entered; });
    }

    std::thread resume_thread ([&] { first->release_without_handler (); });
    {
        std::lock_guard lock (mutex);
        release_pause = true;
    }
    changed.notify_all ();
    pause_thread.join ();
    resume_thread.join ();

    ASSERT_TRUE (second);
    ASSERT_EQ (3u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused, applied[1]);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running, applied[2]);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
}

TEST (ZLinkFrameworkApplicationJobQueue, DeregistrationWaitsForInFlightApplyBeforeSocketClose)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    std::mutex mutex;
    std::condition_variable changed;
    bool pause_entered = false;
    bool release_pause = false;
    bool socket_closed = false;
    std::size_t apply_count = 0;
    auto registration = queue.register_receive_flow_socket ([&] (auto state) {
        std::unique_lock lock (mutex);
        EXPECT_FALSE (socket_closed);
        ++apply_count;
        if (state == zlink::framework::application_job_queue_pressure_state_t::paused) {
            pause_entered = true;
            changed.notify_all ();
            changed.wait (lock, [&] { return release_pause; });
        }
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });

    std::optional<queue_t::permit_t> permit;
    std::thread pause_thread ([&] {
        permit = queue.try_reserve_supply (kind_t::pausable);
        if (permit) {
            permit->mark_queued (0);
            queue.publish_pressure ();
        }
    });
    {
        std::unique_lock lock (mutex);
        changed.wait (lock, [&] { return pause_entered; });
    }
    std::thread close_thread ([&] {
        registration.close ();
        std::lock_guard lock (mutex);
        socket_closed = true;
    });
    {
        std::lock_guard lock (mutex);
        release_pause = true;
    }
    changed.notify_all ();
    pause_thread.join ();
    close_thread.join ();

    ASSERT_TRUE (permit);
    permit->release_without_handler ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);

    auto after_close = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (after_close);
    after_close->mark_queued (0);
    queue.publish_pressure ();
    after_close->release_without_handler ();
    std::lock_guard lock (mutex);
    EXPECT_TRUE (socket_closed);
    EXPECT_EQ (2u, apply_count);
}

TEST (ZLinkFrameworkApplicationJobQueue, MetricResetRetainsPausedStateAndCurrentDurationOnly)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    auto registration = queue.register_receive_flow_socket ([] (auto state) {
        return state == zlink::framework::application_job_queue_pressure_state_t::paused
                 ? zlink::framework::runtime::receive_flow_state_apply_result_t::failed
                 : zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });
    auto permit = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (permit);
    permit->mark_queued (0);
    queue.publish_pressure ();
    std::this_thread::sleep_for (std::chrono::milliseconds (2));
    const auto before = queue.snapshot ();
    const auto metrics_before = queue.pressure_metrics_snapshot ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               before.pressure_state);
    EXPECT_GT (before.current_pause_duration, std::chrono::nanoseconds::zero ());
    EXPECT_EQ (1u, metrics_before.paused_transition_count);
    EXPECT_EQ (1u, metrics_before.flow_state_config_failure_count);

    queue.reset_metrics ();
    const auto after = queue.snapshot ();
    const auto metrics_after = queue.pressure_metrics_snapshot ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               after.pressure_state);
    EXPECT_GE (after.current_pause_duration, before.current_pause_duration);
    EXPECT_EQ (0u, metrics_after.running_transition_count);
    EXPECT_EQ (0u, metrics_after.paused_transition_count);
    EXPECT_EQ (0u, metrics_after.flow_state_config_failure_count);
    EXPECT_LT (metrics_after.cumulative_pause_duration, after.current_pause_duration);
}

TEST (ZLinkFrameworkApplicationJobQueue, FlowStateConfigFailureInvokesDiagnosticSinkAndMetric)
{
    std::size_t failure_count = 0;
    queue_t queue (pressure_configuration (1, 100, 0), [&] { ++failure_count; });
    auto registration = queue.register_receive_flow_socket ([] (auto state) {
        return state == zlink::framework::application_job_queue_pressure_state_t::paused
                 ? zlink::framework::runtime::receive_flow_state_apply_result_t::failed
                 : zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });

    auto permit = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (permit);
    permit->mark_queued (0);
    queue.publish_pressure ();
    EXPECT_EQ (1u, failure_count);
    EXPECT_EQ (1u, queue.pressure_metrics_snapshot ().flow_state_config_failure_count);
}

TEST (ZLinkFrameworkApplicationJobQueue, ImmediateSupplyNeedsNoWakeAndWaitersRemainFifo)
{
    using zlink::framework::runtime::application_supply_slot_t;
    auto queue = std::make_shared<queue_t> (limit_one_configuration ());
    int first_wakes = 0;
    int second_wakes = 0;
    application_supply_slot_t first (queue, [&] { ++first_wakes; }, kind_t::unpausable);
    application_supply_slot_t second (queue, [&] { ++second_wakes; }, kind_t::unpausable);
    first.ensure_waiter ();
    auto permit = first.take ();
    ASSERT_TRUE (permit);
    EXPECT_EQ (0, first_wakes);
    second.ensure_waiter ();
    first.ensure_waiter ();
    EXPECT_EQ (2u, queue->snapshot ().capacity_waiters);
    permit.reset ();
    EXPECT_EQ (1, second_wakes);
    EXPECT_EQ (0, first_wakes);
    auto handed = second.take ();
    ASSERT_TRUE (handed);
    EXPECT_FALSE (first.take ());
    EXPECT_EQ (1u, queue->snapshot ().capacity_waiters);
    EXPECT_EQ (0, first_wakes);
    handed.reset ();
    EXPECT_EQ (1, first_wakes);
    auto next = first.take ();
    ASSERT_TRUE (next);
    next.reset ();
    first.close ();
    second.close ();
    EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
}

TEST (ZLinkFrameworkApplicationJobQueue, SupplyArrivingAfterTakeSurvivesConsumedWake)
{
    using zlink::framework::runtime::application_supply_slot_t;
    auto queue = std::make_shared<queue_t> (limit_one_configuration ());
    auto occupied = queue->try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (occupied);
    bool wake_pending = false;
    application_supply_slot_t supply (queue, [&] { wake_pending = true; }, kind_t::unpausable);
    supply.ensure_waiter ();
    EXPECT_FALSE (supply.take ());
    EXPECT_FALSE (supply.has_supply ());

    // Handoff occurs after ingress has taken this turn's supply. Its pump can
    // consume the wake before reaching the blocking wait, but not the permit.
    occupied.reset ();
    ASSERT_TRUE (std::exchange (wake_pending, false));
    EXPECT_FALSE (wake_pending);
    EXPECT_TRUE (supply.has_supply ());
    auto permit = supply.take ();
    ASSERT_TRUE (permit);
    EXPECT_FALSE (supply.has_supply ());
    permit.reset ();
    supply.close ();
    EXPECT_FALSE (supply.has_supply ());
    EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
}

// The fallback keeps this behavior probe executable against the pre-batch request owner.
template <typename Request>
void check_supply_request_rotation_budget (queue_t &queue, Request &request)
{
    using namespace std::chrono_literals;
    if constexpr (requires {
                      request.take_batch (queue, 0ms, std::function<void ()>{},
                                          queue_t::origin_t::remote, 64, kind_t::pausable);
                  }) {
        auto result =
          request.take_batch (queue, 0ms, {}, queue_t::origin_t::remote, 64, kind_t::pausable);
        ASSERT_TRUE (result);
        ASSERT_TRUE (*result);
        EXPECT_EQ (0u, queue.snapshot ().reserved_supply_permits);
        EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
        std::size_t count = 0;
        while (auto permit = (**result).take ())
            ++count;
        EXPECT_EQ (64u, count);
    } else {
        auto result = request.take (queue, 0ms, {}, queue_t::origin_t::remote, kind_t::pausable);
        ASSERT_TRUE (result);
        ASSERT_TRUE (*result);
        EXPECT_EQ (0u, queue.snapshot ().reserved_supply_permits);
        EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    }
}

TEST (ApplicationJobQueue, SupplyRequestReservesWholeReceiveRotation)
{
    auto configuration = limit_one_configuration ();
    configuration.effective_max_queued_application_jobs = 64;
    queue_t queue (configuration);
    queue_t::supply_request_t request;
    check_supply_request_rotation_budget (queue, request);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
}

TEST (ApplicationJobQueue, SupplyRequestSingleProjectionKeepsPendingAndStopBoundaries)
{
    using namespace std::chrono_literals;
    queue_t queue (limit_one_configuration ());
    queue_t::supply_request_t request;
    auto first = request.take (queue, 0ms, {}, queue_t::origin_t::remote, kind_t::unpausable);
    ASSERT_TRUE (first);
    ASSERT_TRUE (*first);
    EXPECT_EQ (1u, queue.snapshot ().permits_in_use);

    EXPECT_FALSE (request.take (queue, 0ms, {}, queue_t::origin_t::remote, kind_t::unpausable));
    EXPECT_EQ (1u, queue.snapshot ().capacity_waiters);
    EXPECT_FALSE (request.take (queue, 0ms, {}, queue_t::origin_t::remote, kind_t::unpausable));
    EXPECT_EQ (1u, queue.snapshot ().capacity_waiters);
    first.reset ();
    auto resumed = request.take (queue, 0ms, {}, queue_t::origin_t::remote, kind_t::unpausable);
    ASSERT_TRUE (resumed);
    ASSERT_TRUE (*resumed);
    EXPECT_EQ (1u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
    resumed.reset ();
    queue.stop ();
    auto stopped = request.take (queue, 0ms, {}, queue_t::origin_t::remote, kind_t::unpausable);
    ASSERT_TRUE (stopped);
    EXPECT_FALSE (*stopped);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
}

TEST (ApplicationJobQueue, SupplyRequestBatchReturnsPartialReservationAndOnePendingWaiter)
{
    using namespace std::chrono_literals;
    auto configuration = limit_one_configuration ();
    configuration.effective_max_queued_application_jobs = 5;
    queue_t queue (configuration);
    queue_t::supply_request_t request;
    auto occupied = queue.try_reserve_supply_batch (2, kind_t::unpausable);
    auto partial =
      request.take_batch (queue, 0ms, {}, queue_t::origin_t::remote, 64, kind_t::unpausable);
    ASSERT_TRUE (partial);
    ASSERT_TRUE (*partial);
    EXPECT_EQ (5u, queue.snapshot ().permits_in_use);
    std::vector<queue_t::permit_t> claimed;
    for (;;) {
        auto permit = (**partial).take ();
        if (!permit)
            break;
        claimed.push_back (std::move (permit));
    }
    EXPECT_EQ (3u, claimed.size ());
    EXPECT_FALSE (
      request.take_batch (queue, 0ms, {}, queue_t::origin_t::remote, 64, kind_t::unpausable));
    EXPECT_FALSE (
      request.take_batch (queue, 0ms, {}, queue_t::origin_t::remote, 64, kind_t::unpausable));
    EXPECT_EQ (1u, queue.snapshot ().capacity_waiters);
    occupied = {};
    auto resumed =
      request.take_batch (queue, 0ms, {}, queue_t::origin_t::remote, 64, kind_t::unpausable);
    ASSERT_TRUE (resumed);
    ASSERT_TRUE (*resumed);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
    EXPECT_EQ (5u, queue.snapshot ().permits_in_use);
    resumed.reset ();
    claimed.clear ();
    partial.reset ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
}

TEST (ApplicationJobQueue, ImmediateBatchSupplyDoesNotNotifyWaitingIngress)
{
    using namespace std::chrono_literals;
    zlink::framework::runtime::application_job_queue_configuration_t configuration;
    configuration.effective_max_queued_application_jobs = 2;
    queue_t queue (configuration);
    queue_t::supply_request_t request;
    unsigned notifications = 0;
    auto batch = request.take_batch (
      queue, 0ms, [&] { ++notifications; }, queue_t::origin_t::remote, 2, kind_t::unpausable);
    ASSERT_TRUE (batch);
    ASSERT_TRUE (*batch);
    EXPECT_EQ (0u, notifications);
    EXPECT_EQ (2u, queue.snapshot ().permits_in_use);
    EXPECT_FALSE (request.take_batch (
      queue, 0ms, [&] { ++notifications; }, queue_t::origin_t::remote, 2, kind_t::unpausable));
    EXPECT_EQ (0u, notifications);
    batch.reset ();
    auto filled = request.take_batch (
      queue, 0ms, [&] { ++notifications; }, queue_t::origin_t::remote, 2, kind_t::unpausable);
    ASSERT_TRUE (filled);
    ASSERT_TRUE (*filled);
    EXPECT_EQ (1u, notifications);
    filled.reset ();
    queue.stop ();
    auto stopped =
      request.take_batch (queue, 0ms, {}, queue_t::origin_t::remote, 2, kind_t::unpausable);
    ASSERT_TRUE (stopped);
    EXPECT_FALSE (*stopped);
}

TEST (ApplicationJobQueue, ReserveAndReleaseOnlyAtLimitOneCausesZeroTransitions)
{
    queue_t queue (pressure_configuration (1, 80, 60));
    std::size_t socket_calls = 0;
    auto registration = queue.register_receive_flow_socket ([&] (auto state) {
        ++socket_calls;
        EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running, state);
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });
    for (int i = 0; i < 64; ++i) {
        auto p = queue.try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (p);
        p->release_without_handler ();
        auto u = queue.try_reserve_supply (kind_t::unpausable);
        ASSERT_TRUE (u);
        u->release_without_handler ();
    }
    EXPECT_EQ (1u, socket_calls);
    const auto status = queue.snapshot ();
    const auto metrics = queue.pressure_metrics_snapshot ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               status.pressure_state);
    EXPECT_EQ (0u, metrics.paused_transition_count);
    EXPECT_EQ (0u, metrics.running_transition_count);
    EXPECT_EQ (0u, status.permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, PublishPressurePausesWithoutReleaseAndMarkQueuedNeverCallsSocket)
{
    queue_t queue (pressure_configuration (5, 80, 60));
    std::vector<zlink::framework::application_job_queue_pressure_state_t> applied;
    auto registration = queue.register_receive_flow_socket ([&] (auto state) {
        applied.push_back (state);
        return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
    });
    ASSERT_EQ (1u, applied.size ());

    std::vector<queue_t::permit_t> held;
    for (int i = 0; i < 4; ++i) {
        auto p = queue.try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (p);
        p->mark_queued (10);
        held.push_back (std::move (*p));
    }
    // No socket call happens inside mark_queued.
    EXPECT_EQ (1u, applied.size ());
    EXPECT_EQ (4u, queue.snapshot ().queued_application_jobs);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);

    // Without releasing any permit, publish_pressure transitions to paused.
    queue.publish_pressure ();
    ASSERT_EQ (2u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused, applied.back ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               queue.snapshot ().pressure_state);

    held.clear ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
}

TEST (ApplicationJobQueue, PausableIgnoresJobCountLimitAndMemoryLimitCalculationMatchesSpec)
{
    using zlink::framework::runtime::calculate_application_job_memory_limit_bytes;
    using zlink::framework::runtime::default_application_job_queue_memory_limit_bytes;
    EXPECT_EQ (default_application_job_queue_memory_limit_bytes,
               calculate_application_job_memory_limit_bytes (0));
    EXPECT_EQ (1u, calculate_application_job_memory_limit_bytes (1));
    EXPECT_EQ (1u, calculate_application_job_memory_limit_bytes (19));
    EXPECT_EQ (1u, calculate_application_job_memory_limit_bytes (20));
    EXPECT_EQ (9u, calculate_application_job_memory_limit_bytes (199));
    EXPECT_EQ (std::uint64_t{5} * 1024 * 1024,
               calculate_application_job_memory_limit_bytes (std::uint64_t{100} * 1024 * 1024));
    EXPECT_EQ (
      default_application_job_queue_memory_limit_bytes,
      calculate_application_job_memory_limit_bytes (std::uint64_t{20} * 1024 * 1024 * 1024));
    EXPECT_EQ (
      default_application_job_queue_memory_limit_bytes,
      calculate_application_job_memory_limit_bytes (std::numeric_limits<std::uint64_t>::max ()));

    auto invalid = limit_one_configuration ();
    invalid.memory_limit_bytes = 0;
    EXPECT_THROW ((void) queue_t (invalid), std::invalid_argument);

    auto configuration = pressure_configuration (4);
    queue_t queue (configuration);
    auto batch = queue.try_reserve_supply_batch (64, kind_t::pausable);
    EXPECT_EQ (64u, batch.size ());
    EXPECT_EQ (0u, queue.snapshot ().reserved_supply_permits);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    std::vector<queue_t::permit_t> queued;
    for (int i = 0; i < 5; ++i) {
        auto permit = batch.take ();
        permit.mark_queued (0);
        queued.push_back (std::move (permit));
    }
    EXPECT_EQ (5u, queue.snapshot ().queued_application_jobs);
    EXPECT_EQ (5u, queue.snapshot ().permits_in_use);
    EXPECT_GT (queue.snapshot ().peak_permits_in_use, 4u);
    queued.clear ();
    batch.release_without_handler ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, SingleMessageLargerThanMemoryLimitUnblocksFollowingSmallMessage)
{
    auto configuration = pressure_configuration (4);
    configuration.memory_limit_bytes = 5000;
    queue_t queue (configuration);

    auto large = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (large);
    // Charge = 4096 + 2 * 4000 = 12096 > 5000.
    large->mark_queued (4000);
    EXPECT_EQ (12096u, queue.memory_bytes_in_use ());
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::pausable));

    std::optional<queue_t::permit_t> small_permit;
    auto waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { small_permit = std::move (permit); },
      queue_t::origin_t::remote, kind_t::pausable);
    EXPECT_FALSE (small_permit);

    large->release_for_handler_entry ();
    ASSERT_TRUE (small_permit);
    small_permit->mark_queued (10);
    EXPECT_EQ (base_job_bytes + 20, queue.memory_bytes_in_use ());
    small_permit->release_for_handler_entry ();

    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, UnpausableCombinedCountNeverExceedsLimitAcrossConcurrentSources)
{
    auto configuration = pressure_configuration (4);
    queue_t queue (configuration);
    std::atomic<std::uint64_t> max_seen{0};
    std::atomic_bool stop{false};
    std::vector<std::thread> workers;
    for (int i = 0; i < 4; ++i) {
        workers.emplace_back ([&] {
            for (int iter = 0; iter < 512 && !stop.load (std::memory_order_relaxed); ++iter) {
                auto batch = queue.try_reserve_supply_batch (3, kind_t::unpausable);
                if (!batch)
                    continue;
                const auto used = queue.unpausable_count_in_use ();
                auto prev = max_seen.load (std::memory_order_relaxed);
                while (used > prev && !max_seen.compare_exchange_weak (prev, used)) {
                }
                EXPECT_LE (used, 4u);
                auto one = batch.take ();
                one.mark_queued (8);
                one.release_for_handler_entry ();
                batch.release_without_handler ();
            }
        });
    }
    for (auto &worker : workers)
        worker.join ();
    EXPECT_NE (0u, max_seen.load ());
    EXPECT_LE (max_seen.load (), 4u);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

// A job that does not wait counts between the check for room and the grant of a waiting source.
TEST (ApplicationJobQueue, GrantAtRegistrationNeverCarriesAnEmptyPermit)
{
    for (const bool memory_mode : {false, true}) {
        SCOPED_TRACE (memory_mode);
        queue_t queue (memory_mode ? memory_one_configuration () : limit_one_configuration ());
        const auto waiting_kind = memory_mode ? kind_t::pausable : kind_t::unpausable;
        std::atomic_bool stop{false};
        std::thread direct ([&] {
            while (!stop.load (std::memory_order_relaxed)) {
                auto permit = queue.acquire_without_waiting (kind_t::unpausable, 0);
                permit.release_without_handler ();
            }
        });
        std::size_t granted = 0;
        std::size_t empty = 0;
        for (std::size_t round = 0; round < 200000; ++round) {
            auto registration = queue.register_supply ([] (std::optional<queue_t::permit_t>) {},
                                                       queue_t::origin_t::remote, waiting_kind);
            if (!registration.immediate)
                continue;
            ++granted;
            if (!*registration.immediate || !**registration.immediate)
                ++empty;
        }
        stop.store (true, std::memory_order_relaxed);
        direct.join ();
        EXPECT_NE (0u, granted);
        EXPECT_EQ (0u, empty);
        EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
        EXPECT_EQ (0u, queue.memory_bytes_in_use ());
        EXPECT_EQ (0u, queue.unpausable_count_in_use ());
    }
}

TEST (ApplicationJobQueue, RegistrationAndReleaseRaceUnderMemoryAndUnpausableLimits)
{
    for (const bool memory_mode : {false, true}) {
        SCOPED_TRACE (memory_mode);
        constexpr std::size_t rounds = 512;
        std::barrier start (3), finished (3);
        std::unique_ptr<queue_t> queue;
        std::optional<queue_t::permit_t> held;
        std::optional<queue_t::permit_t> granted;
        queue_t::waiter_t waiter;
        std::atomic_size_t delivered{0};
        const auto kind = memory_mode ? kind_t::pausable : kind_t::unpausable;

        std::thread registration ([&] {
            for (std::size_t round = 0; round < rounds; ++round) {
                start.arrive_and_wait ();
                waiter = queue->wait_for_supply (
                  [&] (std::optional<queue_t::permit_t> permit) {
                      EXPECT_TRUE (permit);
                      granted = std::move (permit);
                      delivered.fetch_add (1);
                  },
                  queue_t::origin_t::remote, kind);
                finished.arrive_and_wait ();
            }
        });
        std::thread release ([&] {
            for (std::size_t round = 0; round < rounds; ++round) {
                start.arrive_and_wait ();
                held->release_for_handler_entry ();
                finished.arrive_and_wait ();
            }
        });

        for (std::size_t round = 0; round < rounds; ++round) {
            auto configuration =
              memory_mode ? memory_one_configuration () : limit_one_configuration ();
            queue = std::make_unique<queue_t> (configuration);
            held = queue->try_reserve_supply (kind);
            ASSERT_TRUE (held);
            if (memory_mode)
                held->mark_queued (0);
            delivered.store (0);
            start.arrive_and_wait ();
            finished.arrive_and_wait ();
            EXPECT_EQ (1u, delivered.load ());
            EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
            granted.reset ();
            held.reset ();
            (void) waiter.cancel ();
            EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
            EXPECT_EQ (0u, queue->memory_bytes_in_use ());
            EXPECT_EQ (0u, queue->unpausable_count_in_use ());
        }
        registration.join ();
        release.join ();
    }
}

TEST (ApplicationJobQueue, BlockedUnpausableWaiterDoesNotBlockPausableSource)
{
    queue_t queue (limit_one_configuration ());
    auto held_unpausable = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (held_unpausable);

    std::optional<queue_t::permit_t> unpausable_granted;
    auto unpausable_waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { unpausable_granted = std::move (permit); },
      queue_t::origin_t::remote, kind_t::unpausable);
    EXPECT_FALSE (unpausable_granted);
    EXPECT_EQ (1u, queue.snapshot ().capacity_waiters);

    auto pausable_immediate = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (pausable_immediate);
    pausable_immediate->release_without_handler ();

    std::optional<queue_t::permit_t> pausable_granted;
    auto pausable_waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { pausable_granted = std::move (permit); },
      queue_t::origin_t::remote, kind_t::pausable);
    ASSERT_TRUE (pausable_granted);
    EXPECT_FALSE (unpausable_granted);

    pausable_granted->release_without_handler ();
    held_unpausable->release_without_handler ();
    ASSERT_TRUE (unpausable_granted);
    unpausable_granted->release_without_handler ();

    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

// A call on this host knows its payload, so waiting calls exceed the limit by one job at most.
TEST (ApplicationJobQueue, WaitingLocalJobsExceedMemoryLimitByOneJob)
{
    constexpr std::uint64_t payload_bytes = std::uint64_t{1} << 20;
    constexpr auto charge = base_job_bytes + 2 * payload_bytes;
    auto configuration = memory_one_configuration ();
    configuration.memory_limit_bytes = 2 * charge + 1;
    for (const bool full_first : {false, true}) {
        queue_t queue (configuration);
        std::optional<queue_t::permit_t> held;
        if (full_first)
            held = queue.acquire_without_waiting (kind_t::pausable, 3 * payload_bytes);
        std::vector<queue_t::permit_t> running;
        std::vector<queue_t::waiter_t> waiters;
        for (int index = 0; index < 64; ++index)
            waiters.push_back (queue.wait_for_job (
              [&] (std::optional<queue_t::permit_t> permit) {
                  ASSERT_TRUE (permit);
                  running.push_back (std::move (*permit));
              },
              payload_bytes));
        if (full_first) {
            EXPECT_TRUE (running.empty ());
            held.reset ();
        }
        for (std::size_t started = 0; started < 64; ++started) {
            ASSERT_EQ (std::min<std::size_t> (started + 3, 64), running.size ());
            EXPECT_EQ ((running.size () - started) * charge, queue.memory_bytes_in_use ());
            // Another grant can grow the vector while this permit is returned.
            auto next = std::move (running[started]);
            next.release_for_handler_entry ();
        }
        EXPECT_EQ (0u, queue.memory_bytes_in_use ());
        EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    }
}

TEST (ApplicationJobQueue, OldestEligibleWaiterWinsAndCancelAdvancesToNext)
{
    queue_t queue (memory_one_configuration ());
    auto held = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (held);
    held->mark_queued (0);

    std::vector<int> order;
    std::vector<queue_t::permit_t> granted;
    auto add = [&] (int id, kind_t kind) {
        return queue.wait_for_supply (
          [&, id] (std::optional<queue_t::permit_t> permit) {
              if (!permit)
                  return; // The cancelled waiter.
              order.push_back (id);
              granted.push_back (std::move (*permit));
          },
          queue_t::origin_t::remote, kind);
    };
    auto first = add (1, kind_t::pausable);
    auto cancelled = add (99, kind_t::unpausable);
    auto second = add (2, kind_t::unpausable);
    auto third = add (3, kind_t::pausable);
    EXPECT_TRUE (cancelled.cancel ());
    EXPECT_EQ (3u, queue.snapshot ().capacity_waiters);

    held->release_for_handler_entry ();
    EXPECT_EQ ((std::vector<int>{1, 2, 3}), order);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
    granted.clear ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, AcquireWithoutWaitingBypassesBothLimitsAndAccountsExactCharge)
{
    queue_t queue (memory_one_configuration ());
    auto base = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (base);
    base->mark_queued (0);
    EXPECT_EQ (1u, queue.unpausable_count_in_use ());
    EXPECT_EQ (base_job_bytes, queue.memory_bytes_in_use ());
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::pausable));
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));

    auto derived_pausable = queue.acquire_without_waiting (kind_t::pausable, 100);
    auto derived_unpausable = queue.acquire_without_waiting (kind_t::unpausable, 200);
    EXPECT_EQ (3u, queue.snapshot ().queued_application_jobs);
    EXPECT_EQ (3u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (3u, queue.snapshot ().peak_permits_in_use);
    EXPECT_EQ (2u, queue.unpausable_count_in_use ());
    EXPECT_EQ (3 * base_job_bytes + 2 * (100u + 200u), queue.memory_bytes_in_use ());

    std::optional<queue_t::permit_t> parked_unpausable;
    auto waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { parked_unpausable = std::move (permit); },
      queue_t::origin_t::remote, kind_t::unpausable);

    // Dropping unpausable from 2 -> 1 still keeps it at M = 1 (no wakeup).
    derived_unpausable.release_for_handler_entry ();
    EXPECT_FALSE (parked_unpausable);
    derived_pausable.release_for_handler_entry ();
    EXPECT_FALSE (parked_unpausable);
    base->release_for_handler_entry ();
    ASSERT_TRUE (parked_unpausable);
    parked_unpausable->release_without_handler ();

    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, SocketRegisteredBeforeInitialApplyObservesConcurrentTransition)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    std::mutex mutex;
    std::condition_variable changed;
    bool initial_entered = false;
    bool release_initial = false;
    std::vector<zlink::framework::application_job_queue_pressure_state_t> applied;
    std::optional<queue_t::receive_flow_registration_t> registration;
    std::thread register_thread ([&] {
        registration.emplace (queue.register_receive_flow_socket ([&] (auto state) {
            std::unique_lock lock (mutex);
            applied.push_back (state);
            if (applied.size () == 1) {
                initial_entered = true;
                changed.notify_all ();
                changed.wait (lock, [&] { return release_initial; });
            }
            return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
        }));
    });
    {
        std::unique_lock lock (mutex);
        changed.wait (lock, [&] { return initial_entered; });
    }
    auto permit = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (permit);
    permit->mark_queued (0);
    std::atomic_bool publish_done{false};
    std::thread publish_thread ([&] {
        queue.publish_pressure ();
        publish_done.store (true, std::memory_order_release);
    });
    std::this_thread::sleep_for (std::chrono::milliseconds (20));
    // Because registration published the socket before its initial apply,
    // publish_pressure waits on this socket's turn rather than missing it.
    EXPECT_FALSE (publish_done.load (std::memory_order_acquire));
    {
        std::lock_guard lock (mutex);
        release_initial = true;
    }
    changed.notify_all ();
    register_thread.join ();
    publish_thread.join ();

    ASSERT_EQ (2u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running, applied[0]);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused, applied[1]);

    permit->release_for_handler_entry ();
    ASSERT_EQ (3u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running, applied[2]);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
}

TEST (ApplicationJobQueue, EvaluatePressureReconcilesConcurrentThresholdBounce)
{
    constexpr std::size_t rounds = 2048;
    queue_t queue (pressure_configuration (2, 100, 50));
    std::atomic_bool stop{false};
    std::thread bouncer ([&] {
        for (std::size_t round = 0; round < rounds; ++round) {
            auto a = queue.try_reserve_supply (kind_t::pausable);
            auto b = queue.try_reserve_supply (kind_t::pausable);
            if (a && b) {
                a->mark_queued (0);
                b->mark_queued (0);
                queue.publish_pressure ();
                a->release_for_handler_entry ();
                auto c = queue.try_reserve_supply (kind_t::pausable);
                if (c) {
                    c->mark_queued (0);
                    queue.publish_pressure ();
                    c->release_for_handler_entry ();
                }
                b->release_for_handler_entry ();
            }
        }
        stop.store (true, std::memory_order_release);
    });
    std::thread publisher ([&] {
        while (!stop.load (std::memory_order_acquire))
            queue.publish_pressure ();
    });
    bouncer.join ();
    publisher.join ();

    const auto status = queue.snapshot ();
    if (status.queued_application_jobs >= status.pause_permit_count)
        EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
                   status.pressure_state);
    else if (status.queued_application_jobs <= status.resume_permit_count)
        EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
                   status.pressure_state);
    EXPECT_EQ (0u, status.permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, WaiterCountsStayExactAcrossMixedKindsAndCancellation)
{
    queue_t queue (limit_one_configuration ());
    auto held = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (held);

    std::vector<queue_t::waiter_t> waiters;
    std::vector<int> granted;
    std::optional<queue_t::permit_t> kept;
    for (int i = 0; i < 64; ++i) {
        waiters.push_back (queue.wait_for_supply (
          [&, i] (std::optional<queue_t::permit_t> permit) {
              if (!permit)
                  return;
              granted.push_back (i);
              kept = std::move (permit);
          },
          queue_t::origin_t::local, kind_t::unpausable));
    }
    EXPECT_EQ (64u, queue.snapshot ().capacity_waiters);

    auto pausable = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (pausable);
    pausable->release_without_handler ();

    EXPECT_TRUE (waiters[0].cancel ());
    EXPECT_TRUE (waiters[1].cancel ());
    EXPECT_EQ (62u, queue.snapshot ().capacity_waiters);

    held->release_without_handler ();
    ASSERT_EQ (1u, granted.size ());
    EXPECT_EQ (2, granted.front ());
    for (std::size_t i = 3; i < waiters.size (); ++i)
        EXPECT_TRUE (waiters[i].cancel ());
    kept.reset ();
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, UnpausableEmptyTurnReturnHandsLastSlotToNextSource)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    auto first = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (first);
    std::optional<queue_t::permit_t> second;
    auto waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { second = std::move (permit); },
      queue_t::origin_t::remote, kind_t::unpausable);
    EXPECT_FALSE (second);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);

    // Empty rotation returns its unused permit without mark_queued.
    first->release_without_handler ();
    ASSERT_TRUE (second);
    EXPECT_EQ (1u, queue.unpausable_count_in_use ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
    second->release_without_handler ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
    EXPECT_EQ (0u, queue.pressure_metrics_snapshot ().paused_transition_count);
}

TEST (ApplicationJobQueue, PausableContinuesPastCountLimitAndDoesNotBlockUnpausable)
{
    queue_t queue (pressure_configuration (2, 100, 50));
    std::vector<queue_t::permit_t> pausable;
    for (int i = 0; i < 5; ++i) {
        auto permit = queue.try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (permit);
        permit->mark_queued (0);
        queue.publish_pressure ();
        pausable.push_back (std::move (*permit));
    }
    EXPECT_EQ (5u, queue.snapshot ().queued_application_jobs);
    EXPECT_EQ (5u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               queue.snapshot ().pressure_state);
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());

    // Even while pausable queued count exceeds M, unpausable can still receive.
    auto stream = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (stream);
    stream->mark_queued (0);
    EXPECT_EQ (1u, queue.unpausable_count_in_use ());

    stream->release_for_handler_entry ();
    pausable.clear ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
}

TEST (ApplicationJobQueue, ThreeUnpausableSourcesShareLimitWithoutBlockingPausable)
{
    queue_t queue (pressure_configuration (3, 100, 50));
    auto stream = queue.try_reserve_supply (kind_t::unpausable);
    auto pubsub = queue.try_reserve_supply (kind_t::unpausable);
    auto fanout = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (stream);
    ASSERT_TRUE (pubsub);
    ASSERT_TRUE (fanout);
    EXPECT_EQ (3u, queue.unpausable_count_in_use ());
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));

    auto route_mesh = queue.try_reserve_supply (kind_t::pausable);
    auto client_server = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (route_mesh);
    ASSERT_TRUE (client_server);

    route_mesh->release_without_handler ();
    client_server->release_without_handler ();
    stream->release_without_handler ();
    pubsub->release_without_handler ();
    fanout->release_without_handler ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, MemoryLimitStopsAllSourcesWithSmallAndLargePayloads)
{
    for (const std::uint64_t payload_bytes : {std::uint64_t{0}, std::uint64_t{8192}}) {
        SCOPED_TRACE (payload_bytes);
        auto configuration = pressure_configuration (8, 100, 50);
        configuration.memory_limit_bytes =
          zlink::framework::runtime::application_job_memory_base_bytes + payload_bytes * 2;
        queue_t queue (configuration);
        auto holder = queue.try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (holder);
        holder->mark_queued (payload_bytes);
        EXPECT_FALSE (queue.try_reserve_supply (kind_t::pausable));
        EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));

        holder->release_for_handler_entry ();
        auto next_pausable = queue.try_reserve_supply (kind_t::pausable);
        auto next_unpausable = queue.try_reserve_supply (kind_t::unpausable);
        ASSERT_TRUE (next_pausable);
        ASSERT_TRUE (next_unpausable);
        next_pausable->release_without_handler ();
        next_unpausable->release_without_handler ();
        EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
        EXPECT_EQ (0u, queue.memory_bytes_in_use ());
        EXPECT_EQ (0u, queue.unpausable_count_in_use ());
    }
}

TEST (ApplicationJobQueue, LimitOneIdleHostRemainsRunning)
{
    queue_t queue (pressure_configuration (1, 80, 60));
    auto p = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (p);
    queue.publish_pressure ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
    p->release_without_handler ();
    auto u = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (u);
    queue.publish_pressure ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
    u->release_without_handler ();
    EXPECT_EQ (0u, queue.pressure_metrics_snapshot ().paused_transition_count);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
}

TEST (ApplicationJobQueue, ReservedCountsOnlyUnpausablePermits)
{
    queue_t queue (pressure_configuration (4, 100, 50));

    // pausable: reserve and unused release do not touch reserved/in_use/peak.
    auto p = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (p);
    auto snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (0u, snap.queued_application_jobs);
    EXPECT_EQ (0u, snap.permits_in_use);
    EXPECT_EQ (0u, snap.peak_permits_in_use);
    p.reset ();
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (0u, snap.permits_in_use);

    // pausable: mark_queued moves straight to queued/in_use/peak.
    auto p2 = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (p2);
    p2->mark_queued (16);
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (1u, snap.queued_application_jobs);
    EXPECT_EQ (1u, snap.permits_in_use);
    EXPECT_EQ (1u, snap.peak_permits_in_use);
    p2->release_for_handler_entry ();

    // unpausable: reserve counts in reserved, mark_queued moves reserved -> queued.
    auto u = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (u);
    snap = queue.snapshot ();
    EXPECT_EQ (1u, snap.reserved_supply_permits);
    EXPECT_EQ (0u, snap.queued_application_jobs);
    EXPECT_EQ (1u, snap.permits_in_use);
    u->mark_queued (16);
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (1u, snap.queued_application_jobs);
    EXPECT_EQ (1u, snap.permits_in_use);
    u->release_for_handler_entry ();

    // acquire_without_waiting accounts directly in queued for both kinds.
    auto dp = queue.acquire_without_waiting (kind_t::pausable, 8);
    auto du = queue.acquire_without_waiting (kind_t::unpausable, 8);
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (2u, snap.queued_application_jobs);
    EXPECT_EQ (2u, snap.permits_in_use);
    dp.release_for_handler_entry ();
    du.release_for_handler_entry ();
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (0u, snap.queued_application_jobs);
    EXPECT_EQ (0u, snap.permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}
